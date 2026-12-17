use broker_connectors::mysql::{DriverMySqlTransport, MySqlSink, MySqlSinkConfig};
use broker_connectors::postgres::{
    validate_batch_sql, DriverPgTransport, MemoryPgTransport, PgConnectionSettings, PostgreSqlSink,
    PostgreSqlSinkConfig,
};
use broker_connectors::redis::{
    DriverRedisTransport, RedisCommandKind, RedisSink, RedisSinkConfig,
};
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn pg_test_config(url: &str, sql: &str, batch_size: usize) -> PostgreSqlSinkConfig {
    PostgreSqlSinkConfig {
        connection_url: url.to_string(),
        sql_template: sql.to_string(),
        pool_size: 1,
        batch_size,
        batch_timeout_ms: 60_000,
    }
}

fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let len = (4 + body.len()) as u32;
    let mut out = Vec::with_capacity(1 + 4 + body.len());
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn read_pg_startup(stream: &mut tokio::net::TcpStream) -> std::io::Result<()> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut body).await?;
    Ok(())
}

async fn read_pg_message(stream: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).await?;
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    if !body.is_empty() {
        stream.read_exact(&mut body).await?;
    }
    Ok((hdr[0], body))
}

async fn read_resp_command(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> std::io::Result<Option<Vec<String>>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(None);
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let count: usize = trimmed
        .strip_prefix('*')
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad resp array"))?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await?;
        let bulk_hdr = line.trim_end_matches(['\r', '\n']);
        let len: usize = bulk_hdr
            .strip_prefix('$')
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad resp bulk"))?;
        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).await?;
        buf.truncate(len);
        args.push(String::from_utf8_lossy(&buf).into_owned());
    }
    Ok(Some(args))
}

fn spawn_redis_auth_stub(
    listener: TcpListener,
    expected_user: Option<&'static str>,
    expected_pass: &'static str,
    recorded_auth: Arc<Mutex<Vec<Vec<String>>>>,
) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let mut conns = Vec::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    for h in conns {
                        let _: tokio::task::JoinHandle<()> = h;
                        h.abort();
                    }
                    drop(listener);
                    break;
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let recorded_auth = recorded_auth.clone();
                    let conn_task = tokio::spawn(async move {
                        let (read_half, mut write_half) = stream.into_split();
                        let mut reader = BufReader::new(read_half);
                        while let Ok(Some(args)) = read_resp_command(&mut reader).await {
                            let cmd = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
                            let reply: &[u8] = if cmd == "AUTH" {
                                recorded_auth.lock().expect("lock").push(args.clone());
                                let ok = match expected_user {
                                    Some(user) => args.len() == 3 && args[1] == user && args[2] == expected_pass,
                                    None => args.len() == 2 && args[1] == expected_pass,
                                };
                                if ok {
                                    b"+OK\r\n"
                                } else if expected_user.is_some() {
                                    b"-WRONGPASS invalid username-password pair\r\n"
                                } else {
                                    b"-ERR invalid password\r\n"
                                }
                            } else {
                                b"+OK\r\n"
                            };
                            if write_half.write_all(reply).await.is_err() {
                                break;
                            }
                        }
                    });
                    conns.push(conn_task);
                }
            }
        }
    });
    (stop_tx, handle)
}

fn mysql_packet(seq: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(4 + payload.len());
    out.push((len & 0xff) as u8);
    out.push(((len >> 8) & 0xff) as u8);
    out.push(((len >> 16) & 0xff) as u8);
    out.push(seq);
    out.extend_from_slice(payload);
    out
}

async fn read_mysql_packet(stream: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await?;
    }
    Ok((hdr[3], body))
}

fn mysql_initial_handshake() -> Vec<u8> {
    let mut p = Vec::new();
    p.push(0x0a);
    p.extend_from_slice(b"8.0.0\0");
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    p.push(0x00);
    let cap_lower: u16 = 0xa20f;
    p.extend_from_slice(&cap_lower.to_le_bytes());
    p.push(33);
    p.extend_from_slice(&2u16.to_le_bytes());
    let cap_upper: u16 = 0x0008;
    p.extend_from_slice(&cap_upper.to_le_bytes());
    p.push(21);
    p.extend_from_slice(&[0u8; 10]);
    p.extend_from_slice(&[9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 0]);
    p.extend_from_slice(b"mysql_native_password\0");
    mysql_packet(0, &p)
}

fn mysql_ok_packet(seq: u8) -> Vec<u8> {
    mysql_packet(seq, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00])
}

fn mysql_param_def_packet(seq: u8) -> Vec<u8> {
    let mut p = Vec::new();
    for field in [b"def".as_slice(), b"", b"", b"", b"param", b""] {
        p.push(field.len() as u8);
        p.extend_from_slice(field);
    }
    p.push(0x0c);
    p.extend_from_slice(&33u16.to_le_bytes());
    p.extend_from_slice(&255u32.to_le_bytes());
    p.push(0xfd);
    p.extend_from_slice(&0u16.to_le_bytes());
    p.push(0);
    p.extend_from_slice(&0u16.to_le_bytes());
    mysql_packet(seq, &p)
}

#[tokio::test]
async fn tc_004_postgres_bad_float_param_rejected_rest_written() {
    let transport = Arc::new(MemoryPgTransport::new());
    transport.fail_batches_containing(
        b"not-a-float",
        "postgres driver error: 22P02: invalid input syntax for type double precision: \"not-a-float\"",
    );
    let config = pg_test_config(
        "postgres://u:p@127.0.0.1:5432/db",
        "INSERT INTO mqtt_test (topic, qos, temp) VALUES ($1, $2, $3::float8)",
        3,
    );
    let sink = PostgreSqlSink::new(config, transport.clone()).expect("valid sink");
    let topic = Topic::new("sensors/temp").expect("valid topic");

    sink.send(&topic, &Bytes::from_static(b"21.5"), QoS::AtLeastOnce)
        .await
        .expect("buffered");
    sink.send(
        &topic,
        &Bytes::from_static(b"not-a-float"),
        QoS::AtLeastOnce,
    )
    .await
    .expect("buffered");
    sink.send(&topic, &Bytes::from_static(b"22.0"), QoS::AtLeastOnce)
        .await
        .expect("bad float row isolated, rest written");

    assert_eq!(sink.rejected_rows(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_batches(), 1);
    let batches = transport.batches();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].rows[0][2], b"21.5");
    assert_eq!(batches[1].rows[0][2], b"22.0");
}

#[tokio::test]
async fn tc_004_postgres_nasty_sql_string_preserved() {
    let transport = Arc::new(MemoryPgTransport::new());
    let sql = "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)";
    let config = pg_test_config("postgres://u:p@127.0.0.1:5432/db", sql, 1);
    let sink = PostgreSqlSink::new(config, transport.clone()).expect("valid sink");
    let topic = Topic::new("sensors/nasty").expect("valid topic");
    let nasty_bytes: Vec<u8> = (1u8..=127u8).collect();

    tokio::time::timeout(
        Duration::from_secs(2),
        sink.send(&topic, &Bytes::from(nasty_bytes.clone()), QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout")
    .expect("send succeeds");

    assert_eq!(sink.buffered_rows(), 0);
    let batches = transport.batches();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].sql, sql);
    assert_eq!(batches[0].rows[0][2], nasty_bytes);
}

#[tokio::test]
async fn tc_004_postgres_reconnect_after_connect_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        let mut attempt = 0usize;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else {
                        break;
                    };
                    attempt += 1;
                    if attempt == 1 {
                        held.push(stream);
                    } else {
                        tokio::spawn(async move {
                            if read_pg_startup(&mut stream).await.is_err() {
                                return;
                            }
                            let mut ready = pg_frame(b'R', &0i32.to_be_bytes());
                            ready.extend_from_slice(&pg_frame(b'Z', b"I"));
                            if stream.write_all(&ready).await.is_err() {
                                return;
                            }
                            while let Ok((tag, _)) = read_pg_message(&mut stream).await {
                                match tag {
                                    b'P' => {
                                        let Ok((b'D', _)) = read_pg_message(&mut stream).await else { break; };
                                        let Ok((b'S', _)) = read_pg_message(&mut stream).await else { break; };
                                        let mut resp = pg_frame(b'1', &[]);
                                        let mut param_desc = Vec::new();
                                        param_desc.extend_from_slice(&3u16.to_be_bytes());
                                        param_desc.extend_from_slice(&25u32.to_be_bytes());
                                        param_desc.extend_from_slice(&23u32.to_be_bytes());
                                        param_desc.extend_from_slice(&25u32.to_be_bytes());
                                        resp.extend_from_slice(&pg_frame(b't', &param_desc));
                                        resp.extend_from_slice(&pg_frame(b'n', &[]));
                                        resp.extend_from_slice(&pg_frame(b'Z', b"I"));
                                        if stream.write_all(&resp).await.is_err() {
                                            break;
                                        }
                                    }
                                    b'B' => {
                                        let Ok((b'E', _)) = read_pg_message(&mut stream).await else { break; };
                                        let Ok((b'S', _)) = read_pg_message(&mut stream).await else { break; };
                                        let mut resp = pg_frame(b'2', &[]);
                                        resp.extend_from_slice(&pg_frame(b'C', b"INSERT 0 1\0"));
                                        resp.extend_from_slice(&pg_frame(b'Z', b"I"));
                                        if stream.write_all(&resp).await.is_err() {
                                            break;
                                        }
                                    }
                                    b'X' => break,
                                    _ => {}
                                }
                            }
                        });
                    }
                }
            }
        }
    });

    let settings = PgConnectionSettings {
        host: "127.0.0.1".to_string(),
        port,
        user: "postgres".to_string(),
        password: String::new(),
        database: "mqtt".to_string(),
        use_tls: false,
        tls: None,
    };
    let transport = Arc::new(DriverPgTransport::from_settings(settings, 1).expect("transport"));
    let config = pg_test_config(
        &format!("postgres://postgres@127.0.0.1:{port}/mqtt"),
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)",
        1,
    );
    let sink = PostgreSqlSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("sensors/reconnect").expect("valid topic");

    let first_err = tokio::time::timeout(
        Duration::from_secs(10),
        sink.send(&topic, &Bytes::from_static(b"first"), QoS::AtLeastOnce),
    )
    .await
    .expect("connect timeout within 10s")
    .expect_err("stalled first connection must time out");
    assert!(matches!(first_err, ConnectorError::Connection(_)));
    assert_eq!(sink.buffered_rows(), 1);

    tokio::time::sleep(Duration::from_millis(2200)).await;
    tokio::time::timeout(Duration::from_secs(5), sink.flush())
        .await
        .expect("reconnect flush within 5s")
        .expect("reconnect flush must succeed");
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_batches(), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_004_postgres_invalid_prepare_undefined_column_dispatch() {
    let mut bad_cfg = pg_test_config(
        "postgres://u:p@127.0.0.1:5432/db",
        "INSERT INTO mqtt_test (payload, arrivedx) VALUES ($1, $4)",
        1,
    );
    let cfg_err = bad_cfg
        .validate()
        .expect_err("unbound $4 parameter must be rejected");
    assert!(matches!(cfg_err, ConnectorError::Dispatch(_)));

    bad_cfg.sql_template =
        "INSERT INTO mqtt_test (topic, qos, arrivedx) VALUES ($1, $2, $3)".to_string();
    let transport = Arc::new(MemoryPgTransport::new());
    transport.fail_batches_containing(
        b"bad-col",
        "postgres driver error: 42703: column \"arrivedx\" of relation \"mqtt_test\" does not exist",
    );
    let sink = PostgreSqlSink::new(bad_cfg, transport).expect("valid sink");
    let topic = Topic::new("sensors/col").expect("valid topic");

    sink.send(&topic, &Bytes::from_static(b"bad-col"), QoS::AtLeastOnce)
        .await
        .expect("42703 dispatch error is isolated without panicking");
    assert_eq!(sink.rejected_rows(), 1);
    assert_eq!(sink.buffered_rows(), 0);
}

#[tokio::test]
async fn tc_004_postgres_write_failure_retains_row_and_backs_off() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let closed_port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let url = format!("postgres://u:p@127.0.0.1:{closed_port}/db");
    let transport = Arc::new(DriverPgTransport::new(&url, 1).expect("valid transport"));
    let config = pg_test_config(
        &url,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)",
        1,
    );
    let sink = PostgreSqlSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("sensors/down").expect("valid topic");

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"down-row"), QoS::AtLeastOnce),
    )
    .await
    .expect("refused port within 5s")
    .expect_err("closed port must fail");
    assert!(matches!(err, ConnectorError::Connection(_)));
    assert_eq!(sink.buffered_rows(), 1);

    let backoff_err = sink.flush().await.expect_err("must engage backoff");
    assert!(
        matches!(backoff_err, ConnectorError::Connection(ref msg) if msg.contains("backing off"))
    );
}

#[tokio::test]
async fn tc_004_postgres_write_timeout_retains_row() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _)) => held.push(stream),
                        Err(_) => break,
                    }
                }
            }
        }
    });

    let url = format!("postgres://u:p@127.0.0.1:{port}/db");
    let transport = Arc::new(DriverPgTransport::new(&url, 1).expect("valid transport"));
    let config = pg_test_config(
        &url,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)",
        1,
    );
    let sink = PostgreSqlSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("sensors/timeout").expect("valid topic");

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        sink.send(
            &topic,
            &Bytes::from_static(b"timeout-row"),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("timeout within 10s")
    .expect_err("stalled server must return timeout error");
    assert!(matches!(err, ConnectorError::Connection(_)));
    assert_eq!(sink.buffered_rows(), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_004_redis_auth_username_password() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let recorded_auth = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, server) = spawn_redis_auth_stub(
        listener,
        Some("test_user"),
        "test_passwd",
        recorded_auth.clone(),
    );

    let endpoint = format!("redis://test_user:test_passwd@127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "k/${topic}".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = RedisSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("a/b").expect("valid topic");

    tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"ok"), QoS::AtMostOnce),
    )
    .await
    .expect("send within timeout")
    .expect("valid username/password auth must succeed");

    {
        let auths = recorded_auth.lock().expect("lock");
        assert!(!auths.is_empty(), "server must observe AUTH");
        assert_eq!(auths[0], vec!["AUTH", "test_user", "test_passwd"]);
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_004_redis_auth_error_username_password() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let recorded_auth = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, server) = spawn_redis_auth_stub(
        listener,
        Some("test_user"),
        "test_passwd",
        recorded_auth.clone(),
    );

    let endpoint = format!("redis://test_user:wrong_password@127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "k/${topic}".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = RedisSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("a/b").expect("valid topic");

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"fail"), QoS::AtMostOnce),
    )
    .await
    .expect("send within timeout")
    .expect_err("wrong password must fail");

    assert!(matches!(err, ConnectorError::Connection(_)));
    {
        let auths = recorded_auth.lock().expect("lock");
        assert!(!auths.is_empty(), "server must observe AUTH");
        assert_eq!(auths[0], vec!["AUTH", "test_user", "wrong_password"]);
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_004_redis_auth_error_password_only() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let recorded_auth = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, server) =
        spawn_redis_auth_stub(listener, None, "test_passwd", recorded_auth.clone());

    let endpoint = format!("redis://:wrong_password@127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "k/${topic}".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = RedisSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("a/b").expect("valid topic");

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"fail"), QoS::AtMostOnce),
    )
    .await
    .expect("send within timeout")
    .expect_err("wrong password must fail");

    assert!(matches!(err, ConnectorError::Connection(_)));
    {
        let auths = recorded_auth.lock().expect("lock");
        assert!(!auths.is_empty(), "server must observe AUTH");
        assert_eq!(auths[0], vec!["AUTH", "wrong_password"]);
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_004_mysql_lifecycle_passwordless() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let executed = Arc::new(Mutex::new(0usize));
    let executed_srv = executed.clone();

    let server = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else {
                        break;
                    };
                    let executed_srv = executed_srv.clone();
                    tokio::spawn(async move {
                        if stream.write_all(&mysql_initial_handshake()).await.is_err() {
                            return;
                        }
                        if read_mysql_packet(&mut stream).await.is_err() {
                            return;
                        }
                        if stream.write_all(&mysql_ok_packet(2)).await.is_err() {
                            return;
                        }
                        while let Ok((_seq, body)) = read_mysql_packet(&mut stream).await {
                            let Some(&cmd) = body.first() else { break; };
                            match cmd {
                                0x01 => break,
                                0x19 => {}
                                0x16 => {
                                    let mut ok = vec![0x00];
                                    ok.extend_from_slice(&1u32.to_le_bytes());
                                    ok.extend_from_slice(&0u16.to_le_bytes());
                                    ok.extend_from_slice(&3u16.to_le_bytes());
                                    ok.push(0x00);
                                    ok.extend_from_slice(&0u16.to_le_bytes());
                                    let mut resp = mysql_packet(1, &ok);
                                    resp.extend_from_slice(&mysql_param_def_packet(2));
                                    resp.extend_from_slice(&mysql_param_def_packet(3));
                                    resp.extend_from_slice(&mysql_param_def_packet(4));
                                    resp.extend_from_slice(&mysql_packet(5, &[0xfe, 0x00, 0x00, 0x02, 0x00]));
                                    if stream.write_all(&resp).await.is_err() {
                                        break;
                                    }
                                }
                                0x17 => {
                                    *executed_srv.lock().expect("lock") += 1;
                                    if stream.write_all(&mysql_ok_packet(1)).await.is_err() {
                                        break;
                                    }
                                }
                                _ => {
                                    if stream.write_all(&mysql_ok_packet(1)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                }
            }
        }
    });

    let transport = Arc::new(
        DriverMySqlTransport::from_parts("127.0.0.1", port, "root", "", "db", 1, None)
            .expect("valid passwordless transport"),
    );
    let config = MySqlSinkConfig {
        connection_url: format!("mysql://root@127.0.0.1:{port}/db"),
        sql_template: "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: 60_000,
    };
    let sink = MySqlSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("sensors/pwless").expect("valid topic");

    tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"hello"), QoS::AtLeastOnce),
    )
    .await
    .expect("send within 5s")
    .expect("passwordless send must succeed");

    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(*executed.lock().expect("lock"), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_004_postgres_parenthesized_select_rejected() {
    let err = validate_batch_sql("(SELECT 1)").expect_err("parenthesized SELECT must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_double_paren_values_rejected() {
    let err =
        validate_batch_sql("((VALUES (1)))").expect_err("double-paren VALUES must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_insert_values_subquery_allowed() {
    validate_batch_sql("INSERT INTO t VALUES ((SELECT 1))")
        .expect("INSERT with scalar subquery must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_top_level_select_still_rejected() {
    let err = validate_batch_sql("SELECT * FROM t").expect_err("top-level SELECT must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_insert_values_plain_allowed() {
    validate_batch_sql("INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)")
        .expect("plain INSERT must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_table_rejected() {
    let err = validate_batch_sql("TABLE t").expect_err("top-level TABLE must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_show_rejected() {
    let err = validate_batch_sql("SHOW tables").expect_err("top-level SHOW must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_explain_rejected() {
    let err =
        validate_batch_sql("EXPLAIN SELECT 1").expect_err("top-level EXPLAIN must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_fetch_rejected() {
    let err =
        validate_batch_sql("FETCH FIRST 1 ROW ONLY").expect_err("top-level FETCH must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_with_recursive_materialized_select_rejected() {
    let err = validate_batch_sql("WITH RECURSIVE cte AS MATERIALIZED (SELECT 1) SELECT * FROM cte")
        .expect_err("WITH RECURSIVE ... MATERIALIZED ... SELECT must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_semicolon_select_rejected() {
    let err = validate_batch_sql("INSERT INTO t VALUES ($1, $2, $3); SELECT * FROM t")
        .expect_err("SELECT after semicolon must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_insert_returning_rejected() {
    let err =
        validate_batch_sql("INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3) RETURNING id")
            .expect_err("INSERT ... RETURNING must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_escaped_string_returning_rejected() {
    let err = validate_batch_sql("INSERT INTO t (c) VALUES (E'a\\'') RETURNING id")
        .expect_err("E''... RETURNING must be rejected");
    assert!(err.to_string().contains("must not return rows"));
}

#[tokio::test]
async fn tc_004_postgres_valid_insert_with_dollar_params() {
    validate_batch_sql("INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)")
        .expect("valid INSERT with $1,$2 must pass");
}

#[tokio::test]
async fn tc_004_postgres_valid_insert_with_select_literal() {
    validate_batch_sql("INSERT INTO t (topic, qos, payload) VALUES ('SELECT', $2, $3)")
        .expect("'SELECT' literal must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_valid_insert_with_dollar_quoted_returning() {
    validate_batch_sql("INSERT INTO t (topic, qos, payload) VALUES ($$RETURNING$$, $2, $3)")
        .expect("$$RETURNING$$ must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_valid_insert_with_tagged_dollar_quoted_select() {
    validate_batch_sql("INSERT INTO t (topic, qos, payload) VALUES ($tag$SELECT$tag$, $2, $3)")
        .expect("$tag$SELECT$tag$ must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_valid_insert_with_nested_comment_returning() {
    validate_batch_sql(
        "INSERT INTO t (topic, qos, payload) VALUES (/* /* RETURNING */ */, $2, $3)",
    )
    .expect("nested comment with RETURNING must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_valid_insert_with_returning_at_identifier() {
    validate_batch_sql("INSERT INTO t (topic, qos, payload, returning_at) VALUES ($1, $2, $3, $4)")
        .expect("returning_at identifier must be allowed");
}

#[tokio::test]
async fn tc_004_postgres_batch_size_one_unchanged() {
    // batch_size == 1 should not enforce row-returning validation
    let config = PostgreSqlSinkConfig {
        connection_url: "postgres://u:p@127.0.0.1:5432/db".to_string(),
        sql_template: "SELECT * FROM t".to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: 60_000,
    };
    config
        .validate()
        .expect("batch_size == 1 should allow SELECT");
}
