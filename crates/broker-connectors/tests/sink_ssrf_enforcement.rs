//! Connect-time address-policy enforcement tests for database and broker sinks.

async fn bind_capture_listener() -> (
    u16,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_clone = std::sync::Arc::clone(&hits);
    let task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    });
    (port, hits, task)
}

#[tokio::test]
async fn postgres_sink_blocks_denied_loopback_without_connecting() {
    use broker_connectors::postgres::{DriverPgTransport, PgBatch, PgTransport};
    let (port, hits, task) = bind_capture_listener().await;
    let transport = DriverPgTransport::from_parts(
        "127.0.0.1",
        port,
        "postgres",
        "secret",
        "postgres",
        1,
        false,
    )
    .expect("build pg transport")
    .with_ssrf(broker_config::SsrfConf::default());
    let batch = PgBatch {
        sql: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
        rows: vec![vec![b"t/1".to_vec(), b"0".to_vec(), b"hello".to_vec()]],
        row_params: None,
    };
    let err = transport
        .execute_batch(&batch)
        .await
        .expect_err("loopback must be refused");
    task.abort();
    assert!(
        err.to_string().to_lowercase().contains("address policy"),
        "unexpected error: {err}"
    );
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn mysql_sink_blocks_denied_loopback_without_connecting() {
    use broker_connectors::mysql::{DriverMySqlTransport, MySqlBatch, MySqlTransport};
    let (port, hits, task) = bind_capture_listener().await;
    let transport =
        DriverMySqlTransport::from_parts("127.0.0.1", port, "root", "secret", "test", 1, None)
            .expect("build mysql transport")
            .with_ssrf(broker_config::SsrfConf::default());
    let batch = MySqlBatch {
        sql: "INSERT INTO t (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
        rows: vec![vec![b"t/1".to_vec(), b"0".to_vec(), b"hello".to_vec()]],
        row_params: None,
    };
    let outcome = transport.execute_batch(&batch).await;
    task.abort();
    let err = outcome.error.expect("loopback must be refused");
    assert!(
        err.to_string().to_lowercase().contains("address policy"),
        "unexpected error: {err}"
    );
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn redis_sink_blocks_denied_loopback_without_connecting() {
    use broker_connectors::redis::{DriverRedisTransport, RedisCommand, RedisTransport};
    let (port, hits, task) = bind_capture_listener().await;
    let transport = DriverRedisTransport::new(&format!("redis://127.0.0.1:{port}/0"))
        .expect("build redis transport")
        .with_ssrf(broker_config::SsrfConf::default());
    let cmd = RedisCommand {
        argv: vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()],
    };
    let err = transport
        .execute(cmd)
        .await
        .expect_err("loopback must be refused");
    task.abort();
    assert!(
        err.to_string().to_lowercase().contains("address policy"),
        "unexpected error: {err}"
    );
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_sink_blocks_denied_loopback_without_connecting() {
    use broker_connectors::rabbitmq::{AmqpPublish, LapinRabbitTransport, RabbitMqTransport};
    let (port, hits, task) = bind_capture_listener().await;
    let transport = LapinRabbitTransport::new(&format!("amqp://guest:guest@127.0.0.1:{port}/%2f"))
        .expect("build rabbitmq transport")
        .with_ssrf(broker_config::SsrfConf::default());
    let publish = AmqpPublish {
        exchange: "amq.topic".to_string(),
        routing_key: "t.1".to_string(),
        delivery_mode: 1,
        timestamp_secs: 0,
        headers: Vec::new(),
        properties: Vec::new(),
        body: bytes::Bytes::from_static(b"hello"),
    };
    let err = transport
        .publish(publish)
        .await
        .expect_err("loopback must be refused");
    task.abort();
    assert!(
        err.to_string().to_lowercase().contains("address policy"),
        "unexpected error: {err}"
    );
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}

fn allow_loopback_ssrf() -> broker_config::SsrfConf {
    broker_config::SsrfConf {
        enable: true,
        allow_cidrs: vec!["127.0.0.0/8".to_string(), "::1/128".to_string()],
        deny_cidrs: Vec::new(),
        deny_hosts: Vec::new(),
    }
}

fn build_dns_only_tls(
    dns_name: &str,
) -> (
    String,
    std::sync::Arc<tokio_rustls::TlsAcceptor>,
    std::path::PathBuf,
) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certified =
        rcgen::generate_simple_self_signed(vec![dns_name.to_string()]).expect("generate cert");
    let cert_pem = certified.cert.pem();
    let cert_der = certified.cert.der().clone();
    let key_der = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
    let server_cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der.into())
        .expect("server tls config");
    let acceptor = std::sync::Arc::new(tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(
        server_cfg,
    )));
    let ca_path = std::env::temp_dir().join(format!(
        "indra_sink_ssrf_ca_{}_{}.pem",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::write(&ca_path, &cert_pem).expect("write ca pem");
    (cert_pem, acceptor, ca_path)
}

fn mysql_write_pkt(seq: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut pkt = Vec::with_capacity(len + 4);
    pkt.push((len & 0xff) as u8);
    pkt.push(((len >> 8) & 0xff) as u8);
    pkt.push(((len >> 16) & 0xff) as u8);
    pkt.push(seq);
    pkt.extend_from_slice(payload);
    pkt
}

fn mysql_handshake_v10(with_ssl: bool) -> Vec<u8> {
    let mut hs = Vec::new();
    hs.push(10); // protocol version
    hs.extend_from_slice(b"8.0.0-mock\0");
    hs.extend_from_slice(&1u32.to_le_bytes()); // conn id
    hs.extend_from_slice(b"12345678"); // auth-plugin-data-part-1
    hs.push(0); // filler
    let mut cap_low: u16 = 0x0200 | 0x8000 | 0x0008; // PROTOCOL_41 | SECURE_CONN | CONNECT_WITH_DB
    if with_ssl {
        cap_low |= 0x0800; // CLIENT_SSL
    }
    hs.extend_from_slice(&cap_low.to_le_bytes());
    hs.push(45); // utf8mb4
    hs.extend_from_slice(&2u16.to_le_bytes()); // SERVER_STATUS_AUTOCOMMIT
    let cap_high: u16 = 0x0008; // CLIENT_PLUGIN_AUTH
    hs.extend_from_slice(&cap_high.to_le_bytes());
    hs.push(21); // auth data len
    hs.extend_from_slice(&[0u8; 10]); // reserved
    hs.extend_from_slice(b"123456789012\0"); // auth-plugin-data-part-2
    hs.extend_from_slice(b"mysql_native_password\0");
    hs
}

async fn mysql_read_pkt<S>(s: &mut S) -> Option<(u8, Vec<u8>)>
where
    S: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).await.ok()?;
    let len = hdr[0] as usize | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).await.ok()?;
    Some((hdr[3], body))
}

async fn mysql_serve_commands<S>(s: &mut S)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    let ok_pkt = [0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];
    while let Some((_seq, body)) = mysql_read_pkt(s).await {
        match body.first().copied() {
            Some(0x01) => break, // COM_QUIT
            Some(0x16) => {
                // COM_STMT_PREPARE -> COM_STMT_PREPARE_OK with 3 params, 0 cols
                let mut resp = Vec::with_capacity(12);
                resp.push(0x00); // status OK
                resp.extend_from_slice(&1u32.to_le_bytes()); // statement_id
                resp.extend_from_slice(&0u16.to_le_bytes()); // num_columns
                resp.extend_from_slice(&3u16.to_le_bytes()); // num_params
                resp.push(0x00); // reserved
                resp.extend_from_slice(&0u16.to_le_bytes()); // warning_count
                if s.write_all(&mysql_write_pkt(1, &resp)).await.is_err() {
                    break;
                }
                // 3 minimal ColumnDefinition41 packets for the 3 bound parameters
                let mut seq = 2u8;
                let mut ok = true;
                for _ in 0..3 {
                    let mut col = Vec::new();
                    for field in [b"def".as_slice(), b"", b"", b"", b"?", b""] {
                        col.push(field.len() as u8);
                        col.extend_from_slice(field);
                    }
                    col.push(0x0c); // length of fixed-length fields
                    col.extend_from_slice(&63u16.to_le_bytes()); // binary charset
                    col.extend_from_slice(&0u32.to_le_bytes()); // column length
                    col.push(0xfd); // MYSQL_TYPE_VAR_STRING
                    col.extend_from_slice(&0u16.to_le_bytes()); // flags
                    col.push(0); // decimals
                    col.extend_from_slice(&[0u8; 2]); // filler
                    if s.write_all(&mysql_write_pkt(seq, &col)).await.is_err() {
                        ok = false;
                        break;
                    }
                    seq += 1;
                }
                if !ok {
                    break;
                }
                // EOF packet terminating parameter definitions
                let eof = [0xfe, 0x00, 0x00, 0x02, 0x00];
                if s.write_all(&mysql_write_pkt(seq, &eof)).await.is_err() {
                    break;
                }
            }
            Some(0x19) => {
                // COM_STMT_CLOSE (no response)
            }
            Some(0x17) | Some(0x03) | Some(0x0e) => {
                // COM_STMT_EXECUTE / COM_QUERY / COM_PING -> OK
                if s.write_all(&mysql_write_pkt(1, &ok_pkt)).await.is_err() {
                    break;
                }
            }
            _ => {
                if s.write_all(&mysql_write_pkt(1, &ok_pkt)).await.is_err() {
                    break;
                }
            }
        }
    }
}

async fn spawn_mock_mysql(
    acceptor: Option<std::sync::Arc<tokio_rustls::TlsAcceptor>>,
) -> (
    u16,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::AsyncWriteExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mysql mock");
    let port = listener.local_addr().expect("mysql addr").port();
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_clone = std::sync::Arc::clone(&hits);
    let task = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            hits_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let with_ssl = acceptor.is_some();
                if tcp
                    .write_all(&mysql_write_pkt(0, &mysql_handshake_v10(with_ssl)))
                    .await
                    .is_err()
                {
                    return;
                }
                let ok_pkt = [0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];
                if let Some(acc) = acceptor {
                    // SSLRequest (seq=1)
                    if mysql_read_pkt(&mut tcp).await.is_none() {
                        return;
                    }
                    let Ok(mut tls) = acc.accept(tcp).await else {
                        return;
                    };
                    // HandshakeResponse41 (seq=2) -> OK (seq=3)
                    if mysql_read_pkt(&mut tls).await.is_none() {
                        return;
                    }
                    if tls.write_all(&mysql_write_pkt(3, &ok_pkt)).await.is_err() {
                        return;
                    }
                    mysql_serve_commands(&mut tls).await;
                } else {
                    // HandshakeResponse41 (seq=1) -> OK (seq=2)
                    if mysql_read_pkt(&mut tcp).await.is_none() {
                        return;
                    }
                    if tcp.write_all(&mysql_write_pkt(2, &ok_pkt)).await.is_err() {
                        return;
                    }
                    mysql_serve_commands(&mut tcp).await;
                }
            });
        }
    });
    (port, hits, task)
}

#[tokio::test]
async fn mysql_sink_reuses_pinned_pool_for_hostname() {
    use broker_connectors::mysql::{DriverMySqlTransport, MySqlBatch, MySqlTransport};
    let (port, hits, task) = spawn_mock_mysql(None).await;
    let transport =
        DriverMySqlTransport::from_parts("localhost", port, "root", "", "test", 2, None)
            .expect("build mysql transport")
            .with_ssrf(allow_loopback_ssrf());
    let batch = MySqlBatch {
        sql: "INSERT INTO t (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
        rows: vec![vec![b"t/1".to_vec(), b"0".to_vec(), b"hello".to_vec()]],
        row_params: None,
    };
    for i in 0..6 {
        let outcome = transport.execute_batch(&batch).await;
        assert!(
            outcome.error.is_none(),
            "batch {i} failed: {:?}",
            outcome.error
        );
        assert_eq!(outcome.processed, 1);
    }
    task.abort();
    let accepted = hits.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        (1..=2).contains(&accepted),
        "expected reused pinned pool (1..=2 connections), got {accepted}"
    );
}

#[tokio::test]
async fn mysql_sink_tls_verifies_dns_hostname_when_pinned_to_ip() {
    use broker_connectors::mysql::{DriverMySqlTransport, MySqlBatch, MySqlTransport};
    let (_pem, acceptor, ca_path) = build_dns_only_tls("localhost");
    let (port, hits, task) = spawn_mock_mysql(Some(acceptor)).await;
    let tls_opts = broker_connectors::cloud_tls::TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        ..Default::default()
    };
    let transport =
        DriverMySqlTransport::from_parts("localhost", port, "root", "", "test", 1, Some(&tls_opts))
            .expect("build mysql tls transport")
            .with_ssrf(allow_loopback_ssrf());
    let batch = MySqlBatch {
        sql: "INSERT INTO t (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
        rows: vec![vec![b"t/1".to_vec(), b"0".to_vec(), b"hello".to_vec()]],
        row_params: None,
    };
    for i in 0..2 {
        let outcome = transport.execute_batch(&batch).await;
        assert!(
            outcome.error.is_none(),
            "tls batch {i} failed: {:?}",
            outcome.error
        );
        assert_eq!(outcome.processed, 1);
    }
    let accepted = hits.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        accepted, 1,
        "expected 1 reused TLS connection, got {accepted}"
    );
    task.abort();

    // Wrong DNS-only certificate must fail peer verification.
    let (_bad_pem, bad_acceptor, bad_ca_path) = build_dns_only_tls("wrong.mysql.test");
    let (bad_port, _bad_hits, bad_task) = spawn_mock_mysql(Some(bad_acceptor)).await;
    let bad_tls = broker_connectors::cloud_tls::TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(bad_ca_path.clone()),
        ..Default::default()
    };
    let bad_transport = DriverMySqlTransport::from_parts(
        "localhost",
        bad_port,
        "root",
        "",
        "test",
        1,
        Some(&bad_tls),
    )
    .expect("build bad mysql tls transport")
    .with_ssrf(allow_loopback_ssrf());
    let bad_outcome = bad_transport.execute_batch(&batch).await;
    bad_task.abort();
    assert!(
        bad_outcome.error.is_some(),
        "mismatched DNS cert must fail MySQL TLS verification"
    );
    let _ = std::fs::remove_file(&ca_path);
    let _ = std::fs::remove_file(&bad_ca_path);
}

async fn resp_read_command<S>(reader: &mut tokio::io::BufReader<S>) -> Option<Vec<String>>
where
    S: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let mut line = String::new();
    let n = reader.read_line(&mut line).await.ok()?;
    if n == 0 {
        return None;
    }
    let count: usize = line.trim().strip_prefix('*')?.parse().ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await.ok()?;
        let len: usize = line.trim().strip_prefix('$')?.parse().ok()?;
        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).await.ok()?;
        args.push(String::from_utf8_lossy(&buf[..len]).to_string());
    }
    Some(args)
}

async fn spawn_mock_redis(
    acceptor: Option<std::sync::Arc<tokio_rustls::TlsAcceptor>>,
) -> (
    u16,
    std::sync::Arc<parking_lot::Mutex<Vec<Vec<String>>>>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::AsyncWriteExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redis mock");
    let port = listener.local_addr().expect("redis addr").port();
    let commands = std::sync::Arc::new(parking_lot::Mutex::new(Vec::<Vec<String>>::new()));
    let commands_clone = std::sync::Arc::clone(&commands);
    let task = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            let cmds = std::sync::Arc::clone(&commands_clone);
            tokio::spawn(async move {
                if let Some(acc) = acceptor {
                    let Ok(tls) = acc.accept(tcp).await else {
                        return;
                    };
                    let mut reader = tokio::io::BufReader::new(tls);
                    while let Some(args) = resp_read_command(&mut reader).await {
                        cmds.lock().push(args);
                        if reader.get_mut().write_all(b"+OK\r\n").await.is_err() {
                            break;
                        }
                    }
                } else {
                    let mut reader = tokio::io::BufReader::new(tcp);
                    while let Some(args) = resp_read_command(&mut reader).await {
                        cmds.lock().push(args);
                        if reader.get_mut().write_all(b"+OK\r\n").await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
    });
    (port, commands, task)
}

#[tokio::test]
async fn redis_sink_connects_to_allowed_hostname_and_high_db_index() {
    use broker_connectors::redis::{DriverRedisTransport, RedisCommand, RedisTransport};
    let (port, commands, task) = spawn_mock_redis(None).await;
    let transport = DriverRedisTransport::new(&format!("redis://localhost:{port}/256"))
        .expect("build redis transport with db 256")
        .with_ssrf(allow_loopback_ssrf());
    let cmd = RedisCommand {
        argv: vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()],
    };
    transport
        .execute(cmd)
        .await
        .expect("redis SET to localhost/256 must succeed");
    task.abort();
    let recorded = commands.lock().clone();
    assert!(
        recorded.iter().any(|args| args.len() == 2
            && args[0].eq_ignore_ascii_case("SELECT")
            && args[1] == "256"),
        "expected SELECT 256, got {recorded:?}"
    );
}

#[tokio::test]
async fn redis_sink_tls_verifies_dns_hostname_when_pinned_to_ip() {
    use broker_connectors::redis::{DriverRedisTransport, RedisCommand, RedisTransport};
    let (_pem, acceptor, ca_path) = build_dns_only_tls("localhost");
    let (port, _cmds, task) = spawn_mock_redis(Some(acceptor)).await;
    let tls_opts = broker_connectors::cloud_tls::TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        ..Default::default()
    };
    let transport = DriverRedisTransport::new(&format!("rediss://localhost:{port}/0"))
        .expect("build redis tls transport")
        .with_tls(tls_opts)
        .with_ssrf(allow_loopback_ssrf());
    let cmd = RedisCommand {
        argv: vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()],
    };
    transport
        .execute(cmd.clone())
        .await
        .expect("matching DNS-only cert must pass Redis TLS verification");
    task.abort();

    // Wrong DNS-only certificate must fail peer verification.
    let (_bad_pem, bad_acceptor, bad_ca_path) = build_dns_only_tls("wrong.redis.test");
    let (bad_port, _bad_cmds, bad_task) = spawn_mock_redis(Some(bad_acceptor)).await;
    let bad_tls = broker_connectors::cloud_tls::TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(bad_ca_path.clone()),
        ..Default::default()
    };
    let bad_transport = DriverRedisTransport::new(&format!("rediss://localhost:{bad_port}/0"))
        .expect("build bad redis tls transport")
        .with_tls(bad_tls)
        .with_ssrf(allow_loopback_ssrf());
    let err = bad_transport
        .execute(cmd)
        .await
        .expect_err("mismatched DNS cert must fail Redis TLS verification");
    bad_task.abort();
    assert!(
        err.to_string().to_lowercase().contains("tls")
            || err.to_string().to_lowercase().contains("cert")
            || err.to_string().to_lowercase().contains("name"),
        "unexpected redis tls error: {err}"
    );
    let _ = std::fs::remove_file(&ca_path);
    let _ = std::fs::remove_file(&bad_ca_path);
}

#[tokio::test]
async fn redis_sink_accepts_rediss_insecure_fragment_with_ssrf() {
    use broker_connectors::redis::{DriverRedisTransport, RedisCommand, RedisTransport};
    let (_pem, acceptor, ca_path) = build_dns_only_tls("untrusted.redis.test");
    let (port, _cmds, task) = spawn_mock_redis(Some(acceptor)).await;
    let transport = DriverRedisTransport::new(&format!("rediss://localhost:{port}/0#insecure"))
        .expect("build rediss #insecure transport")
        .with_ssrf(allow_loopback_ssrf());
    let cmd = RedisCommand {
        argv: vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()],
    };
    transport
        .execute(cmd)
        .await
        .expect("rediss #insecure must succeed under allowed SSRF target");
    task.abort();
    let _ = std::fs::remove_file(&ca_path);
}

async fn pg_serve_extended<S>(s: &mut S)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut len_buf = [0u8; 4];
    if s.read_exact(&mut len_buf).await.is_err() {
        return;
    }
    let slen = u32::from_be_bytes(len_buf) as usize;
    let mut startup = vec![0u8; slen.saturating_sub(4)];
    if s.read_exact(&mut startup).await.is_err() {
        return;
    }
    let mut ready = Vec::new();
    ready.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]); // AuthenticationOk
    ready.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']); // ReadyForQuery
    if s.write_all(&ready).await.is_err() {
        return;
    }
    loop {
        let mut tag = [0u8; 1];
        if s.read_exact(&mut tag).await.is_err() {
            break;
        }
        let mut lbuf = [0u8; 4];
        if s.read_exact(&mut lbuf).await.is_err() {
            break;
        }
        let mlen = u32::from_be_bytes(lbuf) as usize;
        let mut body = vec![0u8; mlen.saturating_sub(4)];
        if s.read_exact(&mut body).await.is_err() {
            break;
        }
        let resp: &[u8] = match tag[0] {
            b'P' => &[b'1', 0, 0, 0, 4], // ParseComplete
            b'D' => {
                // Describe Statement -> ParameterDescription (3 TEXT OIDs = 25) + NoData
                let mut pd = Vec::with_capacity(1 + 4 + 2 + 12 + 5);
                pd.push(b't');
                pd.extend_from_slice(&(4u32 + 2 + 12).to_be_bytes());
                pd.extend_from_slice(&3u16.to_be_bytes());
                for _ in 0..3 {
                    pd.extend_from_slice(&25u32.to_be_bytes()); // TEXT OID
                }
                pd.extend_from_slice(&[b'n', 0, 0, 0, 4]); // NoData
                if s.write_all(&pd).await.is_err() {
                    break;
                }
                continue;
            }
            b'B' => &[b'2', 0, 0, 0, 4], // BindComplete
            b'E' => {
                // CommandComplete "INSERT 0 1\0"
                let mut cc = vec![b'C'];
                let msg = b"INSERT 0 1\0";
                cc.extend_from_slice(&((msg.len() + 4) as u32).to_be_bytes());
                cc.extend_from_slice(msg);
                if s.write_all(&cc).await.is_err() {
                    break;
                }
                continue;
            }
            b'S' => &[b'Z', 0, 0, 0, 5, b'I'], // ReadyForQuery
            b'X' => break,
            _ => continue,
        };
        if s.write_all(resp).await.is_err() {
            break;
        }
    }
}

async fn spawn_mock_pg(
    acceptor: Option<std::sync::Arc<tokio_rustls::TlsAcceptor>>,
) -> (u16, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind pg mock");
    let port = listener.local_addr().expect("pg addr").port();
    let task = tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Some(acc) = acceptor {
                    let mut ssl_req = [0u8; 8];
                    if tcp.read_exact(&mut ssl_req).await.is_err() {
                        return;
                    }
                    if tcp.write_all(b"S").await.is_err() {
                        return;
                    }
                    let Ok(mut tls) = acc.accept(tcp).await else {
                        return;
                    };
                    pg_serve_extended(&mut tls).await;
                } else {
                    pg_serve_extended(&mut tcp).await;
                }
            });
        }
    });
    (port, task)
}

#[tokio::test]
async fn postgres_sink_connects_to_allowed_hostname_plain_and_tls() {
    use broker_connectors::postgres::{
        DriverPgTransport, PgBatch, PgConnectionSettings, PgTransport,
    };
    let batch = PgBatch {
        sql: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
        rows: vec![vec![b"t/1".to_vec(), b"0".to_vec(), b"hello".to_vec()]],
        row_params: None,
    };

    // Plain TCP to allowed hostname.
    let (plain_port, plain_task) = spawn_mock_pg(None).await;
    let plain = DriverPgTransport::from_parts(
        "localhost",
        plain_port,
        "postgres",
        "",
        "postgres",
        1,
        false,
    )
    .expect("build plain pg transport")
    .with_ssrf(allow_loopback_ssrf());
    plain
        .execute_batch(&batch)
        .await
        .expect("plain pg to allowed localhost must succeed");
    plain_task.abort();

    // TLS with DNS-only cert for localhost.
    let (_pem, acceptor, ca_path) = build_dns_only_tls("localhost");
    let (tls_port, tls_task) = spawn_mock_pg(Some(acceptor)).await;
    let tls_opts = broker_connectors::cloud_tls::TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        ..Default::default()
    };
    let tls_transport = DriverPgTransport::from_settings(
        PgConnectionSettings {
            host: "localhost".to_string(),
            port: tls_port,
            user: "postgres".to_string(),
            password: String::new(),
            database: "postgres".to_string(),
            use_tls: true,
            tls: Some(tls_opts),
        },
        1,
    )
    .expect("build tls pg transport")
    .with_ssrf(allow_loopback_ssrf());
    tls_transport
        .execute_batch(&batch)
        .await
        .expect("tls pg to allowed localhost with matching DNS cert must succeed");
    tls_task.abort();

    // Wrong DNS-only cert must fail TLS verification.
    let (_bad_pem, bad_acceptor, bad_ca_path) = build_dns_only_tls("wrong.pg.test");
    let (bad_port, bad_task) = spawn_mock_pg(Some(bad_acceptor)).await;
    let bad_tls = broker_connectors::cloud_tls::TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(bad_ca_path.clone()),
        ..Default::default()
    };
    let bad_transport = DriverPgTransport::from_settings(
        PgConnectionSettings {
            host: "localhost".to_string(),
            port: bad_port,
            user: "postgres".to_string(),
            password: String::new(),
            database: "postgres".to_string(),
            use_tls: true,
            tls: Some(bad_tls),
        },
        1,
    )
    .expect("build bad tls pg transport")
    .with_ssrf(allow_loopback_ssrf());
    assert!(
        bad_transport.execute_batch(&batch).await.is_err(),
        "mismatched DNS cert must fail PostgreSQL TLS verification"
    );
    bad_task.abort();
    let _ = std::fs::remove_file(&ca_path);
    let _ = std::fs::remove_file(&bad_ca_path);
}

#[tokio::test]
async fn mqtt_bridge_sink_blocks_denied_loopback_plain_and_tls() {
    use broker_connectors::mqtt_bridge::{
        MqttBridgeSinkConfig, MqttBridgeTransport, RumqttcMqttBridgeTransport,
    };
    let (port, hits, task) = bind_capture_listener().await;
    for scheme in ["mqtt", "mqtts"] {
        let cfg: MqttBridgeSinkConfig = serde_json::from_value(serde_json::json!({
            "broker_address": format!("{scheme}://127.0.0.1:{port}"),
            "client_id": "ssrf-test-bridge"
        }))
        .expect("mqtt bridge config");
        let transport = RumqttcMqttBridgeTransport::new(&cfg)
            .expect("build mqtt bridge transport")
            .with_ssrf(broker_config::SsrfConf::default());
        let err = transport
            .connect()
            .await
            .expect_err("loopback mqtt bridge must be refused");
        assert!(
            err.to_string().to_lowercase().contains("address policy"),
            "{scheme} unexpected error: {err}"
        );
    }
    task.abort();
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}

async fn spawn_mock_mqtt_tls(
    acceptor: std::sync::Arc<tokio_rustls::TlsAcceptor>,
) -> (u16, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mqtt tls mock");
    let port = listener.local_addr().expect("mqtt addr").port();
    let task = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut buf = [0u8; 256];
                if tls.read(&mut buf).await.unwrap_or(0) > 0 {
                    // MQTT 3.1.1 CONNACK: packet type 0x20, remaining len 2, flags 0, rc 0
                    let _ = tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await;
                }
            });
        }
    });
    (port, task)
}

#[tokio::test]
async fn mqtt_bridge_sink_tls_verifies_dns_hostname_when_pinned_to_ip() {
    use broker_connectors::cloud_tls::TlsClientOptions;
    use broker_connectors::mqtt_bridge::{
        MqttBridgeSinkConfig, MqttBridgeTransport, RumqttcMqttBridgeTransport,
    };

    let (_pem, acceptor, ca_path) = build_dns_only_tls("localhost");
    let (port, task) = spawn_mock_mqtt_tls(acceptor).await;
    let mut cfg: MqttBridgeSinkConfig = serde_json::from_value(serde_json::json!({
        "broker_address": format!("mqtts://localhost:{port}"),
        "client_id": "ssrf-test-bridge-tls"
    }))
    .expect("mqtts bridge config");
    cfg.tls = Some(TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        ..Default::default()
    });
    let transport = RumqttcMqttBridgeTransport::new(&cfg)
        .expect("build mqtts bridge transport")
        .with_ssrf(allow_loopback_ssrf());
    transport
        .connect()
        .await
        .expect("matching DNS-only cert must pass mqtts bridge TLS verification");
    task.abort();

    let (_bad_pem, bad_acceptor, bad_ca_path) = build_dns_only_tls("wrong.mqtt.test");
    let (bad_port, bad_task) = spawn_mock_mqtt_tls(bad_acceptor).await;
    let mut bad_cfg: MqttBridgeSinkConfig = serde_json::from_value(serde_json::json!({
        "broker_address": format!("mqtts://localhost:{bad_port}"),
        "client_id": "ssrf-test-bridge-bad-tls"
    }))
    .expect("bad mqtts bridge config");
    bad_cfg.tls = Some(TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(bad_ca_path.clone()),
        ..Default::default()
    });
    let bad_transport = RumqttcMqttBridgeTransport::new(&bad_cfg)
        .expect("build bad mqtts bridge transport")
        .with_ssrf(allow_loopback_ssrf());
    assert!(
        bad_transport.connect().await.is_err(),
        "mismatched DNS cert must fail mqtts bridge TLS verification"
    );
    bad_task.abort();
    let _ = std::fs::remove_file(&ca_path);
    let _ = std::fs::remove_file(&bad_ca_path);
}

#[tokio::test]
async fn opentsdb_sink_blocks_denied_loopback_http_and_telnet() {
    use broker_connectors::opentsdb::{
        NetworkOpenTsdbTransport, OpenTsdbConfig, OpenTsdbDataPoint, OpenTsdbTransport,
    };
    let (port, hits, task) = bind_capture_listener().await;
    let ssrf = broker_config::SsrfConf::default();

    let http_cfg: OpenTsdbConfig = serde_json::from_value(serde_json::json!({
        "endpoint": format!("http://127.0.0.1:{port}"),
        "metric_template": "m",
        "value_field": "value"
    }))
    .expect("opentsdb http config");
    let http_transport =
        NetworkOpenTsdbTransport::new_with_ssrf(&http_cfg, &ssrf).expect("build opentsdb http");
    let point = OpenTsdbDataPoint {
        metric: "m".to_string(),
        timestamp: 1,
        value: 1.0,
        tags: std::collections::HashMap::new(),
    };
    let http_err = http_transport
        .put_http(&[point], false)
        .await
        .expect_err("loopback opentsdb http must be refused");
    assert!(
        http_err.to_string().to_lowercase().contains("ssrf")
            || http_err.to_string().to_lowercase().contains("denied")
            || http_err
                .to_string()
                .to_lowercase()
                .contains("error sending"),
        "unexpected opentsdb http error: {http_err}"
    );

    let telnet_cfg: OpenTsdbConfig = serde_json::from_value(serde_json::json!({
        "endpoint": format!("telnet://127.0.0.1:{port}"),
        "protocol": "telnet",
        "metric_template": "m",
        "value_field": "value"
    }))
    .expect("opentsdb telnet config");
    let telnet_transport =
        NetworkOpenTsdbTransport::new_with_ssrf(&telnet_cfg, &ssrf).expect("build opentsdb telnet");
    let telnet_err = telnet_transport
        .put_telnet("put m 1 1 host=a\n")
        .await
        .expect_err("loopback opentsdb telnet must be refused");
    assert!(
        telnet_err
            .to_string()
            .to_lowercase()
            .contains("address policy"),
        "unexpected opentsdb telnet error: {telnet_err}"
    );

    task.abort();
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[cfg(feature = "elasticsearch")]
#[tokio::test]
async fn elasticsearch_sink_blocks_denied_loopback_without_connecting() {
    use broker_connectors::elasticsearch::{
        DriverElasticsearchTransport, ElasticsearchSinkConfig, ElasticsearchTransport,
    };
    let (port, hits, task) = bind_capture_listener().await;
    let cfg: ElasticsearchSinkConfig = serde_json::from_value(serde_json::json!({
        "endpoint": format!("http://127.0.0.1:{port}"),
        "index_template": "events"
    }))
    .expect("elasticsearch config");
    let transport =
        DriverElasticsearchTransport::new_with_ssrf(&cfg, &broker_config::SsrfConf::default())
            .expect("build elasticsearch transport");
    let err = transport
        .bulk_post(b"{}\n".to_vec(), None)
        .await
        .expect_err("loopback elasticsearch must be refused");
    task.abort();
    assert!(
        err.to_string().to_lowercase().contains("ssrf")
            || err.to_string().to_lowercase().contains("denied")
            || err.to_string().to_lowercase().contains("error sending"),
        "unexpected elasticsearch error: {err}"
    );
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}
