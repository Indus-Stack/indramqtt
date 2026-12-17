//! Integration test for CX-05: DriverRedisTransport reuses its cached
//! multiplexed connection without per-send TCP probes, and clears the
//! cache when a connection drops so the next send reconnects cleanly.

use broker_connectors::redis::{
    DriverRedisTransport, RedisCommandKind, RedisSink, RedisSinkConfig,
};
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

async fn read_resp_command<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<Vec<Vec<u8>>>> {
    let mut header = String::new();
    let n = reader.read_line(&mut header).await?;
    if n == 0 {
        return Ok(None);
    }
    let trimmed = header.trim_end_matches(['\r', '\n']);
    let Some(count_str) = trimmed.strip_prefix('*') else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unexpected RESP header: {trimmed:?}"),
        ));
    };
    let count: usize = count_str.parse().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "bad RESP array count")
    })?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let mut len_line = String::new();
        if reader.read_line(&mut len_line).await? == 0 {
            return Ok(None);
        }
        let len_trimmed = len_line.trim_end_matches(['\r', '\n']);
        let Some(len_str) = len_trimmed.strip_prefix('$') else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unexpected RESP bulk header: {len_trimmed:?}"),
            ));
        };
        let len: usize = len_str.parse().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "bad RESP bulk length")
        })?;
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await?;
        args.push(buf);
    }
    Ok(Some(args))
}

async fn handle_conn(
    stream: TcpStream,
    set_count: Arc<AtomicUsize>,
    drop_next_set: Arc<AtomicBool>,
) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    while let Ok(Some(args)) = read_resp_command(&mut reader).await {
        let is_set = args
            .first()
            .is_some_and(|cmd| cmd.eq_ignore_ascii_case(b"SET"));
        if is_set {
            set_count.fetch_add(1, Ordering::SeqCst);
            if drop_next_set.swap(false, Ordering::SeqCst) {
                drop(write_half);
                return;
            }
        }
        if write_half.write_all(b"+OK\r\n").await.is_err() {
            return;
        }
        if write_half.flush().await.is_err() {
            return;
        }
    }
}

#[tokio::test]
async fn cx05_redis_reuses_single_tcp_connection_and_reconnects_after_drop() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock RESP listener");
    let addr = listener.local_addr().expect("mock RESP local_addr");
    let accept_count = Arc::new(AtomicUsize::new(0));
    let set_count = Arc::new(AtomicUsize::new(0));
    let drop_next_set = Arc::new(AtomicBool::new(false));

    let accept_count_srv = Arc::clone(&accept_count);
    let set_count_srv = Arc::clone(&set_count);
    let drop_next_srv = Arc::clone(&drop_next_set);
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            accept_count_srv.fetch_add(1, Ordering::SeqCst);
            let sc = Arc::clone(&set_count_srv);
            let dn = Arc::clone(&drop_next_srv);
            tokio::spawn(handle_conn(stream, sc, dn));
        }
    });

    let endpoint = format!("redis://{addr}/0");
    let config = RedisSinkConfig {
        endpoint: endpoint.clone(),
        command: RedisCommandKind::Set {
            key_template: "cx05:${topic}".to_string(),
            ttl_seconds: None,
        },
    };
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("driver transport"));
    let sink = RedisSink::new(config, transport).expect("redis sink");
    let topic = Topic::new("sensors/t1").expect("valid topic");

    for i in 0..10 {
        let payload = Bytes::from(format!("msg-{i}"));
        sink.send(&topic, &payload, QoS::AtMostOnce)
            .await
            .expect("cached connection send succeeds");
    }
    assert_eq!(
        accept_count.load(Ordering::SeqCst),
        1,
        "10 consecutive sends must open exactly 1 TCP connection (no per-send probe)"
    );
    assert_eq!(set_count.load(Ordering::SeqCst), 10);

    // Drop the server socket on the next SET: must clear cache and return
    // transient ConnectorError::Connection without silent in-place replay.
    drop_next_set.store(true, Ordering::SeqCst);
    let err = sink
        .send(&topic, &Bytes::from_static(b"dropped"), QoS::AtMostOnce)
        .await
        .expect_err("dropped socket must surface transient connection error");
    assert!(
        matches!(err, ConnectorError::Connection(_)),
        "expected ConnectorError::Connection, got {err:?}"
    );

    // Next send reconnects cleanly on a fresh TCP connection.
    sink.send(&topic, &Bytes::from_static(b"recovered"), QoS::AtMostOnce)
        .await
        .expect("next send after drop must reconnect cleanly");
    assert_eq!(
        accept_count.load(Ordering::SeqCst),
        2,
        "reconnect after drop must open a second TCP connection"
    );
    assert_eq!(set_count.load(Ordering::SeqCst), 12);

    server.abort();
}
