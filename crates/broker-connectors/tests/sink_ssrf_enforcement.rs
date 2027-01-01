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
