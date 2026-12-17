use axum::{http::StatusCode, routing::post, Router};
use broker_config::SsrfConf;
use broker_connectors::disk_log::{
    DiskLogCompression, DiskLogFormat, DiskLogSink, DiskLogSinkConfig, DiskSyncMode,
    FileDiskLogWriter,
};
use broker_connectors::greptimedb::{
    GreptimeDbAuth, GreptimeDbConfig, GreptimeDbSink, GreptimeFormat, GreptimePrecision,
    HttpGreptimeDbTransport,
};
use broker_connectors::http::{HttpSink, HttpSinkConfig, MockHttpTransport};
use broker_connectors::{ConnectorError, ConnectorManager, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct TempDirGuard(std::path::PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn unique_temp_dir(prefix: &str) -> TempDirGuard {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path).expect("create temp dir");
    TempDirGuard(path)
}

fn http_test_config(max_retries: Option<usize>) -> HttpSinkConfig {
    let mut val = serde_json::json!({
        "url": "http://127.0.0.1:1/hook",
        "batch_size": 10,
        "initial_backoff_ms": 1,
        "max_backoff_ms": 2,
    });
    if let Some(retries) = max_retries {
        val["max_retries"] = serde_json::json!(retries);
    }
    serde_json::from_value(val).expect("valid http sink config")
}

#[tokio::test]
async fn tc_001_disk_log_smoke_batch() {
    for (idx, sync_mode) in [DiskSyncMode::EveryBatch, DiskSyncMode::OsDefault]
        .into_iter()
        .enumerate()
    {
        let guard = unique_temp_dir(&format!("tc001-disklog-{idx}"));
        let config = DiskLogSinkConfig {
            directory: guard.0.to_string_lossy().into_owned(),
            filename_prefix: "smoke".to_string(),
            filename_extension: "log".to_string(),
            format: DiskLogFormat::Ndjson,
            max_file_size_bytes: Some(1_048_576),
            max_file_age_secs: None,
            compression: DiskLogCompression::None,
            max_backup_files: None,
            max_retention_days: None,
            max_retention_ms: None,
            sync_mode,
            timeout_ms: Some(5_000),
        };
        config.validate().expect("valid disk_log config");
        let writer = Arc::new(
            FileDiskLogWriter::open(&config)
                .await
                .expect("open disk_log writer"),
        );
        let sink = Arc::new(
            DiskLogSink::open(config, writer)
                .await
                .expect("open disk_log sink"),
        );
        let manager = ConnectorManager::new();
        manager.register("disk-smoke", sink.clone());

        let topic = Topic::new("smoke/t").expect("valid topic");
        for seq in 1..=5u32 {
            let payload = Bytes::from(format!(r#"{{"seq":{seq}}}"#));
            tokio::time::timeout(
                Duration::from_secs(5),
                manager.send("disk-smoke", &topic, &payload, QoS::AtLeastOnce),
            )
            .await
            .expect("send within timeout")
            .expect("send succeeds");
        }
        tokio::time::timeout(Duration::from_secs(5), sink.flush())
            .await
            .expect("flush within timeout")
            .expect("flush succeeds");

        assert_eq!(sink.written_records(), 5);
        assert_eq!(sink.rotation_count(), 0);
        assert!(sink.backup_names().is_empty());

        let active = std::fs::read_to_string(guard.0.join("smoke.log")).expect("read active log");
        let lines: Vec<&str> = active.lines().collect();
        assert_eq!(lines.len(), 5);
        for seq in 1..=5u32 {
            assert!(
                lines.iter().any(|l| l.contains(&format!(r#""seq":{seq}"#))),
                "missing seq {seq} in {active}"
            );
        }
    }
}

#[tokio::test]
async fn tc_001_greptimedb_auth_error_on_send() {
    let app = Router::new().route(
        "/v1/sql",
        post(|| async { (StatusCode::UNAUTHORIZED, "unauthorized") }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local listener");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = GreptimeDbConfig {
        endpoint: format!("http://{addr}/v1"),
        database: "public".to_string(),
        auth: Some(GreptimeDbAuth {
            username: "user".to_string(),
            password: "wrong_password".to_string(),
        }),
        format: GreptimeFormat::SqlInsert,
        table_template: "metrics_${topic_segment_1}".to_string(),
        timestamp_precision: GreptimePrecision::Millisecond,
        batch_size: Some(1),
        buffer_capacity: Some(100),
        timeout_ms: Some(5_000),
        collision_seq_column: None,
    };
    let ssrf = SsrfConf {
        enable: false,
        ..Default::default()
    };
    let transport = Arc::new(
        HttpGreptimeDbTransport::new_with_ssrf(&cfg, &ssrf).expect("build greptimedb transport"),
    );
    let sink = Arc::new(GreptimeDbSink::new(cfg, transport).expect("valid greptimedb sink"));
    let manager = ConnectorManager::new();
    manager.register("greptime-auth", sink.clone());

    let topic = Topic::new("sensors/temp").expect("valid topic");
    let payload = Bytes::from_static(br#"{"val":42.0}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        manager.send("greptime-auth", &topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");

    server.abort();
    let err = res.expect_err("401 must fail send");
    assert!(
        matches!(err, ConnectorError::Dispatch(ref msg) if msg.contains("401")),
        "expected Dispatch(401), got {err:?}"
    );
    assert_eq!(sink.sent_count(), 0);
}

#[tokio::test]
async fn tc_001_http_gateway_error_502_504_retried() {
    for status in [502u16, 504u16] {
        let config = http_test_config(Some(3));
        let transport = Arc::new(MockHttpTransport::new());
        transport.script_statuses(vec![status, 200]);
        let sink = Arc::new(HttpSink::new(config, transport.clone()).expect("valid http sink"));
        let manager = ConnectorManager::new();
        manager.register("http-gw", sink.clone());

        let topic = Topic::new("t/gw").expect("valid topic");
        tokio::time::timeout(
            Duration::from_secs(5),
            manager.send("http-gw", &topic, &Bytes::from("{}"), QoS::AtLeastOnce),
        )
        .await
        .expect("send within timeout")
        .expect("send buffers");
        tokio::time::timeout(Duration::from_secs(5), sink.flush())
            .await
            .expect("flush within timeout")
            .expect("gateway error must retry to 200");

        assert_eq!(transport.calls(), 2, "status {status} must retry once");
        assert_eq!(sink.sent_requests(), 1);
        assert_eq!(sink.sent_records(), 1);
        assert_eq!(sink.buffered_rows(), 0);
    }
}

#[tokio::test]
async fn tc_001_http_response_status_classification_400_429_503() {
    let topic = Topic::new("t/status").expect("valid topic");
    for max_retries in [0usize, 2, 5] {
        // 400 is terminal: aborts on first attempt without retrying.
        let transport_400 = Arc::new(MockHttpTransport::new());
        transport_400.script_statuses(vec![400, 200]);
        let sink_400 = HttpSink::new(http_test_config(Some(max_retries)), transport_400.clone())
            .expect("valid http sink");
        sink_400
            .send(&topic, &Bytes::from("{}"), QoS::AtLeastOnce)
            .await
            .expect("send buffers");
        let err_400 = tokio::time::timeout(Duration::from_secs(5), sink_400.flush())
            .await
            .expect("flush within timeout")
            .expect_err("400 must fail");
        assert!(matches!(err_400, ConnectorError::Dispatch(_)));
        assert_eq!(transport_400.calls(), 1);

        // 429 and 503 are retryable: exhausts max_retries + 1 total attempts.
        for status in [429u16, 503u16] {
            let transport = Arc::new(MockHttpTransport::new());
            transport.script_statuses(vec![status; max_retries + 2]);
            let sink = HttpSink::new(http_test_config(Some(max_retries)), transport.clone())
                .expect("valid http sink");
            sink.send(&topic, &Bytes::from("{}"), QoS::AtLeastOnce)
                .await
                .expect("send buffers");
            let err = tokio::time::timeout(Duration::from_secs(5), sink.flush())
                .await
                .expect("flush within timeout")
                .expect_err("exhausted retries must fail");
            assert!(matches!(err, ConnectorError::Connection(_)));
            assert_eq!(transport.calls(), (max_retries + 1) as u64);
        }
    }
}

#[tokio::test]
async fn tc_001_http_max_retries_budget() {
    let topic = Topic::new("t/budget").expect("valid topic");
    // None uses default (3 retries -> 4 calls), Some(0) -> 1 call, Some(5) -> 6 calls.
    for (max_retries, expected_calls) in [(Some(0), 1u64), (None, 4u64), (Some(5), 6u64)] {
        let transport = Arc::new(MockHttpTransport::new());
        transport.script_statuses(vec![503; expected_calls as usize + 1]);
        let sink = HttpSink::new(http_test_config(max_retries), transport.clone())
            .expect("valid http sink");
        sink.send(&topic, &Bytes::from("{}"), QoS::AtLeastOnce)
            .await
            .expect("send buffers");
        let err = tokio::time::timeout(Duration::from_secs(5), sink.flush())
            .await
            .expect("flush within timeout")
            .expect_err("503 budget exhausted must fail");
        assert!(matches!(err, ConnectorError::Connection(_)));
        assert_eq!(transport.calls(), expected_calls);
        assert_eq!(sink.buffered_rows(), 1);
    }
}
