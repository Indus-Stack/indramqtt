use broker_connectors::disk_log::{
    DiskLogCompression, DiskLogFormat, DiskLogSink, DiskLogSinkConfig, DiskSyncMode,
    FileDiskLogWriter, MemoryDiskLogWriter,
};
use broker_connectors::greptimedb::{
    GreptimeDbConfig, GreptimeDbSink, GreptimeFormat, GreptimePrecision, MockGreptimeDbTransport,
};
use broker_connectors::Sink;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::Duration;

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const LINGER_POLL_INTERVAL: Duration = Duration::from_millis(20);
const LINGER_WAIT_LIMIT: Duration = Duration::from_secs(2);

struct TempDirGuard(PathBuf);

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
    let path = std::env::temp_dir().join(format!("tc006-{prefix}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path).expect("create temp dir");
    TempDirGuard(path)
}

fn disk_log_config(
    directory: String,
    max_file_size_bytes: Option<u64>,
    max_backup_files: Option<usize>,
) -> DiskLogSinkConfig {
    DiskLogSinkConfig {
        directory,
        filename_prefix: "tc006".to_string(),
        filename_extension: "log".to_string(),
        format: DiskLogFormat::Ndjson,
        max_file_size_bytes,
        max_file_age_secs: None,
        compression: DiskLogCompression::None,
        max_backup_files,
        max_retention_days: None,
        max_retention_ms: None,
        sync_mode: DiskSyncMode::EveryBatch,
        timeout_ms: Some(5_000),
    }
}

async fn open_file_sink(config: DiskLogSinkConfig) -> DiskLogSink {
    let writer = tokio::time::timeout(IO_TIMEOUT, FileDiskLogWriter::open(&config))
        .await
        .expect("open writer within timeout")
        .expect("open writer");
    tokio::time::timeout(IO_TIMEOUT, DiskLogSink::open(config, Arc::new(writer)))
        .await
        .expect("open sink within timeout")
        .expect("open sink")
}

#[tokio::test]
async fn tc_006_disk_log_reopen_log() {
    let guard = unique_temp_dir("reopen");
    let config = disk_log_config(guard.0.to_string_lossy().into_owned(), Some(120), Some(1));
    let active_path = guard.0.join(config.active_name());
    let topic = Topic::new("disk/reopen").expect("valid topic");

    {
        let sink = open_file_sink(config.clone()).await;
        tokio::time::timeout(
            IO_TIMEOUT,
            sink.send(&topic, &Bytes::from(r#"{"seq":1}"#), QoS::AtLeastOnce),
        )
        .await
        .expect("send 1 within timeout")
        .expect("send 1 succeeds");
        tokio::time::timeout(IO_TIMEOUT, sink.flush())
            .await
            .expect("flush 1 within timeout")
            .expect("flush 1 succeeds");
        assert!(sink.backup_names().is_empty());
    }

    // Reopen preserves active contents and continues rotating within max_backup_files.
    {
        let sink = open_file_sink(config.clone()).await;
        assert!(sink.backup_names().is_empty());
        let active = std::fs::read_to_string(&active_path).expect("read active after reopen");
        assert!(active.contains(r#""seq":1"#));

        for seq in 2..=5u32 {
            let payload = Bytes::from(format!(r#"{{"seq":{seq}}}"#));
            tokio::time::timeout(IO_TIMEOUT, sink.send(&topic, &payload, QoS::AtLeastOnce))
                .await
                .expect("send within timeout")
                .expect("send succeeds");
        }
        tokio::time::timeout(IO_TIMEOUT, sink.flush())
            .await
            .expect("flush within timeout")
            .expect("flush succeeds");
        assert_eq!(sink.backup_names().len(), 1);
    }

    let sink = open_file_sink(config).await;
    assert_eq!(sink.backup_names().len(), 1);
    let active_final =
        std::fs::read_to_string(&active_path).expect("read active after second reopen");
    assert!(active_final.contains(r#""seq":5"#));
}

#[tokio::test]
async fn tc_006_disk_log_rotation() {
    let guard = unique_temp_dir("rotation");
    // Cap each segment at 200 bytes and keep at most 2 rotated backups.
    let config = disk_log_config(guard.0.to_string_lossy().into_owned(), Some(200), Some(2));
    let active_path = guard.0.join(config.active_name());
    let sink = open_file_sink(config).await;
    let topic = Topic::new("disk/rotation").expect("valid topic");

    // First write exceeds 200 bytes but does not rotate an empty segment.
    let oversized = Bytes::from(format!(r#"{{"pad":"{}"}}"#, "a".repeat(140)));
    tokio::time::timeout(IO_TIMEOUT, sink.send(&topic, &oversized, QoS::AtLeastOnce))
        .await
        .expect("send oversized within timeout")
        .expect("send oversized succeeds");
    assert_eq!(sink.rotation_count(), 0);
    assert!(sink.backup_names().is_empty());

    // Next write overflows the active segment and rotates it to backup 1.
    tokio::time::timeout(
        IO_TIMEOUT,
        sink.send(&topic, &Bytes::from(r#"{"k":1}"#), QoS::AtLeastOnce),
    )
    .await
    .expect("send fitting 1 within timeout")
    .expect("send fitting 1 succeeds");
    assert_eq!(sink.rotation_count(), 1);
    assert_eq!(sink.backup_names().len(), 1);

    // Second small record fits within 200 bytes without rotating.
    tokio::time::timeout(
        IO_TIMEOUT,
        sink.send(&topic, &Bytes::from(r#"{"k":2}"#), QoS::AtLeastOnce),
    )
    .await
    .expect("send fitting 2 within timeout")
    .expect("send fitting 2 succeeds");
    assert_eq!(sink.rotation_count(), 1);

    // Two more oversized records trigger two rotations and prune the oldest backup.
    for tag in ['b', 'c'] {
        let payload = Bytes::from(format!(r#"{{"pad":"{}"}}"#, tag.to_string().repeat(140)));
        tokio::time::timeout(IO_TIMEOUT, sink.send(&topic, &payload, QoS::AtLeastOnce))
            .await
            .expect("send overflow within timeout")
            .expect("send overflow succeeds");
    }
    tokio::time::timeout(IO_TIMEOUT, sink.flush())
        .await
        .expect("flush within timeout")
        .expect("flush succeeds");

    assert_eq!(sink.rotation_count(), 3);
    assert_eq!(sink.backup_names().len(), 2);
    let active = std::fs::read_to_string(&active_path).expect("read active log");
    assert!(active.contains(&"c".repeat(140)));
}

#[tokio::test]
async fn tc_006_disk_log_templates() {
    let config = disk_log_config("memory".to_string(), Some(1_048_576), Some(2));
    let writer = Arc::new(MemoryDiskLogWriter::new(&config).expect("memory writer"));
    let sink = DiskLogSink::new(config, writer.clone()).expect("memory sink");
    let topic = Topic::new("disk/templates").expect("valid topic");

    let cases = vec![
        (Bytes::from("1"), serde_json::json!(1)),
        (Bytes::from("1.23"), serde_json::json!(1.23)),
        (Bytes::from(r#""hey""#), serde_json::json!("hey")),
        (Bytes::from("true"), serde_json::json!(true)),
        (Bytes::from("null"), serde_json::Value::Null),
        (
            Bytes::from(r#"[1,"a",true,false,null,{"some":["map"]}]"#),
            serde_json::json!([1, "a", true, false, null, {"some": ["map"]}]),
        ),
        (
            Bytes::from(r#"{"nested":"map","null":null}"#),
            serde_json::json!({"nested": "map", "null": null}),
        ),
        (Bytes::from("plain text"), serde_json::json!("plain text")),
    ];

    for (payload, _) in &cases {
        tokio::time::timeout(IO_TIMEOUT, sink.send(&topic, payload, QoS::AtLeastOnce))
            .await
            .expect("send within timeout")
            .expect("send succeeds");
    }
    tokio::time::timeout(IO_TIMEOUT, sink.flush())
        .await
        .expect("flush within timeout")
        .expect("flush succeeds");

    let raw = String::from_utf8(writer.current_bytes()).expect("valid utf8 output");
    let lines: Vec<&str> = raw.lines().collect();
    assert_eq!(lines.len(), cases.len());
    for (line, (_, expected)) in lines.iter().zip(cases.iter()) {
        let row: serde_json::Value = serde_json::from_str(line).expect("valid ndjson row");
        assert_eq!(&row["payload"], expected);
    }
}

#[tokio::test]
async fn tc_006_disk_log_unicode_paths() {
    let guard = unique_temp_dir("unicode");
    let unicode_dir = guard.0.join("àéïõç🙈哈哈");
    let config = disk_log_config(
        unicode_dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        Some(2),
    );
    let active_path = unicode_dir.join(config.active_name());
    let sink = open_file_sink(config).await;
    let topic = Topic::new("disk/unicode").expect("valid topic");

    tokio::time::timeout(
        IO_TIMEOUT,
        sink.send(&topic, &Bytes::from(r#"{"ok":true}"#), QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout")
    .expect("send succeeds");
    tokio::time::timeout(IO_TIMEOUT, sink.flush())
        .await
        .expect("flush within timeout")
        .expect("flush succeeds");

    assert!(active_path.is_file());
    assert_eq!(sink.written_records(), 1);
    let content = std::fs::read_to_string(&active_path).expect("read unicode active file");
    assert!(content.contains(r#""ok":true"#));
}

#[tokio::test]
async fn tc_006_greptimedb_async_write_after_health_check() {
    let config = GreptimeDbConfig {
        endpoint: "http://127.0.0.1:4000/v1".to_string(),
        database: "public".to_string(),
        auth: None,
        format: GreptimeFormat::SqlInsert,
        table_template: "async_health_check".to_string(),
        timestamp_precision: GreptimePrecision::Millisecond,
        batch_size: Some(10),
        buffer_capacity: Some(100),
        timeout_ms: Some(5_000),
        collision_seq_column: None,
    };
    let transport = Arc::new(MockGreptimeDbTransport::new());
    let sink = Arc::new(GreptimeDbSink::new(config, transport.clone()).expect("greptimedb sink"));
    sink.start_linger_flush();

    let topic = Topic::new("greptime/health").expect("valid topic");
    tokio::time::timeout(
        IO_TIMEOUT,
        sink.send(&topic, &Bytes::from(r#"{"value":1.0}"#), QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout")
    .expect("send succeeds");

    let deadline = tokio::time::Instant::now() + LINGER_WAIT_LIMIT;
    while tokio::time::Instant::now() < deadline {
        // Run repeated health checks while the linger task flushes the partial batch.
        sink.probe().await.expect("probe succeeds");
        if sink.sent_count() == 1 && sink.buffered_rows() == 0 {
            break;
        }
        tokio::time::sleep(LINGER_POLL_INTERVAL).await;
    }

    assert_eq!(sink.sent_count(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(transport.captured_sqls.lock().len(), 1);
}
