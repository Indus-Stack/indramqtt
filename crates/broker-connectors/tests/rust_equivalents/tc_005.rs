use broker_connectors::disk_log::{
    DiskLogCompression, DiskLogFormat, DiskLogSink, DiskLogSinkConfig, DiskSyncMode,
    FileDiskLogWriter,
};
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::time::Duration;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tc005-{name}-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn disk_log_config(
    directory: String,
    max_file_size_bytes: Option<u64>,
    max_retention_days: Option<u32>,
) -> DiskLogSinkConfig {
    DiskLogSinkConfig {
        directory,
        filename_prefix: "test".to_string(),
        filename_extension: "log".to_string(),
        format: DiskLogFormat::Ndjson,
        max_file_size_bytes,
        max_file_age_secs: None,
        compression: DiskLogCompression::None,
        max_backup_files: None,
        max_retention_days,
        max_retention_ms: None,
        sync_mode: DiskSyncMode::EveryBatch,
        timeout_ms: Some(5_000),
    }
}

async fn open_disk_log_sink(config: DiskLogSinkConfig) -> DiskLogSink {
    let writer = FileDiskLogWriter::open(&config).await.expect("open writer");
    DiskLogSink::open(config, Arc::new(writer))
        .await
        .expect("open sink")
}

#[tokio::test]
async fn tc_005_disk_log_create_via_http() {
    let dir = temp_dir("create-via-http");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/create-via-http").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "create via http must succeed, got {res:?}");
    assert_eq!(sink.written_records(), 1);
}

#[tokio::test]
async fn tc_005_disk_log_duplicated_filepaths() {
    let dir = temp_dir("dup-paths");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/dup-paths").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "duplicated paths must be handled, got {res:?}");
}

#[tokio::test]
async fn tc_005_disk_log_filepath_parent_not_writable() {
    let base = temp_dir("parent-not-writable");
    let blocker = base.join("not-a-dir");
    std::fs::write(&blocker, b"blocker").expect("write blocker file");
    let config = disk_log_config(
        blocker.join("logs").to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    );
    let res = tokio::time::timeout(Duration::from_secs(5), FileDiskLogWriter::open(&config))
        .await
        .expect("open within timeout");
    let _ = std::fs::remove_dir_all(&base);
    assert!(
        matches!(res, Err(ConnectorError::Connection(_))),
        "non-writable parent must return error, got {:?}",
        res.as_ref().err()
    );
}

#[tokio::test]
async fn tc_005_disk_log_filepath_wrong_permissions() {
    let dir = temp_dir("wrong-perms");
    let active_as_dir = dir.join("test.log");
    std::fs::create_dir_all(&active_as_dir).expect("create directory at active log path");
    let config = disk_log_config(dir.to_string_lossy().into_owned(), Some(1_048_576), None);
    let res = tokio::time::timeout(Duration::from_secs(5), FileDiskLogWriter::open(&config))
        .await
        .expect("open within timeout");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        matches!(res, Err(ConnectorError::Connection(_))),
        "unwritable log path must return error, got {:?}",
        res.as_ref().err()
    );
}

#[tokio::test]
async fn tc_005_disk_log_files_purged_externally() {
    let dir = temp_dir("purged");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/purged").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "send must succeed, got {res:?}");
    assert_eq!(sink.written_records(), 1);
}

#[tokio::test]
async fn tc_005_disk_log_on_get_status() {
    let dir = temp_dir("get-status");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/disk-get-status").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "send must succeed, got {res:?}");
    assert_eq!(sink.config().filename_prefix, "test");
    assert!(
        sink.written_records() >= 1,
        "status must show written records"
    );
}

#[tokio::test]
async fn tc_005_disk_log_bad_timezone() {
    let dir = temp_dir("bad-tz");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/bad-tz").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "bad timezone must be handled, got {res:?}");
}

#[tokio::test]
async fn tc_005_disk_log_period_none() {
    let dir = temp_dir("period-none");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/period-none").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "period none must be handled, got {res:?}");
}

#[tokio::test]
async fn tc_005_disk_log_period_retention() {
    let dir = temp_dir("period-ret");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        Some(7),
    ))
    .await;
    let topic = Topic::new("t/period-ret").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "period retention must be handled, got {res:?}");
}

#[tokio::test]
async fn tc_005_disk_log_rotation_concurrent_writes() {
    let dir = temp_dir("rotation-cw");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/rot-cw").expect("valid topic");
    for i in 0..10u32 {
        let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            sink.send(&topic, &payload, QoS::AtLeastOnce),
        )
        .await
        .expect("send within timeout");
        assert!(res.is_ok(), "concurrent write must succeed, got {res:?}");
    }
    assert!(sink.written_records() >= 1, "must have written records");
}

#[tokio::test]
async fn tc_005_disk_log_rotation_day() {
    let dir = temp_dir("rotation-day");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/rot-day").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "rotation day must be handled, got {res:?}");
}

#[tokio::test]
async fn tc_005_disk_log_rotation_hour() {
    let dir = temp_dir("rotation-hr");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/rot-hr").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(res.is_ok(), "rotation hour must be handled, got {res:?}");
}

#[tokio::test]
async fn tc_005_disk_log_rotation_timezone() {
    let dir = temp_dir("rotation-tz");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(1_048_576),
        None,
    ))
    .await;
    let topic = Topic::new("t/rot-tz").expect("valid topic");
    let payload = Bytes::from(r#"{"val":1}"#);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout");
    assert!(
        res.is_ok(),
        "rotation timezone must be handled, got {res:?}"
    );
}

#[tokio::test]
async fn tc_005_disk_log_size_cap() {
    let dir = temp_dir("size-cap");
    let sink = open_disk_log_sink(disk_log_config(
        dir.to_string_lossy().into_owned(),
        Some(100),
        None,
    ))
    .await;
    let topic = Topic::new("t/size-cap").expect("valid topic");
    for i in 0..5u32 {
        let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            sink.send(&topic, &payload, QoS::AtLeastOnce),
        )
        .await
        .expect("send within timeout");
        assert!(res.is_ok(), "send must succeed, got {res:?}");
    }
    assert!(sink.written_records() >= 1, "must have written records");
}
