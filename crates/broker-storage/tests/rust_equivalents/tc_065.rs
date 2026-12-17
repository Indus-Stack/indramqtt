//! Stream time-unit equivalence tests for `broker-storage`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use broker_protocol::{QoS, Topic};
use broker_storage::{now_ms, DurableStreamStore, FsyncPolicy, StorageError, StreamConfig};
use bytes::Bytes;

/// Lower epoch bound in milliseconds (late 2023) that rejects zero and second-scale values.
const MIN_VALID_EPOCH_MS: u64 = 1_700_000_000_000;
/// Upper epoch bound in milliseconds (year 2286) that rejects microsecond-scale values.
const MAX_VALID_EPOCH_MS: u64 = 10_000_000_000_000;
/// Five-second bound covering host scheduling jitter between wall-clock reads and append.
const WALL_CLOCK_SLACK_MS: u64 = 5_000;
/// Milliseconds subtracted from wall clock for the first explicit timestamped record.
const EARLY_OFFSET_MS: u64 = 120;
/// Milliseconds subtracted from wall clock for the second explicit timestamped record.
const MID_OFFSET_MS: u64 = 45;
/// Milliseconds added after the wall-clock record for the post-reopen append.
const POST_PURGE_STEP_MS: u64 = 25;
/// Small non-default segment size in bytes for persistent stream configuration.
const SEGMENT_MAX_BYTES: u64 = 4_096;
/// Seek limit larger than the three test records to return every matching entry.
const FULL_SEEK_LIMIT: usize = 10;
/// Seek limit smaller than the three test records to verify limit truncation.
const PARTIAL_SEEK_LIMIT: usize = 2;

/// Unique temporary directory that removes itself on drop.
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let slot = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_nanos(),
            Err(err) => panic!("system clock precedes unix epoch: {err}"),
        };
        let path = std::env::temp_dir().join(format!(
            "indra-tc065-{label}-{}-{nanos}-{slot}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Read the independent host wall clock in Unix milliseconds.
fn host_epoch_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => match u64::try_from(duration.as_millis()) {
            Ok(ms) => ms,
            Err(err) => panic!("unix epoch milliseconds overflow u64: {err}"),
        },
        Err(err) => panic!("system clock precedes unix epoch: {err}"),
    }
}

/// Build a single-entry header map to verify record metadata round-trips.
fn stage_headers(stage: &str) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert("stage".to_string(), stage.to_string());
    headers
}

/// Verify that stream append, timestamp seek, retention purge, and reopen share Unix milliseconds.
#[test]
fn tc_065_stream_time_unit_aligns_append_seek_and_purge() {
    let dir = TempDirGuard::new("time-unit");
    let config = StreamConfig::default()
        .with_segment_max_bytes(SEGMENT_MAX_BYTES)
        .with_fsync(FsyncPolicy::NoSync);
    let Ok(store) = DurableStreamStore::open_with_config(dir.path(), config) else {
        panic!("open persistent stream store");
    };
    assert!(store.is_persistent());
    assert_eq!(store.config(), config);

    let topic_str = "telemetry/unit-check";
    let Ok(topic) = Topic::new(topic_str) else {
        panic!("construct valid concrete topic");
    };

    let host_before = host_epoch_ms();
    let api_before = now_ms();
    assert!(api_before >= MIN_VALID_EPOCH_MS);
    assert!(api_before < MAX_VALID_EPOCH_MS);
    assert!(api_before.abs_diff(host_before) <= WALL_CLOCK_SLACK_MS);

    let t0 = api_before.saturating_sub(EARLY_OFFSET_MS);
    let t1 = api_before.saturating_sub(MID_OFFSET_MS);

    let Ok(off0) = store.append_with_timestamp(
        topic.clone(),
        QoS::AtLeastOnce,
        Bytes::from_static(b"rec-early"),
        stage_headers("early"),
        t0,
    ) else {
        panic!("append first timestamped record");
    };
    assert_eq!(off0, 0);

    let Ok(off1) = store.append_with_timestamp(
        topic.clone(),
        QoS::ExactlyOnce,
        Bytes::from_static(b"rec-mid"),
        stage_headers("mid"),
        t1,
    ) else {
        panic!("append second timestamped record");
    };
    assert_eq!(off1, 1);

    let wall_before = now_ms();
    let Ok(off2) = store.append(
        topic.clone(),
        QoS::AtLeastOnce,
        Bytes::from_static(b"rec-wall"),
        stage_headers("wall"),
    ) else {
        panic!("append wall-clock stamped record");
    };
    let wall_after = now_ms();
    let host_after = host_epoch_ms();
    assert_eq!(off2, 2);

    let Ok(rec2) = store.get(topic_str, off2) else {
        panic!("fetch wall-clock stamped record");
    };
    let t2 = rec2.timestamp_ms;
    assert!(t2 >= MIN_VALID_EPOCH_MS);
    assert!(t2 < MAX_VALID_EPOCH_MS);
    assert!(t2.abs_diff(wall_before) <= WALL_CLOCK_SLACK_MS);
    assert!(t2.abs_diff(wall_after) <= WALL_CLOCK_SLACK_MS);
    assert!(t2.abs_diff(host_after) <= WALL_CLOCK_SLACK_MS);
    assert!(t2 > t1);
    assert_eq!(rec2.offset, 2);
    assert_eq!(rec2.qos, QoS::AtLeastOnce);
    assert_eq!(rec2.payload, Bytes::from_static(b"rec-wall"));
    assert_eq!(rec2.headers.get("stage").map(String::as_str), Some("wall"));

    assert_eq!(store.stream_len(topic_str), 3);
    assert_eq!(store.earliest_offset(topic_str), Some(0));
    assert_eq!(store.latest_offset(topic_str), Some(2));

    let Ok(from_t0) = store.seek_timestamp(topic_str, t0, FULL_SEEK_LIMIT) else {
        panic!("seek stream from t0");
    };
    assert_eq!(from_t0.len(), 3);
    assert_eq!(from_t0[0].offset, 0);
    assert_eq!(from_t0[0].timestamp_ms, t0);
    assert_eq!(from_t0[0].payload, Bytes::from_static(b"rec-early"));
    assert_eq!(from_t0[1].offset, 1);
    assert_eq!(from_t0[1].timestamp_ms, t1);
    assert_eq!(from_t0[1].qos, QoS::ExactlyOnce);
    assert_eq!(from_t0[1].payload, Bytes::from_static(b"rec-mid"));
    assert_eq!(from_t0[2].offset, 2);
    assert_eq!(from_t0[2].timestamp_ms, t2);
    assert_eq!(from_t0[2].payload, Bytes::from_static(b"rec-wall"));

    let Ok(after_t0) = store.seek_timestamp(topic_str, t0 + 1, FULL_SEEK_LIMIT) else {
        panic!("seek stream one millisecond past t0");
    };
    assert_eq!(after_t0.len(), 2);
    assert_eq!(after_t0[0].offset, 1);
    assert_eq!(after_t0[0].timestamp_ms, t1);
    assert_eq!(after_t0[1].offset, 2);
    assert_eq!(after_t0[1].timestamp_ms, t2);

    let Ok(from_t1) = store.seek_timestamp(topic_str, t1, FULL_SEEK_LIMIT) else {
        panic!("seek stream from t1");
    };
    assert_eq!(from_t1.len(), 2);
    assert_eq!(from_t1[0].offset, 1);
    assert_eq!(from_t1[1].offset, 2);

    let Ok(from_t2) = store.seek_timestamp(topic_str, t2, FULL_SEEK_LIMIT) else {
        panic!("seek stream from t2");
    };
    assert_eq!(from_t2.len(), 1);
    assert_eq!(from_t2[0].offset, 2);
    assert_eq!(from_t2[0].timestamp_ms, t2);

    let Ok(past_t2) = store.seek_timestamp(topic_str, t2 + 1, FULL_SEEK_LIMIT) else {
        panic!("seek stream one millisecond past t2");
    };
    assert!(past_t2.is_empty());

    let Ok(capped) = store.seek_timestamp(topic_str, t0, PARTIAL_SEEK_LIMIT) else {
        panic!("seek stream with partial limit");
    };
    assert_eq!(capped.len(), 2);
    assert_eq!(capped[0].offset, 0);
    assert_eq!(capped[1].offset, 1);

    let Ok(missing) = store.seek_timestamp("telemetry/missing-topic", t0, FULL_SEEK_LIMIT) else {
        panic!("seek absent topic by timestamp");
    };
    assert!(missing.is_empty());

    drop(store);

    let Ok(reopened) = DurableStreamStore::open_with_config(dir.path(), config) else {
        panic!("reopen persistent stream store");
    };
    assert_eq!(reopened.stream_len(topic_str), 3);
    assert_eq!(reopened.earliest_offset(topic_str), Some(0));
    assert_eq!(reopened.latest_offset(topic_str), Some(2));

    let Ok(reopened_all) = reopened.seek_timestamp(topic_str, t0, FULL_SEEK_LIMIT) else {
        panic!("seek reopened stream from t0");
    };
    assert_eq!(reopened_all.len(), 3);
    assert_eq!(reopened_all[0].timestamp_ms, t0);
    assert_eq!(reopened_all[1].timestamp_ms, t1);
    assert_eq!(reopened_all[2].timestamp_ms, t2);
    assert_eq!(
        reopened_all[2].headers.get("stage").map(String::as_str),
        Some("wall")
    );

    let Ok(reopened_t2) = reopened.seek_timestamp(topic_str, t2, FULL_SEEK_LIMIT) else {
        panic!("seek reopened stream from t2");
    };
    assert_eq!(reopened_t2.len(), 1);
    assert_eq!(reopened_t2[0].offset, 2);
    assert_eq!(reopened_t2[0].timestamp_ms, t2);

    let Ok(reopened_past) = reopened.seek_timestamp(topic_str, t2 + 1, FULL_SEEK_LIMIT) else {
        panic!("seek reopened stream past t2");
    };
    assert!(reopened_past.is_empty());

    let Ok(noop_purged) = reopened.purge_retention(topic_str, t0) else {
        panic!("purge retention at earliest timestamp");
    };
    assert_eq!(noop_purged, 0);
    assert_eq!(reopened.stream_len(topic_str), 3);

    let Ok(purged) = reopened.purge_retention(topic_str, t1) else {
        panic!("purge retention at t1");
    };
    assert_eq!(purged, 1);
    assert_eq!(reopened.stream_len(topic_str), 2);
    assert_eq!(reopened.earliest_offset(topic_str), Some(1));
    assert_eq!(reopened.latest_offset(topic_str), Some(2));
    assert!(matches!(
        reopened.get(topic_str, off0),
        Err(StorageError::NotFound(0))
    ));

    let Ok(post_purge_seek) = reopened.seek_timestamp(topic_str, t0, FULL_SEEK_LIMIT) else {
        panic!("seek stream after retention purge");
    };
    assert_eq!(post_purge_seek.len(), 2);
    assert_eq!(post_purge_seek[0].offset, 1);
    assert_eq!(post_purge_seek[0].timestamp_ms, t1);
    assert_eq!(post_purge_seek[1].offset, 2);
    assert_eq!(post_purge_seek[1].timestamp_ms, t2);

    let Ok(post_purge_t2) = reopened.seek_timestamp(topic_str, t2, FULL_SEEK_LIMIT) else {
        panic!("seek stream at t2 after retention purge");
    };
    assert_eq!(post_purge_t2.len(), 1);
    assert_eq!(post_purge_t2[0].offset, 2);
    assert_eq!(post_purge_t2[0].timestamp_ms, t2);

    drop(reopened);

    let Ok(after_purge) = DurableStreamStore::open_with_config(dir.path(), config) else {
        panic!("reopen persistent stream store after purge");
    };
    assert_eq!(after_purge.stream_len(topic_str), 2);
    assert_eq!(after_purge.earliest_offset(topic_str), Some(1));
    assert_eq!(after_purge.latest_offset(topic_str), Some(2));
    assert!(matches!(
        after_purge.get(topic_str, off0),
        Err(StorageError::NotFound(0))
    ));

    let t3 = t2 + POST_PURGE_STEP_MS;
    let Ok(off3) = after_purge.append_with_timestamp(
        topic,
        QoS::ExactlyOnce,
        Bytes::from_static(b"rec-next"),
        stage_headers("next"),
        t3,
    ) else {
        panic!("append record after purge and reopen");
    };
    assert_eq!(off3, 3);

    let Ok(from_t3) = after_purge.seek_timestamp(topic_str, t3, FULL_SEEK_LIMIT) else {
        panic!("seek post-reopen stream from t3");
    };
    assert_eq!(from_t3.len(), 1);
    assert_eq!(from_t3[0].offset, 3);
    assert_eq!(from_t3[0].timestamp_ms, t3);
    assert_eq!(from_t3[0].payload, Bytes::from_static(b"rec-next"));

    let Ok(past_t3) = after_purge.seek_timestamp(topic_str, t3 + 1, FULL_SEEK_LIMIT) else {
        panic!("seek post-reopen stream past t3");
    };
    assert!(past_t3.is_empty());
}
