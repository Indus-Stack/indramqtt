//! Rust-equivalent tests for disk directory setup, MQTT 5.0 property
//! serialization, and in-memory retained store behaviour in `broker-storage`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_storage::{
    DurableStreamStore, FsyncPolicy, MemoryStore, OfflineConfig, OfflineQueueStore, OfflineRecord,
    RetainedStore, RetainedWriteOutcome, StorageError, StoredV5Props, StreamConfig,
    SubscriptionConfig, SubscriptionRecord, SubscriptionStore, DEFAULT_MAX_RETAINED_PER_TENANT,
    DEFAULT_TENANT_ID,
};
use bytes::Bytes;

/// One-hour expiry interval keeps live retained entries valid during a test run.
const LIVE_EXPIRY_SECS: u32 = 3_600;
/// Zero-second expiry interval expires retained entries immediately without sleep.
const IMMEDIATE_EXPIRY_SECS: u32 = 0;
/// Fixed non-zero epoch timestamp distinguishes persisted timestamps from `None`.
const SAMPLE_PUBLISH_AT_MS: u64 = 1_735_000_123_456;
/// Frame header (4), fixed offline record fields (22), and CRC32 trailer (4).
const BASE_OFFLINE_RECORD_OVERHEAD: u64 = 30;
/// Fixed v5 tail bytes when optional fields are absent: format(1), 3 tags(3), count(4).
const V5_PROPS_FIXED_TAIL_BYTES: u64 = 8;
/// Length-prefix bytes per serialized user property entry: key len (4) + value len (4).
const USER_PROP_ENTRY_HEADER_BYTES: u64 = 8;
/// Entry count used to test bulk tenant clearing of retained messages.
const CLEAR_BATCH_COUNT: usize = 10;
/// Non-zero per-tenant cap above `CLEAR_BATCH_COUNT` verifies cap reset on clear.
const CUSTOM_TENANT_CAP: usize = 20;
/// Small per-tenant cap verifies rejected writes keep retained counts unchanged.
const TIGHT_TENANT_CAP: usize = 2;
/// Scan budget above test entry counts verifies non-truncated bounded scans.
const SCAN_BUDGET_FULL: usize = 32;
/// Match limit above test entry counts verifies full bounded scan returns.
const MATCH_LIMIT_FULL: usize = 32;
/// Small non-default segment threshold exercises explicit stream config opens.
const STREAM_SEGMENT_BYTES: u64 = 4_096;
/// Explicit non-zero stream timestamp distinguishes stored stream records.
const STREAM_TIMESTAMP_MS: u64 = 1_735_000_500_000;
/// Bounded drop-hook log capacity prevents unbounded callback growth.
const MAX_DROPPED_EVENTS: usize = 8;

/// Unique temporary directory root that removes its files on drop.
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let slot = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "indramqtt-tc067-{label}-{}-{nanos}-{slot}",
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

fn must_ok<T, E: std::fmt::Debug>(result: Result<T, E>, context: &str) -> T {
    match result {
        Ok(value) => value,
        Err(err) => panic!("{context}: {err:?}"),
    }
}

fn must_some<T>(value: Option<T>, context: &str) -> T {
    match value {
        Some(inner) => inner,
        None => panic!("{context}: absent value"),
    }
}

fn make_topic(raw: &str) -> Topic {
    must_ok(Topic::new(raw), "valid topic")
}

fn make_filter(raw: &str) -> TopicFilter {
    must_ok(TopicFilter::new(raw), "valid filter")
}

fn build_offline_record(
    topic: &str,
    payload: &'static [u8],
    v5_props: StoredV5Props,
) -> OfflineRecord {
    OfflineRecord {
        topic: make_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: true,
        payload: Bytes::from_static(payload),
        publish_at_ms: Some(SAMPLE_PUBLISH_AT_MS),
        message_expiry_interval: Some(LIVE_EXPIRY_SECS),
        v5_props,
        from_rule: false,
    }
}

fn offline_log_len(dir: &Path, client_id: &str) -> u64 {
    let path = dir.join(format!("{client_id}.log"));
    must_ok(std::fs::metadata(&path), "offline log metadata").len()
}

fn assert_engine_error_for_path<T>(result: broker_storage::Result<T>, path: &Path, context: &str) {
    let expected = path.display().to_string();
    match result {
        Err(StorageError::Engine(message)) => {
            assert!(
                message.contains(&expected),
                "{context}: missing path in {message}"
            );
        }
        Err(StorageError::NotFound(offset)) => {
            panic!("{context}: unexpected NotFound({offset})")
        }
        Ok(_) => panic!("{context}: expected StorageError::Engine"),
    }
}

type DropLog = Arc<Mutex<Vec<(String, QoS, String)>>>;

fn make_drop_recorder() -> (DropLog, broker_storage::RetainedExpiryDropHook) {
    let dropped: DropLog = Arc::new(Mutex::new(Vec::with_capacity(MAX_DROPPED_EVENTS)));
    let dropped_hook = Arc::clone(&dropped);
    let hook: broker_storage::RetainedExpiryDropHook = Arc::new(move |topic, qos, tenant| {
        let mut guard = match dropped_hook.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if guard.len() < MAX_DROPPED_EVENTS {
            guard.push((topic.as_str().to_string(), qos, tenant.to_string()));
        }
    });
    (dropped, hook)
}

fn read_drop_log(dropped: &DropLog) -> Vec<(String, QoS, String)> {
    match dropped.lock() {
        Ok(g) => g.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    }
}

#[test]
fn tc_067_create_persistence_dir_when_missing() {
    let guard = TempDirGuard::new("create-missing");
    let offline_dir = guard.path().join("branch-a").join("offline-store");
    let stream_dir = guard.path().join("branch-b").join("stream-store");
    let subs_dir = guard.path().join("branch-c").join("subs-store");

    assert!(!offline_dir.exists());
    assert!(!stream_dir.exists());
    assert!(!subs_dir.exists());

    let offline = must_ok(OfflineQueueStore::open(&offline_dir), "open offline store");
    assert!(offline_dir.is_dir());
    assert_eq!(offline.dir(), offline_dir.as_path());

    let stream = must_ok(DurableStreamStore::open(&stream_dir), "open stream store");
    assert!(stream_dir.is_dir());
    assert!(stream.is_persistent());
    assert_eq!(stream.dir(), Some(stream_dir.as_path()));

    let subs = must_ok(SubscriptionStore::open(&subs_dir), "open subs store");
    assert!(subs_dir.is_dir());
    assert_eq!(subs.dir(), subs_dir.as_path());

    let blocked = guard.path().join("occupied-file");
    must_ok(
        std::fs::write(&blocked, b"file-blocks-dir"),
        "write blocking file",
    );
    assert_engine_error_for_path(
        OfflineQueueStore::open(&blocked),
        &blocked,
        "offline open on regular file",
    );
    assert_engine_error_for_path(
        DurableStreamStore::open(&blocked),
        &blocked,
        "stream open on regular file",
    );
    assert_engine_error_for_path(
        SubscriptionStore::open(&blocked),
        &blocked,
        "subs open on regular file",
    );
}

#[test]
fn tc_067_open_existing_persistence_dir_keeps_existing_files() {
    let guard = TempDirGuard::new("existing-dir");
    let offline_dir = guard.path().join("offline-existing");
    let stream_dir = guard.path().join("stream-existing");
    let subs_dir = guard.path().join("subs-existing");

    must_ok(std::fs::create_dir_all(&offline_dir), "mkdir offline");
    must_ok(std::fs::create_dir_all(&stream_dir), "mkdir stream");
    must_ok(std::fs::create_dir_all(&subs_dir), "mkdir subs");

    let sentinel_bytes = b"preserved-state-91";
    let offline_marker = offline_dir.join("keep-marker.dat");
    let stream_marker = stream_dir.join("keep-marker.dat");
    let subs_marker = subs_dir.join("keep-marker.dat");
    must_ok(
        std::fs::write(&offline_marker, sentinel_bytes),
        "write offline sentinel",
    );
    must_ok(
        std::fs::write(&stream_marker, sentinel_bytes),
        "write stream sentinel",
    );
    must_ok(
        std::fs::write(&subs_marker, sentinel_bytes),
        "write subs sentinel",
    );

    let seeded_offline = build_offline_record(
        "telemetry/keep",
        b"queued-payload-1",
        StoredV5Props::default(),
    );
    {
        let store = must_ok(
            OfflineQueueStore::open_with_config(
                &offline_dir,
                OfflineConfig::default().with_fsync(FsyncPolicy::NoSync),
            ),
            "seed offline store",
        );
        must_ok(
            store.append("client-keep", &seeded_offline),
            "append offline seed",
        );
    }

    {
        let store = must_ok(
            DurableStreamStore::open_with_config(
                &stream_dir,
                StreamConfig::default()
                    .with_segment_max_bytes(STREAM_SEGMENT_BYTES)
                    .with_fsync(FsyncPolicy::NoSync),
            ),
            "seed stream store",
        );
        let offset = must_ok(
            store.append_with_timestamp(
                make_topic("metrics/line-1"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"stream-payload-1"),
                HashMap::new(),
                STREAM_TIMESTAMP_MS,
            ),
            "append stream seed",
        );
        assert_eq!(offset, 0);
    }

    let seeded_sub = SubscriptionRecord {
        filter: make_filter("alerts/+/sev"),
        qos: QoS::ExactlyOnce,
        no_local: 1,
        rap: 1,
        rh: 2,
    };
    {
        let store = must_ok(
            SubscriptionStore::open_with_config(
                &subs_dir,
                SubscriptionConfig::default().with_fsync(FsyncPolicy::NoSync),
            ),
            "seed subs store",
        );
        must_ok(
            store.rewrite_in_tenant(
                "tenant-north",
                "sub-keep",
                std::slice::from_ref(&seeded_sub),
            ),
            "rewrite subs seed",
        );
    }

    let reopened_offline = must_ok(OfflineQueueStore::open(&offline_dir), "reopen offline");
    assert_eq!(reopened_offline.dir(), offline_dir.as_path());
    assert_eq!(
        must_ok(std::fs::read(&offline_marker), "read offline sentinel"),
        sentinel_bytes
    );
    let (loaded_offline, offline_torn) = reopened_offline.load("client-keep");
    assert_eq!(offline_torn, 0);
    assert_eq!(loaded_offline, vec![seeded_offline]);

    let reopened_stream = must_ok(DurableStreamStore::open(&stream_dir), "reopen stream");
    assert_eq!(reopened_stream.dir(), Some(stream_dir.as_path()));
    assert_eq!(
        must_ok(std::fs::read(&stream_marker), "read stream sentinel"),
        sentinel_bytes
    );
    assert_eq!(reopened_stream.stream_len("metrics/line-1"), 1);
    let loaded_stream = must_ok(reopened_stream.get("metrics/line-1", 0), "get stream seed");
    assert_eq!(
        loaded_stream.payload,
        Bytes::from_static(b"stream-payload-1")
    );
    assert_eq!(loaded_stream.timestamp_ms, STREAM_TIMESTAMP_MS);

    let reopened_subs = must_ok(SubscriptionStore::open(&subs_dir), "reopen subs");
    assert_eq!(reopened_subs.dir(), subs_dir.as_path());
    assert_eq!(
        must_ok(std::fs::read(&subs_marker), "read subs sentinel"),
        sentinel_bytes
    );
    assert_eq!(
        reopened_subs.load_in_tenant("tenant-north", "sub-keep"),
        (vec![seeded_sub], 0)
    );
}

#[test]
fn tc_067_v5_props_round_trip_multiple_user_properties() {
    let guard = TempDirGuard::new("v5-multi-props");
    let dir = guard.path().join("offline-multi");
    let props = StoredV5Props {
        payload_format: 0,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: vec![
            ("region".to_string(), "west-2".to_string()),
            ("region".to_string(), "east-4".to_string()),
            ("tier".to_string(), "gold".to_string()),
        ],
    };
    assert!(!props.is_empty());

    let topic_raw = "v5/multi-props";
    let payload: &'static [u8] = b"multi-body";
    let record = build_offline_record(topic_raw, payload, props.clone());

    {
        let store = must_ok(
            OfflineQueueStore::open_with_config(
                &dir,
                OfflineConfig::default().with_fsync(FsyncPolicy::NoSync),
            ),
            "open offline store",
        );
        must_ok(
            store.append("client-multi", &record),
            "append multi-prop record",
        );
        must_ok(
            store.rewrite_in_tenant(
                "tenant-north",
                "client-multi-rw",
                std::slice::from_ref(&record),
            ),
            "rewrite multi-prop record",
        );
    }

    let user_props_bytes: u64 = props
        .user_properties
        .iter()
        .map(|(k, v)| USER_PROP_ENTRY_HEADER_BYTES + k.len() as u64 + v.len() as u64)
        .sum();
    let expected_bytes = BASE_OFFLINE_RECORD_OVERHEAD
        + topic_raw.len() as u64
        + payload.len() as u64
        + V5_PROPS_FIXED_TAIL_BYTES
        + user_props_bytes;
    assert_eq!(offline_log_len(&dir, "client-multi"), expected_bytes);

    let reopened = must_ok(OfflineQueueStore::open(&dir), "reopen offline store");
    let (loaded, torn) = reopened.load("client-multi");
    assert_eq!(torn, 0);
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].v5_props.user_properties.len(), 3);
    assert_eq!(
        loaded[0].v5_props.user_properties[0],
        ("region".to_string(), "west-2".to_string())
    );
    assert_eq!(
        loaded[0].v5_props.user_properties[1],
        ("region".to_string(), "east-4".to_string())
    );
    assert_eq!(
        loaded[0].v5_props.user_properties[2],
        ("tier".to_string(), "gold".to_string())
    );
    assert_eq!(loaded[0].v5_props, props);

    let (rewritten, rw_torn) = reopened.load_in_tenant("tenant-north", "client-multi-rw");
    assert_eq!(rw_torn, 0);
    assert_eq!(rewritten.len(), 1);
    assert_eq!(rewritten[0].v5_props, props);
}

#[test]
fn tc_067_v5_props_round_trip_zero_user_properties() {
    let guard = TempDirGuard::new("v5-zero-props");
    let dir = guard.path().join("offline-zero");
    let topic_raw = "v5/zero-props";
    let payload: &'static [u8] = b"zero-body";

    let compact_props = StoredV5Props::default();
    assert!(compact_props.is_empty());
    let compact_record = build_offline_record(topic_raw, payload, compact_props.clone());

    let explicit_zero_props = StoredV5Props {
        payload_format: 1,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: Vec::new(),
    };
    assert!(!explicit_zero_props.is_empty());
    let explicit_zero_record =
        build_offline_record(topic_raw, payload, explicit_zero_props.clone());

    {
        let store = must_ok(
            OfflineQueueStore::open_with_config(
                &dir,
                OfflineConfig::default().with_fsync(FsyncPolicy::NoSync),
            ),
            "open offline store",
        );
        must_ok(
            store.append("client-compact", &compact_record),
            "append compact record",
        );
        must_ok(
            store.append("client-zero-tail", &explicit_zero_record),
            "append explicit-zero record",
        );
    }

    let compact_expected =
        BASE_OFFLINE_RECORD_OVERHEAD + topic_raw.len() as u64 + payload.len() as u64;
    assert_eq!(offline_log_len(&dir, "client-compact"), compact_expected);
    assert_eq!(
        offline_log_len(&dir, "client-zero-tail"),
        compact_expected + V5_PROPS_FIXED_TAIL_BYTES
    );

    let reopened = must_ok(OfflineQueueStore::open(&dir), "reopen offline store");

    let (compact_loaded, compact_torn) = reopened.load("client-compact");
    assert_eq!(compact_torn, 0);
    assert_eq!(compact_loaded.len(), 1);
    assert_eq!(compact_loaded[0].v5_props.user_properties.len(), 0);
    assert!(compact_loaded[0].v5_props.is_empty());
    assert_eq!(compact_loaded[0].v5_props, compact_props);

    let (tail_loaded, tail_torn) = reopened.load("client-zero-tail");
    assert_eq!(tail_torn, 0);
    assert_eq!(tail_loaded.len(), 1);
    assert_eq!(tail_loaded[0].v5_props.payload_format, 1);
    assert_eq!(tail_loaded[0].v5_props.user_properties.len(), 0);
    assert_eq!(tail_loaded[0].v5_props, explicit_zero_props);
}

#[test]
fn tc_067_v5_props_round_trip_single_user_property() {
    let guard = TempDirGuard::new("v5-single-prop");
    let dir = guard.path().join("offline-single");
    let props = StoredV5Props {
        payload_format: 0,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: vec![("site".to_string(), "plant-9".to_string())],
    };
    assert!(!props.is_empty());

    let topic_raw = "v5/single-prop";
    let payload: &'static [u8] = b"single-body";
    let record = build_offline_record(topic_raw, payload, props.clone());

    {
        let store = must_ok(
            OfflineQueueStore::open_with_config(
                &dir,
                OfflineConfig::default().with_fsync(FsyncPolicy::NoSync),
            ),
            "open offline store",
        );
        must_ok(
            store.append("client-single", &record),
            "append single-prop record",
        );
    }

    let expected_bytes = BASE_OFFLINE_RECORD_OVERHEAD
        + topic_raw.len() as u64
        + payload.len() as u64
        + V5_PROPS_FIXED_TAIL_BYTES
        + USER_PROP_ENTRY_HEADER_BYTES
        + "site".len() as u64
        + "plant-9".len() as u64;
    assert_eq!(offline_log_len(&dir, "client-single"), expected_bytes);

    let reopened = must_ok(OfflineQueueStore::open(&dir), "reopen offline store");
    let (loaded, torn) = reopened.load("client-single");
    assert_eq!(torn, 0);
    assert_eq!(loaded.len(), 1);
    assert!(!loaded[0].v5_props.is_empty());
    assert_eq!(loaded[0].v5_props.user_properties.len(), 1);
    assert_eq!(
        loaded[0].v5_props.user_properties[0],
        ("site".to_string(), "plant-9".to_string())
    );
    assert_eq!(loaded[0].v5_props, props);
}

#[tokio::test]
async fn tc_067_memory_retained_scan_empty_store_returns_empty() {
    let store = MemoryStore::new();
    let all = make_filter("#");

    assert_eq!(must_ok(store.count_retained().await, "count total"), 0);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-north").await,
            "count tenant"
        ),
        0
    );

    let default_rows = must_ok(store.find_matching(&all).await, "find matching default");
    assert_eq!(default_rows.len(), 0);

    let tenant_rows = must_ok(
        store.find_matching_in_tenant(&all, "tenant-north").await,
        "find matching tenant",
    );
    assert_eq!(tenant_rows.len(), 0);

    let (bounded_default, trunc_default, scanned_default) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all,
                DEFAULT_TENANT_ID,
                MATCH_LIMIT_FULL,
                SCAN_BUDGET_FULL,
            )
            .await,
        "bounded scan default",
    );
    assert_eq!(bounded_default.len(), 0);
    assert!(!trunc_default);
    assert_eq!(scanned_default, 0);

    let (bounded_tenant, trunc_tenant, scanned_tenant) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all,
                "tenant-north",
                MATCH_LIMIT_FULL,
                SCAN_BUDGET_FULL,
            )
            .await,
        "bounded scan tenant",
    );
    assert_eq!(bounded_tenant.len(), 0);
    assert!(!trunc_tenant);
    assert_eq!(scanned_tenant, 0);
}

#[tokio::test]
async fn tc_067_memory_retained_scan_returns_all_stored_messages() {
    let store = MemoryStore::new();
    let props_b = StoredV5Props {
        payload_format: 1,
        content_type: Some("text/plain".to_string()),
        response_topic: Some("reply/unit-b".to_string()),
        correlation_data: Some(vec![7, 8, 9]),
        user_properties: vec![("zone".to_string(), "north".to_string())],
    };

    let out_b = must_ok(
        store
            .set_retained_in_tenant_checked_with_props(
                make_topic("fleet/unit-b"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"state-b"),
                Some(LIVE_EXPIRY_SECS),
                props_b.clone(),
                "tenant-north",
            )
            .await,
        "store unit-b",
    );
    assert_eq!(out_b, RetainedWriteOutcome::Stored);

    let out_a = must_ok(
        store
            .set_retained_in_tenant_checked_with_props(
                make_topic("fleet/unit-a"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"state-a"),
                None,
                StoredV5Props::default(),
                "tenant-north",
            )
            .await,
        "store unit-a",
    );
    assert_eq!(out_a, RetainedWriteOutcome::Stored);

    let out_peer = must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("fleet/unit-c"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"state-c"),
                None,
                "tenant-south",
            )
            .await,
        "store peer tenant",
    );
    assert_eq!(out_peer, RetainedWriteOutcome::Stored);

    let all = make_filter("#");
    let rows = must_ok(
        store.find_matching_in_tenant(&all, "tenant-north").await,
        "full tenant scan",
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].topic.as_str(), "fleet/unit-a");
    assert_eq!(rows[0].qos, QoS::AtLeastOnce);
    assert!(rows[0].retain);
    assert_eq!(rows[0].payload, Bytes::from_static(b"state-a"));
    assert_eq!(rows[0].message_expiry_interval, None);
    assert_eq!(rows[0].v5_props, StoredV5Props::default());

    assert_eq!(rows[1].topic.as_str(), "fleet/unit-b");
    assert_eq!(rows[1].qos, QoS::ExactlyOnce);
    assert!(rows[1].retain);
    assert_eq!(rows[1].payload, Bytes::from_static(b"state-b"));
    assert!(rows[1].message_expiry_interval.is_some());
    assert!(!rows[1].is_expired());
    assert_eq!(rows[1].v5_props, props_b);

    let (bounded, truncated, scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all,
                "tenant-north",
                MATCH_LIMIT_FULL,
                SCAN_BUDGET_FULL,
            )
            .await,
        "bounded tenant scan",
    );
    assert!(!truncated);
    assert_eq!(scanned, 2);
    assert_eq!(bounded.len(), 2);
    assert_eq!(bounded[0].topic.as_str(), "fleet/unit-a");
    assert_eq!(bounded[1].topic.as_str(), "fleet/unit-b");
    assert_eq!(bounded[1].v5_props, props_b);

    let default_rows = must_ok(store.find_matching(&all).await, "default tenant isolated");
    assert_eq!(default_rows.len(), 0);
}

#[tokio::test]
async fn tc_067_memory_retained_scan_excludes_and_evicts_expired_messages() {
    let store = MemoryStore::new();
    let (dropped, hook) = make_drop_recorder();
    store.set_expiry_drop_hook(hook);

    must_ok(
        store
            .set_retained_in_tenant(
                make_topic("grid/live-a"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"live-alpha"),
                Some(LIVE_EXPIRY_SECS),
                "tenant-north",
            )
            .await,
        "store live-a",
    );
    must_ok(
        store
            .set_retained_in_tenant(
                make_topic("grid/stale-a"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"stale-alpha"),
                Some(IMMEDIATE_EXPIRY_SECS),
                "tenant-north",
            )
            .await,
        "store stale-a",
    );
    assert_eq!(store.count_retained_in_tenant_sync("tenant-north"), 2);

    let all = make_filter("#");
    let rows = must_ok(
        store.find_matching_in_tenant(&all, "tenant-north").await,
        "scan north",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].topic.as_str(), "grid/live-a");
    assert_eq!(rows[0].qos, QoS::AtLeastOnce);
    assert_eq!(rows[0].payload, Bytes::from_static(b"live-alpha"));
    assert_eq!(store.count_retained_in_tenant_sync("tenant-north"), 1);
    assert_eq!(
        must_ok(store.count_retained().await, "total after north"),
        1
    );

    must_ok(
        store
            .set_retained_in_tenant(
                make_topic("grid/live-b"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"live-beta"),
                None,
                "tenant-south",
            )
            .await,
        "store live-b",
    );
    must_ok(
        store
            .set_retained_in_tenant(
                make_topic("grid/stale-b"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"stale-beta"),
                Some(IMMEDIATE_EXPIRY_SECS),
                "tenant-south",
            )
            .await,
        "store stale-b",
    );
    assert_eq!(store.count_retained_in_tenant_sync("tenant-south"), 2);

    let (bounded, truncated, scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all,
                "tenant-south",
                MATCH_LIMIT_FULL,
                SCAN_BUDGET_FULL,
            )
            .await,
        "bounded scan south",
    );
    assert!(!truncated);
    assert_eq!(scanned, 2);
    assert_eq!(bounded.len(), 1);
    assert_eq!(bounded[0].topic.as_str(), "grid/live-b");
    assert_eq!(bounded[0].payload, Bytes::from_static(b"live-beta"));
    assert_eq!(store.count_retained_in_tenant_sync("tenant-south"), 1);
    assert_eq!(
        must_ok(store.count_retained().await, "total after south"),
        2
    );

    let recorded = read_drop_log(&dropped);
    assert_eq!(
        recorded,
        vec![
            (
                "grid/stale-a".to_string(),
                QoS::ExactlyOnce,
                "tenant-north".to_string(),
            ),
            (
                "grid/stale-b".to_string(),
                QoS::AtLeastOnce,
                "tenant-south".to_string(),
            ),
        ]
    );
}

#[tokio::test]
async fn tc_067_memory_retained_clear_removes_all_tenant_entries_and_resets_count() {
    let store = MemoryStore::new();
    store.set_retained_per_tenant_cap("tenant-clear", CUSTOM_TENANT_CAP);
    assert_eq!(
        store.retained_cap_for_tenant_sync("tenant-clear"),
        CUSTOM_TENANT_CAP
    );

    for idx in 0..CLEAR_BATCH_COUNT {
        let out = must_ok(
            store
                .set_retained_in_tenant_checked(
                    make_topic(&format!("batch/item-{idx}")),
                    QoS::AtLeastOnce,
                    Bytes::from(format!("val-{idx}")),
                    None,
                    "tenant-clear",
                )
                .await,
            "store batch entry",
        );
        assert_eq!(out, RetainedWriteOutcome::Stored);
    }

    must_ok(
        store
            .set_retained_in_tenant(
                make_topic("batch/sibling"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"keep-sibling"),
                None,
                "tenant-keep",
            )
            .await,
        "store sibling entry",
    );

    assert_eq!(
        store.count_retained_in_tenant_sync("tenant-clear"),
        CLEAR_BATCH_COUNT
    );
    assert_eq!(
        must_ok(store.count_retained().await, "total before clear"),
        CLEAR_BATCH_COUNT + 1
    );

    let removed = must_ok(store.clear_tenant("tenant-clear").await, "clear tenant");
    assert_eq!(removed, CLEAR_BATCH_COUNT);
    assert_eq!(store.count_retained_in_tenant_sync("tenant-clear"), 0);
    assert_eq!(
        must_ok(store.count_retained().await, "total after clear"),
        1
    );
    assert_eq!(
        store.retained_cap_for_tenant_sync("tenant-clear"),
        DEFAULT_MAX_RETAINED_PER_TENANT
    );

    let all = make_filter("#");
    let cleared_rows = must_ok(
        store.find_matching_in_tenant(&all, "tenant-clear").await,
        "scan cleared tenant",
    );
    assert_eq!(cleared_rows.len(), 0);

    let kept_rows = must_ok(
        store.find_matching_in_tenant(&all, "tenant-keep").await,
        "scan sibling tenant",
    );
    assert_eq!(kept_rows.len(), 1);
    assert_eq!(kept_rows[0].topic.as_str(), "batch/sibling");
    assert_eq!(kept_rows[0].payload, Bytes::from_static(b"keep-sibling"));
}

#[tokio::test]
async fn tc_067_retained_store_cleanup_evicts_expired_via_trait_and_keeps_live() {
    let store: Arc<dyn RetainedStore> = Arc::new(MemoryStore::new());
    let (dropped, hook) = make_drop_recorder();
    store.set_expiry_drop_hook(hook);

    must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("cleanup/expired-get"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"old-get"),
                Some(IMMEDIATE_EXPIRY_SECS),
                "tenant-north",
            )
            .await,
        "store expired-get",
    );
    must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("cleanup/expired-exact"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"old-exact"),
                Some(IMMEDIATE_EXPIRY_SECS),
                "tenant-south",
            )
            .await,
        "store expired-exact",
    );
    must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("cleanup/live"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"still-valid"),
                Some(LIVE_EXPIRY_SECS),
                "tenant-north",
            )
            .await,
        "store live",
    );

    assert_eq!(
        must_ok(store.count_retained().await, "total pre-cleanup"),
        3
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-north").await,
            "north pre-cleanup"
        ),
        2
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-south").await,
            "south pre-cleanup"
        ),
        1
    );

    let expired_get = must_ok(
        store
            .get_retained_in_tenant(&make_topic("cleanup/expired-get"), "tenant-north")
            .await,
        "get expired entry",
    );
    assert_eq!(expired_get, None);
    assert_eq!(
        must_ok(store.count_retained().await, "total after get cleanup"),
        2
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-north").await,
            "north after get cleanup"
        ),
        1
    );

    let (exact_rows, exact_trunc, exact_scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &make_filter("cleanup/expired-exact"),
                "tenant-south",
                MATCH_LIMIT_FULL,
                SCAN_BUDGET_FULL,
            )
            .await,
        "exact bounded cleanup",
    );
    assert_eq!(exact_rows.len(), 0);
    assert!(!exact_trunc);
    assert_eq!(exact_scanned, 1);
    assert_eq!(
        must_ok(store.count_retained().await, "total after exact cleanup"),
        1
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-south").await,
            "south after exact cleanup"
        ),
        0
    );

    let live = must_some(
        must_ok(
            store
                .get_retained_in_tenant(&make_topic("cleanup/live"), "tenant-north")
                .await,
            "get live entry",
        ),
        "live entry present",
    );
    assert_eq!(live.qos, QoS::AtLeastOnce);
    assert_eq!(live.payload, Bytes::from_static(b"still-valid"));

    let recorded = read_drop_log(&dropped);
    assert_eq!(
        recorded,
        vec![
            (
                "cleanup/expired-get".to_string(),
                QoS::AtLeastOnce,
                "tenant-north".to_string(),
            ),
            (
                "cleanup/expired-exact".to_string(),
                QoS::ExactlyOnce,
                "tenant-south".to_string(),
            ),
        ]
    );
}

#[tokio::test]
async fn tc_067_retained_store_clear_empties_named_and_default_tenants() {
    let store: Arc<dyn RetainedStore> = Arc::new(MemoryStore::new());

    for topic_raw in ["root/a", "root/b"] {
        must_ok(
            store
                .set_retained(
                    make_topic(topic_raw),
                    QoS::AtLeastOnce,
                    Bytes::from_static(b"root-data"),
                    None,
                )
                .await,
            "store default entry",
        );
    }
    for topic_raw in ["alpha/1", "alpha/2"] {
        must_ok(
            store
                .set_retained_in_tenant(
                    make_topic(topic_raw),
                    QoS::AtLeastOnce,
                    Bytes::from_static(b"alpha-data"),
                    None,
                    "tenant-alpha",
                )
                .await,
            "store alpha entry",
        );
    }
    must_ok(
        store
            .set_retained_in_tenant(
                make_topic("beta/1"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"beta-data"),
                None,
                "tenant-beta",
            )
            .await,
        "store beta entry",
    );

    assert_eq!(must_ok(store.count_retained().await, "total initial"), 5);

    let default_clear_noop = must_ok(
        store.clear_tenant(DEFAULT_TENANT_ID).await,
        "clear default tenant guard",
    );
    assert_eq!(default_clear_noop, 0);
    assert_eq!(
        must_ok(store.count_retained().await, "total after default guard"),
        5
    );

    assert_eq!(
        must_ok(store.clear_tenant("tenant-alpha").await, "clear alpha"),
        2
    );
    assert_eq!(
        must_ok(store.clear_tenant("tenant-beta").await, "clear beta"),
        1
    );
    assert_eq!(
        must_ok(store.count_retained().await, "total after named clears"),
        2
    );

    let all = make_filter("#");
    let default_entries = must_ok(store.find_matching(&all).await, "list default entries");
    assert_eq!(default_entries.len(), 2);
    for entry in &default_entries {
        must_ok(
            store.clear_retained(&entry.topic).await,
            "clear default topic",
        );
    }

    assert_eq!(must_ok(store.count_retained().await, "total empty"), 0);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "default empty"
        ),
        0
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-alpha").await,
            "alpha empty"
        ),
        0
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-beta").await,
            "beta empty"
        ),
        0
    );
    assert_eq!(
        must_ok(store.find_matching(&all).await, "default scan empty").len(),
        0
    );
    assert_eq!(
        must_ok(
            store.find_matching_in_tenant(&all, "tenant-alpha").await,
            "alpha scan empty"
        )
        .len(),
        0
    );
    assert_eq!(
        must_ok(
            store.find_matching_in_tenant(&all, "tenant-beta").await,
            "beta scan empty"
        )
        .len(),
        0
    );
}

#[tokio::test]
async fn tc_067_retained_store_size_tracks_inserts_overwrites_clears_and_tenants() {
    let concrete = Arc::new(MemoryStore::new());
    let store: Arc<dyn RetainedStore> = Arc::clone(&concrete) as Arc<dyn RetainedStore>;

    assert_eq!(must_ok(store.count_retained().await, "initial total"), 0);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "initial default"
        ),
        0
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "initial capped"
        ),
        0
    );

    store.set_retained_per_tenant_cap("tenant-capped", TIGHT_TENANT_CAP);
    assert_eq!(
        store.retained_cap_for_tenant("tenant-capped"),
        TIGHT_TENANT_CAP
    );

    let first = must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("meter/a"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"v1"),
                None,
                "tenant-capped",
            )
            .await,
        "insert meter/a",
    );
    assert_eq!(first, RetainedWriteOutcome::Stored);
    assert_eq!(must_ok(store.count_retained().await, "total 1"), 1);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped 1"
        ),
        1
    );
    assert_eq!(concrete.count_retained_in_tenant_sync("tenant-capped"), 1);

    let overwrite = must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("meter/a"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"v2"),
                None,
                "tenant-capped",
            )
            .await,
        "overwrite meter/a",
    );
    assert_eq!(overwrite, RetainedWriteOutcome::Stored);
    assert_eq!(
        must_ok(store.count_retained().await, "total unchanged overwrite"),
        1
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped unchanged overwrite"
        ),
        1
    );

    let second = must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("meter/b"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"v3"),
                None,
                "tenant-capped",
            )
            .await,
        "insert meter/b",
    );
    assert_eq!(second, RetainedWriteOutcome::Stored);
    assert_eq!(must_ok(store.count_retained().await, "total 2"), 2);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped 2"
        ),
        2
    );

    let dropped = must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("meter/c"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"v4"),
                None,
                "tenant-capped",
            )
            .await,
        "insert past cap",
    );
    assert_eq!(dropped, RetainedWriteOutcome::DroppedPerTenantLimit);
    assert_eq!(
        must_ok(store.count_retained().await, "total unchanged at cap"),
        2
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped unchanged at cap"
        ),
        2
    );

    let default_insert = must_ok(
        store
            .set_retained_in_tenant_checked(
                make_topic("meter/d"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"v5"),
                None,
                DEFAULT_TENANT_ID,
            )
            .await,
        "insert default",
    );
    assert_eq!(default_insert, RetainedWriteOutcome::Stored);
    assert_eq!(must_ok(store.count_retained().await, "total 3"), 3);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "default 1"
        ),
        1
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped still 2"
        ),
        2
    );

    must_ok(
        store
            .clear_retained_in_tenant(&make_topic("meter/a"), "tenant-capped")
            .await,
        "clear meter/a",
    );
    assert_eq!(
        must_ok(store.count_retained().await, "total 2 after clear"),
        2
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped 1 after clear"
        ),
        1
    );

    must_ok(
        store
            .clear_retained_in_tenant(&make_topic("meter/absent"), "tenant-capped")
            .await,
        "clear absent topic",
    );
    assert_eq!(
        must_ok(store.count_retained().await, "total unchanged absent"),
        2
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped unchanged absent"
        ),
        1
    );

    must_ok(
        store
            .clear_retained_in_tenant(&make_topic("meter/b"), "tenant-capped")
            .await,
        "clear meter/b",
    );
    must_ok(
        store.clear_retained(&make_topic("meter/d")).await,
        "clear meter/d",
    );
    assert_eq!(must_ok(store.count_retained().await, "total 0"), 0);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant("tenant-capped").await,
            "capped 0"
        ),
        0
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "default 0"
        ),
        0
    );
}
