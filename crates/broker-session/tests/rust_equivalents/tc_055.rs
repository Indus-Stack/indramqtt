//! Integration tests for offline queue bounds, session cleanup, lookup, and channel defaults.

use broker_protocol::wire::{encode_connack_v5, ConnackProperties};
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, AliasReject, ConnectBindMeta, QueuedMessage, Session, SessionManager, StoredV5Props,
    StoredWill, SubscriptionOptions, DEFAULT_CLIENT_RECEIVE_MAXIMUM, DEFAULT_MAX_OFFLINE_QUEUE,
    DEFAULT_MAX_PACKET_SIZE, DEFAULT_MAX_QOS1_INFLIGHT, DEFAULT_MAX_QOS2_INBOUND,
    DEFAULT_MAX_SESSION_EXPIRY_SECS, DEFAULT_SESSION_EXPIRY_SECS, DEFAULT_TOPIC_ALIAS_MAXIMUM,
    MAX_EXPIRY_SWEEP, MAX_PACKET_SIZE_WIRE, MAX_TOPIC_ALIAS_VALUE, SESSION_EXPIRY_NEVER,
};
use broker_storage::{OfflineQueueStore, SubscriptionStore};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// MQTT protocol version 5 wire identifier.
const MQTT_V5: u8 = 5;
/// Message count for unbounded queue FIFO verification.
const UNBOUNDED_BATCH_COUNT: usize = 255;
/// Small offline queue cap of five entries.
const QUEUE_CAP_FIVE: usize = 5;
/// Small offline queue cap of three entries.
const QUEUE_CAP_THREE: usize = 3;
/// Keepalive seconds for synthetic connect metadata.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// Durable session expiry interval in seconds.
const DURABLE_EXPIRY_SECS: u32 = 60;
/// Short session expiry interval in seconds for expiry tests.
const SHORT_EXPIRY_SECS: u32 = 1;
/// Will delay interval larger than `SHORT_EXPIRY_SECS` to verify capping.
const LONG_WILL_DELAY_SECS: u32 = 30;
/// Custom packet size within wire bounds.
const CUSTOM_PACKET_SIZE: u32 = 4096;
/// Expected MQTT 5.0 CONNACK packet with empty properties.
const EXPECTED_DEFAULT_CONNACK_V5: [u8; 5] = [0x20, 0x03, 0x00, 0x00, 0x00];
/// Expected MQTT 5.0 CONNACK packet with default packet size and topic alias maximum.
const EXPECTED_CAPS_CONNACK_V5: [u8; 13] = [
    0x20, 0x0B, 0x00, 0x00, 0x08, 0x27, 0x00, 0x10, 0x00, 0x00, 0x22, 0x00, 0x0A,
];

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Scoped temporary directory that deletes its files on drop.
struct TempStoreDir {
    path: PathBuf,
}

impl TempStoreDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|dur| dur.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "indramqtt-tc055-{label}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempStoreDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn parse_topic(raw: &str) -> Topic {
    let Ok(topic) = Topic::new(raw) else {
        panic!("static topic {raw:?} must parse");
    };
    topic
}

fn parse_filter(raw: &str) -> TopicFilter {
    let Ok(filter) = TopicFilter::new(raw) else {
        panic!("static topic filter {raw:?} must parse");
    };
    filter
}

fn open_offline_store(dir: &Path) -> Arc<OfflineQueueStore> {
    let Ok(store) = OfflineQueueStore::open(dir) else {
        panic!("temporary offline queue store must open");
    };
    Arc::new(store)
}

fn open_subscription_store(dir: &Path) -> Arc<SubscriptionStore> {
    let Ok(store) = SubscriptionStore::open(dir) else {
        panic!("temporary subscription store must open");
    };
    Arc::new(store)
}

fn make_queued(topic: &str, qos: QoS, payload: &[u8]) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos,
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn bind_meta(conn_id: u64, will: Option<StoredWill>) -> ConnectBindMeta {
    ConnectBindMeta {
        conn_id,
        username: None,
        verified_username: None,
        is_superuser: false,
        peerhost: None,
        keepalive_secs: TEST_KEEPALIVE_SECS,
        client_alias_max: 0,
        will,
    }
}

fn bind_v5_session(
    manager: &SessionManager,
    tenant: &str,
    client_id: &str,
    clean_start: bool,
    expiry_secs: u32,
    conn_id: u64,
    will: Option<StoredWill>,
) -> Arc<Session> {
    let (session, _, _, _) = manager.connect_bind_v5_in_tenant(
        tenant,
        client_id,
        clean_start,
        None,
        MQTT_V5,
        expiry_secs,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        0,
        Some(bind_meta(conn_id, will)),
    );
    session
}

fn sorted_filter_names(filters: &[TopicFilter]) -> Vec<String> {
    let mut names: Vec<String> = filters.iter().map(|f| f.as_str().to_string()).collect();
    names.sort();
    names
}

/// Unbounded offline queues keep all 255 QoS 1 messages in FIFO order without drops.
#[test]
fn tc_055_unbounded_offline_queue_stores_and_drains_255_messages_in_fifo_order() {
    let manager = SessionManager::new_with_limits(None);
    assert_eq!(manager.max_offline_queue(), None);

    let (session, present) = manager.get_or_create("tc55-unbounded", false);
    assert!(!present);
    assert_eq!(session.offline_len(), 0);
    assert!(session.drain_offline().is_empty());

    let Some(initial_info) = manager.client_info("tc55-unbounded") else {
        panic!("session info must exist");
    };
    assert_eq!(initial_info.queued, 0);

    for seq in 1..=UNBOUNDED_BATCH_COUNT {
        let byte = seq as u8;
        assert!(manager.queue_offline(
            "tc55-unbounded",
            make_queued("unbounded/topic", QoS::AtLeastOnce, &[byte]),
        ));
    }

    assert_eq!(session.offline_len(), UNBOUNDED_BATCH_COUNT);
    assert_eq!(manager.max_offline_queue(), None);
    let Some(filled_info) = manager.client_info("tc55-unbounded") else {
        panic!("filled session info must exist");
    };
    assert_eq!(filled_info.queued, UNBOUNDED_BATCH_COUNT);

    let drained = session.drain_offline();
    assert_eq!(drained.len(), UNBOUNDED_BATCH_COUNT);
    assert_eq!(drained[0].payload, Bytes::from_static(&[1u8]));
    assert_eq!(
        drained[UNBOUNDED_BATCH_COUNT - 1].payload,
        Bytes::from_static(&[255u8])
    );
    for (idx, msg) in drained.iter().enumerate() {
        assert_eq!(msg.topic.as_str(), "unbounded/topic");
        assert_eq!(msg.qos, QoS::AtLeastOnce);
        assert_eq!(msg.payload.as_ref(), &[(idx + 1) as u8]);
    }
    assert_eq!(session.offline_len(), 0);

    // Restoring 255 entries with no cap drops zero entries and keeps FIFO order.
    let restored_batch: Vec<QueuedMessage> = (1..=UNBOUNDED_BATCH_COUNT)
        .map(|seq| make_queued("unbounded/restore", QoS::AtLeastOnce, &[seq as u8]))
        .collect();
    let dropped = session.push_restored_with_limit(restored_batch, None);
    assert_eq!(dropped, 0);
    assert_eq!(session.offline_len(), UNBOUNDED_BATCH_COUNT);

    let drained_restored = session.drain_offline();
    assert_eq!(drained_restored.len(), UNBOUNDED_BATCH_COUNT);
    assert_eq!(drained_restored[0].payload, Bytes::from_static(&[1u8]));
    assert_eq!(
        drained_restored[UNBOUNDED_BATCH_COUNT - 1].payload,
        Bytes::from_static(&[255u8])
    );

    // Switching a default finite manager to unbounded clears its cap.
    let default_mgr = SessionManager::new();
    assert_eq!(
        default_mgr.max_offline_queue(),
        Some(DEFAULT_MAX_OFFLINE_QUEUE)
    );
    default_mgr.set_max_offline_queue(None);
    assert_eq!(default_mgr.max_offline_queue(), None);
}

/// Offline queue metadata reports configured cap, live length, and restore drop count.
#[test]
fn tc_055_offline_queue_info_tracks_cap_length_and_restore_drops() {
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_FIVE));
    assert_eq!(manager.max_offline_queue(), Some(QUEUE_CAP_FIVE));

    let (session, present) = manager.get_or_create("tc55-queue-info", false);
    assert!(!present);
    assert_eq!(session.offline_len(), 0);
    assert!(session.drain_offline().is_empty());

    let Some(empty_info) = manager.client_info("tc55-queue-info") else {
        panic!("empty client info must exist");
    };
    assert_eq!(empty_info.client_id, "tc55-queue-info");
    assert_eq!(empty_info.queued, 0);

    let qos_plan = [
        QoS::AtMostOnce,
        QoS::AtLeastOnce,
        QoS::ExactlyOnce,
        QoS::AtMostOnce,
        QoS::AtLeastOnce,
    ];
    for (idx, qos) in qos_plan.iter().enumerate() {
        assert!(manager.queue_offline(
            "tc55-queue-info",
            make_queued("info/topic", *qos, &[idx as u8]),
        ));
        let expected_len = idx + 1;
        assert_eq!(session.offline_len(), expected_len);
        let Some(step_info) = manager.client_info("tc55-queue-info") else {
            panic!("client info must exist at step {expected_len}");
        };
        assert_eq!(step_info.queued, expected_len);
        assert_eq!(manager.max_offline_queue(), Some(QUEUE_CAP_FIVE));
    }

    let drained = session.drain_offline();
    assert_eq!(drained.len(), QUEUE_CAP_FIVE);
    assert_eq!(session.offline_len(), 0);
    let Some(drained_info) = manager.client_info("tc55-queue-info") else {
        panic!("client info must exist after drain");
    };
    assert_eq!(drained_info.queued, 0);
    assert_eq!(manager.max_offline_queue(), Some(QUEUE_CAP_FIVE));

    let within_cap: Vec<QueuedMessage> = (0..QUEUE_CAP_FIVE)
        .map(|i| make_queued("info/restore", QoS::AtLeastOnce, &[i as u8]))
        .collect();
    assert_eq!(
        session.push_restored_with_limit(within_cap, manager.max_offline_queue()),
        0
    );
    assert_eq!(session.offline_len(), QUEUE_CAP_FIVE);

    let overflow_two = vec![
        make_queued("info/restore", QoS::AtLeastOnce, &[5u8]),
        make_queued("info/restore", QoS::AtLeastOnce, &[6u8]),
    ];
    assert_eq!(
        session.push_restored_with_limit(overflow_two, manager.max_offline_queue()),
        2
    );
    assert_eq!(session.offline_len(), QUEUE_CAP_FIVE);

    // Zero cap floors at one, and updating back to five restores the cap.
    manager.set_max_offline_queue(Some(0));
    assert_eq!(manager.max_offline_queue(), Some(1));
    manager.set_max_offline_queue(Some(QUEUE_CAP_FIVE));
    assert_eq!(manager.max_offline_queue(), Some(QUEUE_CAP_FIVE));
}

/// Draining returns empty when empty and pops a single queued message cleanly.
#[test]
fn tc_055_offline_queue_drain_empty_and_single_message_fifo() {
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_FIVE));
    let (session, _) = manager.get_or_create("tc55-out-mem", false);

    assert!(session.drain_offline().is_empty());
    assert_eq!(session.offline_len(), 0);
    assert!(session.take_offline_retained().is_empty());
    session.confirm_offline_consumed(Vec::new());
    assert_eq!(session.offline_len(), 0);

    assert!(manager.queue_offline(
        "tc55-out-mem",
        make_queued("out/single", QoS::AtMostOnce, b"x"),
    ));
    assert_eq!(session.offline_len(), 1);

    let drained = session.drain_offline();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].topic.as_str(), "out/single");
    assert_eq!(drained[0].qos, QoS::AtMostOnce);
    assert_eq!(drained[0].payload, Bytes::from_static(b"x"));
    assert_eq!(drained[0].payload.len(), 1);
    assert!(drained[0].publish_at_ms.is_some());
    assert_eq!(session.offline_len(), 0);
    assert!(session.drain_offline().is_empty());

    // Durable retained drain removes the disk file after confirm.
    let dir = TempStoreDir::new("out-durable");
    let store = open_offline_store(dir.path());
    let durable_mgr = SessionManager::new_with_limits(Some(QUEUE_CAP_FIVE));
    durable_mgr.set_offline_store(store.clone());
    let (durable_session, _) = durable_mgr.get_or_create("tc55-out-disk", false);

    assert!(durable_mgr.queue_offline(
        "tc55-out-disk",
        make_queued("out/durable", QoS::AtMostOnce, b"x"),
    ));
    assert_eq!(durable_session.offline_len(), 1);
    let (on_disk_before, torn_before) = store.load_in_tenant(DEFAULT_TENANT_ID, "tc55-out-disk");
    assert_eq!(torn_before, 0);
    assert_eq!(on_disk_before.len(), 1);
    assert_eq!(on_disk_before[0].payload, Bytes::from_static(b"x"));

    let taken = durable_session.take_offline_retained();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].payload, Bytes::from_static(b"x"));
    assert_eq!(durable_session.offline_len(), 0);

    durable_session.confirm_offline_consumed(Vec::new());
    let (on_disk_after, torn_after) = store.load_in_tenant(DEFAULT_TENANT_ID, "tc55-out-disk");
    assert_eq!(torn_after, 0);
    assert!(on_disk_after.is_empty());
}

/// Bounded cap-3 queue drops oldest on fourth push and preserves remaining order.
#[test]
fn tc_055_bounded_simple_offline_queue_evicts_oldest_and_tracks_pop_state() {
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_THREE));
    assert_eq!(manager.max_offline_queue(), Some(QUEUE_CAP_THREE));

    let (session, _) = manager.get_or_create("tc55-simple-cap3", false);
    assert_eq!(session.offline_len(), 0);
    assert!(session.drain_offline().is_empty());

    for payload in [b"1", b"2", b"3", b"4"] {
        assert!(manager.queue_offline(
            "tc55-simple-cap3",
            make_queued("simple/t", QoS::AtLeastOnce, payload),
        ));
    }

    assert_eq!(session.offline_len(), QUEUE_CAP_THREE);
    let Some(info) = manager.client_info("tc55-simple-cap3") else {
        panic!("bounded client info must exist");
    };
    assert_eq!(info.queued, QUEUE_CAP_THREE);

    // Pop the oldest surviving entry and return the tail to verify length two.
    let mut taken = session.take_offline_retained();
    assert_eq!(taken.len(), QUEUE_CAP_THREE);
    let first = taken.remove(0);
    assert_eq!(first.payload, Bytes::from_static(b"2"));
    session.confirm_offline_consumed(taken);

    assert_eq!(session.offline_len(), 2);
    assert_eq!(manager.max_offline_queue(), Some(QUEUE_CAP_THREE));
    let tail = session.drain_offline();
    let tail_payloads: Vec<&[u8]> = tail.iter().map(|m| m.payload.as_ref()).collect();
    assert_eq!(tail_payloads, vec![b"3".as_slice(), b"4".as_slice()]);
    assert_eq!(session.offline_len(), 0);

    // Restoring four entries under cap three counts exactly one drop.
    let restore_msgs = vec![
        make_queued("simple/t", QoS::AtLeastOnce, b"1"),
        make_queued("simple/t", QoS::AtLeastOnce, b"2"),
        make_queued("simple/t", QoS::AtLeastOnce, b"3"),
        make_queued("simple/t", QoS::AtLeastOnce, b"4"),
    ];
    let dropped = session.push_restored_with_limit(restore_msgs, Some(QUEUE_CAP_THREE));
    assert_eq!(dropped, 1);
    assert_eq!(session.offline_len(), QUEUE_CAP_THREE);

    let restored = session.drain_offline();
    let restored_payloads: Vec<&[u8]> = restored.iter().map(|m| m.payload.as_ref()).collect();
    assert_eq!(
        restored_payloads,
        vec![b"2".as_slice(), b"3".as_slice(), b"4".as_slice()]
    );
}

/// Session enqueue across QoS 0, 1, and 2 evicts oldest entry FIFO at cap three.
#[test]
fn tc_055_session_enqueue_mixed_qos_evicts_oldest_fifo_at_cap_three() {
    let dir = TempStoreDir::new("enqueue-mixed-qos");
    let store = open_offline_store(dir.path());
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_THREE));
    manager.set_offline_store(store.clone());

    let session = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "tc55-enqueue",
        false,
        DURABLE_EXPIRY_SECS,
        101,
        None,
    );
    assert!(manager.unbind_connection("tc55-enqueue", 101).is_empty());

    assert!(manager.queue_offline("tc55-enqueue", make_queued("t0", QoS::AtMostOnce, b"p0"),));
    assert!(manager.queue_offline("tc55-enqueue", make_queued("t1", QoS::AtLeastOnce, b"p1"),));
    assert!(manager.queue_offline("tc55-enqueue", make_queued("t2", QoS::ExactlyOnce, b"p2"),));
    assert_eq!(session.offline_len(), QUEUE_CAP_THREE);
    let Some(before_evict) = manager.client_info("tc55-enqueue") else {
        panic!("client info must exist before eviction");
    };
    assert_eq!(before_evict.queued, QUEUE_CAP_THREE);

    // Enqueuing a fourth message evicts t0 and keeps t1, t2, and t3 in order.
    assert!(manager.queue_offline("tc55-enqueue", make_queued("t3", QoS::AtLeastOnce, b"p3"),));
    assert_eq!(session.offline_len(), QUEUE_CAP_THREE);

    let (disk_records, torn) = store.load_in_tenant(DEFAULT_TENANT_ID, "tc55-enqueue");
    assert_eq!(torn, 0);
    let disk_pairs: Vec<(&str, QoS)> = disk_records
        .iter()
        .map(|rec| (rec.topic.as_str(), rec.qos))
        .collect();
    assert_eq!(
        disk_pairs,
        vec![
            ("t1", QoS::AtLeastOnce),
            ("t2", QoS::ExactlyOnce),
            ("t3", QoS::AtLeastOnce),
        ]
    );

    let drained = session.drain_offline();
    let drained_pairs: Vec<(&str, QoS)> = drained
        .iter()
        .map(|msg| (msg.topic.as_str(), msg.qos))
        .collect();
    assert_eq!(
        drained_pairs,
        vec![
            ("t1", QoS::AtLeastOnce),
            ("t2", QoS::ExactlyOnce),
            ("t3", QoS::AtLeastOnce),
        ]
    );
    assert_eq!(session.offline_len(), 0);

    // Restore path enforces identical cap-3 eviction and reports one drop.
    let dropped = session.push_restored_with_limit(
        vec![
            make_queued("t0", QoS::AtMostOnce, b"p0"),
            make_queued("t1", QoS::AtLeastOnce, b"p1"),
            make_queued("t2", QoS::ExactlyOnce, b"p2"),
            make_queued("t3", QoS::AtLeastOnce, b"p3"),
        ],
        Some(QUEUE_CAP_THREE),
    );
    assert_eq!(dropped, 1);
    let restored_topics: Vec<String> = session
        .drain_offline()
        .into_iter()
        .map(|m| m.topic.as_str().to_string())
        .collect();
    assert_eq!(restored_topics, vec!["t1", "t2", "t3"]);
}

/// Bounded expiry pruning reaps expired sessions, sweeps durable files, and honors scan bounds.
#[test]
fn tc_055_prune_expired_bounded_cleans_expired_session_subs_queue_and_will_cap() {
    let offline_dir = TempStoreDir::new("prune-offline");
    let sub_dir = TempStoreDir::new("prune-subs");
    let offline_store = open_offline_store(offline_dir.path());
    let sub_store = open_subscription_store(sub_dir.path());

    let manager = SessionManager::new();
    manager.set_offline_store(offline_store.clone());
    manager.set_subscription_store(sub_store.clone());

    let will = StoredWill {
        tenant: DEFAULT_TENANT_ID.to_string(),
        topic: parse_topic("will/expired"),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(b"bye"),
        will_delay_interval: LONG_WILL_DELAY_SECS,
        payload_format: 0,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: Vec::new(),
    };
    let expired = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "expired-client",
        false,
        SHORT_EXPIRY_SECS,
        201,
        Some(will),
    );
    assert!(expired.has_will());
    let Some(taken_will) = expired.take_last_will() else {
        panic!("registered will must take once");
    };
    assert_eq!(taken_will.topic.as_str(), "will/expired");
    assert_eq!(
        expired.effective_will_delay_secs(&taken_will),
        SHORT_EXPIRY_SECS
    );
    assert!(!expired.has_will());
    assert!(expired.take_last_will().is_none());

    manager.add_subscription("expired-client", parse_filter("a/1"), QoS::AtLeastOnce);
    manager.add_subscription("expired-client", parse_filter("b/2"), QoS::ExactlyOnce);
    assert!(manager.unbind_connection("expired-client", 201).is_empty());
    assert!(manager.queue_offline(
        "expired-client",
        make_queued("a/1", QoS::AtLeastOnce, b"queued"),
    ));
    *expired.ended_at_ms.write() = Some(0);
    assert!(expired.session_expired(now_ms()));

    // Surviving peers in the same tenant must not be reaped.
    let _live_v5 = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "live-v5",
        false,
        SHORT_EXPIRY_SECS,
        202,
        None,
    );
    manager.add_subscription("live-v5", parse_filter("live/1"), QoS::AtLeastOnce);

    let _never_expiring = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "never-expiring-v5",
        false,
        SESSION_EXPIRY_NEVER,
        203,
        None,
    );
    manager.add_subscription(
        "never-expiring-v5",
        parse_filter("keep/never"),
        QoS::AtLeastOnce,
    );
    assert!(manager
        .unbind_connection("never-expiring-v5", 203)
        .is_empty());
    assert!(manager.queue_offline(
        "never-expiring-v5",
        make_queued("keep/never", QoS::AtLeastOnce, b"kept"),
    ));

    let (durable_v4, _) = manager.get_or_create("durable-v4", false);
    manager.bind_session(&durable_v4, 204);
    manager.add_subscription("durable-v4", parse_filter("keep/v4"), QoS::AtLeastOnce);
    assert!(manager.unbind_connection("durable-v4", 204).is_empty());
    *durable_v4.ended_at_ms.write() = Some(0);
    assert!(!durable_v4.session_expired(now_ms()));

    // Expired session in a separate tenant must stay untouched during default sweep.
    let other_expired = bind_v5_session(
        &manager,
        "tenant-other",
        "other-expired",
        false,
        SHORT_EXPIRY_SECS,
        205,
        None,
    );
    manager.add_subscription_in_tenant(
        "tenant-other",
        "other-expired",
        parse_filter("other/1"),
        QoS::AtLeastOnce,
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-other", "other-expired", 205)
        .is_empty());
    assert!(manager.queue_offline_in_tenant(
        "tenant-other",
        "other-expired",
        make_queued("other/1", QoS::AtLeastOnce, b"other"),
    ));
    *other_expired.ended_at_ms.write() = Some(0);

    let reaped = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(reaped.len(), 1);
    assert_eq!(reaped[0].0, "expired-client");
    assert_eq!(sorted_filter_names(&reaped[0].1), vec!["a/1", "b/2"]);

    let mut swept_router_filters: Vec<String> = Vec::new();
    manager.sweep_unsubscribed_filters_in_tenant(
        DEFAULT_TENANT_ID,
        &reaped[0].0,
        &reaped[0].1,
        |filter| swept_router_filters.push(filter.as_str().to_string()),
    );
    swept_router_filters.sort();
    assert_eq!(swept_router_filters, vec!["a/1", "b/2"]);

    assert!(manager.get("expired-client").is_none());
    assert!(offline_store
        .load_in_tenant(DEFAULT_TENANT_ID, "expired-client")
        .0
        .is_empty());
    assert!(sub_store
        .load_in_tenant(DEFAULT_TENANT_ID, "expired-client")
        .0
        .is_empty());

    assert!(manager.get("live-v5").is_some());
    assert!(manager.get("never-expiring-v5").is_some());
    assert!(manager.get("durable-v4").is_some());
    assert_eq!(
        offline_store
            .load_in_tenant(DEFAULT_TENANT_ID, "never-expiring-v5")
            .0
            .len(),
        1
    );
    assert_eq!(
        sub_store
            .load_in_tenant(DEFAULT_TENANT_ID, "never-expiring-v5")
            .0
            .len(),
        1
    );
    assert!(manager
        .get_in_tenant("tenant-other", "other-expired")
        .is_some());

    // Sweeping the second tenant reaps its expired session and clears the tenant map.
    let reaped_other = manager.prune_expired_bounded("tenant-other", MAX_EXPIRY_SWEEP);
    assert_eq!(reaped_other.len(), 1);
    assert_eq!(reaped_other[0].0, "other-expired");
    assert_eq!(sorted_filter_names(&reaped_other[0].1), vec!["other/1"]);
    assert_eq!(manager.session_count_in_tenant("tenant-other"), 0);
    assert!(offline_store
        .load_in_tenant("tenant-other", "other-expired")
        .0
        .is_empty());
    assert!(sub_store
        .load_in_tenant("tenant-other", "other-expired")
        .0
        .is_empty());
    assert!(manager
        .prune_expired_bounded("tenant-other", MAX_EXPIRY_SWEEP)
        .is_empty());

    // Passing max_scan zero floors to one session per sweep.
    let bound_one = bind_v5_session(
        &manager,
        "tenant-bounded",
        "bound-1",
        false,
        SHORT_EXPIRY_SECS,
        300,
        None,
    );
    let bound_two = bind_v5_session(
        &manager,
        "tenant-bounded",
        "bound-2",
        false,
        SHORT_EXPIRY_SECS,
        301,
        None,
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-bounded", "bound-1", 300)
        .is_empty());
    assert!(manager
        .unbind_connection_in_tenant("tenant-bounded", "bound-2", 301)
        .is_empty());
    *bound_one.ended_at_ms.write() = Some(0);
    *bound_two.ended_at_ms.write() = Some(0);
    let first_pass = manager.prune_expired_bounded("tenant-bounded", 0);
    assert_eq!(first_pass.len(), 1);
    assert_eq!(manager.session_count_in_tenant("tenant-bounded"), 1);
    let second_pass = manager.prune_expired_bounded("tenant-bounded", 0);
    assert_eq!(second_pass.len(), 1);
    assert_eq!(manager.session_count_in_tenant("tenant-bounded"), 0);
}

/// Cleaning a client removes its subscriptions and offline queue while keeping peers intact.
#[test]
fn tc_055_cleanup_client_data_removes_subscriptions_and_offline_queue_only_for_target() {
    let offline_dir = TempStoreDir::new("cleanup-offline");
    let sub_dir = TempStoreDir::new("cleanup-subs");
    let offline_store = open_offline_store(offline_dir.path());
    let sub_store = open_subscription_store(sub_dir.path());

    let manager = SessionManager::new();
    manager.set_offline_store(offline_store.clone());
    manager.set_subscription_store(sub_store.clone());

    let _target = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "client",
        false,
        DURABLE_EXPIRY_SECS,
        401,
        None,
    );
    let _peer = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "peer",
        false,
        DURABLE_EXPIRY_SECS,
        402,
        None,
    );

    manager.add_subscription("client", parse_filter("client/a"), QoS::AtLeastOnce);
    manager.add_subscription("client", parse_filter("client/b"), QoS::ExactlyOnce);
    manager.add_subscription("peer", parse_filter("peer/a"), QoS::AtLeastOnce);

    assert!(manager.unbind_connection("client", 401).is_empty());
    assert!(manager.unbind_connection("peer", 402).is_empty());

    assert!(manager.queue_offline(
        "client",
        make_queued("client/a", QoS::AtLeastOnce, b"c-msg"),
    ));
    assert!(manager.queue_offline("peer", make_queued("peer/a", QoS::AtLeastOnce, b"p-msg"),));
    assert_eq!(
        sub_store
            .load_in_tenant(DEFAULT_TENANT_ID, "client")
            .0
            .len(),
        2
    );
    assert_eq!(
        offline_store
            .load_in_tenant(DEFAULT_TENANT_ID, "client")
            .0
            .len(),
        1
    );

    // Clean-start replacement clears both subscriptions and offline queue for target only.
    let (fresh_target, present, swept, stale_conn) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client",
        true,
        None,
        MQTT_V5,
        DEFAULT_SESSION_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        0,
        Some(bind_meta(403, None)),
    );
    assert!(!present);
    assert!(stale_conn.is_none());
    assert_eq!(sorted_filter_names(&swept), vec!["client/a", "client/b"]);
    assert!(manager.subscription_filters("client").is_empty());
    assert_eq!(fresh_target.offline_len(), 0);
    assert!(sub_store
        .load_in_tenant(DEFAULT_TENANT_ID, "client")
        .0
        .is_empty());
    assert!(offline_store
        .load_in_tenant(DEFAULT_TENANT_ID, "client")
        .0
        .is_empty());

    // Expiry-zero disconnect also clears newly added state and deletes durable files.
    manager.add_subscription("client", parse_filter("client/temp"), QoS::AtMostOnce);
    assert!(manager.queue_offline(
        "client",
        make_queued("client/temp", QoS::AtLeastOnce, b"temp-msg"),
    ));
    let disconnect_swept = manager.unbind_connection("client", 403);
    assert_eq!(sorted_filter_names(&disconnect_swept), vec!["client/temp"]);
    assert!(manager.get("client").is_none());
    assert!(sub_store
        .load_in_tenant(DEFAULT_TENANT_ID, "client")
        .0
        .is_empty());
    assert!(offline_store
        .load_in_tenant(DEFAULT_TENANT_ID, "client")
        .0
        .is_empty());

    // Peer retains its subscriptions and offline queue across restart restore.
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("peer")),
        vec!["peer/a"]
    );
    let restarted = SessionManager::new();
    restarted.set_offline_store(open_offline_store(offline_dir.path()));
    restarted.set_subscription_store(open_subscription_store(sub_dir.path()));

    let offline_stats = restarted.restore_offline_queues();
    assert_eq!(offline_stats.clients, 1);
    assert_eq!(offline_stats.messages, 1);
    assert_eq!(offline_stats.torn, 0);

    let sub_stats = restarted.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(sub_stats.clients, 1);
    assert_eq!(sub_stats.subscriptions, 1);
    assert_eq!(sub_stats.torn, 0);

    assert!(restarted.get("client").is_none());
    let Some(restored_peer) = restarted.get("peer") else {
        panic!("peer session must restore");
    };
    assert_eq!(
        sorted_filter_names(&restarted.subscription_filters("peer")),
        vec!["peer/a"]
    );
    let peer_msgs = restored_peer.drain_offline();
    assert_eq!(peer_msgs.len(), 1);
    assert_eq!(peer_msgs[0].payload, Bytes::from_static(b"p-msg"));
}

/// Global session queries aggregate all local clients across tenants and connection states.
#[test]
fn tc_055_all_sessions_aggregates_local_clients_across_tenants_and_states() {
    let manager = SessionManager::new();

    let _c1 = bind_v5_session(
        &manager,
        "tenant-0",
        "client1",
        true,
        DEFAULT_SESSION_EXPIRY_SECS,
        501,
        None,
    );
    let _c2 = bind_v5_session(
        &manager,
        "tenant-1",
        "client2",
        false,
        DURABLE_EXPIRY_SECS,
        502,
        None,
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-1", "client2", 502)
        .is_empty());

    let _c3 = bind_v5_session(
        &manager,
        "tenant-2",
        "client3",
        false,
        DURABLE_EXPIRY_SECS,
        503,
        None,
    );
    let _c1_other = bind_v5_session(
        &manager,
        "tenant-2",
        "client1",
        false,
        DURABLE_EXPIRY_SECS,
        504,
        None,
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-2", "client1", 504)
        .is_empty());

    let mut all_rows: Vec<(String, String, bool)> = manager
        .all_sessions()
        .into_iter()
        .map(|s| {
            (
                s.tenant_id.read().clone(),
                s.client_id.clone(),
                *s.connected.read(),
            )
        })
        .collect();
    all_rows.sort();
    assert_eq!(
        all_rows,
        vec![
            ("tenant-0".to_string(), "client1".to_string(), true),
            ("tenant-1".to_string(), "client2".to_string(), false),
            ("tenant-2".to_string(), "client1".to_string(), false),
            ("tenant-2".to_string(), "client3".to_string(), true),
        ]
    );
    assert_eq!(manager.session_count(), 4);
    assert_eq!(manager.connected_count(), 2);

    assert_eq!(
        manager.active_client_ids(),
        vec!["client1".to_string(), "client3".to_string()]
    );
    assert_eq!(
        manager.active_client_ids_in_tenant("tenant-0"),
        vec!["client1".to_string()]
    );
    assert!(manager.active_client_ids_in_tenant("tenant-1").is_empty());
    assert_eq!(
        manager.active_client_ids_in_tenant("tenant-2"),
        vec!["client3".to_string()]
    );

    let mut connected_rows: Vec<(String, String)> = manager
        .connected_sessions()
        .into_iter()
        .map(|(tenant, session)| (tenant, session.client_id.clone()))
        .collect();
    connected_rows.sort();
    assert_eq!(
        connected_rows,
        vec![
            ("tenant-0".to_string(), "client1".to_string()),
            ("tenant-2".to_string(), "client3".to_string()),
        ]
    );

    let mut active_rows: Vec<(String, String)> = manager
        .active_sessions()
        .into_iter()
        .map(|s| (s.tenant_id.read().clone(), s.client_id.clone()))
        .collect();
    active_rows.sort();
    assert_eq!(active_rows, connected_rows);

    let mut same_id_tenants: Vec<String> = manager
        .sessions_for_client("client1")
        .into_iter()
        .map(|(tenant, _)| tenant)
        .collect();
    same_id_tenants.sort();
    assert_eq!(
        same_id_tenants,
        vec!["tenant-0".to_string(), "tenant-2".to_string()]
    );
    assert!(manager.sessions_for_client("absent-client").is_empty());
}

/// Session existence distinguishes live, detached durable, dropped expiry-zero, and absent clients.
#[test]
fn tc_055_session_existence_distinguishes_connected_durable_detached_zero_expiry_and_absent() {
    let manager = SessionManager::new();

    // Connected expiry-zero session exists while bound.
    let s1 = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "client1",
        true,
        DEFAULT_SESSION_EXPIRY_SECS,
        601,
        None,
    );
    assert!(s1.drops_state_at_disconnect());

    // Disconnected durable session with positive expiry exists while unexpired.
    let s2 = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "client2",
        false,
        DURABLE_EXPIRY_SECS,
        602,
        None,
    );
    assert!(!s2.drops_state_at_disconnect());
    assert!(manager.unbind_connection("client2", 602).is_empty());

    // Disconnected expiry-zero session drops immediately and does not exist.
    let s3 = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "client3",
        true,
        DEFAULT_SESSION_EXPIRY_SECS,
        603,
        None,
    );
    assert!(s3.drops_state_at_disconnect());
    assert!(manager.unbind_connection("client3", 603).is_empty());

    let now = now_ms();
    assert!(manager.get("client1").is_some());
    assert!(!s1.session_expired(now));
    let Some(info1) = manager.client_info("client1") else {
        panic!("client1 info must exist");
    };
    assert!(info1.connected);

    assert!(manager.get("client2").is_some());
    assert!(!s2.session_expired(now));
    let Some(info2) = manager.client_info("client2") else {
        panic!("client2 info must exist");
    };
    assert!(!info2.connected);

    assert!(manager.get("client3").is_none());
    assert!(manager.client_info("client3").is_none());
    assert!(s3.session_expired(now));

    assert!(manager.get("client4").is_none());
    assert!(manager.client_info("client4").is_none());
    assert!(manager.get_in_tenant("other-tenant", "client1").is_none());

    let batch: BTreeMap<&str, bool> = ["client1", "client2", "client3", "client4"]
        .into_iter()
        .map(|cid| {
            let exists = manager
                .get(cid)
                .is_some_and(|session| !session.session_expired(now));
            (cid, exists)
        })
        .collect();
    assert_eq!(
        batch,
        BTreeMap::from([
            ("client1", true),
            ("client2", true),
            ("client3", false),
            ("client4", false),
        ])
    );

    // A detached durable session whose expiry elapsed reports expired and is removed on prune.
    *s2.ended_at_ms.write() = Some(0);
    assert!(s2.session_expired(now_ms()));
    let reaped = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(reaped, vec![("client2".to_string(), Vec::new())]);
    assert!(manager.get("client2").is_none());
}

/// Default capability bounds initialize safely, clamp limits, apply to sessions, and encode CONNACK.
#[test]
fn tc_055_channel_capability_defaults_and_bounds_apply_to_sessions() {
    let manager = SessionManager::new();
    assert_eq!(manager.max_packet_size(), DEFAULT_MAX_PACKET_SIZE);
    assert_eq!(DEFAULT_MAX_PACKET_SIZE, 1_048_576);
    assert_eq!(manager.max_topic_alias(), DEFAULT_TOPIC_ALIAS_MAXIMUM);
    assert_eq!(DEFAULT_TOPIC_ALIAS_MAXIMUM, 10);
    assert_eq!(manager.max_qos1_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert_eq!(manager.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(
        manager.max_session_expiry_secs(),
        DEFAULT_MAX_SESSION_EXPIRY_SECS
    );

    // Packet size clamps to [1, MAX_PACKET_SIZE_WIRE].
    manager.set_max_packet_size(0);
    assert_eq!(manager.max_packet_size(), 1);
    manager.set_max_packet_size(u32::MAX);
    assert_eq!(manager.max_packet_size(), MAX_PACKET_SIZE_WIRE);
    manager.set_max_packet_size(CUSTOM_PACKET_SIZE);
    assert_eq!(manager.max_packet_size(), CUSTOM_PACKET_SIZE);
    manager.set_max_packet_size(DEFAULT_MAX_PACKET_SIZE);
    assert_eq!(manager.max_packet_size(), DEFAULT_MAX_PACKET_SIZE);

    // Newly bound sessions inherit topic alias maximum and reject aliases out of range.
    let session = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "tc55-caps-1",
        true,
        DEFAULT_SESSION_EXPIRY_SECS,
        701,
        None,
    );
    assert_eq!(session.inbound_alias_max(), DEFAULT_TOPIC_ALIAS_MAXIMUM);
    assert_eq!(
        session.register_inbound_alias(0, parse_topic("caps/zero")),
        Err(AliasReject::Zero)
    );
    assert_eq!(
        session.register_inbound_alias(DEFAULT_TOPIC_ALIAS_MAXIMUM, parse_topic("caps/edge")),
        Ok(())
    );
    assert_eq!(
        session.register_inbound_alias(DEFAULT_TOPIC_ALIAS_MAXIMUM + 1, parse_topic("caps/over")),
        Err(AliasReject::OverMaximum)
    );

    // Updating topic alias maximum up to 65535 applies to reconfigured and new sessions.
    manager.set_max_topic_alias(MAX_TOPIC_ALIAS_VALUE);
    assert_eq!(manager.max_topic_alias(), MAX_TOPIC_ALIAS_VALUE);
    manager.apply_topic_alias_limits(&session);
    assert_eq!(session.inbound_alias_max(), MAX_TOPIC_ALIAS_VALUE);

    let session_two = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "tc55-caps-2",
        true,
        DEFAULT_SESSION_EXPIRY_SECS,
        702,
        None,
    );
    assert_eq!(session_two.inbound_alias_max(), MAX_TOPIC_ALIAS_VALUE);

    // Wildcard, shared, and QoS 2 subscriptions all store with requested options.
    let f_single = parse_filter("sensors/+/temp");
    let f_multi = parse_filter("#");
    let f_shared = parse_filter("$share/workers/jobs/#");
    manager.add_subscription_with_options(
        "tc55-caps-2",
        f_single.clone(),
        QoS::ExactlyOnce,
        0,
        0,
        0,
    );
    manager.add_subscription_with_options(
        "tc55-caps-2",
        f_multi.clone(),
        QoS::AtLeastOnce,
        0,
        0,
        0,
    );
    manager.add_subscription_with_options(
        "tc55-caps-2",
        f_shared.clone(),
        QoS::ExactlyOnce,
        0,
        0,
        0,
    );
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("tc55-caps-2")),
        vec!["#", "$share/workers/jobs/#", "sensors/+/temp"]
    );
    let subs = session_two.subscriptions.read();
    assert_eq!(
        subs.get(&f_single),
        Some(&SubscriptionOptions::from(QoS::ExactlyOnce))
    );
    assert_eq!(
        subs.get(&f_multi),
        Some(&SubscriptionOptions::from(QoS::AtLeastOnce))
    );
    assert_eq!(
        subs.get(&f_shared),
        Some(&SubscriptionOptions::from(QoS::ExactlyOnce))
    );
    drop(subs);

    // Default CONNACK properties omit QoS/retain/shared/wildcard overrides (MQTT 5.0 defaults).
    let default_props = ConnackProperties::default();
    assert_eq!(default_props.maximum_qos, None);
    assert_eq!(default_props.retain_available, None);
    assert_eq!(default_props.wildcard_subscription_available, None);
    assert_eq!(default_props.shared_subscription_available, None);

    let mut default_buf = Vec::new();
    encode_connack_v5(false, 0, &default_props, &mut default_buf);
    assert_eq!(default_buf.as_slice(), &EXPECTED_DEFAULT_CONNACK_V5);

    let caps_props = ConnackProperties {
        maximum_packet_size: Some(manager.max_packet_size()),
        topic_alias_maximum: Some(DEFAULT_TOPIC_ALIAS_MAXIMUM),
        ..ConnackProperties::default()
    };
    let mut caps_buf = Vec::new();
    encode_connack_v5(false, 0, &caps_props, &mut caps_buf);
    assert_eq!(caps_buf.as_slice(), &EXPECTED_CAPS_CONNACK_V5);
}
