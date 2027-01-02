//! Session-layer tests for empty queue drains, hand-off, resume, info, init, and stats.
//!
//! Each test calls public `Session`, `SessionManager`, and durable store APIs directly.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, InflightMessage, PendingReplayItem, Qos2InboundEntry,
    Qos2OutboundEntry, QueuedMessage, SessionManager, StoredV5Props, SubscriptionOptions,
    DEFAULT_AWAIT_REL_TIMEOUT, DEFAULT_MAX_OFFLINE_QUEUE, DEFAULT_MAX_QOS1_INFLIGHT,
    DEFAULT_MAX_QOS2_INBOUND,
};
use broker_storage::{OfflineQueueStore, OfflineRecord, SubscriptionStore};
use bytes::Bytes;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// MQTT 5.0 protocol version constant for connect bind calls.
const MQTT_V5_PROTOCOL: u8 = 5;
/// Session expiry interval in seconds that keeps detached state alive during tests.
const PERSISTENT_EXPIRY_SECS: u32 = 3_600;
/// Zero session expiry interval in seconds that drops state at disconnect.
const ZERO_EXPIRY_SECS: u32 = 0;
/// Client receive maximum that caps effective in-flight window below server default.
const INIT_RECEIVE_MAXIMUM: u16 = 64;
/// Client receive maximum above server default to check clamping.
const LARGE_RECEIVE_MAXIMUM: u16 = 500;
/// Zero client maximum packet size indicating no packet-size cap.
const UNLIMITED_PACKET_SIZE: u32 = 0;
/// Default manager subscription bound initialized by `SessionManager::new`.
const DEFAULT_MANAGER_MAX_SUBS: usize = 10_000;
/// Default manager retry interval in milliseconds initialized by `SessionManager::new`.
const DEFAULT_MANAGER_RETRY_MS: u64 = 30_000;
/// Source manager custom subscription limit used to check hand-off isolation.
const SOURCE_MAX_SUBS: usize = 1;
/// Source manager custom retry interval in milliseconds used to check hand-off isolation.
const SOURCE_RETRY_MS: u64 = 42;
/// Source manager custom QoS 2 inbound limit used to check hand-off isolation.
const SOURCE_MAX_AWAITING_REL: u32 = 2;
/// Source manager custom awaiting-PUBREL timeout in seconds used to check hand-off isolation.
const SOURCE_AWAIT_REL_TIMEOUT_SECS: u64 = 43;
/// Updated manager retry interval in milliseconds for info setter checks.
const UPDATED_RETRY_MS: u64 = 45_000;
/// Updated manager subscription cap for info setter checks.
const UPDATED_MAX_SUBS: usize = 50;
/// Zero awaiting-PUBREL timeout in seconds that disables expiry.
const DISABLED_AWAIT_REL_TIMEOUT_SECS: u64 = 0;
/// Source manager offline queue cap for empty-queue hand-off checks.
const SOURCE_OFFLINE_CAP: usize = 50;
/// Target manager offline queue cap enforced after empty-queue restore.
const TARGET_OFFLINE_CAP: usize = 3;
/// Default keepalive interval in seconds for test connections.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// Packet identifier assigned to the first tracked QoS 1 downlink.
const QOS1_PACKET_ID: u16 = 1;
/// Packet identifier assigned to the tracked QoS 2 outbound downlink.
const QOS2_PACKET_ID: u16 = 2;
/// Packet identifier assigned to the tracked QoS 2 inbound entry.
const QOS2_INBOUND_PACKET_ID: u16 = 7;
/// Initial connection identifier for takeover hand-off checks.
const HANDOFF_CONN_FIRST: u64 = 10;
/// Second connection identifier for takeover hand-off checks.
const HANDOFF_CONN_SECOND: u64 = 11;
/// Third connection identifier after PUBREC phase transition checks.
const HANDOFF_CONN_THIRD: u64 = 12;
/// Initial connection identifier for empty-queue hand-off checks.
const EMPTY_HANDOFF_CONN_FIRST: u64 = 20;
/// Reconnect connection identifier for empty-queue hand-off checks.
const EMPTY_HANDOFF_CONN_SECOND: u64 = 21;
/// Takeover connection identifier for empty-queue hand-off checks.
const EMPTY_HANDOFF_CONN_THIRD: u64 = 22;
/// Initial connection identifier for subscription resume checks.
const RESUME_CONN_FIRST: u64 = 30;
/// Reconnect connection identifier for subscription resume checks.
const RESUME_CONN_SECOND: u64 = 31;
/// Post-restart connection identifier for durable subscription resume checks.
const RESUME_CONN_RESTART: u64 = 32;
/// Connection identifier for session initialization checks.
const INIT_CONN_FIRST: u64 = 40;
/// Connection identifier for high receive-maximum clamping checks.
const INIT_CONN_SECOND: u64 = 41;
/// Monotonic counter keeping temporary store directories distinct across parallel tests.
static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempStores {
    root: PathBuf,
    offline_dir: PathBuf,
    subs_dir: PathBuf,
}

impl TempStores {
    fn open(tag: &str) -> (Self, Arc<OfflineQueueStore>, Arc<SubscriptionStore>) {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "indra-tc061-{tag}-{}-{}-{seq}",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let offline_dir = root.join("offline");
        let subs_dir = root.join("subs");
        let offline = match OfflineQueueStore::open(&offline_dir) {
            Ok(store) => Arc::new(store),
            Err(err) => panic!("temporary offline store {offline_dir:?} must open: {err}"),
        };
        let subs = match SubscriptionStore::open(&subs_dir) {
            Ok(store) => Arc::new(store),
            Err(err) => panic!("temporary subscription store {subs_dir:?} must open: {err}"),
        };
        (
            Self {
                root,
                offline_dir,
                subs_dir,
            },
            offline,
            subs,
        )
    }

    fn reopen(&self) -> (Arc<OfflineQueueStore>, Arc<SubscriptionStore>) {
        let offline = match OfflineQueueStore::open(&self.offline_dir) {
            Ok(store) => Arc::new(store),
            Err(err) => panic!(
                "temporary offline store {:?} must reopen: {err}",
                self.offline_dir
            ),
        };
        let subs = match SubscriptionStore::open(&self.subs_dir) {
            Ok(store) => Arc::new(store),
            Err(err) => panic!(
                "temporary subscription store {:?} must reopen: {err}",
                self.subs_dir
            ),
        };
        (offline, subs)
    }
}

impl Drop for TempStores {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn parse_topic(name: &str) -> Topic {
    match Topic::new(name) {
        Ok(topic) => topic,
        Err(err) => panic!("test topic {name:?} must parse: {err}"),
    }
}

fn parse_filter(name: &str) -> TopicFilter {
    match TopicFilter::new(name) {
        Ok(filter) => filter,
        Err(err) => panic!("test filter {name:?} must parse: {err}"),
    }
}

fn make_bind_meta(conn_id: u64) -> ConnectBindMeta {
    ConnectBindMeta {
        conn_id,
        username: None,
        verified_username: None,
        is_superuser: false,
        peerhost: None,
        keepalive_secs: TEST_KEEPALIVE_SECS,
        client_alias_max: 0,
        will: None,
    }
}

fn make_queued(
    topic: &str,
    qos: QoS,
    payload: &'static [u8],
    publish_at_ms: Option<u64>,
) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos,
        retain: false,
        payload: Bytes::from_static(payload),
        publish_at_ms,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn make_inflight(packet_id: u16, topic: &str, payload: &'static [u8]) -> InflightMessage {
    InflightMessage {
        packet_id,
        topic: parse_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(payload),
        enqueued_at: Instant::now(),
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }
}

fn make_qos2_outbound(
    packet_id: u16,
    topic: &str,
    payload: &'static [u8],
    publish_at_ms: Option<u64>,
) -> Qos2OutboundEntry {
    Qos2OutboundEntry {
        packet_id,
        topic: parse_topic(topic),
        retain: false,
        payload: Bytes::from_static(payload),
        rec_received: false,
        publish_at_ms,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }
}

/// Checks that empty offline queues drain empty on memory and durable paths.
#[test]
fn tc_061_empty_offline_queue_drain_returns_empty() {
    let mem_manager = SessionManager::new();
    let (mem_session, present) = mem_manager.get_or_create("tc61-empty-mem", false);
    assert!(!present);
    assert_eq!(mem_session.offline_len(), 0);
    assert!(mem_session.drain_offline().is_empty());
    assert!(mem_session.take_offline_retained().is_empty());

    assert!(mem_manager.queue_offline(
        "tc61-empty-mem",
        make_queued("empty/check", QoS::AtLeastOnce, b"one", None),
    ));
    assert_eq!(mem_session.offline_len(), 1);
    let first_drain = mem_session.drain_offline();
    assert_eq!(first_drain.len(), 1);
    assert_eq!(first_drain[0].topic.as_str(), "empty/check");
    assert_eq!(first_drain[0].payload, Bytes::from_static(b"one"));
    assert_eq!(mem_session.offline_len(), 0);
    assert!(mem_session.drain_offline().is_empty());

    let (_dir, offline_store, _sub_store) = TempStores::open("empty-drain");
    let durable_manager = SessionManager::new();
    durable_manager.set_offline_store(Arc::clone(&offline_store));
    let (durable_session, present) = durable_manager.get_or_create("tc61-empty-durable", false);
    assert!(!present);
    assert_eq!(durable_session.offline_len(), 0);
    assert!(durable_session.drain_offline().is_empty());
    assert!(durable_session.take_offline_retained().is_empty());
    assert!(offline_store.queue_keys().is_empty());

    assert!(durable_manager.queue_offline(
        "tc61-empty-durable",
        make_queued("empty/durable", QoS::AtLeastOnce, b"two", None),
    ));
    assert_eq!(durable_session.offline_len(), 1);
    let retained = durable_session.take_offline_retained();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].topic.as_str(), "empty/durable");
    assert_eq!(retained[0].payload, Bytes::from_static(b"two"));
    durable_session.confirm_offline_consumed(Vec::new());
    assert_eq!(durable_session.offline_len(), 0);
    assert!(durable_session.take_offline_retained().is_empty());
    assert!(durable_session.drain_offline().is_empty());
    assert!(offline_store.queue_keys().is_empty());
}

/// Checks session hand-off across takeover and durable restore.
///
/// Subscriptions, QoS 1/2 in-flight phases, and queued entries stay intact while
/// manager limits stay separate.
#[test]
fn tc_061_session_handoff_preserves_inflight_phases_subs_and_offline_queue() {
    let live_manager = SessionManager::new();
    live_manager.set_max_subscriptions(SOURCE_MAX_SUBS);
    live_manager.set_retry_interval_ms(SOURCE_RETRY_MS);
    live_manager.set_max_awaiting_rel(SOURCE_MAX_AWAITING_REL);
    live_manager.set_await_rel_timeout(SOURCE_AWAIT_REL_TIMEOUT_SECS);

    let (session0, present, swept, evicted) = live_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-handoff-live",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(HANDOFF_CONN_FIRST)),
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert_eq!(evicted, None);

    live_manager.add_subscription("tc61-handoff-live", parse_filter("t"), QoS::AtLeastOnce);
    let before_ms = now_ms();
    assert!(session0.track_inflight(make_inflight(QOS1_PACKET_ID, "t1", b"payload1")));
    assert!(session0.track_qos2_outbound(make_qos2_outbound(
        QOS2_PACKET_ID,
        "t2",
        b"payload2",
        Some(before_ms),
    )));
    assert!(live_manager.queue_offline(
        "tc61-handoff-live",
        make_queued("t3", QoS::AtLeastOnce, b"payload3", None),
    ));
    let after_ms = now_ms();

    let (resumed1, present1, swept1, evicted1) = live_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-handoff-live",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(HANDOFF_CONN_SECOND)),
    );
    assert!(present1);
    assert!(swept1.is_empty());
    assert_eq!(evicted1, Some(HANDOFF_CONN_FIRST));
    assert_eq!(resumed1.id, session0.id);
    assert_eq!(*resumed1.conn_id.read(), Some(HANDOFF_CONN_SECOND));

    let subs1 = live_manager.subscription_filters("tc61-handoff-live");
    assert_eq!(subs1, vec![parse_filter("t")]);

    let qos1_snap = resumed1.inflight_snapshot();
    assert_eq!(qos1_snap.len(), 1);
    assert_eq!(qos1_snap[0].packet_id, QOS1_PACKET_ID);
    assert_eq!(qos1_snap[0].topic.as_str(), "t1");
    assert_eq!(qos1_snap[0].payload, Bytes::from_static(b"payload1"));

    let qos2_snap = resumed1.qos2_outbound_snapshot();
    assert_eq!(qos2_snap.len(), 1);
    assert_eq!(qos2_snap[0].packet_id, QOS2_PACKET_ID);
    assert_eq!(qos2_snap[0].topic.as_str(), "t2");
    assert_eq!(qos2_snap[0].payload, Bytes::from_static(b"payload2"));
    assert!(!qos2_snap[0].rec_received);
    assert_eq!(qos2_snap[0].publish_at_ms, Some(before_ms));
    assert_eq!(resumed1.offline_len(), 1);

    let stamped_ts = match resumed1.offline_queue.read().front() {
        Some(msg) => msg.publish_at_ms,
        None => panic!("queued offline entry must stay present after takeover"),
    };
    let Some(insert_ts) = stamped_ts else {
        panic!("queued offline entry must carry stamped publish_at_ms");
    };
    assert!(insert_ts >= before_ms && insert_ts <= after_ms);

    assert!(resumed1.complete_qos2_pubrec(QOS2_PACKET_ID));
    assert_eq!(
        resumed1.qos2_outbound_rec_received(QOS2_PACKET_ID),
        Some(true)
    );

    let (resumed2, present2, swept2, evicted2) = live_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-handoff-live",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(HANDOFF_CONN_THIRD)),
    );
    assert!(present2);
    assert!(swept2.is_empty());
    assert_eq!(evicted2, Some(HANDOFF_CONN_SECOND));
    assert_eq!(
        resumed2.qos2_outbound_rec_received(QOS2_PACKET_ID),
        Some(true)
    );

    let pubrels = resumed2.seed_pending_replays();
    assert_eq!(pubrels.len(), 1);
    assert_eq!(pubrels[0].packet_id, QOS2_PACKET_ID);
    assert!(pubrels[0].rec_received);
    assert!(pubrels[0].payload.is_empty());

    let next_replay = resumed2.pop_next_pending_replay_paced();
    match next_replay {
        Some(PendingReplayItem::Qos1 { entry, is_spill }) => {
            assert_eq!(entry.packet_id, QOS1_PACKET_ID);
            assert_eq!(entry.payload, Bytes::from_static(b"payload1"));
            assert!(!is_spill);
        }
        other => panic!("expected queued QoS 1 replay item, got {other:?}"),
    }
    assert!(resumed2.pop_next_pending_replay_paced().is_none());

    let (stores, offline1, subs1_store) = TempStores::open("handoff-durable");
    let manager1 = SessionManager::new();
    manager1.set_max_subscriptions(SOURCE_MAX_SUBS);
    manager1.set_retry_interval_ms(SOURCE_RETRY_MS);
    manager1.set_max_awaiting_rel(SOURCE_MAX_AWAITING_REL);
    manager1.set_await_rel_timeout(SOURCE_AWAIT_REL_TIMEOUT_SECS);
    manager1.set_offline_store(Arc::clone(&offline1));
    manager1.set_subscription_store(Arc::clone(&subs1_store));

    let (durable_src, _) = manager1.get_or_create("tc61-handoff-durable", false);
    manager1.bind_session(&durable_src, HANDOFF_CONN_FIRST);
    assert_eq!(durable_src.max_awaiting_rel(), SOURCE_MAX_AWAITING_REL);
    manager1.add_subscription_with_options(
        "tc61-handoff-durable",
        parse_filter("t"),
        QoS::AtLeastOnce,
        0,
        1,
        0,
    );
    let durable_before = now_ms();
    assert!(manager1.queue_offline(
        "tc61-handoff-durable",
        make_queued("t3", QoS::AtLeastOnce, b"payload3", None),
    ));
    let durable_after = now_ms();
    let expected_ts = match durable_src.offline_queue.read().front() {
        Some(msg) => msg.publish_at_ms,
        None => panic!("source durable queue must hold queued entry"),
    };
    let Some(expected_ts_val) = expected_ts else {
        panic!("source durable queue entry must have stamped timestamp");
    };
    assert!(expected_ts_val >= durable_before && expected_ts_val <= durable_after);
    assert!(manager1
        .unbind_connection("tc61-handoff-durable", HANDOFF_CONN_FIRST)
        .is_empty());

    let legacy_record = OfflineRecord {
        topic: parse_topic("legacy/t"),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(b"legacy-payload"),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    };
    if let Err(err) = offline1.append_in_tenant(DEFAULT_TENANT_ID, "tc61-legacy-ts", &legacy_record)
    {
        panic!("legacy offline record append must succeed: {err}");
    }

    let (offline2, subs2_store) = stores.reopen();
    let manager2 = SessionManager::new();
    manager2.set_offline_store(offline2);
    manager2.set_subscription_store(subs2_store);
    let offline_stats = manager2.restore_offline_queues();
    let mut restored_subs = Vec::new();
    let sub_stats = manager2.restore_durable_subscriptions(|tenant, client_id, _sid, rec| {
        restored_subs.push((
            tenant.to_string(),
            client_id.to_string(),
            rec.filter.as_str().to_string(),
            rec.qos,
            rec.rap,
        ));
    });

    assert_eq!(offline_stats.clients, 2);
    assert_eq!(offline_stats.messages, 2);
    assert_eq!(offline_stats.torn, 0);
    assert_eq!(sub_stats.clients, 1);
    assert_eq!(sub_stats.subscriptions, 1);
    assert_eq!(
        restored_subs,
        vec![(
            DEFAULT_TENANT_ID.to_string(),
            "tc61-handoff-durable".to_string(),
            "t".to_string(),
            QoS::AtLeastOnce,
            1,
        )]
    );

    assert_eq!(manager2.max_subscriptions(), DEFAULT_MANAGER_MAX_SUBS);
    assert_eq!(manager2.retry_interval_ms(), DEFAULT_MANAGER_RETRY_MS);
    assert_eq!(manager2.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(manager2.await_rel_timeout(), DEFAULT_AWAIT_REL_TIMEOUT);

    let Some(restored_session) = manager2.get("tc61-handoff-durable") else {
        panic!("restored durable session must exist in target manager");
    };
    assert_eq!(
        restored_session.max_awaiting_rel(),
        DEFAULT_MAX_QOS2_INBOUND
    );
    assert_eq!(
        manager2.subscription_filters("tc61-handoff-durable"),
        vec![parse_filter("t")]
    );
    let drained = restored_session.drain_offline();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].topic.as_str(), "t3");
    assert_eq!(drained[0].payload, Bytes::from_static(b"payload3"));
    assert_eq!(drained[0].publish_at_ms, Some(expected_ts_val));

    let Some(legacy_session) = manager2.get("tc61-legacy-ts") else {
        panic!("legacy durable session must exist in target manager");
    };
    let legacy_drained = legacy_session.drain_offline();
    assert_eq!(legacy_drained.len(), 1);
    assert_eq!(legacy_drained[0].topic.as_str(), "legacy/t");
    assert_eq!(
        legacy_drained[0].payload,
        Bytes::from_static(b"legacy-payload")
    );
    assert_eq!(legacy_drained[0].publish_at_ms, None);
}

/// Checks that handing off a session with an empty queue keeps zero entries
/// and applies the target manager cap.
#[test]
fn tc_061_empty_mqueue_handoff_stays_empty_and_uses_target_cap() {
    let (stores, offline1, subs1) = TempStores::open("empty-handoff");
    let source_manager = SessionManager::new_with_limits(Some(SOURCE_OFFLINE_CAP));
    source_manager.set_offline_store(Arc::clone(&offline1));
    source_manager.set_subscription_store(Arc::clone(&subs1));

    let (src_session, _) = source_manager.get_or_create("tc61-empty-handoff", false);
    source_manager.bind_session(&src_session, EMPTY_HANDOFF_CONN_FIRST);
    source_manager.add_subscription(
        "tc61-empty-handoff",
        parse_filter("empty/handoff"),
        QoS::AtLeastOnce,
    );
    assert_eq!(src_session.offline_len(), 0);
    assert!(source_manager
        .unbind_connection("tc61-empty-handoff", EMPTY_HANDOFF_CONN_FIRST)
        .is_empty());
    assert!(offline1.queue_keys().is_empty());

    let (offline2, subs2) = stores.reopen();
    let target_manager = SessionManager::new_with_limits(Some(TARGET_OFFLINE_CAP));
    target_manager.set_offline_store(offline2);
    target_manager.set_subscription_store(subs2);

    let offline_stats = target_manager.restore_offline_queues();
    let sub_stats = target_manager.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(offline_stats.messages, 0);
    assert_eq!(offline_stats.clients, 0);
    assert_eq!(sub_stats.clients, 1);
    assert_eq!(sub_stats.subscriptions, 1);
    assert_eq!(target_manager.max_offline_queue(), Some(TARGET_OFFLINE_CAP));

    let Some(restored) = target_manager.get("tc61-empty-handoff") else {
        panic!("restored session with empty offline queue must exist");
    };
    assert_eq!(restored.offline_len(), 0);
    assert_eq!(restored.offline_queue.read().capacity(), 0);
    assert!(restored.drain_offline().is_empty());

    for payload in [b"m1" as &[u8], b"m2", b"m3", b"m4"] {
        assert!(target_manager.queue_offline(
            "tc61-empty-handoff",
            QueuedMessage {
                topic: parse_topic("empty/handoff"),
                qos: QoS::AtLeastOnce,
                retain: false,
                payload: Bytes::copy_from_slice(payload),
                publish_at_ms: None,
                message_expiry_interval: None,
                v5_props: StoredV5Props::default(),
                shared_group: None,
                from_rule: false,
            },
        ));
    }
    assert_eq!(restored.offline_len(), TARGET_OFFLINE_CAP);
    let drained_payloads: Vec<Bytes> = restored
        .drain_offline()
        .into_iter()
        .map(|msg| msg.payload)
        .collect();
    assert_eq!(
        drained_payloads,
        vec![
            Bytes::from_static(b"m2"),
            Bytes::from_static(b"m3"),
            Bytes::from_static(b"m4"),
        ]
    );
    assert_eq!(restored.offline_len(), 0);

    let (rebound, present1, _, evicted1) = target_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-empty-handoff",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(EMPTY_HANDOFF_CONN_SECOND)),
    );
    assert!(present1);
    assert_eq!(evicted1, None);
    assert_eq!(rebound.offline_len(), 0);

    let (taken_over, present2, _, evicted2) = target_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-empty-handoff",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(EMPTY_HANDOFF_CONN_THIRD)),
    );
    assert!(present2);
    assert_eq!(evicted2, Some(EMPTY_HANDOFF_CONN_SECOND));
    assert_eq!(taken_over.id, rebound.id);
    assert_eq!(taken_over.offline_len(), 0);
    assert!(taken_over.drain_offline().is_empty());
}

/// Checks that resuming a session preserves subscriptions and re-registers them on restore.
#[test]
fn tc_061_resume_session_preserves_and_reregisters_subscriptions() {
    let live_manager = SessionManager::new();
    let (session, present, _, _) = live_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-resume-live",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(RESUME_CONN_FIRST)),
    );
    assert!(!present);
    assert_eq!(live_manager.connected_count(), 1);

    let expected_opts = SubscriptionOptions::new(QoS::AtLeastOnce, 1, 1, 2);
    let filter = parse_filter("t");
    live_manager.add_subscription_with_options(
        "tc61-resume-live",
        filter.clone(),
        expected_opts.qos,
        expected_opts.nl,
        expected_opts.rap,
        expected_opts.rh,
    );

    let swept = live_manager.unbind_connection("tc61-resume-live", RESUME_CONN_FIRST);
    assert!(swept.is_empty());
    assert_eq!(live_manager.connected_count(), 0);
    assert!(!*session.connected.read());
    assert!(session.ended_at_ms.read().is_some());

    let (resumed, present2, swept2, evicted2) = live_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-resume-live",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(RESUME_CONN_SECOND)),
    );
    assert!(present2);
    assert!(swept2.is_empty());
    assert_eq!(evicted2, None);
    assert_eq!(resumed.id, session.id);
    assert_eq!(live_manager.connected_count(), 1);
    assert!(*resumed.connected.read());
    assert_eq!(*resumed.ended_at_ms.read(), None);
    assert_eq!(
        resumed.subscriptions.read().get(&filter),
        Some(&expected_opts)
    );
    assert_eq!(
        live_manager.subscription_filters("tc61-resume-live"),
        vec![filter.clone()]
    );

    let (stores, _offline1, subs1) = TempStores::open("resume-subs");
    let src_manager = SessionManager::new();
    src_manager.set_subscription_store(Arc::clone(&subs1));
    let (src_session, _) = src_manager.get_or_create("tc61-resume-disk", false);
    src_manager.bind_session(&src_session, RESUME_CONN_FIRST);
    let disk_opts = SubscriptionOptions::new(QoS::ExactlyOnce, 1, 0, 1);
    src_manager.add_subscription_with_options(
        "tc61-resume-disk",
        filter.clone(),
        disk_opts.qos,
        disk_opts.nl,
        disk_opts.rap,
        disk_opts.rh,
    );
    assert!(src_manager
        .unbind_connection("tc61-resume-disk", RESUME_CONN_FIRST)
        .is_empty());

    let (_offline2, subs2) = stores.reopen();
    let dst_manager = SessionManager::new();
    dst_manager.set_subscription_store(subs2);
    let mut reregistered = Vec::new();
    let stats = dst_manager.restore_durable_subscriptions(|tenant, client_id, sid, rec| {
        reregistered.push((
            tenant.to_string(),
            client_id.to_string(),
            sid,
            rec.filter.clone(),
            SubscriptionOptions::new(rec.qos, rec.no_local, rec.rap, rec.rh),
        ));
    });
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.subscriptions, 1);
    assert_eq!(reregistered.len(), 1);

    let (dst_resumed, dst_present, _, _) = dst_manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-resume-disk",
        false,
        None,
        MQTT_V5_PROTOCOL,
        PERSISTENT_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(RESUME_CONN_RESTART)),
    );
    assert!(dst_present);
    assert_eq!(
        reregistered[0],
        (
            DEFAULT_TENANT_ID.to_string(),
            "tc61-resume-disk".to_string(),
            dst_resumed.id.0,
            filter.clone(),
            disk_opts,
        )
    );
    assert_eq!(
        dst_resumed.subscriptions.read().get(&filter),
        Some(&disk_opts)
    );
}

/// Checks session info defaults, live setting updates, and tenant-scoped info reads.
#[test]
fn tc_061_session_info_reports_defaults_and_config_updates() {
    let manager = SessionManager::new();
    assert!(manager.client_info("tc61-info-absent").is_none());

    let (session, present) = manager.get_or_create("tc61-info-client", false);
    assert!(!present);

    let Some(info) = manager.client_info("tc61-info-client") else {
        panic!("created session must produce client_info");
    };
    assert_eq!(info.client_id, "tc61-info-client");
    assert_eq!(info.tenant_id, DEFAULT_TENANT_ID);
    assert_eq!(info.session_id, session.id.0);
    assert_eq!(info.conn_id, None);
    assert_eq!(info.keepalive_secs, 0);
    assert!(!info.clean_start);
    assert!(info.connected);
    assert_eq!(info.queued, 0);
    assert!(info.subscriptions.is_empty());

    assert_eq!(manager.retry_interval_ms(), DEFAULT_MANAGER_RETRY_MS);
    assert_eq!(manager.await_rel_timeout(), DEFAULT_AWAIT_REL_TIMEOUT);
    assert_eq!(manager.max_subscriptions(), DEFAULT_MANAGER_MAX_SUBS);

    let mut timeout_rx = manager.subscribe_await_rel_timeout();
    assert_eq!(*timeout_rx.borrow(), DEFAULT_AWAIT_REL_TIMEOUT);

    manager.set_retry_interval_ms(UPDATED_RETRY_MS);
    manager.set_await_rel_timeout(DISABLED_AWAIT_REL_TIMEOUT_SECS);
    manager.set_max_subscriptions(UPDATED_MAX_SUBS);
    assert_eq!(manager.retry_interval_ms(), UPDATED_RETRY_MS);
    assert_eq!(manager.await_rel_timeout(), DISABLED_AWAIT_REL_TIMEOUT_SECS);
    assert_eq!(
        *timeout_rx.borrow_and_update(),
        DISABLED_AWAIT_REL_TIMEOUT_SECS
    );
    assert_eq!(manager.max_subscriptions(), UPDATED_MAX_SUBS);

    manager.add_subscription("tc61-info-client", parse_filter("z/topic"), QoS::AtMostOnce);
    manager.add_subscription(
        "tc61-info-client",
        parse_filter("a/topic"),
        QoS::AtLeastOnce,
    );
    assert!(manager.queue_offline(
        "tc61-info-client",
        make_queued("a/topic", QoS::AtLeastOnce, b"queued", None),
    ));

    let Some(updated_info) = manager.client_info("tc61-info-client") else {
        panic!("updated session must produce client_info");
    };
    assert_eq!(updated_info.queued, 1);
    assert_eq!(
        updated_info.subscriptions,
        vec!["a/topic".to_string(), "z/topic".to_string()]
    );

    assert!(manager
        .client_info_in_tenant("tenant-info", "tc61-info-client")
        .is_none());
    let (tenant_session, _) =
        manager.get_or_create_in_tenant("tenant-info", "tc61-info-client", true);
    let Some(tenant_info) = manager.client_info_in_tenant("tenant-info", "tc61-info-client") else {
        panic!("tenant session must produce tenant-scoped client_info");
    };
    assert_eq!(tenant_info.tenant_id, "tenant-info");
    assert_eq!(tenant_info.session_id, tenant_session.id.0);
    assert_ne!(tenant_info.session_id, session.id.0);
    assert!(tenant_info.clean_start);
    assert_eq!(tenant_info.queued, 0);
    assert!(tenant_info.subscriptions.is_empty());
}

/// Checks initial counters, limits, packet identifier, and timestamp on session creation.
#[test]
fn tc_061_session_init_sets_v5_limits_counters_packet_id_and_timestamp() {
    let manager = SessionManager::new();
    let before_ms = now_ms();
    let (session, present, swept, evicted) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-init-client",
        true,
        None,
        MQTT_V5_PROTOCOL,
        ZERO_EXPIRY_SECS,
        INIT_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(INIT_CONN_FIRST)),
    );
    let after_ms = now_ms();

    assert!(!present);
    assert!(swept.is_empty());
    assert_eq!(evicted, None);
    assert!(session.subscriptions.read().is_empty());
    assert_eq!(session.subscriptions.read().len(), 0);
    assert_eq!(manager.max_subscriptions(), DEFAULT_MANAGER_MAX_SUBS);
    assert_eq!(session.inflight_len(), 0);
    assert_eq!(session.inflight_spill_len(), 0);
    assert_eq!(session.inflight_total_len(), 0);
    assert_eq!(session.client_receive_maximum(), INIT_RECEIVE_MAXIMUM);
    assert_eq!(session.max_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert_eq!(
        session.effective_inflight_limit(),
        usize::from(INIT_RECEIVE_MAXIMUM)
    );
    assert_eq!(session.next_packet_id(), QOS1_PACKET_ID);
    assert_eq!(session.next_packet_id(), QOS2_PACKET_ID);
    assert_eq!(manager.retry_interval_ms(), DEFAULT_MANAGER_RETRY_MS);
    assert_eq!(session.offline_len(), 0);
    assert_eq!(session.qos2_inbound_len(), 0);
    assert_eq!(session.awaiting_rel_cnt.load(Ordering::Relaxed), 0);
    assert_eq!(session.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(manager.await_rel_timeout(), DEFAULT_AWAIT_REL_TIMEOUT);
    assert_eq!(session.protocol_version(), MQTT_V5_PROTOCOL);
    assert_eq!(session.session_expiry(), ZERO_EXPIRY_SECS);
    assert!(session.drops_state_at_disconnect());
    assert!(!session.has_will());
    assert_eq!(*session.ended_at_ms.read(), None);

    let Some(created_ms) = *session.connected_at_ms.read() else {
        panic!("new session must record connected_at_ms");
    };
    assert!(created_ms >= before_ms && created_ms <= after_ms);

    let (clamped, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc61-init-clamped",
        true,
        None,
        MQTT_V5_PROTOCOL,
        ZERO_EXPIRY_SECS,
        LARGE_RECEIVE_MAXIMUM,
        UNLIMITED_PACKET_SIZE,
        Some(make_bind_meta(INIT_CONN_SECOND)),
    );
    assert_eq!(clamped.client_receive_maximum(), LARGE_RECEIVE_MAXIMUM);
    assert_eq!(
        clamped.effective_inflight_limit(),
        DEFAULT_MAX_QOS1_INFLIGHT
    );
}

/// Checks that a fresh unallocated offline queue matches an allocated empty queue.
#[test]
fn tc_061_fresh_unallocated_offline_queue_matches_drained_empty_queue() {
    let manager = SessionManager::new();
    assert_eq!(manager.max_offline_queue(), Some(DEFAULT_MAX_OFFLINE_QUEUE));

    let (fresh, _) = manager.get_or_create("tc61-lazy-fresh", false);
    let (built, _) = manager.get_or_create("tc61-lazy-built", false);

    assert!(fresh.offline_queue.read().is_empty());
    assert_eq!(fresh.offline_queue.read().capacity(), 0);
    assert_eq!(fresh.offline_len(), 0);
    assert!(!fresh.has_pending_replay_or_offline());

    assert!(manager.queue_offline(
        "tc61-lazy-built",
        make_queued("lazy/init", QoS::AtLeastOnce, b"probe", None),
    ));
    assert!(built.offline_queue.read().capacity() > 0);
    assert_eq!(built.offline_len(), 1);
    assert!(built.has_pending_replay_or_offline());
    let Some(built_busy_info) = manager.client_info("tc61-lazy-built") else {
        panic!("built session must report client_info");
    };
    assert_eq!(built_busy_info.queued, 1);

    let drained = built.drain_offline();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].payload, Bytes::from_static(b"probe"));
    assert!(built.offline_queue.read().capacity() > 0);

    let Some(fresh_info) = manager.client_info("tc61-lazy-fresh") else {
        panic!("fresh session must report client_info");
    };
    let Some(built_info) = manager.client_info("tc61-lazy-built") else {
        panic!("drained built session must report client_info");
    };

    assert_eq!(fresh.offline_len(), built.offline_len());
    assert_eq!(fresh.offline_len(), 0);
    assert_eq!(fresh_info.queued, built_info.queued);
    assert_eq!(fresh_info.queued, 0);
    assert_eq!(
        fresh.has_pending_replay_or_offline(),
        built.has_pending_replay_or_offline()
    );
    assert!(!fresh.has_pending_replay_or_offline());
    assert!(fresh.drain_offline().is_empty());
    assert!(built.drain_offline().is_empty());
    assert!(fresh.take_offline_retained().is_empty());
    assert!(built.take_offline_retained().is_empty());
}

/// Checks zero initial counters, traffic counter transitions, and static session bounds.
#[test]
fn tc_061_session_stats_start_zero_track_traffic_and_keep_bounds_static() {
    let manager = SessionManager::new();
    let (ephem, _) = manager.get_or_create("tc61-stats-ephem", true);
    let (durable, _) = manager.get_or_create("tc61-stats-durable", false);

    assert!(ephem.clean_start);
    assert!(ephem.drops_state_at_disconnect());
    assert!(!durable.clean_start);
    assert!(!durable.drops_state_at_disconnect());

    let Some(init_info) = manager.client_info("tc61-stats-ephem") else {
        panic!("ephemeral session must report client_info");
    };
    assert_eq!(ephem.subscriptions.read().len(), 0);
    assert_eq!(init_info.subscriptions.len(), 0);
    assert_eq!(ephem.inflight_len(), 0);
    assert_eq!(ephem.inflight_total_len(), 0);
    assert_eq!(ephem.offline_len(), 0);
    assert_eq!(init_info.queued, 0);
    assert_eq!(ephem.qos2_inbound_len(), 0);
    assert_eq!(ephem.awaiting_rel_cnt.load(Ordering::Relaxed), 0);

    assert_eq!(manager.max_subscriptions(), DEFAULT_MANAGER_MAX_SUBS);
    assert_eq!(ephem.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(ephem.max_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert_eq!(manager.max_offline_queue(), Some(DEFAULT_MAX_OFFLINE_QUEUE));

    let sub_filter = parse_filter("stats/sub");
    manager.add_subscription("tc61-stats-ephem", sub_filter.clone(), QoS::AtLeastOnce);
    assert!(ephem.track_inflight(make_inflight(QOS1_PACKET_ID, "stats/qos1", b"in")));
    assert!(manager.queue_offline(
        "tc61-stats-ephem",
        make_queued("stats/queue", QoS::AtLeastOnce, b"out", None),
    ));
    assert!(ephem.store_qos2_inbound(
        QOS2_INBOUND_PACKET_ID,
        Qos2InboundEntry {
            topic: parse_topic("stats/qos2"),
            retain: false,
            arrival_at: Instant::now(),
            payload: Bytes::from_static(b"q2"),
            v5_format: 0,
            v5_expiry: None,
            v5_users: Vec::new(),
        },
    ));

    let Some(active_info) = manager.client_info("tc61-stats-ephem") else {
        panic!("active session must report client_info");
    };
    assert_eq!(ephem.subscriptions.read().len(), 1);
    assert_eq!(active_info.subscriptions.len(), 1);
    assert_eq!(ephem.inflight_len(), 1);
    assert_eq!(ephem.inflight_total_len(), 1);
    assert_eq!(ephem.offline_len(), 1);
    assert_eq!(active_info.queued, 1);
    assert_eq!(ephem.qos2_inbound_len(), 1);
    assert_eq!(ephem.awaiting_rel_cnt.load(Ordering::Relaxed), 1);

    assert_eq!(manager.max_subscriptions(), DEFAULT_MANAGER_MAX_SUBS);
    assert_eq!(ephem.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(ephem.max_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert_eq!(manager.max_offline_queue(), Some(DEFAULT_MAX_OFFLINE_QUEUE));
    assert!(ephem.drops_state_at_disconnect());

    manager.remove_subscription("tc61-stats-ephem", &sub_filter);
    assert!(ephem.ack_inflight(QOS1_PACKET_ID));
    assert_eq!(ephem.drain_offline().len(), 1);
    assert!(ephem.take_qos2_inbound(QOS2_INBOUND_PACKET_ID).is_some());

    let Some(cleared_info) = manager.client_info("tc61-stats-ephem") else {
        panic!("cleared session must report client_info");
    };
    assert_eq!(ephem.subscriptions.read().len(), 0);
    assert_eq!(cleared_info.subscriptions.len(), 0);
    assert_eq!(ephem.inflight_len(), 0);
    assert_eq!(ephem.inflight_total_len(), 0);
    assert_eq!(ephem.offline_len(), 0);
    assert_eq!(cleared_info.queued, 0);
    assert_eq!(ephem.qos2_inbound_len(), 0);
    assert_eq!(ephem.awaiting_rel_cnt.load(Ordering::Relaxed), 0);
}
