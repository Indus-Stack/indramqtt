//! Integration tests for offline queue persistence, in-flight removal, shared
//! group isolation, and session state enumeration in `broker-session`.

use broker_protocol::{QoS, Topic};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, InflightMessage, InflightTrackOutcome, Qos2OutboundEntry,
    QueuedMessage, Session, SessionManager, StoredV5Props, MAX_EXPIRY_SWEEP, SESSION_EXPIRY_NEVER,
};
use broker_storage::OfflineQueueStore;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Batch size for FIFO persistence and restore verification.
const BATCH_MESSAGE_COUNT: usize = 10;
/// Offline queue cap used across queue persistence tests.
const QUEUE_CAP_STANDARD: usize = 100;
/// Small offline queue cap used by expiry cleanup tests.
const QUEUE_CAP_SMALL: usize = 10;
/// Elapsed age in milliseconds guaranteed past `EXPIRED_INTERVAL_SECS`.
const EXPIRED_AGE_MS: u64 = 20_000;
/// Message expiry interval in seconds paired with `EXPIRED_AGE_MS`.
const EXPIRED_INTERVAL_SECS: u32 = 10;
/// Durable session expiry interval in seconds for retained detached sessions.
const DURABLE_EXPIRY_SECS: u32 = 60;
/// Short session expiry interval in seconds for lazy-expiry pruning checks.
const SHORT_EXPIRY_SECS: u32 = 1;
/// Keepalive value in seconds used by synthetic connect bindings.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// Maximum retry count passed to `collect_expired_and_due_retries`.
const TEST_MAX_RETRIES: u8 = 3;
/// Default awaiting-PUBREL timeout in seconds for custom manager instances.
const TEST_AWAIT_REL_TIMEOUT_SECS: u64 = 300;
/// In-flight window cap of three entries for window-plus-spill removal tests.
const WINDOW_CAP_THREE: usize = 3;
/// In-flight window cap of two entries for shared window-plus-spill tests.
const WINDOW_CAP_TWO: usize = 2;
/// In-flight window cap of four entries for three-entry shared removal tests.
const WINDOW_CAP_FOUR: usize = 4;
/// In-flight spill cap of four entries for spill-removal tests.
const SPILL_CAP_FOUR: usize = 4;

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Temporary directory guard that deletes its folder when dropped.
struct TempQueueDir {
    path: PathBuf,
}

impl TempQueueDir {
    fn new(label: &str) -> Self {
        let seq = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "indramqtt-tc047-{label}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempQueueDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn open_offline_store(dir: &Path) -> Arc<OfflineQueueStore> {
    let Ok(store) = OfflineQueueStore::open(dir) else {
        panic!("temporary offline queue store must open");
    };
    Arc::new(store)
}

fn make_topic(raw: &str) -> Topic {
    let Ok(topic) = Topic::new(raw) else {
        panic!("static topic {raw:?} must parse");
    };
    topic
}

fn make_queued(
    topic: &str,
    qos: QoS,
    payload: &[u8],
    publish_at_ms: Option<u64>,
    message_expiry_interval: Option<u32>,
    shared_group: Option<&str>,
) -> QueuedMessage {
    QueuedMessage {
        topic: make_topic(topic),
        qos,
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        publish_at_ms,
        message_expiry_interval,
        v5_props: StoredV5Props::default(),
        shared_group: shared_group.map(Arc::from),
        from_rule: false,
    }
}

fn make_inflight(
    packet_id: u16,
    topic: &str,
    payload: &[u8],
    publish_at_ms: Option<u64>,
    message_expiry_interval: Option<u32>,
) -> InflightMessage {
    InflightMessage {
        packet_id,
        topic: make_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        enqueued_at: Instant::now(),
        publish_at_ms,
        message_expiry_interval,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }
}

fn make_qos2_outbound(packet_id: u16, topic: &str, payload: &[u8]) -> Qos2OutboundEntry {
    Qos2OutboundEntry {
        packet_id,
        topic: make_topic(topic),
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        rec_received: false,
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }
}

fn bind_v5(
    manager: &SessionManager,
    tenant: &str,
    client_id: &str,
    clean_start: bool,
    expiry: u32,
    conn_id: u64,
) -> Arc<Session> {
    let (session, _, _, _) = manager.connect_bind_v5_in_tenant(
        tenant,
        client_id,
        clean_start,
        None,
        5,
        expiry,
        u16::MAX,
        0,
        Some(ConnectBindMeta {
            conn_id,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: TEST_KEEPALIVE_SECS,
            client_alias_max: 0,
            will: None,
        }),
    );
    session
}

/// Enqueueing ten QoS 1 messages under a higher cap preserves count and FIFO order
/// across durable restore, batch reload, and drain.
#[test]
fn tc_047_batch_enqueue_persists_and_drains_in_fifo_order() {
    let dir = TempQueueDir::new("batch-fifo");
    let store = open_offline_store(dir.path());
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_STANDARD));
    manager.set_offline_store(store.clone());

    let (session, present) = manager.get_or_create("batch-client", false);
    assert!(!present, "first session creation must not report present");
    manager.bind_session(&session, 10);
    assert!(manager.unbind_connection("batch-client", 10).is_empty());

    for i in 0..BATCH_MESSAGE_COUNT {
        let topic = format!("topic{i}");
        let payload = format!("msg-{i}");
        assert!(
            manager.queue_offline(
                "batch-client",
                make_queued(
                    &topic,
                    QoS::AtLeastOnce,
                    payload.as_bytes(),
                    None,
                    None,
                    None
                ),
            ),
            "durable enqueue for {topic} must succeed"
        );
    }

    assert_eq!(session.offline_len(), BATCH_MESSAGE_COUNT);
    let (on_disk, torn) = store.load("batch-client");
    assert_eq!(torn, 0);
    assert_eq!(on_disk.len(), BATCH_MESSAGE_COUNT);

    let restored_manager = SessionManager::new_with_limits(Some(QUEUE_CAP_STANDARD));
    restored_manager.set_offline_store(open_offline_store(dir.path()));
    let stats = restored_manager.restore_offline_queues();
    assert_eq!(stats.messages, BATCH_MESSAGE_COUNT);
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.torn, 0);
    assert_eq!(stats.capped_dropped, 0);

    let Some(restored) = restored_manager.get("batch-client") else {
        panic!("restored session must exist after restore_offline_queues");
    };
    assert_eq!(restored.offline_len(), BATCH_MESSAGE_COUNT);

    let drained = restored.drain_offline();
    assert_eq!(drained.len(), BATCH_MESSAGE_COUNT);
    for (i, msg) in drained.iter().enumerate() {
        assert_eq!(msg.topic.as_str(), format!("topic{i}"));
        assert_eq!(msg.qos, QoS::AtLeastOnce);
        assert_eq!(msg.payload, Bytes::from(format!("msg-{i}")));
    }
    assert_eq!(restored.offline_len(), 0);
    assert!(store.load("batch-client").0.is_empty());

    // Direct batch insert via push_restored_with_limit keeps all ten messages in order.
    let (batch_target, _) = restored_manager.get_or_create("batch-direct", false);
    let batch: Vec<QueuedMessage> = (0..BATCH_MESSAGE_COUNT)
        .map(|i| {
            make_queued(
                &format!("topic{i}"),
                QoS::AtLeastOnce,
                format!("direct-{i}").as_bytes(),
                None,
                None,
                None,
            )
        })
        .collect();
    let dropped = batch_target.push_restored_with_limit(batch, Some(QUEUE_CAP_STANDARD));
    assert_eq!(dropped, 0);
    assert_eq!(batch_target.offline_len(), BATCH_MESSAGE_COUNT);

    let direct_drained = batch_target.drain_offline();
    assert_eq!(direct_drained.len(), BATCH_MESSAGE_COUNT);
    for (i, msg) in direct_drained.iter().enumerate() {
        assert_eq!(msg.topic.as_str(), format!("topic{i}"));
        assert_eq!(msg.qos, QoS::AtLeastOnce);
        assert_eq!(msg.payload, Bytes::from(format!("direct-{i}")));
    }
}

/// Cleanup drops expired QoS 0 and QoS 1 queued and in-flight entries while keeping
/// valid entries and empty or cleared clients intact.
#[test]
fn tc_047_expiry_sweep_drops_stale_queued_and_inflight_entries() {
    let dir = TempQueueDir::new("expiry-sweep");
    let store = open_offline_store(dir.path());
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_SMALL));
    manager.set_offline_store(store.clone());

    // Cleared and empty clients produce no entries.
    let _ = manager.get_or_create("removed", false);
    assert!(manager.queue_offline(
        "removed",
        make_queued("removed-topic", QoS::AtLeastOnce, b"gone", None, None, None),
    ));
    let (cleared_removed, present) = manager.get_or_create("removed", true);
    assert!(!present);
    assert_eq!(cleared_removed.offline_len(), 0);
    assert!(store.load("removed").0.is_empty());

    let (empty_session, _) = manager.get_or_create("empty", false);
    assert!(empty_session.drain_offline().is_empty());

    // Mixed expired and non-expired QoS 1 and QoS 0 messages on one durable client.
    let (client1, _) = manager.get_or_create("client1", false);
    let expired_ts = now_ms().saturating_sub(EXPIRED_AGE_MS);
    assert!(manager.queue_offline(
        "client1",
        make_queued(
            "expired-q1-a",
            QoS::AtLeastOnce,
            b"exp1",
            Some(expired_ts),
            Some(EXPIRED_INTERVAL_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        make_queued(
            "expired-q1-b",
            QoS::AtLeastOnce,
            b"exp2",
            Some(expired_ts),
            Some(EXPIRED_INTERVAL_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        make_queued("topic2", QoS::AtLeastOnce, b"keep-q1", None, None, None),
    ));
    assert!(manager.queue_offline(
        "client1",
        make_queued(
            "expired-q0",
            QoS::AtMostOnce,
            b"exp0",
            Some(expired_ts),
            Some(EXPIRED_INTERVAL_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        make_queued("topic2", QoS::AtMostOnce, b"keep-q0", None, None, None),
    ));
    assert_eq!(client1.offline_len(), 5);
    assert_eq!(store.load("client1").0.len(), 5);

    let drained = client1.drain_offline();
    assert_eq!(drained.len(), 2);
    assert_eq!(drained[0].topic.as_str(), "topic2");
    assert_eq!(drained[0].qos, QoS::AtLeastOnce);
    assert_eq!(drained[0].payload, Bytes::from_static(b"keep-q1"));
    assert_eq!(drained[1].topic.as_str(), "topic2");
    assert_eq!(drained[1].qos, QoS::AtMostOnce);
    assert_eq!(drained[1].payload, Bytes::from_static(b"keep-q0"));
    assert_eq!(client1.offline_len(), 0);
    assert!(store.load("client1").0.is_empty());

    // Production replay path removes the durable file when all entries expire.
    let (expired_only, _) = manager.get_or_create("expired-only", false);
    assert!(manager.queue_offline(
        "expired-only",
        make_queued(
            "stale-a",
            QoS::AtLeastOnce,
            b"stale",
            Some(expired_ts),
            Some(EXPIRED_INTERVAL_SECS),
            None,
        ),
    ));
    assert_eq!(store.load("expired-only").0.len(), 1);
    let retained = expired_only.take_offline_retained();
    assert_eq!(retained.len(), 1);
    assert!(retained[0].is_expired());
    expired_only.confirm_offline_consumed(Vec::new());
    assert_eq!(expired_only.offline_len(), 0);
    assert!(store.load("expired-only").0.is_empty());

    // In-flight expiry sweep drops only expired QoS 1 entries and retains valid ones.
    assert!(client1.track_inflight(make_inflight(
        11,
        "expired-inflight",
        b"stale-inflight",
        Some(expired_ts),
        Some(EXPIRED_INTERVAL_SECS),
    )));
    assert!(client1.track_inflight(make_inflight(12, "topic2", b"live-inflight", None, None)));
    let (expired_topics, due_qos1, due_qos2_pub, due_qos2_rel) =
        client1.collect_expired_and_due_retries(now_ms(), 0, TEST_MAX_RETRIES);
    assert_eq!(expired_topics, vec![(make_topic("expired-inflight"), 1u8)]);
    assert!(due_qos1.is_empty());
    assert!(due_qos2_pub.is_empty());
    assert!(due_qos2_rel.is_empty());
    assert_eq!(client1.inflight_len(), 1);
    let remaining_inflight = client1.inflight_snapshot();
    assert_eq!(remaining_inflight.len(), 1);
    assert_eq!(remaining_inflight[0].packet_id, 12);
    assert_eq!(remaining_inflight[0].topic.as_str(), "topic2");
}

/// Clearing one client's mixed QoS 0 and QoS 1 queue empties that client in memory
/// and on disk without touching another client's queue.
#[test]
fn tc_047_clearing_one_client_queue_preserves_peer_queue() {
    let dir = TempQueueDir::new("clear-peer");
    let store = open_offline_store(dir.path());
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_STANDARD));
    manager.set_offline_store(store.clone());

    let (client1, _) = manager.get_or_create("client1", false);
    let (client2, _) = manager.get_or_create("client2", false);
    let (client3, _) = manager.get_or_create("client3", false);

    for i in 0..5u8 {
        assert!(manager.queue_offline(
            "client1",
            make_queued("c1/q1", QoS::AtLeastOnce, &[i], None, None, None),
        ));
    }
    assert!(manager.queue_offline(
        "client1",
        make_queued("c1/q0", QoS::AtMostOnce, b"q0", None, None, None),
    ));
    assert!(manager.queue_offline(
        "client2",
        make_queued("c2/q1", QoS::AtLeastOnce, b"peer-keep", None, None, None),
    ));
    assert!(manager.queue_offline(
        "client3",
        make_queued("c3/q1", QoS::AtLeastOnce, b"drain-clear", None, None, None),
    ));

    assert_eq!(client1.offline_len(), 6);
    assert_eq!(client2.offline_len(), 1);
    assert_eq!(client3.offline_len(), 1);
    assert_eq!(store.load("client1").0.len(), 6);
    assert_eq!(store.load("client2").0.len(), 1);
    assert_eq!(store.load("client3").0.len(), 1);

    // Clean-start replacement clears client1 in memory and removes its disk queue.
    let (fresh_client1, present) = manager.get_or_create("client1", true);
    assert!(!present);
    assert_ne!(fresh_client1.id, client1.id);
    assert_eq!(fresh_client1.offline_len(), 0);
    assert!(fresh_client1.drain_offline().is_empty());
    assert!(store.load("client1").0.is_empty());

    // Draining clears client3 in memory and removes its disk queue.
    let drained_c3 = client3.drain_offline();
    assert_eq!(drained_c3.len(), 1);
    assert_eq!(client3.offline_len(), 0);
    assert!(store.load("client3").0.is_empty());

    // client2 stays untouched in memory and survives restart from disk.
    assert_eq!(client2.offline_len(), 1);
    assert_eq!(store.load("client2").0.len(), 1);

    let reopened = SessionManager::new_with_limits(Some(QUEUE_CAP_STANDARD));
    reopened.set_offline_store(open_offline_store(dir.path()));
    let stats = reopened.restore_offline_queues();
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.messages, 1);
    assert!(reopened.get("client1").is_none());
    assert!(reopened.get("client3").is_none());
    let Some(restored_c2) = reopened.get("client2") else {
        panic!("client2 must restore intact after peer clears");
    };
    let drained_c2 = restored_c2.drain_offline();
    assert_eq!(drained_c2.len(), 1);
    assert_eq!(drained_c2[0].topic.as_str(), "c2/q1");
    assert_eq!(drained_c2[0].qos, QoS::AtLeastOnce);
    assert_eq!(drained_c2[0].payload, Bytes::from_static(b"peer-keep"));
}

/// Ordinary messages and shared-group messages stay isolated when a session client ID
/// equals a shared subscription group name.
#[test]
fn tc_047_matching_client_and_shared_group_names_stay_isolated() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("same-id", false);

    assert!(session.push_offline(make_queued(
        "not_shared",
        QoS::AtLeastOnce,
        b"plain-q1",
        None,
        None,
        None,
    )));
    assert!(session.push_offline(make_queued(
        "not_shared",
        QoS::AtMostOnce,
        b"plain-q0",
        None,
        None,
        None,
    )));
    assert!(session.push_offline(make_queued(
        "shared",
        QoS::AtLeastOnce,
        b"shared-q1",
        None,
        None,
        Some("same-id"),
    )));
    assert!(session.push_offline(make_queued(
        "shared",
        QoS::AtMostOnce,
        b"shared-q0",
        None,
        None,
        Some("same-id"),
    )));

    assert!(session.track_inflight(make_inflight(
        1,
        "not_shared",
        b"plain-inflight",
        None,
        None,
    )));
    assert!(session.track_inflight(make_inflight(2, "shared", b"shared-inflight", None, None,)));
    session.record_shared_inflight(2, Arc::from("same-id"));

    let extracted = session.take_shared_unacked(|group| group == "same-id");
    assert_eq!(extracted.len(), 3);
    assert_eq!(extracted[0].0.as_ref(), "same-id");
    assert_eq!(extracted[0].1.as_str(), "shared");
    assert_eq!(extracted[0].2, QoS::AtLeastOnce);
    assert_eq!(extracted[0].4, Bytes::from_static(b"shared-inflight"));
    assert_eq!(extracted[1].0.as_ref(), "same-id");
    assert_eq!(extracted[1].1.as_str(), "shared");
    assert_eq!(extracted[1].2, QoS::AtLeastOnce);
    assert_eq!(extracted[1].4, Bytes::from_static(b"shared-q1"));
    assert_eq!(extracted[2].0.as_ref(), "same-id");
    assert_eq!(extracted[2].1.as_str(), "shared");
    assert_eq!(extracted[2].2, QoS::AtMostOnce);
    assert_eq!(extracted[2].4, Bytes::from_static(b"shared-q0"));

    // Ordinary in-flight and queued entries stay untouched.
    assert_eq!(session.inflight_len(), 1);
    let inflight = session.inflight_snapshot();
    assert_eq!(inflight[0].packet_id, 1);
    assert_eq!(inflight[0].topic.as_str(), "not_shared");
    assert_eq!(inflight[0].payload, Bytes::from_static(b"plain-inflight"));

    assert!(session.take_shared_unacked(|_| true).is_empty());

    assert_eq!(session.offline_len(), 2);
    let remaining = session.drain_offline();
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0].topic.as_str(), "not_shared");
    assert_eq!(remaining[0].qos, QoS::AtLeastOnce);
    assert_eq!(remaining[0].payload, Bytes::from_static(b"plain-q1"));
    assert_eq!(remaining[1].topic.as_str(), "not_shared");
    assert_eq!(remaining[1].qos, QoS::AtMostOnce);
    assert_eq!(remaining[1].payload, Bytes::from_static(b"plain-q0"));
}

/// Removing one tracked in-flight packet returns that entry and keeps remaining QoS 1
/// and QoS 2 entries in order.
#[test]
fn tc_047_ack_inflight_packet_keeps_remaining_entries_in_order() {
    let manager = SessionManager::new_with_all_limits(
        Some(QUEUE_CAP_STANDARD),
        WINDOW_CAP_THREE,
        SPILL_CAP_FOUR,
        TEST_AWAIT_REL_TIMEOUT_SECS,
    );
    let (session, _) = manager.get_or_create("inflight-remove", false);

    assert!(session.track_inflight(make_inflight(2, "topic", b"pub-0", None, None)));
    assert!(session.track_inflight(make_inflight(3, "topic", b"pub-1", None, None)));
    assert!(session.track_inflight(make_inflight(4, "topic", b"pub-2", None, None)));
    let spill_outcome =
        session.track_inflight_or_spill(make_inflight(5, "topic", b"pub-3", None, None));
    assert_eq!(spill_outcome, InflightTrackOutcome::Spilled);
    assert_eq!(session.inflight_len(), 3);
    assert_eq!(session.inflight_spill_len(), 1);
    assert_eq!(session.inflight_total_len(), 4);

    let Some(removed_spill) = session.ack_inflight_timed(5) else {
        panic!("ack_inflight_timed must remove spilled packet 5");
    };
    assert_eq!(removed_spill.packet_id, 5);
    assert_eq!(removed_spill.payload, Bytes::from_static(b"pub-3"));
    assert_eq!(session.inflight_spill_len(), 0);
    assert!(!session.has_spill());
    assert!(!session.has_qos1_inflight(5));

    let Some(removed_window) = session.ack_inflight_timed(4) else {
        panic!("ack_inflight_timed must remove window packet 4");
    };
    assert_eq!(removed_window.packet_id, 4);
    assert_eq!(removed_window.payload, Bytes::from_static(b"pub-2"));
    assert!(!session.has_qos1_inflight(4));
    assert!(session.has_qos1_inflight(2));
    assert!(session.has_qos1_inflight(3));
    assert_eq!(session.inflight_len(), 2);
    assert_eq!(session.inflight_total_len(), 2);

    let snapshot = session.inflight_snapshot();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].packet_id, 2);
    assert_eq!(snapshot[0].payload, Bytes::from_static(b"pub-0"));
    assert_eq!(snapshot[1].packet_id, 3);
    assert_eq!(snapshot[1].payload, Bytes::from_static(b"pub-1"));

    // QoS 2 outbound removal deletes only the matched packet ID.
    assert!(session.track_qos2_outbound(make_qos2_outbound(20, "q2/a", b"q2-0")));
    assert!(session.track_qos2_outbound(make_qos2_outbound(21, "q2/b", b"q2-1")));
    assert!(session.ack_qos2_pubcomp(21));
    assert!(!session.has_qos2_outbound(21));
    assert!(session.has_qos2_outbound(20));
    assert_eq!(session.qos2_outbound_len(), 1);
    let q2_remaining = session.qos2_outbound_snapshot();
    assert_eq!(q2_remaining.len(), 1);
    assert_eq!(q2_remaining[0].packet_id, 20);
}

/// Removing an absent packet ID returns no entry and leaves offline queue and tracked
/// in-flight entries intact.
#[test]
fn tc_047_ack_absent_packet_preserves_queued_and_inflight_entries() {
    let dir = TempQueueDir::new("remove-absent");
    let store = open_offline_store(dir.path());
    let manager = SessionManager::new_with_limits(Some(QUEUE_CAP_STANDARD));
    manager.set_offline_store(store.clone());

    let (session, _) = manager.get_or_create("queue-only", false);
    for i in 0..3u8 {
        assert!(manager.queue_offline(
            "queue-only",
            make_queued(
                "topic",
                QoS::AtLeastOnce,
                format!("q-{i}").as_bytes(),
                None,
                None,
                None,
            ),
        ));
    }

    assert!(!session.ack_inflight(1));
    assert!(session.ack_inflight_timed(1).is_none());
    assert!(!session.ack_qos2_pubcomp(1));
    assert_eq!(session.offline_len(), 3);
    assert_eq!(store.load("queue-only").0.len(), 3);
    assert_eq!(session.inflight_len(), 0);

    let drained = session.drain_offline();
    assert_eq!(drained.len(), 3);
    assert_eq!(drained[0].payload, Bytes::from_static(b"q-0"));
    assert_eq!(drained[1].payload, Bytes::from_static(b"q-1"));
    assert_eq!(drained[2].payload, Bytes::from_static(b"q-2"));

    // Absent packet ID with live QoS 1 and QoS 2 entries tracked leaves all entries intact.
    assert!(session.track_inflight(make_inflight(2, "topic", b"live-2", None, None)));
    assert!(session.track_inflight(make_inflight(3, "topic", b"live-3", None, None)));
    assert!(session.track_qos2_outbound(make_qos2_outbound(10, "topic", b"q2-10")));

    assert!(!session.ack_inflight(99));
    assert!(session.ack_inflight_timed(99).is_none());
    assert!(!session.ack_qos2_pubcomp(99));

    let inflight_ids: Vec<u16> = session
        .inflight_snapshot()
        .into_iter()
        .map(|entry| entry.packet_id)
        .collect();
    assert_eq!(inflight_ids, vec![2, 3]);
    let q2_ids: Vec<u16> = session
        .qos2_outbound_snapshot()
        .into_iter()
        .map(|entry| entry.packet_id)
        .collect();
    assert_eq!(q2_ids, vec![10]);
}

/// Removing a shared-group in-flight entry deletes that entry and clears its shared
/// group tag while keeping the remaining shared entries extractable.
#[test]
fn tc_047_ack_shared_inflight_entry_clears_group_tag_and_keeps_peers() {
    let manager = SessionManager::new_with_all_limits(
        Some(QUEUE_CAP_STANDARD),
        WINDOW_CAP_TWO,
        SPILL_CAP_FOUR,
        TEST_AWAIT_REL_TIMEOUT_SECS,
    );
    let (session, _) = manager.get_or_create("shared-worker-1", false);

    // Track 2 shared entries in window and 1 in spill.
    assert_eq!(
        session.track_inflight_or_spill(make_inflight(1, "topic", b"s-0", None, None)),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        session.track_inflight_or_spill(make_inflight(2, "topic", b"s-1", None, None)),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        session.track_inflight_or_spill(make_inflight(3, "topic", b"s-2", None, None)),
        InflightTrackOutcome::Spilled
    );
    for pid in [1u16, 2, 3] {
        session.record_shared_inflight(pid, Arc::from("group/topic"));
    }
    assert_eq!(session.inflight_total_len(), 3);

    // Acknowledge spilled packet 3 and window packet 1, then reuse both IDs for ordinary entries.
    let Some(acked_spill) = session.ack_inflight_timed(3) else {
        panic!("ack_inflight_timed must remove spilled shared packet 3");
    };
    assert_eq!(acked_spill.payload, Bytes::from_static(b"s-2"));
    assert_eq!(session.inflight_total_len(), 2);

    let Some(acked_window) = session.ack_inflight_timed(1) else {
        panic!("ack_inflight_timed must remove window shared packet 1");
    };
    assert_eq!(acked_window.payload, Bytes::from_static(b"s-0"));
    assert_eq!(session.inflight_total_len(), 1);

    assert_eq!(
        session.track_inflight_or_spill(make_inflight(3, "ordinary", b"ord-3", None, None)),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        session.track_inflight_or_spill(make_inflight(1, "ordinary", b"ord-1", None, None)),
        InflightTrackOutcome::Spilled
    );

    // Unacked shared packet 2 extracts while reused ordinary IDs 3 and 1 stay intact.
    let extracted = session.take_shared_unacked(|group| group == "group/topic");
    assert_eq!(extracted.len(), 1);
    assert_eq!(extracted[0].0.as_ref(), "group/topic");
    assert_eq!(extracted[0].4, Bytes::from_static(b"s-1"));

    let remaining_ids: Vec<(u16, Bytes)> = session
        .inflight_snapshot()
        .into_iter()
        .chain(session.inflight_spill_snapshot())
        .map(|entry| (entry.packet_id, entry.payload))
        .collect();
    assert_eq!(
        remaining_ids,
        vec![
            (3, Bytes::from_static(b"ord-3")),
            (1, Bytes::from_static(b"ord-1")),
        ]
    );

    // Removing one of three shared entries leaves the other two intact in FIFO order.
    let manager2 = SessionManager::new_with_all_limits(
        Some(QUEUE_CAP_STANDARD),
        WINDOW_CAP_FOUR,
        SPILL_CAP_FOUR,
        TEST_AWAIT_REL_TIMEOUT_SECS,
    );
    let (session2, _) = manager2.get_or_create("shared-worker-2", false);
    for (idx, pid) in [10u16, 11, 12].into_iter().enumerate() {
        assert!(session2.track_inflight(make_inflight(
            pid,
            "topic",
            format!("m-{idx}").as_bytes(),
            None,
            None,
        )));
        session2.record_shared_inflight(pid, Arc::from("group/topic"));
    }
    let Some(removed) = session2.ack_inflight_timed(12) else {
        panic!("ack_inflight_timed must remove shared packet 12");
    };
    assert_eq!(removed.payload, Bytes::from_static(b"m-2"));
    assert_eq!(session2.inflight_len(), 2);

    let peers = session2.take_shared_unacked(|group| group == "group/topic");
    assert_eq!(peers.len(), 2);
    assert_eq!(peers[0].4, Bytes::from_static(b"m-0"));
    assert_eq!(peers[1].4, Bytes::from_static(b"m-1"));
    assert_eq!(session2.inflight_len(), 0);
}

/// Disconnecting one of two connected durable sessions leaves only the detached client
/// in disconnected queries while keeping the connected client active.
#[test]
fn tc_047_detached_session_query_excludes_connected_peer() {
    let manager = SessionManager::new();
    let _c1 = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "client1",
        false,
        SESSION_EXPIRY_NEVER,
        101,
    );
    let _c2 = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "client2",
        false,
        SESSION_EXPIRY_NEVER,
        102,
    );
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(manager.session_count(), 2);

    let swept = manager.unbind_connection("client2", 102);
    assert!(swept.is_empty());

    let mut disconnected: Vec<String> = manager
        .all_sessions()
        .into_iter()
        .filter(|session| !*session.connected.read())
        .map(|session| session.client_id.clone())
        .collect();
    disconnected.sort();
    assert_eq!(disconnected, vec!["client2".to_string()]);

    assert_eq!(manager.active_client_ids(), vec!["client1".to_string()]);
    assert_eq!(manager.connected_count(), 1);
    assert_eq!(manager.session_count(), 2);

    let connected_list: Vec<String> = manager
        .connected_sessions()
        .into_iter()
        .map(|(_, session)| session.client_id.clone())
        .collect();
    assert_eq!(connected_list, vec!["client1".to_string()]);

    let Some(info1) = manager.client_info("client1") else {
        panic!("client1 info must exist");
    };
    assert!(info1.connected);
    assert_eq!(info1.conn_id, Some(101));

    let Some(info2) = manager.client_info("client2") else {
        panic!("client2 info must exist while retained");
    };
    assert!(!info2.connected);
    assert_eq!(info2.conn_id, None);
}

/// Detached durable sessions stay discoverable as disconnected across unbind and
/// offline restore while unbind removes expiry-zero sessions immediately.
#[test]
fn tc_047_detached_durable_sessions_remain_discoverable_after_unbind() {
    let dir = TempQueueDir::new("detached-durable");
    let store = open_offline_store(dir.path());
    let manager = SessionManager::new();
    manager.set_offline_store(store);

    let _v5_durable = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "client1",
        false,
        SESSION_EXPIRY_NEVER,
        201,
    );
    let (v4_durable, _) = manager.get_or_create("v4-durable", false);
    manager.bind_session(&v4_durable, 202);
    let _ephemeral = bind_v5(&manager, DEFAULT_TENANT_ID, "ephemeral", true, 0, 203);

    assert_eq!(manager.connected_count(), 3);
    assert!(manager.unbind_connection("client1", 201).is_empty());
    assert!(manager.unbind_connection("v4-durable", 202).is_empty());
    assert!(manager.unbind_connection("ephemeral", 203).is_empty());

    assert_eq!(manager.connected_count(), 0);
    assert!(manager.active_client_ids().is_empty());
    assert!(manager.active_sessions().is_empty());
    assert_eq!(
        manager.live_connection_count_in_tenant(DEFAULT_TENANT_ID),
        0
    );
    assert_eq!(manager.session_count_in_tenant(DEFAULT_TENANT_ID), 2);
    assert!(manager.get("ephemeral").is_none());

    let now = now_ms();
    let mut disconnected: Vec<String> = manager
        .all_sessions()
        .into_iter()
        .filter(|session| {
            !*session.connected.read()
                && session.conn_id.read().is_none()
                && !session.session_expired(now)
        })
        .map(|session| session.client_id.clone())
        .collect();
    disconnected.sort();
    assert_eq!(
        disconnected,
        vec!["client1".to_string(), "v4-durable".to_string()]
    );

    // Durable session restored from disk starts disconnected.
    assert!(manager.queue_offline(
        "client1",
        make_queued("offline/t", QoS::AtLeastOnce, b"pending", None, None, None),
    ));
    let fresh = SessionManager::new();
    fresh.set_offline_store(open_offline_store(dir.path()));
    let stats = fresh.restore_offline_queues();
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.messages, 1);
    assert_eq!(fresh.connected_count(), 0);
    assert!(fresh.active_client_ids().is_empty());
    let restored_detached: Vec<String> = fresh
        .all_sessions()
        .into_iter()
        .filter(|session| !*session.connected.read())
        .map(|session| session.client_id.clone())
        .collect();
    assert_eq!(restored_detached, vec!["client1".to_string()]);
}

/// Global session enumeration returns connected, retained detached durable, and
/// unpruned lazy-expired sessions across tenants while omitting dropped expiry-zero
/// sessions.
#[test]
fn tc_047_session_listing_returns_connected_and_retained_detached_clients() {
    let manager = SessionManager::new();

    // Unbind removes expiry-zero sessions immediately without tombstones.
    let _c1 = bind_v5(&manager, DEFAULT_TENANT_ID, "client1-zero", true, 0, 301);
    assert!(manager.unbind_connection("client1-zero", 301).is_empty());
    assert!(manager.get("client1-zero").is_none());

    // Connected expiry-zero session stays listed.
    let _c2 = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "client2-connected",
        true,
        0,
        302,
    );

    // Detached durable session stays listed.
    let _c3 = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "client3-durable",
        false,
        DURABLE_EXPIRY_SECS,
        303,
    );
    assert!(manager.unbind_connection("client3-durable", 303).is_empty());

    // Detached lazily-expired session stays listed until prune_expired_bounded runs.
    let c4 = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "client4-lazy-expired",
        false,
        SHORT_EXPIRY_SECS,
        304,
    );
    assert!(manager
        .unbind_connection("client4-lazy-expired", 304)
        .is_empty());
    *c4.ended_at_ms.write() = Some(0);
    assert!(c4.session_expired(now_ms()));

    // Detached durable session in a non-default tenant also appears in all_sessions.
    let _c5 = bind_v5(
        &manager,
        "tenant-b",
        "client5-tenant-b",
        false,
        DURABLE_EXPIRY_SECS,
        305,
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-b", "client5-tenant-b", 305)
        .is_empty());

    let mut listed: Vec<(String, String, bool)> = manager
        .all_sessions()
        .into_iter()
        .map(|session| {
            (
                session.tenant_id.read().clone(),
                session.client_id.clone(),
                *session.connected.read(),
            )
        })
        .collect();
    listed.sort();
    assert_eq!(
        listed,
        vec![
            (
                DEFAULT_TENANT_ID.to_string(),
                "client2-connected".to_string(),
                true,
            ),
            (
                DEFAULT_TENANT_ID.to_string(),
                "client3-durable".to_string(),
                false,
            ),
            (
                DEFAULT_TENANT_ID.to_string(),
                "client4-lazy-expired".to_string(),
                false,
            ),
            (
                "tenant-b".to_string(),
                "client5-tenant-b".to_string(),
                false,
            ),
        ]
    );
    assert_eq!(manager.session_count(), 4);
    assert_eq!(manager.session_count_in_tenant(DEFAULT_TENANT_ID), 3);
    assert_eq!(manager.session_count_in_tenant("tenant-b"), 1);
    assert_eq!(
        manager.active_client_ids(),
        vec!["client2-connected".to_string()]
    );
    assert_eq!(manager.connected_count(), 1);

    let reaped = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(reaped, vec![("client4-lazy-expired".to_string(), vec![])]);
    assert_eq!(manager.session_count(), 3);
    assert!(manager.get("client4-lazy-expired").is_none());
}
