//! Session-layer tests for offline queues, expiry cleanup, shared tags, and inflight replay.
//!
//! Each test calls public `Session`, `SessionManager`, and `OfflineQueueStore` methods directly.

use broker_protocol::{QoS, Topic};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, InflightMessage, InflightTrackOutcome, PendingReplayItem, Qos2OutboundEntry,
    QueuedMessage, SessionManager, StoredV5Props,
};
use broker_storage::OfflineQueueStore;
use bytes::Bytes;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// Message age in milliseconds that exceeds `SHORT_EXPIRY_SECS` for deterministic expiry checks.
const EXPIRED_AGE_MS: u64 = 60_000;
/// Short MQTT 5.0 expiry interval in seconds that marks stale test entries expired.
const SHORT_EXPIRY_SECS: u32 = 10;
/// Long MQTT 5.0 expiry interval in seconds that keeps valid test entries active.
const LONG_EXPIRY_SECS: u32 = 3_600;
/// Zero retry interval that disables retry collection during pure expiry sweeps.
const ZERO_RETRY_INTERVAL_MS: u64 = 0;
/// Zero maximum retry count paired with `ZERO_RETRY_INTERVAL_MS` during expiry sweeps.
const ZERO_MAX_RETRIES: u8 = 0;
/// Count of QoS 1 messages buffered before clearing a mixed client queue.
const MIXED_CLEAR_QOS1_COUNT: usize = 5;
/// Count of buffered messages placed in a client queue before absent-packet removal checks.
const ABSENT_REMOVE_QUEUE_COUNT: usize = 3;
/// Single-slot inflight window bound for exercising spill promotion and replay ordering.
const SINGLE_SLOT_WINDOW: usize = 1;
/// Two-slot window or live queue bound for overflow and spill checks.
const TWO_SLOT_WINDOW: usize = 2;
/// Three-slot inflight window bound for tail removal and order checks.
const THREE_SLOT_WINDOW: usize = 3;
/// Configured offline queue cap used to verify manager limit storage and enqueue.
const MANAGER_QUEUE_LIMIT: usize = 1_000;
/// Connection identifier bound to an ephemeral session before disconnect cleanup.
const EPHEMERAL_CONN_ID: u64 = 77;
/// Monotonic suffix counter that keeps temporary store directories unique across parallel tests.
static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempStoreDir {
    path: PathBuf,
}

impl TempStoreDir {
    fn open(tag: &str) -> (Self, Arc<OfflineQueueStore>) {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "indra-tc046-{tag}-{}-{}-{seq}",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&path);
        let store = match OfflineQueueStore::open(&path) {
            Ok(store) => Arc::new(store),
            Err(err) => panic!("temporary offline store {path:?} must open: {err}"),
        };
        (Self { path }, store)
    }

    fn reopen(&self) -> Arc<OfflineQueueStore> {
        match OfflineQueueStore::open(&self.path) {
            Ok(store) => Arc::new(store),
            Err(err) => panic!("temporary offline store {:?} must reopen: {err}", self.path),
        }
    }
}

impl Drop for TempStoreDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn parse_topic(name: &str) -> Topic {
    match Topic::new(name) {
        Ok(topic) => topic,
        Err(err) => panic!("test topic {name:?} must parse: {err}"),
    }
}

fn queued_msg(
    topic: &str,
    qos: QoS,
    payload: &'static [u8],
    publish_at_ms: Option<u64>,
    message_expiry_interval: Option<u32>,
    shared_group: Option<&str>,
) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos,
        retain: false,
        payload: Bytes::from_static(payload),
        publish_at_ms,
        message_expiry_interval,
        v5_props: StoredV5Props::default(),
        shared_group: shared_group.map(Arc::from),
        from_rule: false,
    }
}

fn inflight_msg(
    packet_id: u16,
    topic: &str,
    payload: &'static [u8],
    publish_at_ms: Option<u64>,
    message_expiry_interval: Option<u32>,
) -> InflightMessage {
    InflightMessage {
        packet_id,
        topic: parse_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(payload),
        enqueued_at: Instant::now(),
        publish_at_ms,
        message_expiry_interval,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }
}

fn qos2_outbound_msg(packet_id: u16, topic: &str, payload: &'static [u8]) -> Qos2OutboundEntry {
    Qos2OutboundEntry {
        packet_id,
        topic: parse_topic(topic),
        retain: false,
        payload: Bytes::from_static(payload),
        rec_received: false,
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }
}

/// Expiry cleanup drops stale queued and inflight entries while keeping valid entries and empty clients intact.
#[test]
fn tc_046_cleanup_drops_expired_queued_and_inflight_entries() {
    let manager = SessionManager::new();
    let now = now_ms();
    let stale_ts = now.saturating_sub(EXPIRED_AGE_MS);

    let (removed, _) = manager.get_or_create("removed", false);
    assert!(manager.queue_offline(
        "removed",
        queued_msg("stale/removed", QoS::AtLeastOnce, b"drop", None, None, None),
    ));
    assert_eq!(removed.offline_len(), 1);
    let (removed_fresh, resumed) = manager.get_or_create("removed", true);
    assert!(!resumed);
    assert_eq!(removed_fresh.offline_len(), 0);
    assert!(removed_fresh.drain_offline().is_empty());

    let (empty, _) = manager.get_or_create("empty", false);
    assert!(empty.drain_offline().is_empty());

    let (client1, _) = manager.get_or_create("client1", false);
    assert!(manager.queue_offline(
        "client1",
        queued_msg(
            "topic",
            QoS::AtLeastOnce,
            b"expired-q1-a",
            Some(stale_ts),
            Some(SHORT_EXPIRY_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        queued_msg(
            "topic",
            QoS::AtLeastOnce,
            b"expired-q1-b",
            Some(stale_ts),
            Some(SHORT_EXPIRY_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        queued_msg(
            "topic2",
            QoS::AtLeastOnce,
            b"live-q1",
            Some(now),
            Some(LONG_EXPIRY_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        queued_msg(
            "topic",
            QoS::AtMostOnce,
            b"expired-q0",
            Some(stale_ts),
            Some(SHORT_EXPIRY_SECS),
            None,
        ),
    ));
    assert!(manager.queue_offline(
        "client1",
        queued_msg("topic2", QoS::AtMostOnce, b"live-q0", Some(now), None, None),
    ));
    assert_eq!(client1.offline_len(), 5);

    let surviving = client1.drain_offline();
    assert_eq!(surviving.len(), 2);
    assert_eq!(surviving[0].topic.as_str(), "topic2");
    assert_eq!(surviving[0].qos, QoS::AtLeastOnce);
    assert_eq!(surviving[0].payload, Bytes::from_static(b"live-q1"));
    assert_eq!(surviving[1].topic.as_str(), "topic2");
    assert_eq!(surviving[1].qos, QoS::AtMostOnce);
    assert_eq!(surviving[1].payload, Bytes::from_static(b"live-q0"));
    assert_eq!(client1.offline_len(), 0);

    assert!(client1.track_inflight(inflight_msg(
        1,
        "inflight/stale",
        b"stale-in",
        Some(stale_ts),
        Some(SHORT_EXPIRY_SECS),
    )));
    assert!(client1.track_inflight(inflight_msg(
        2,
        "inflight/live",
        b"live-in",
        Some(now),
        Some(LONG_EXPIRY_SECS),
    )));
    assert_eq!(client1.inflight_len(), 2);

    let (expired, due_q1, due_q2_pub, due_q2_rel) =
        client1.collect_expired_and_due_retries(now, ZERO_RETRY_INTERVAL_MS, ZERO_MAX_RETRIES);
    assert_eq!(expired, vec![(parse_topic("inflight/stale"), 1u8)]);
    assert!(due_q1.is_empty());
    assert!(due_q2_pub.is_empty());
    assert!(due_q2_rel.is_empty());
    assert_eq!(client1.inflight_len(), 1);
    assert!(!client1.has_qos1_inflight(1));
    assert!(client1.has_qos1_inflight(2));
    let remaining_inflight = client1.inflight_snapshot();
    assert_eq!(remaining_inflight.len(), 1);
    assert_eq!(remaining_inflight[0].topic.as_str(), "inflight/live");
    assert_eq!(
        remaining_inflight[0].payload,
        Bytes::from_static(b"live-in")
    );
}

/// Clearing one client's in-memory mixed QoS 0 and QoS 1 queue preserves a peer client's queue.
#[test]
fn tc_046_clear_in_memory_queue_preserves_peer_client() {
    let manager = SessionManager::new();
    let (client1, _) = manager.get_or_create("client1", false);
    let (client2, _) = manager.get_or_create("client2", false);

    for _ in 0..MIXED_CLEAR_QOS1_COUNT {
        assert!(manager.queue_offline(
            "client1",
            queued_msg("c1/q1", QoS::AtLeastOnce, b"q1-msg", None, None, None),
        ));
    }
    assert!(manager.queue_offline(
        "client1",
        queued_msg("c1/q0", QoS::AtMostOnce, b"q0-msg", None, None, None),
    ));
    assert!(manager.queue_offline(
        "client2",
        queued_msg("c2/keep", QoS::AtLeastOnce, b"peer-msg", None, None, None),
    ));
    assert_eq!(client1.offline_len(), MIXED_CLEAR_QOS1_COUNT + 1);
    assert_eq!(client2.offline_len(), 1);

    let (client1_fresh, resumed) = manager.get_or_create("client1", true);
    assert!(!resumed);
    assert_ne!(client1_fresh.id, client1.id);
    assert_eq!(client1_fresh.offline_len(), 0);
    assert!(client1_fresh.drain_offline().is_empty());

    let stored_client1 = match manager.get("client1") {
        Some(session) => session,
        None => panic!("replaced client1 session must remain stored in manager"),
    };
    assert_eq!(stored_client1.id, client1_fresh.id);
    assert_eq!(stored_client1.offline_len(), 0);
    assert!(stored_client1.drain_offline().is_empty());

    let (client1_resumed, resumed_again) = manager.get_or_create("client1", false);
    assert!(resumed_again);
    assert_eq!(client1_resumed.id, client1_fresh.id);
    assert_eq!(client1_resumed.offline_len(), 0);

    let peer = match manager.get("client2") {
        Some(session) => session,
        None => panic!("peer client2 session must remain stored in manager"),
    };
    assert_eq!(peer.id, client2.id);
    assert_eq!(peer.offline_len(), 1);
    let drained2 = peer.drain_offline();
    assert_eq!(drained2.len(), 1);
    assert_eq!(drained2[0].topic.as_str(), "c2/keep");
    assert_eq!(drained2[0].qos, QoS::AtLeastOnce);
    assert_eq!(drained2[0].payload, Bytes::from_static(b"peer-msg"));
    assert_eq!(peer.offline_len(), 0);
    assert_eq!(client2.offline_len(), 0);
}

/// Ordinary and shared-group entries that share the same identifier string stay completely isolated.
#[test]
fn tc_046_overlapping_client_and_shared_group_id_stay_isolated() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("id", false);

    assert!(manager.queue_offline(
        "id",
        queued_msg(
            "not_shared",
            QoS::AtLeastOnce,
            b"plain-q1",
            None,
            None,
            None
        ),
    ));
    assert!(manager.queue_offline(
        "id",
        queued_msg("not_shared", QoS::AtMostOnce, b"plain-q0", None, None, None),
    ));
    assert!(manager.queue_offline(
        "id",
        queued_msg(
            "shared",
            QoS::AtLeastOnce,
            b"shared-q1",
            None,
            None,
            Some("id"),
        ),
    ));
    assert!(manager.queue_offline(
        "id",
        queued_msg(
            "shared",
            QoS::AtMostOnce,
            b"shared-q0",
            None,
            None,
            Some("id"),
        ),
    ));
    assert!(session.track_inflight(inflight_msg(10, "not_shared", b"in-plain", None, None,)));
    assert!(session.track_inflight(inflight_msg(11, "shared", b"in-shared", None, None,)));
    session.record_shared_inflight(11, Arc::from("id"));

    let extracted = session.take_shared_unacked(|group| group == "id");
    assert_eq!(extracted.len(), 3);
    assert_eq!(extracted[0].0.as_ref(), "id");
    assert_eq!(extracted[0].1.as_str(), "shared");
    assert_eq!(extracted[0].2, QoS::AtLeastOnce);
    assert_eq!(extracted[0].4, Bytes::from_static(b"in-shared"));
    assert_eq!(extracted[1].0.as_ref(), "id");
    assert_eq!(extracted[1].1.as_str(), "shared");
    assert_eq!(extracted[1].2, QoS::AtLeastOnce);
    assert_eq!(extracted[1].4, Bytes::from_static(b"shared-q1"));
    assert_eq!(extracted[2].0.as_ref(), "id");
    assert_eq!(extracted[2].1.as_str(), "shared");
    assert_eq!(extracted[2].2, QoS::AtMostOnce);
    assert_eq!(extracted[2].4, Bytes::from_static(b"shared-q0"));

    assert_eq!(session.inflight_len(), 1);
    assert!(session.has_qos1_inflight(10));
    assert!(!session.has_qos1_inflight(11));
    let remaining_inflight = session.inflight_snapshot();
    assert_eq!(remaining_inflight.len(), 1);
    assert_eq!(remaining_inflight[0].topic.as_str(), "not_shared");
    assert_eq!(
        remaining_inflight[0].payload,
        Bytes::from_static(b"in-plain")
    );

    assert_eq!(session.offline_len(), 2);
    let remaining_offline = session.drain_offline();
    assert_eq!(remaining_offline.len(), 2);
    assert_eq!(remaining_offline[0].topic.as_str(), "not_shared");
    assert_eq!(remaining_offline[0].qos, QoS::AtLeastOnce);
    assert_eq!(
        remaining_offline[0].payload,
        Bytes::from_static(b"plain-q1")
    );
    assert!(remaining_offline[0].shared_group.is_none());
    assert_eq!(remaining_offline[1].topic.as_str(), "not_shared");
    assert_eq!(remaining_offline[1].qos, QoS::AtMostOnce);
    assert_eq!(
        remaining_offline[1].payload,
        Bytes::from_static(b"plain-q0")
    );
    assert!(remaining_offline[1].shared_group.is_none());
}

/// Removing one tracked inflight packet deletes only that packet and preserves remaining order.
#[test]
fn tc_046_remove_inflight_packet_preserves_remaining_order() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("client", false);
    session.set_max_inflight(THREE_SLOT_WINDOW);

    assert!(session.track_inflight(inflight_msg(2, "topic", b"msg-0", None, None)));
    assert!(session.track_inflight(inflight_msg(3, "topic", b"msg-1", None, None)));
    assert!(session.track_inflight(inflight_msg(4, "topic", b"msg-2", None, None)));
    assert_eq!(session.inflight_len(), THREE_SLOT_WINDOW);

    let removed = match session.ack_inflight_timed(4) {
        Some(entry) => entry,
        None => panic!("tracked packet identifier 4 must remove"),
    };
    assert_eq!(removed.packet_id, 4);
    assert_eq!(removed.topic.as_str(), "topic");
    assert_eq!(removed.payload, Bytes::from_static(b"msg-2"));
    assert!(!session.has_qos1_inflight(4));
    assert_eq!(session.inflight_len(), 2);
    assert_eq!(session.inflight_total_len(), 2);

    let snap = session.inflight_snapshot();
    assert_eq!(snap.len(), 2);
    assert_eq!(snap[0].packet_id, 2);
    assert_eq!(snap[0].payload, Bytes::from_static(b"msg-0"));
    assert_eq!(snap[1].packet_id, 3);
    assert_eq!(snap[1].payload, Bytes::from_static(b"msg-1"));

    session.set_max_inflight(TWO_SLOT_WINDOW);
    assert_eq!(
        session.track_inflight_or_spill(inflight_msg(5, "topic", b"spill-0", None, None)),
        InflightTrackOutcome::Spilled
    );
    assert_eq!(
        session.track_inflight_or_spill(inflight_msg(6, "topic", b"spill-1", None, None)),
        InflightTrackOutcome::Spilled
    );
    let removed_spill = match session.ack_inflight_timed(5) {
        Some(entry) => entry,
        None => panic!("spilled packet identifier 5 must remove"),
    };
    assert_eq!(removed_spill.packet_id, 5);
    assert_eq!(removed_spill.payload, Bytes::from_static(b"spill-0"));
    assert_eq!(session.inflight_spill_len(), 1);
    let spill_snap = session.inflight_spill_snapshot();
    assert_eq!(spill_snap.len(), 1);
    assert_eq!(spill_snap[0].packet_id, 6);
    assert_eq!(session.inflight_total_len(), 3);
}

/// Removing an absent packet identifier returns nothing and keeps queued and inflight entries intact.
#[test]
fn tc_046_remove_absent_packet_preserves_offline_and_inflight() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("client", false);

    let payloads: [&'static [u8]; ABSENT_REMOVE_QUEUE_COUNT] =
        [b"queued-0", b"queued-1", b"queued-2"];
    for body in payloads {
        assert!(manager.queue_offline(
            "client",
            queued_msg("topic", QoS::AtLeastOnce, body, None, None, None),
        ));
    }
    assert!(session.track_inflight(inflight_msg(9, "topic", b"live-9", None, None)));

    assert!(!session.ack_inflight(1));
    assert!(session.ack_inflight_timed(1).is_none());
    assert!(!session.ack_qos2_pubcomp(1));

    assert_eq!(session.offline_len(), ABSENT_REMOVE_QUEUE_COUNT);
    let drained = session.drain_offline();
    assert_eq!(drained.len(), ABSENT_REMOVE_QUEUE_COUNT);
    assert_eq!(drained[0].payload, Bytes::from_static(b"queued-0"));
    assert_eq!(drained[1].payload, Bytes::from_static(b"queued-1"));
    assert_eq!(drained[2].payload, Bytes::from_static(b"queued-2"));

    assert_eq!(session.inflight_len(), 1);
    assert!(session.has_qos1_inflight(9));
}

/// Removing one shared inflight entry clears its shared-group tag and leaves two peer entries intact.
#[test]
fn tc_046_remove_shared_inflight_clears_tag_and_keeps_peers() {
    let manager = SessionManager::new();
    let (win_session, _) = manager.get_or_create("shared-win", false);
    assert!(win_session.track_inflight(inflight_msg(20, "topic", b"w0", None, None)));
    assert!(win_session.track_inflight(inflight_msg(21, "topic", b"w1", None, None)));
    assert!(win_session.track_inflight(inflight_msg(22, "topic", b"w2", None, None)));
    win_session.record_shared_inflight(20, Arc::from("group/topic"));
    win_session.record_shared_inflight(21, Arc::from("group/topic"));
    win_session.record_shared_inflight(22, Arc::from("group/topic"));

    let removed_win = match win_session.ack_inflight_timed(22) {
        Some(entry) => entry,
        None => panic!("shared window packet 22 must remove"),
    };
    assert_eq!(removed_win.packet_id, 22);
    assert_eq!(win_session.inflight_len(), 2);

    // Reusing packet 22 for an ordinary entry proves ack_inflight_timed clears the old group tag.
    assert!(win_session.track_inflight(inflight_msg(22, "topic", b"plain-22", None, None)));
    let extracted_win = win_session.take_shared_unacked(|group| group == "group/topic");
    assert_eq!(extracted_win.len(), 2);
    assert_eq!(extracted_win[0].0.as_ref(), "group/topic");
    assert_eq!(extracted_win[0].4, Bytes::from_static(b"w0"));
    assert_eq!(extracted_win[1].0.as_ref(), "group/topic");
    assert_eq!(extracted_win[1].4, Bytes::from_static(b"w1"));
    let leftover_win = win_session.inflight_snapshot();
    assert_eq!(leftover_win.len(), 1);
    assert_eq!(leftover_win[0].packet_id, 22);
    assert_eq!(leftover_win[0].payload, Bytes::from_static(b"plain-22"));

    let (spill_session, _) = manager.get_or_create("shared-spill", false);
    spill_session.set_max_inflight(SINGLE_SLOT_WINDOW);
    assert_eq!(
        spill_session.track_inflight_or_spill(inflight_msg(10, "topic", b"s0", None, None)),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        spill_session.track_inflight_or_spill(inflight_msg(11, "topic", b"s1", None, None)),
        InflightTrackOutcome::Spilled
    );
    assert_eq!(
        spill_session.track_inflight_or_spill(inflight_msg(12, "topic", b"s2", None, None)),
        InflightTrackOutcome::Spilled
    );
    spill_session.record_shared_inflight(10, Arc::from("group/topic"));
    spill_session.record_shared_inflight(11, Arc::from("group/topic"));
    spill_session.record_shared_inflight(12, Arc::from("group/topic"));

    let removed_spill = match spill_session.ack_inflight_timed(12) {
        Some(entry) => entry,
        None => panic!("shared spilled packet 12 must remove"),
    };
    assert_eq!(removed_spill.packet_id, 12);
    assert_eq!(spill_session.inflight_spill_len(), 1);
    assert_eq!(spill_session.inflight_total_len(), 2);

    // Reusing packet 12 in spill proves spill ack removes the old group tag too.
    assert_eq!(
        spill_session.track_inflight_or_spill(inflight_msg(12, "topic", b"plain-12", None, None)),
        InflightTrackOutcome::Spilled
    );
    let extracted_spill = spill_session.take_shared_unacked(|group| group == "group/topic");
    assert_eq!(extracted_spill.len(), 2);
    assert_eq!(extracted_spill[0].4, Bytes::from_static(b"s0"));
    assert_eq!(extracted_spill[1].4, Bytes::from_static(b"s1"));
    let leftover_spill = spill_session.inflight_spill_snapshot();
    assert_eq!(leftover_spill.len(), 1);
    assert_eq!(leftover_spill[0].packet_id, 12);
    assert_eq!(leftover_spill[0].payload, Bytes::from_static(b"plain-12"));
}

/// Queueing a single QoS 1 message stores and persists it, and live mqueue discards past its cap.
#[test]
fn tc_046_manager_add_queues_qos1_and_live_mqueue_discards_past_cap() {
    let (_dir, store) = TempStoreDir::open("add");
    let manager = SessionManager::new();
    manager.set_max_offline_queue(Some(MANAGER_QUEUE_LIMIT));
    assert_eq!(manager.max_offline_queue(), Some(MANAGER_QUEUE_LIMIT));
    manager.set_offline_store(store.clone());

    assert!(!manager.queue_offline(
        "absent",
        queued_msg("topic", QoS::AtLeastOnce, b"message", None, None, None),
    ));

    let (client, _) = manager.get_or_create("client", false);
    assert!(manager.queue_offline(
        "client",
        queued_msg("topic", QoS::AtLeastOnce, b"message", None, None, None),
    ));
    assert_eq!(client.offline_len(), 1);

    let (disk_records, torn) = store.load_in_tenant(DEFAULT_TENANT_ID, "client");
    assert_eq!(torn, 0);
    assert_eq!(disk_records.len(), 1);
    assert_eq!(disk_records[0].topic.as_str(), "topic");
    assert_eq!(disk_records[0].qos, QoS::AtLeastOnce);
    assert_eq!(disk_records[0].payload, Bytes::from_static(b"message"));
    assert!(disk_records[0].publish_at_ms.is_some());

    let drained = client.drain_offline();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].topic.as_str(), "topic");
    assert_eq!(drained[0].qos, QoS::AtLeastOnce);
    assert_eq!(drained[0].payload, Bytes::from_static(b"message"));
    assert!(drained[0].publish_at_ms.is_some());
    assert!(drained[0].shared_group.is_none());

    // Live delivery queue enforces drop-newest admission when its message bound reaches capacity.
    let (live, _) = manager.get_or_create("live-client", false);
    assert!(live.push_live_mqueue_with_limit(
        queued_msg("live/1", QoS::AtLeastOnce, b"first", None, None, None),
        TWO_SLOT_WINDOW,
    ));
    assert!(live.push_live_mqueue_with_limit(
        queued_msg("live/2", QoS::AtLeastOnce, b"second", None, None, None),
        TWO_SLOT_WINDOW,
    ));
    assert!(!live.push_live_mqueue_with_limit(
        queued_msg("live/3", QoS::AtLeastOnce, b"discarded", None, None, None),
        TWO_SLOT_WINDOW,
    ));
    assert_eq!(live.offline_len(), TWO_SLOT_WINDOW);
    let live_drained = live.drain_offline();
    assert_eq!(live_drained.len(), TWO_SLOT_WINDOW);
    assert_eq!(live_drained[0].payload, Bytes::from_static(b"first"));
    assert_eq!(live_drained[1].payload, Bytes::from_static(b"second"));
    assert!(live_drained.iter().all(|m| m.publish_at_ms.is_some()));
}

/// Queueing shared QoS 1 messages preserves the shared-group tag across confirm and group extraction.
#[test]
fn tc_046_manager_add_shared_queues_group_tagged_qos1() {
    let manager = SessionManager::new();
    manager.set_max_offline_queue(Some(MANAGER_QUEUE_LIMIT));
    let (session, _) = manager.get_or_create("shared-client", false);

    assert!(manager.queue_offline(
        "shared-client",
        queued_msg(
            "topic",
            QoS::AtLeastOnce,
            b"shared-offline",
            None,
            None,
            Some("name/topic"),
        ),
    ));
    assert!(session.push_live_mqueue_with_limit(
        queued_msg(
            "topic",
            QoS::AtLeastOnce,
            b"shared-live",
            None,
            None,
            Some("name/topic"),
        ),
        TWO_SLOT_WINDOW,
    ));
    assert!(!session.push_live_mqueue_with_limit(
        queued_msg(
            "topic",
            QoS::AtLeastOnce,
            b"shared-dropped",
            None,
            None,
            Some("name/topic"),
        ),
        TWO_SLOT_WINDOW,
    ));
    assert_eq!(session.offline_len(), 2);

    let retained = session.take_offline_retained();
    assert_eq!(retained.len(), 2);
    assert_eq!(retained[0].shared_group.as_deref(), Some("name/topic"));
    assert_eq!(retained[1].shared_group.as_deref(), Some("name/topic"));
    session.confirm_offline_consumed(retained);
    assert_eq!(session.offline_len(), 2);

    let extracted = session.take_shared_unacked(|group| group == "name/topic");
    assert_eq!(extracted.len(), 2);
    assert_eq!(extracted[0].0.as_ref(), "name/topic");
    assert_eq!(extracted[0].1.as_str(), "topic");
    assert_eq!(extracted[0].2, QoS::AtLeastOnce);
    assert_eq!(extracted[0].4, Bytes::from_static(b"shared-offline"));
    assert_eq!(extracted[1].0.as_ref(), "name/topic");
    assert_eq!(extracted[1].1.as_str(), "topic");
    assert_eq!(extracted[1].2, QoS::AtLeastOnce);
    assert_eq!(extracted[1].4, Bytes::from_static(b"shared-live"));
    assert_eq!(session.offline_len(), 0);
}

/// Clearing a client deletes its durable queue file while preserving another client's file across restore.
#[test]
fn tc_046_manager_clear_deletes_durable_queue_only_for_target_client() {
    let (dir, store) = TempStoreDir::open("clear");
    let manager = SessionManager::new();
    manager.set_offline_store(store.clone());

    let (client, _) = manager.get_or_create("client", false);
    let (peer, _) = manager.get_or_create("peer", false);
    assert!(manager.queue_offline(
        "client",
        queued_msg("c/1", QoS::AtLeastOnce, b"c-one", None, None, None),
    ));
    assert!(manager.queue_offline(
        "client",
        queued_msg("c/2", QoS::AtLeastOnce, b"c-two", None, None, None),
    ));
    assert!(manager.queue_offline(
        "peer",
        queued_msg("p/1", QoS::AtLeastOnce, b"peer-disk", None, None, None),
    ));
    assert_eq!(client.offline_len(), 2);
    assert_eq!(peer.offline_len(), 1);
    assert_eq!(store.load_in_tenant(DEFAULT_TENANT_ID, "client").0.len(), 2);
    assert_eq!(store.load_in_tenant(DEFAULT_TENANT_ID, "peer").0.len(), 1);

    let (client_fresh, resumed) = manager.get_or_create("client", true);
    assert!(!resumed);
    assert_eq!(client_fresh.offline_len(), 0);
    assert!(store
        .load_in_tenant(DEFAULT_TENANT_ID, "client")
        .0
        .is_empty());
    assert_eq!(peer.offline_len(), 1);
    assert_eq!(store.load_in_tenant(DEFAULT_TENANT_ID, "peer").0.len(), 1);

    let (ephemeral, _) = manager.get_or_create("ephemeral", true);
    manager.bind_session(&ephemeral, EPHEMERAL_CONN_ID);
    assert!(manager.queue_offline(
        "ephemeral",
        queued_msg("e/1", QoS::AtLeastOnce, b"eph", None, None, None),
    ));
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "ephemeral").0.len(),
        1
    );
    let _ = manager.unbind_connection("ephemeral", EPHEMERAL_CONN_ID);
    assert!(manager.get("ephemeral").is_none());
    assert!(store
        .load_in_tenant(DEFAULT_TENANT_ID, "ephemeral")
        .0
        .is_empty());

    let fresh = SessionManager::new();
    fresh.set_offline_store(dir.reopen());
    let stats = fresh.restore_offline_queues();
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.messages, 1);
    assert_eq!(stats.torn, 0);
    assert!(fresh.get("client").is_none());
    assert!(fresh.get("ephemeral").is_none());
    let restored_peer = match fresh.get("peer") {
        Some(session) => session,
        None => panic!("peer session must restore from disk"),
    };
    let peer_drained = restored_peer.drain_offline();
    assert_eq!(peer_drained.len(), 1);
    assert_eq!(peer_drained[0].topic.as_str(), "p/1");
    assert_eq!(peer_drained[0].payload, Bytes::from_static(b"peer-disk"));
}

/// Reading inflight state returns QoS 1 window, spill, and QoS 2 outbound entries in replay order.
#[test]
fn tc_046_read_inflight_replays_qos1_and_qos2_entries_in_order() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("client", false);
    session.set_max_inflight(SINGLE_SLOT_WINDOW);
    session.set_max_spill(TWO_SLOT_WINDOW);

    assert_eq!(
        session.track_inflight_or_spill(inflight_msg(1, "topic/q1-win", b"q1-win", None, None)),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        session.track_inflight_or_spill(inflight_msg(2, "topic/q1-spill", b"q1-spill", None, None)),
        InflightTrackOutcome::Spilled
    );
    assert!(session.track_qos2_outbound(qos2_outbound_msg(3, "topic/q2-pub", b"q2-pub")));
    assert!(session.track_qos2_outbound(qos2_outbound_msg(4, "topic/q2-rel", b"q2-rel")));
    assert!(session.complete_qos2_pubrec(4));

    let win_snap = session.inflight_snapshot();
    assert_eq!(win_snap.len(), 1);
    assert_eq!(win_snap[0].packet_id, 1);
    let spill_snap = session.inflight_spill_snapshot();
    assert_eq!(spill_snap.len(), 1);
    assert_eq!(spill_snap[0].packet_id, 2);
    let q2_snap = session.qos2_outbound_snapshot();
    assert_eq!(q2_snap.len(), 2);
    assert_eq!(q2_snap[0].packet_id, 3);
    assert!(!q2_snap[0].rec_received);
    assert_eq!(q2_snap[1].packet_id, 4);
    assert!(q2_snap[1].rec_received);

    let pubrels = session.seed_pending_replays();
    assert_eq!(pubrels.len(), 1);
    assert_eq!(pubrels[0].packet_id, 4);
    assert!(pubrels[0].rec_received);

    let first = match session.pop_next_pending_replay_paced() {
        Some(item) => item,
        None => panic!("first replay item must exist"),
    };
    match &first {
        PendingReplayItem::Qos1 { entry, is_spill } => {
            assert_eq!(entry.packet_id, 1);
            assert_eq!(entry.payload, Bytes::from_static(b"q1-win"));
            assert!(!is_spill);
        }
        other => panic!("expected QoS 1 window replay item, got {other:?}"),
    }

    // Re-queueing an unrouted replay item places it back at the head of pending replays.
    session.push_front_pending_replay(&first);
    match session.pop_next_pending_replay_paced() {
        Some(PendingReplayItem::Qos1 { entry, is_spill }) => {
            assert_eq!(entry.packet_id, 1);
            assert!(!is_spill);
        }
        other => panic!("expected requeued QoS 1 replay item, got {other:?}"),
    }

    match session.pop_next_pending_replay_paced() {
        Some(PendingReplayItem::Qos1 { entry, is_spill }) => {
            assert_eq!(entry.packet_id, 2);
            assert_eq!(entry.payload, Bytes::from_static(b"q1-spill"));
            assert!(is_spill);
        }
        other => panic!("expected QoS 1 spill replay item, got {other:?}"),
    }

    match session.pop_next_pending_replay_paced() {
        Some(PendingReplayItem::Qos2(entry)) => {
            assert_eq!(entry.packet_id, 3);
            assert_eq!(entry.payload, Bytes::from_static(b"q2-pub"));
            assert!(!entry.rec_received);
        }
        other => panic!("expected QoS 2 publish replay item, got {other:?}"),
    }

    assert!(session.pop_next_pending_replay_paced().is_none());
    assert_eq!(session.inflight_total_len(), 2);
    assert_eq!(session.qos2_outbound_len(), 2);
}

/// Reading new mixed QoS 0 and QoS 1 entries preserves order across retained drain and confirm.
#[test]
fn tc_046_read_new_drains_mixed_qos0_and_qos1_with_confirm_and_restore() {
    let (dir, store) = TempStoreDir::open("read-new");
    let manager = SessionManager::new();
    manager.set_offline_store(store.clone());
    let (client, _) = manager.get_or_create("client", false);

    assert!(manager.queue_offline(
        "client",
        queued_msg("topic/q0", QoS::AtMostOnce, b"body-q0", None, None, None),
    ));
    assert!(manager.queue_offline(
        "client",
        queued_msg("topic/q1", QoS::AtLeastOnce, b"body-q1", None, None, None),
    ));
    assert_eq!(client.offline_len(), 2);

    let taken = client.take_offline_retained();
    assert_eq!(taken.len(), 2);
    assert_eq!(taken[0].topic.as_str(), "topic/q0");
    assert_eq!(taken[0].qos, QoS::AtMostOnce);
    assert_eq!(taken[0].payload, Bytes::from_static(b"body-q0"));
    assert_eq!(taken[1].topic.as_str(), "topic/q1");
    assert_eq!(taken[1].qos, QoS::AtLeastOnce);
    assert_eq!(taken[1].payload, Bytes::from_static(b"body-q1"));
    assert_eq!(client.offline_len(), 0);
    assert_eq!(store.load_in_tenant(DEFAULT_TENANT_ID, "client").0.len(), 2);

    assert!(manager.queue_offline(
        "client",
        queued_msg(
            "topic/q1-late",
            QoS::AtLeastOnce,
            b"body-late",
            None,
            None,
            None,
        ),
    ));
    client.confirm_offline_consumed(vec![taken[1].clone()]);
    assert_eq!(client.offline_len(), 2);
    let (disk_after_partial, torn) = store.load_in_tenant(DEFAULT_TENANT_ID, "client");
    assert_eq!(torn, 0);
    assert_eq!(disk_after_partial.len(), 2);
    assert_eq!(
        disk_after_partial[0].payload,
        Bytes::from_static(b"body-q1")
    );
    assert_eq!(
        disk_after_partial[1].payload,
        Bytes::from_static(b"body-late")
    );

    let second_take = client.take_offline_retained();
    assert_eq!(second_take.len(), 2);
    assert_eq!(second_take[0].payload, Bytes::from_static(b"body-q1"));
    assert_eq!(second_take[1].payload, Bytes::from_static(b"body-late"));
    client.confirm_offline_consumed(Vec::new());
    assert_eq!(client.offline_len(), 0);
    assert!(store
        .load_in_tenant(DEFAULT_TENANT_ID, "client")
        .0
        .is_empty());

    let fresh = SessionManager::new();
    fresh.set_offline_store(dir.reopen());
    let stats = fresh.restore_offline_queues();
    assert_eq!(stats.clients, 0);
    assert_eq!(stats.messages, 0);
}
