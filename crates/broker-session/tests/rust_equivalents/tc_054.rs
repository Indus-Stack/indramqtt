//! Integration tests for `broker-session` inflight tracking and offline queue bounds.

use broker_protocol::{QoS, Topic};
use broker_session::{
    InflightMessage, InflightTrackOutcome, Qos2InboundEntry, Qos2OutboundEntry, QueuedMessage,
    SessionManager, StoredV5Props, DEFAULT_MAX_QOS1_INFLIGHT,
};
use bytes::Bytes;
use std::time::Instant;

/// Single-slot window bound for verifying spill promotion and membership.
const SINGLE_SLOT_WINDOW: usize = 1;

/// Two-slot inflight window bound for fullness and resize checks.
const TWO_SLOT_WINDOW: usize = 2;

/// Expanded four-slot inflight window bound after resize.
const RESIZED_WINDOW: usize = 4;

/// Single-entry offline queue cap for oldest-message eviction checks.
const SINGLE_ENTRY_OFFLINE_CAP: usize = 1;

/// Five-entry offline queue cap for mixed-QoS enqueue checks.
const FIVE_ENTRY_OFFLINE_CAP: usize = 5;

/// Unused packet identifier outside every inflight store.
const ABSENT_PACKET_ID: u16 = 999;

fn make_inflight(packet_id: u16, topic: &str, payload: &'static [u8]) -> InflightMessage {
    InflightMessage {
        packet_id,
        topic: Topic::new(topic).expect("static topic parses"),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(payload),
        enqueued_at: Instant::now(),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }
}

fn make_qos2_outbound(packet_id: u16, topic: &str, payload: &'static [u8]) -> Qos2OutboundEntry {
    Qos2OutboundEntry {
        packet_id,
        topic: Topic::new(topic).expect("static topic parses"),
        retain: false,
        payload: Bytes::from_static(payload),
        rec_received: false,
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }
}

fn make_queued(topic: &str, qos: QoS, payload: &'static [u8]) -> QueuedMessage {
    QueuedMessage {
        topic: Topic::new(topic).expect("static topic parses"),
        qos,
        retain: false,
        payload: Bytes::from_static(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

/// Checks inflight membership for tracked, spilled, and absent packet identifiers.
#[test]
fn tc_054_inflight_contain() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-contain", false);
    session.set_max_inflight(SINGLE_SLOT_WINDOW);

    assert_eq!(
        session.track_inflight_or_spill(make_inflight(10, "t/a", b"win")),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        session.track_inflight_or_spill(make_inflight(11, "t/b", b"spill")),
        InflightTrackOutcome::Spilled
    );
    assert!(session.has_qos1_inflight(10), "window packet id exists");
    assert!(session.has_qos1_inflight(11), "spilled packet id exists");
    assert!(
        !session.has_qos1_inflight(ABSENT_PACKET_ID),
        "absent packet id returns false"
    );

    assert!(session.track_qos2_outbound(make_qos2_outbound(20, "t/q2", b"q2")));
    assert!(session.has_qos2_outbound(20), "tracked qos2 id exists");
    assert!(
        !session.has_qos2_outbound(ABSENT_PACKET_ID),
        "absent qos2 id returns false"
    );
}

/// Deletes one tracked inflight entry and verifies empty state and absent repeat ack.
#[test]
fn tc_054_inflight_delete() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-delete", false);
    session.set_max_inflight(TWO_SLOT_WINDOW);

    assert!(session.track_inflight(make_inflight(42, "t/del", b"del-val")));
    assert_eq!(session.inflight_len(), 1);
    assert!(session.has_qos1_inflight(42));

    let removed = session
        .ack_inflight_timed(42)
        .expect("tracked entry removes cleanly");
    assert_eq!(removed.packet_id, 42);
    assert_eq!(removed.payload, Bytes::from_static(b"del-val"));
    assert_eq!(session.inflight_len(), 0);
    assert!(!session.has_qos1_inflight(42));
    assert!(!session.ack_inflight(42), "second ack returns false");
    assert!(session.ack_inflight_timed(42).is_none());
}

/// Tracks two inflight entries, skips held packet identifiers, and rejects duplicate QoS 2 inbound identifiers.
#[test]
fn tc_054_inflight_insert() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-insert", false);

    assert!(session.track_inflight(make_inflight(1, "t/a", b"v1")));
    assert!(session.track_inflight(make_inflight(2, "t/b", b"v2")));
    assert_eq!(session.inflight_len(), 2);

    let snap = session.inflight_snapshot();
    assert_eq!(snap.len(), 2);
    assert_eq!(snap[0].packet_id, 1);
    assert_eq!(snap[0].payload, Bytes::from_static(b"v1"));
    assert_eq!(snap[1].packet_id, 2);
    assert_eq!(snap[1].payload, Bytes::from_static(b"v2"));
    assert_eq!(
        session.next_packet_id(),
        3,
        "allocator skips held packet ids"
    );

    let inbound = Qos2InboundEntry {
        topic: Topic::new("t/q2-in").expect("static topic parses"),
        retain: false,
        arrival_at: Instant::now(),
        payload: Bytes::from_static(b"in-1"),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    assert!(session.store_qos2_inbound(1, inbound.clone()));
    assert!(
        !session.store_qos2_inbound(1, inbound),
        "duplicate qos2 inbound id returns false"
    );
    assert_eq!(session.qos2_inbound_len(), 1);
}

/// Transitions an inflight window from empty to occupied and back to empty on acknowledgement.
#[test]
fn tc_054_inflight_is_empty() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-empty", false);
    session.set_max_inflight(TWO_SLOT_WINDOW);

    assert_eq!(session.inflight_len(), 0);
    assert_eq!(session.inflight_total_len(), 0);

    assert!(session.track_inflight(make_inflight(1, "t/e", b"one")));
    assert_eq!(session.inflight_len(), 1);
    assert_eq!(session.inflight_total_len(), 1);

    assert!(session.ack_inflight(1));
    assert_eq!(session.inflight_len(), 0);
    assert_eq!(session.inflight_total_len(), 0);
}

/// Checks default window availability, bounded window fullness, spill overflow, and slot reopening.
#[test]
fn tc_054_inflight_is_full() {
    let manager = SessionManager::new();
    let (default_sess, _) = manager.get_or_create("tc54-full-default", false);
    assert_eq!(default_sess.max_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert!(default_sess.track_inflight(make_inflight(1, "t/d", b"a")));
    assert!(default_sess.inflight_len() < default_sess.max_inflight());
    assert!(default_sess.track_inflight(make_inflight(2, "t/d", b"b")));

    let (bounded, _) = manager.get_or_create("tc54-full-bounded", false);
    bounded.set_max_inflight(TWO_SLOT_WINDOW);
    assert!(bounded.track_inflight(make_inflight(1, "t/b", b"a")));
    assert!(bounded.track_inflight(make_inflight(2, "t/b", b"b")));
    assert_eq!(bounded.inflight_len(), TWO_SLOT_WINDOW);
    assert!(
        !bounded.track_inflight(make_inflight(3, "t/b", b"c")),
        "full window refuses third entry"
    );
    assert_eq!(bounded.inflight_len(), TWO_SLOT_WINDOW);

    assert_eq!(
        bounded.track_inflight_or_spill(make_inflight(3, "t/b", b"c")),
        InflightTrackOutcome::Spilled
    );
    assert!(bounded.ack_inflight(1));
    assert_eq!(bounded.inflight_len(), TWO_SLOT_WINDOW);
    assert!(bounded.ack_inflight(2));
    assert_eq!(bounded.inflight_len(), 1);
    assert!(
        bounded.track_inflight(make_inflight(4, "t/b", b"d")),
        "freed slot accepts new entry"
    );
}

/// Finds present and absent inflight entries across QoS 1 and QoS 2 outbound stores.
#[test]
fn tc_054_inflight_lookup() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-lookup", false);

    assert!(session.track_inflight(make_inflight(7, "t/lk", b"val-7")));
    let snap = session.inflight_snapshot();
    let found = snap
        .iter()
        .find(|m| m.packet_id == 7)
        .expect("tracked qos1 entry exists");
    assert_eq!(found.topic.as_str(), "t/lk");
    assert_eq!(found.payload, Bytes::from_static(b"val-7"));
    assert!(snap.iter().all(|m| m.packet_id != ABSENT_PACKET_ID));
    assert!(session.ack_inflight_timed(ABSENT_PACKET_ID).is_none());

    assert!(session.track_qos2_outbound(make_qos2_outbound(12, "t/q2", b"q2-val")));
    assert_eq!(session.qos2_outbound_rec_received(12), Some(false));
    assert_eq!(session.qos2_outbound_rec_received(ABSENT_PACKET_ID), None);
}

/// Resizes an occupied inflight window upward while preserving existing entries and enforcing the new bound.
#[test]
fn tc_054_inflight_resize() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-resize", false);
    session.set_max_inflight(TWO_SLOT_WINDOW);

    assert!(session.track_inflight(make_inflight(1, "t/r", b"one")));
    assert_eq!(session.inflight_len(), 1);
    assert_eq!(session.max_inflight(), TWO_SLOT_WINDOW);

    session.set_max_inflight(RESIZED_WINDOW);
    assert_eq!(session.max_inflight(), RESIZED_WINDOW);
    assert_eq!(session.inflight_len(), 1);
    assert!(session.has_qos1_inflight(1));

    for pid in 2..=4u16 {
        assert!(session.track_inflight(make_inflight(pid, "t/r", b"more")));
    }
    assert_eq!(session.inflight_len(), RESIZED_WINDOW);
    assert!(!session.track_inflight(make_inflight(5, "t/r", b"overflow")));
    assert_eq!(session.inflight_len(), RESIZED_WINDOW);
}

/// Updates an existing QoS 2 outbound entry on PUBREC and rejects duplicate or absent updates.
#[test]
fn tc_054_inflight_update() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-update", false);

    assert!(session.track_qos2_outbound(make_qos2_outbound(5, "t/upd", b"qos2-body")));
    assert_eq!(session.qos2_outbound_rec_received(5), Some(false));

    assert!(
        session.complete_qos2_pubrec(5),
        "existing qos2 entry updates on pubrec"
    );
    assert_eq!(session.qos2_outbound_rec_received(5), Some(true));

    let snap = session.qos2_outbound_snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].packet_id, 5);
    assert!(snap[0].rec_received);
    assert!(
        snap[0].payload.is_empty(),
        "pubrec update drops retained payload"
    );
    assert!(
        !session.complete_qos2_pubrec(5),
        "duplicate pubrec update returns false"
    );
    assert!(
        !session.complete_qos2_pubrec(ABSENT_PACKET_ID),
        "absent packet id update returns false"
    );
}

/// Returns tracked inflight values and packet pairs in order without consuming the window.
#[test]
fn tc_054_inflight_values() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc54-values", false);

    assert!(session.track_inflight(make_inflight(1, "sensors/a", b"val-1")));
    assert!(session.track_inflight(make_inflight(2, "sensors/b", b"val-2")));

    let snap = session.inflight_snapshot();
    let values: Vec<&[u8]> = snap.iter().map(|m| m.payload.as_ref()).collect();
    assert_eq!(values, vec![b"val-1".as_slice(), b"val-2".as_slice()]);

    let pairs: Vec<(u16, &str, &[u8])> = snap
        .iter()
        .map(|m| (m.packet_id, m.topic.as_str(), m.payload.as_ref()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            (1, "sensors/a", b"val-1".as_slice()),
            (2, "sensors/b", b"val-2".as_slice()),
        ]
    );
    assert_eq!(session.inflight_len(), 2, "snapshot keeps tracked entries");
}

/// Evicts the oldest offline message at cap one and counts the dropped entry on restore.
#[test]
fn tc_054_mqueue_dropped() {
    let manager = SessionManager::new();
    let (live, _) = manager.get_or_create("tc54-drop-live", false);

    assert!(live.push_offline_with_limit(
        make_queued("t1", QoS::AtMostOnce, b"payload"),
        Some(SINGLE_ENTRY_OFFLINE_CAP),
    ));
    assert!(live.push_offline_with_limit(
        make_queued("t2", QoS::AtMostOnce, b"payload"),
        Some(SINGLE_ENTRY_OFFLINE_CAP),
    ));
    assert_eq!(live.offline_len(), 1);

    let live_drained = live.drain_offline();
    assert_eq!(live_drained.len(), 1);
    assert_eq!(
        live_drained[0].topic.as_str(),
        "t2",
        "oldest entry drops on overflow"
    );

    let (restored, _) = manager.get_or_create("tc54-drop-restored", false);
    let dropped = restored.push_restored_with_limit(
        vec![
            make_queued("t1", QoS::AtMostOnce, b"payload"),
            make_queued("t2", QoS::AtMostOnce, b"payload"),
        ],
        Some(SINGLE_ENTRY_OFFLINE_CAP),
    );
    assert_eq!(dropped, 1, "restored queue counts one dropped entry");
    assert_eq!(restored.offline_len(), 1);

    let restored_drained = restored.drain_offline();
    assert_eq!(restored_drained.len(), 1);
    assert_eq!(
        restored_drained[0].topic.as_str(),
        "t2",
        "oldest restored entry drops on overflow"
    );
}

/// Enqueues five empty-payload messages across all QoS levels and drains them in order.
#[test]
fn tc_054_mqueue_in() {
    let manager = SessionManager::new_with_limits(Some(FIVE_ENTRY_OFFLINE_CAP));
    let (session, _) = manager.get_or_create("tc54-mqueue-in", false);
    assert_eq!(session.offline_len(), 0);

    assert!(manager.queue_offline("tc54-mqueue-in", make_queued("t/q0a", QoS::AtMostOnce, b"")));
    assert_eq!(session.offline_len(), 1);

    assert!(manager.queue_offline("tc54-mqueue-in", make_queued("t/q1", QoS::AtLeastOnce, b"")));
    assert_eq!(session.offline_len(), 2);

    assert!(manager.queue_offline("tc54-mqueue-in", make_queued("t/q2", QoS::ExactlyOnce, b"")));
    assert!(manager.queue_offline("tc54-mqueue-in", make_queued("t/q0b", QoS::AtMostOnce, b"")));
    assert!(manager.queue_offline("tc54-mqueue-in", make_queued("t/q0c", QoS::AtMostOnce, b"")));
    assert_eq!(session.offline_len(), FIVE_ENTRY_OFFLINE_CAP);

    let drained = session.drain_offline();
    assert_eq!(drained.len(), FIVE_ENTRY_OFFLINE_CAP);
    let qos_seq: Vec<QoS> = drained.iter().map(|m| m.qos).collect();
    assert_eq!(
        qos_seq,
        vec![
            QoS::AtMostOnce,
            QoS::AtLeastOnce,
            QoS::ExactlyOnce,
            QoS::AtMostOnce,
            QoS::AtMostOnce,
        ]
    );
    assert!(drained.iter().all(|m| m.payload.is_empty()));
    assert!(drained.iter().all(|m| m.publish_at_ms.is_some()));
    assert_eq!(session.offline_len(), 0);
}
