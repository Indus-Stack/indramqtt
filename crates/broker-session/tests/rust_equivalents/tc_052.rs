//! Session-layer tests for QoS 2 inbound flow state and outbound packet identifiers.
//!
//! Each test checks public `Session` and `SessionManager` methods directly.

use broker_protocol::{QoS, Topic};
use broker_session::{
    InflightMessage, Qos2InboundEntry, Qos2OutboundEntry, Session, SessionId, SessionManager,
    StoredV5Props,
};
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::time::Instant;

/// Invalid MQTT packet identifier zero (MQTT 5.0 section 2.2.1).
const INVALID_PACKET_ID: u16 = 0;
/// First valid MQTT packet identifier (MQTT 5.0 section 2.2.1).
const FIRST_PACKET_ID: u16 = 1;
/// Second valid MQTT packet identifier for per-client isolation checks.
const SECOND_PACKET_ID: u16 = 2;
/// Third valid MQTT packet identifier returned after identifiers 1 and 2 are held.
const THIRD_PACKET_ID: u16 = 3;
/// Fourth valid MQTT packet identifier used after wraparound resumes at 3.
const FOURTH_PACKET_ID: u16 = 4;
/// Connection identifier for the primary client session.
const PRIMARY_CONN_ID: u64 = 101;
/// Connection identifier for the secondary client session.
const SECONDARY_CONN_ID: u64 = 102;
/// Session identifier for standalone session tests.
const STANDALONE_SESSION_ID: u64 = 1;
/// UTF-8 payload format indicator value (MQTT 5.0 section 3.3.2.3.2).
const UTF8_PAYLOAD_FORMAT: u8 = 1;
/// Sample message expiry interval in seconds for property round-trip checks.
const SAMPLE_EXPIRY_SECS: u32 = 45;

fn parse_topic(name: &str) -> Topic {
    match Topic::new(name) {
        Ok(topic) => topic,
        Err(err) => panic!("test topic {name:?} must parse: {err}"),
    }
}

fn inbound_entry(topic: &str, payload: &'static [u8]) -> Qos2InboundEntry {
    Qos2InboundEntry {
        topic: parse_topic(topic),
        retain: false,
        arrival_at: Instant::now(),
        payload: Bytes::from_static(payload),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    }
}

fn outbound_qos1_entry(packet_id: u16, topic: &str, payload: &'static [u8]) -> InflightMessage {
    InflightMessage {
        packet_id,
        topic: parse_topic(topic),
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

fn outbound_qos2_entry(packet_id: u16, topic: &str, payload: &'static [u8]) -> Qos2OutboundEntry {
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

/// Clearing one client's QoS 2 inbound entries removes all its packet identifiers
/// and leaves another client's entries intact.
#[test]
fn tc_052_qos2_inbound_clear_removes_only_target_client() {
    let manager = SessionManager::new();
    let (client_a, _) = manager.get_or_create("client-a", true);
    let (client_b, _) = manager.get_or_create("client-b", true);
    manager.bind_session(&client_a, PRIMARY_CONN_ID);
    manager.bind_session(&client_b, SECONDARY_CONN_ID);

    assert!(client_a.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("a/1", b"a-one")));
    assert!(client_a.store_qos2_inbound(SECOND_PACKET_ID, inbound_entry("a/2", b"a-two")));
    assert!(client_b.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("b/1", b"b-one")));
    assert_eq!(client_a.qos2_inbound_len(), 2);
    assert_eq!(client_a.awaiting_rel_cnt.load(Ordering::Relaxed), 2);
    assert_eq!(client_b.qos2_inbound_len(), 1);

    let _ = manager.unbind_connection("client-a", PRIMARY_CONN_ID);

    assert!(!client_a.has_qos2_inbound(FIRST_PACKET_ID));
    assert!(!client_a.has_qos2_inbound(SECOND_PACKET_ID));
    assert_eq!(client_a.qos2_inbound_len(), 0);
    assert_eq!(client_a.awaiting_rel_cnt.load(Ordering::Relaxed), 0);
    assert!(client_a.take_qos2_inbound(FIRST_PACKET_ID).is_none());
    assert!(client_a.take_qos2_inbound(SECOND_PACKET_ID).is_none());

    assert!(client_b.has_qos2_inbound(FIRST_PACKET_ID));
    assert_eq!(client_b.qos2_inbound_len(), 1);
    assert_eq!(client_b.awaiting_rel_cnt.load(Ordering::Relaxed), 1);
    let Some(kept_b) = client_b.take_qos2_inbound(FIRST_PACKET_ID) else {
        panic!("other client entry must remain stored");
    };
    assert_eq!(kept_b.topic.as_str(), "b/1");
    assert_eq!(kept_b.payload, Bytes::from_static(b"b-one"));

    // Direct clear on a durable session also clears only that session.
    let (durable_a, _) = manager.get_or_create("durable-a", false);
    let (durable_b, _) = manager.get_or_create("durable-b", false);
    assert!(durable_a.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("da/1", b"da-one")));
    assert!(durable_a.store_qos2_inbound(SECOND_PACKET_ID, inbound_entry("da/2", b"da-two")));
    assert!(durable_b.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("db/1", b"db-one")));

    durable_a.clear_qos2_inbound();

    assert!(!durable_a.has_qos2_inbound(FIRST_PACKET_ID));
    assert!(!durable_a.has_qos2_inbound(SECOND_PACKET_ID));
    assert_eq!(durable_a.qos2_inbound_len(), 0);
    assert_eq!(durable_a.awaiting_rel_cnt.load(Ordering::Relaxed), 0);

    assert!(durable_b.has_qos2_inbound(FIRST_PACKET_ID));
    assert_eq!(durable_b.qos2_inbound_len(), 1);
    let Some(kept_durable_b) = durable_b.take_qos2_inbound(FIRST_PACKET_ID) else {
        panic!("other durable client entry must remain stored");
    };
    assert_eq!(kept_durable_b.topic.as_str(), "db/1");
    assert_eq!(kept_durable_b.payload, Bytes::from_static(b"db-one"));
}

/// Storing a QoS 2 inbound entry makes the exact entry readable and retrievable.
#[test]
fn tc_052_qos2_inbound_store_and_lookup_returns_entry() {
    let manager = SessionManager::new();
    let (client, _) = manager.get_or_create("client", false);
    let entry = Qos2InboundEntry {
        topic: parse_topic("orders/new"),
        retain: true,
        arrival_at: Instant::now(),
        payload: Bytes::from_static(b"order-1"),
        v5_format: UTF8_PAYLOAD_FORMAT,
        v5_expiry: Some(SAMPLE_EXPIRY_SECS),
        v5_users: vec![(b"trace".to_vec(), b"abc".to_vec())],
    };

    assert!(client.store_qos2_inbound(FIRST_PACKET_ID, entry));
    assert!(client.has_qos2_inbound(FIRST_PACKET_ID));
    assert_eq!(client.qos2_inbound_len(), 1);
    assert_eq!(client.awaiting_rel_cnt.load(Ordering::Relaxed), 1);

    {
        let table = client.qos2_inbound.read();
        let Some(stored) = table.get(&FIRST_PACKET_ID) else {
            panic!("stored QoS 2 inbound entry must exist");
        };
        assert_eq!(stored.topic.as_str(), "orders/new");
        assert!(stored.retain);
        assert_eq!(stored.payload, Bytes::from_static(b"order-1"));
        assert_eq!(stored.v5_format, UTF8_PAYLOAD_FORMAT);
        assert_eq!(stored.v5_expiry, Some(SAMPLE_EXPIRY_SECS));
        assert_eq!(stored.v5_users, vec![(b"trace".to_vec(), b"abc".to_vec())]);
    }

    let Some(taken) = client.take_qos2_inbound(FIRST_PACKET_ID) else {
        panic!("take must return the stored entry");
    };
    assert_eq!(taken.topic.as_str(), "orders/new");
    assert_eq!(taken.payload, Bytes::from_static(b"order-1"));
}

/// Taking a stored QoS 2 inbound entry removes it so subsequent lookups return none.
#[test]
fn tc_052_qos2_inbound_lookup_after_take_returns_none() {
    let manager = SessionManager::new();
    let (client, _) = manager.get_or_create("client", false);

    assert!(client.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("events/a", b"once")));
    assert!(client.has_qos2_inbound(FIRST_PACKET_ID));

    let Some(taken) = client.take_qos2_inbound(FIRST_PACKET_ID) else {
        panic!("initial take must return stored entry");
    };
    assert_eq!(taken.payload, Bytes::from_static(b"once"));

    assert!(!client.has_qos2_inbound(FIRST_PACKET_ID));
    assert!(client.qos2_inbound.read().get(&FIRST_PACKET_ID).is_none());
    assert_eq!(client.qos2_inbound_len(), 0);
    assert_eq!(client.awaiting_rel_cnt.load(Ordering::Relaxed), 0);
    assert!(client.take_qos2_inbound(FIRST_PACKET_ID).is_none());
}

/// Looking up an absent client or absent QoS 2 inbound packet identifier returns none.
#[test]
fn tc_052_qos2_inbound_lookup_absent_returns_none() {
    let manager = SessionManager::new();
    assert!(manager.get("not-available").is_none());

    let (client, _) = manager.get_or_create("client", false);
    assert!(!client.has_qos2_inbound(FIRST_PACKET_ID));
    assert!(client.qos2_inbound.read().get(&FIRST_PACKET_ID).is_none());
    assert_eq!(client.qos2_inbound_len(), 0);
    assert!(client.take_qos2_inbound(FIRST_PACKET_ID).is_none());

    // Store another identifier to verify lookup still finds present keys.
    assert!(client.store_qos2_inbound(SECOND_PACKET_ID, inbound_entry("events/b", b"present")));
    assert!(client.has_qos2_inbound(SECOND_PACKET_ID));
    assert!(!client.has_qos2_inbound(FIRST_PACKET_ID));
    assert!(client.qos2_inbound.read().get(&FIRST_PACKET_ID).is_none());
}

/// Removing a different packet identifier on the same client keeps the stored entry.
#[test]
fn tc_052_qos2_inbound_take_other_id_preserves_entry() {
    let manager = SessionManager::new();
    let (client, _) = manager.get_or_create("client", false);

    assert!(client.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("keep/1", b"msg-one")));
    assert!(client.take_qos2_inbound(SECOND_PACKET_ID).is_none());

    assert!(!client.has_qos2_inbound(SECOND_PACKET_ID));
    assert!(client.has_qos2_inbound(FIRST_PACKET_ID));
    assert_eq!(client.qos2_inbound_len(), 1);
    assert_eq!(client.awaiting_rel_cnt.load(Ordering::Relaxed), 1);

    let Some(taken) = client.take_qos2_inbound(FIRST_PACKET_ID) else {
        panic!("stored entry for packet id 1 must remain");
    };
    assert_eq!(taken.topic.as_str(), "keep/1");
    assert_eq!(taken.payload, Bytes::from_static(b"msg-one"));
}

/// Removing the same packet identifier on another client keeps the original client's entry.
#[test]
fn tc_052_qos2_inbound_take_other_client_preserves_entry() {
    let manager = SessionManager::new();
    let (client, _) = manager.get_or_create("client", false);
    let (other, _) = manager.get_or_create("client-2", false);

    assert!(client.store_qos2_inbound(FIRST_PACKET_ID, inbound_entry("iso/1", b"owned-by-first")));
    assert!(other.take_qos2_inbound(FIRST_PACKET_ID).is_none());
    assert_eq!(other.qos2_inbound_len(), 0);
    assert_eq!(other.awaiting_rel_cnt.load(Ordering::Relaxed), 0);

    assert!(client.has_qos2_inbound(FIRST_PACKET_ID));
    assert_eq!(client.qos2_inbound_len(), 1);
    assert_eq!(client.awaiting_rel_cnt.load(Ordering::Relaxed), 1);

    let Some(taken) = client.take_qos2_inbound(FIRST_PACKET_ID) else {
        panic!("first client entry must remain untouched");
    };
    assert_eq!(taken.topic.as_str(), "iso/1");
    assert_eq!(taken.payload, Bytes::from_static(b"owned-by-first"));
}

/// Removing a nonexistent QoS 2 inbound entry is a safe no-op without counter underflow.
#[test]
fn tc_052_qos2_inbound_take_nonexistent_is_noop() {
    let manager = SessionManager::new();
    assert!(manager.get("nonexistent").is_none());

    let (client, _) = manager.get_or_create("empty-client", false);
    assert!(client.take_qos2_inbound(FIRST_PACKET_ID).is_none());
    assert_eq!(client.qos2_inbound_len(), 0);
    assert_eq!(client.awaiting_rel_cnt.load(Ordering::Relaxed), 0);

    assert!(client.store_qos2_inbound(SECOND_PACKET_ID, inbound_entry("after/noop", b"ok")));
    assert_eq!(client.qos2_inbound_len(), 1);
    assert_eq!(client.awaiting_rel_cnt.load(Ordering::Relaxed), 1);
}

/// Acknowledging invalid packet identifier 0 does not release held outbound identifiers,
/// and `next_packet_id` never yields 0 or a held identifier across wraparound.
#[test]
fn tc_052_invalid_packet_id_does_not_release_outbound_ids() {
    let session = Session::new(
        SessionId(STANDALONE_SESSION_ID),
        "invalid-id-client".to_string(),
        false,
    );
    let qos1_pid = session.next_packet_id();
    let qos2_pid = session.next_packet_id();
    assert_eq!(qos1_pid, FIRST_PACKET_ID);
    assert_eq!(qos2_pid, SECOND_PACKET_ID);

    assert!(session.track_inflight(outbound_qos1_entry(qos1_pid, "out/q1", b"q1")));
    assert!(session.track_qos2_outbound(outbound_qos2_entry(qos2_pid, "out/q2", b"q2")));

    assert!(!session.ack_inflight(INVALID_PACKET_ID));
    assert!(session.ack_inflight_timed(INVALID_PACKET_ID).is_none());
    assert!(!session.complete_qos2_pubrec(INVALID_PACKET_ID));
    assert!(!session.ack_qos2_pubcomp(INVALID_PACKET_ID));

    assert!(session.has_qos1_inflight(qos1_pid));
    assert!(session.has_qos2_outbound(qos2_pid));
    assert_eq!(session.inflight_len(), 1);
    assert_eq!(session.qos2_outbound_len(), 1);

    for expected in THIRD_PACKET_ID..=u16::MAX {
        assert_eq!(session.next_packet_id(), expected);
    }
    // Wraparound skips 0 (invalid) plus 1 and 2 (still held outbound).
    assert_eq!(session.next_packet_id(), THIRD_PACKET_ID);
}

/// Completing an inbound QoS 2 entry via `take_qos2_inbound` does not release
/// matching outbound QoS 1 or QoS 2 packet identifiers.
#[test]
fn tc_052_inbound_pubrel_take_does_not_release_outbound_id() {
    let session = Session::new(
        SessionId(STANDALONE_SESSION_ID),
        "pubrel-id-client".to_string(),
        false,
    );
    let qos1_pid = session.next_packet_id();
    let qos2_pid = session.next_packet_id();
    assert_eq!(qos1_pid, FIRST_PACKET_ID);
    assert_eq!(qos2_pid, SECOND_PACKET_ID);

    assert!(session.track_inflight(outbound_qos1_entry(qos1_pid, "out/q1", b"q1")));
    assert!(session.track_qos2_outbound(outbound_qos2_entry(qos2_pid, "out/q2", b"q2")));

    // Taking an absent inbound entry matching an outbound identifier releases nothing.
    assert!(session.take_qos2_inbound(qos1_pid).is_none());

    // Storing and taking matching inbound QoS 2 identifiers leaves outbound state intact.
    assert!(session.store_qos2_inbound(qos1_pid, inbound_entry("in/1", b"in-one")));
    assert!(session.store_qos2_inbound(qos2_pid, inbound_entry("in/2", b"in-two")));
    let Some(in_one) = session.take_qos2_inbound(qos1_pid) else {
        panic!("inbound entry for id 1 must exist");
    };
    assert_eq!(in_one.payload, Bytes::from_static(b"in-one"));
    let Some(in_two) = session.take_qos2_inbound(qos2_pid) else {
        panic!("inbound entry for id 2 must exist");
    };
    assert_eq!(in_two.payload, Bytes::from_static(b"in-two"));
    assert_eq!(session.qos2_inbound_len(), 0);

    assert!(session.has_qos1_inflight(qos1_pid));
    assert!(session.has_qos2_outbound(qos2_pid));
    assert_eq!(session.inflight_len(), 1);
    assert_eq!(session.qos2_outbound_len(), 1);

    for expected in THIRD_PACKET_ID..=u16::MAX {
        assert_eq!(session.next_packet_id(), expected);
    }
    // Wraparound skips 0, 1, and 2 because outbound entries remain unacknowledged.
    assert_eq!(session.next_packet_id(), THIRD_PACKET_ID);

    // Outbound acknowledgements release the identifiers for reuse on the next wrap.
    assert!(session.ack_inflight(qos1_pid));
    assert!(session.ack_qos2_pubcomp(qos2_pid));
    assert_eq!(session.inflight_len(), 0);
    assert_eq!(session.qos2_outbound_len(), 0);

    for expected in FOURTH_PACKET_ID..=u16::MAX {
        assert_eq!(session.next_packet_id(), expected);
    }
    assert_eq!(session.next_packet_id(), FIRST_PACKET_ID);
    assert_eq!(session.next_packet_id(), SECOND_PACKET_ID);
}
