//! Behavioral tests for session timestamps, detached lookup, and packet identifier allocation.

use broker_protocol::{QoS, Topic};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, InflightMessage, InflightTrackOutcome, Qos2OutboundEntry,
    SessionManager, StoredV5Props, SESSION_EXPIRY_NEVER,
};
use bytes::Bytes;
use std::time::Instant;

/// MQTT protocol version 5 wire level.
const MQTT_V5: u8 = 5;
/// First synthetic connection identifier for bind tests.
const CONN_ID_FIRST: u64 = 51_001;
/// Second synthetic connection identifier for reconnect tests.
const CONN_ID_SECOND: u64 = 51_002;
/// Standard MQTT keepalive value for connect metadata.
const KEEPALIVE_SECS: u16 = 60;
/// Largest valid non-zero MQTT packet identifier.
const MAX_PACKET_ID: u16 = u16::MAX;
/// Number of pre-wrap allocations before testing tail wrap-around.
const PRE_WRAP_ADVANCE: u16 = 65_529;
/// Specific packet identifier used to test reserved-id skipping.
const RESERVED_PACKET_ID: u16 = 42;
/// Mid-range packet identifier used to test single-id release.
const MID_RETURNED_PACKET_ID: u16 = 33_333;
/// Number of pre-mid-range allocations before testing mid-range reuse.
const PRE_MID_ADVANCE: u16 = 33_329;
/// Window packet identifier held while verifying spill-store skipping.
const WINDOW_PACKET_ID: u16 = 10;
/// Small batch count for exercising track and acknowledge release.
const BATCH_RETURN_COUNT: u16 = 16;

fn inflight_entry(packet_id: u16) -> InflightMessage {
    let Ok(topic) = Topic::new("tc051/qos1") else {
        panic!("static topic must parse");
    };
    InflightMessage {
        packet_id,
        topic,
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(b"payload"),
        enqueued_at: Instant::now(),
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }
}

fn bind_meta(conn_id: u64) -> ConnectBindMeta {
    ConnectBindMeta {
        conn_id,
        username: None,
        verified_username: None,
        is_superuser: false,
        peerhost: None,
        keepalive_secs: KEEPALIVE_SECS,
        client_alias_max: 0,
        will: None,
    }
}

#[test]
fn tc_051_session_timestamp_recorded_on_connect_and_detach() {
    let manager = SessionManager::new();
    manager.set_max_session_expiry_secs(u64::from(SESSION_EXPIRY_NEVER));
    assert!(manager.get("tc051-ts-client").is_none());

    let before_connect = now_ms();
    let (session, present, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc051-ts-client",
        false,
        None,
        MQTT_V5,
        SESSION_EXPIRY_NEVER,
        u16::MAX,
        0,
        Some(bind_meta(CONN_ID_FIRST)),
    );
    let after_connect = now_ms();
    assert!(!present);

    let Some(connected_ts) = *session.connected_at_ms.read() else {
        panic!("bound session must record connected_at_ms");
    };
    assert!(connected_ts >= before_connect);
    assert!(connected_ts <= after_connect);
    assert!(session.ended_at_ms.read().is_none());

    let before_detach = now_ms();
    let swept = manager.unbind_connection("tc051-ts-client", CONN_ID_FIRST);
    let after_detach = now_ms();
    assert!(swept.is_empty());

    let Some(detached) = manager.get("tc051-ts-client") else {
        panic!("durable session must remain stored after detach");
    };
    let Some(ended_ts) = *detached.ended_at_ms.read() else {
        panic!("detached session must record ended_at_ms");
    };
    assert!(ended_ts >= before_detach);
    assert!(ended_ts <= after_detach);
    assert!(ended_ts >= connected_ts);

    let (resumed, resumed_present, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc051-ts-client",
        false,
        None,
        MQTT_V5,
        SESSION_EXPIRY_NEVER,
        u16::MAX,
        0,
        Some(bind_meta(CONN_ID_SECOND)),
    );
    assert!(resumed_present);
    assert_eq!(resumed.id, session.id);
    assert!(resumed.ended_at_ms.read().is_none());
    let Some(reconnected_ts) = *resumed.connected_at_ms.read() else {
        panic!("reconnected session must record connected_at_ms");
    };
    assert!(reconnected_ts >= connected_ts);
}

#[test]
fn tc_051_session_store_put_and_get_disconnected_durable() {
    let manager = SessionManager::new();
    manager.set_max_session_expiry_secs(u64::from(SESSION_EXPIRY_NEVER));

    let (durable, present, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc051-durable-client",
        false,
        None,
        MQTT_V5,
        SESSION_EXPIRY_NEVER,
        u16::MAX,
        0,
        Some(bind_meta(CONN_ID_FIRST)),
    );
    assert!(!present);
    assert!(*durable.connected.read());

    let swept = manager.unbind_connection("tc051-durable-client", CONN_ID_FIRST);
    assert!(swept.is_empty());

    let Some(by_default) = manager.get("tc051-durable-client") else {
        panic!("default-tenant lookup must find detached durable session");
    };
    let Some(by_tenant) = manager.get_in_tenant(DEFAULT_TENANT_ID, "tc051-durable-client") else {
        panic!("tenant lookup must find detached durable session");
    };
    assert_eq!(by_default.id, durable.id);
    assert_eq!(by_tenant.id, durable.id);
    assert!(!*by_default.connected.read());
    assert!(by_default.conn_id.read().is_none());
    assert_eq!(by_default.session_expiry(), SESSION_EXPIRY_NEVER);
    assert!(by_default.connected_at_ms.read().is_some());
    assert!(by_default.ended_at_ms.read().is_some());

    let (_, clean_present, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "tc051-clean-client",
        true,
        None,
        MQTT_V5,
        0,
        u16::MAX,
        0,
        Some(bind_meta(CONN_ID_SECOND)),
    );
    assert!(!clean_present);
    assert!(manager.get("tc051-clean-client").is_some());
    let _ = manager.unbind_connection("tc051-clean-client", CONN_ID_SECOND);
    assert!(manager.get("tc051-clean-client").is_none());
}

#[test]
fn tc_051_packet_id_returns_sole_available_id_after_ack() {
    let manager = SessionManager::new();

    // Verify wrap-around across 65535 -> 0 -> 1 to reach the sole freed id.
    let (wrap_session, _) = manager.get_or_create("tc051-sole-wrap", false);
    wrap_session.set_max_inflight(usize::from(MAX_PACKET_ID));
    for _ in 0..PRE_WRAP_ADVANCE {
        let _ = wrap_session.next_packet_id();
    }
    for pid in 1..=MAX_PACKET_ID {
        assert!(wrap_session.track_inflight(inflight_entry(pid)));
    }
    assert_eq!(wrap_session.inflight_len(), usize::from(MAX_PACKET_ID));
    assert!(wrap_session.ack_inflight(RESERVED_PACKET_ID));
    assert_eq!(wrap_session.inflight_len(), usize::from(MAX_PACKET_ID) - 1);
    assert_eq!(wrap_session.next_packet_id(), RESERVED_PACKET_ID);

    // Verify mid-range sole freed id when every other id stays inflight.
    let (mid_session, _) = manager.get_or_create("tc051-sole-mid", false);
    mid_session.set_max_inflight(usize::from(MAX_PACKET_ID));
    for _ in 0..PRE_MID_ADVANCE {
        let _ = mid_session.next_packet_id();
    }
    for pid in 1..=MAX_PACKET_ID {
        assert!(mid_session.track_inflight(inflight_entry(pid)));
    }
    assert_eq!(mid_session.inflight_len(), usize::from(MAX_PACKET_ID));
    assert!(mid_session.ack_inflight(MID_RETURNED_PACKET_ID));
    assert_eq!(mid_session.inflight_len(), usize::from(MAX_PACKET_ID) - 1);
    assert_eq!(mid_session.next_packet_id(), MID_RETURNED_PACKET_ID);
}

#[test]
fn tc_051_packet_id_skips_reacquired_id_and_returns_next_free() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc051-reacquire", false);

    let first = session.next_packet_id();
    assert_eq!(first, 1);
    assert!(session.track_inflight(inflight_entry(first)));

    let second = session.next_packet_id();
    assert_eq!(second, 2);
    assert!(session.track_inflight(inflight_entry(second)));

    assert!(session.ack_inflight(first));
    assert!(session.track_inflight(inflight_entry(first)));

    let third = session.next_packet_id();
    assert_eq!(third, 3);

    // Advance through the rest of the 16-bit space so the next call wraps past 0.
    for expected in 4..=MAX_PACKET_ID {
        assert_eq!(session.next_packet_id(), expected);
    }
    assert_eq!(session.next_packet_id(), 3);
}

#[test]
fn tc_051_packet_id_sequential_full_cycle_and_wrap() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("tc051-seq-wrap", false);
    let expected: Vec<u16> = (1..=MAX_PACKET_ID).collect();

    let first_pass: Vec<u16> = (0..usize::from(MAX_PACKET_ID))
        .map(|_| session.next_packet_id())
        .collect();
    assert_eq!(first_pass, expected);

    for pid in 1..=BATCH_RETURN_COUNT {
        assert!(session.track_inflight(inflight_entry(pid)));
    }
    assert_eq!(session.inflight_len(), usize::from(BATCH_RETURN_COUNT));
    for pid in 1..=BATCH_RETURN_COUNT {
        assert!(session.ack_inflight(pid));
    }
    assert_eq!(session.inflight_len(), 0);

    let second_pass: Vec<u16> = (0..usize::from(MAX_PACKET_ID))
        .map(|_| session.next_packet_id())
        .collect();
    assert_eq!(second_pass, expected);
}

#[test]
fn tc_051_packet_id_skips_reserved_specific_id_across_full_cycle() {
    let manager = SessionManager::new();
    let expected_without_reserved: Vec<u16> = (1..=MAX_PACKET_ID)
        .filter(|&pid| pid != RESERVED_PACKET_ID)
        .collect();

    // Case 1: identifier held in the QoS 1 inflight window.
    let (win_session, _) = manager.get_or_create("tc051-skip-window", false);
    assert!(win_session.track_inflight(inflight_entry(RESERVED_PACKET_ID)));
    let win_ids: Vec<u16> = (0..usize::from(MAX_PACKET_ID) - 1)
        .map(|_| win_session.next_packet_id())
        .collect();
    assert_eq!(win_ids, expected_without_reserved);

    // Case 2: identifier held in the QoS 1 spill buffer.
    let (spill_session, _) = manager.get_or_create("tc051-skip-spill", false);
    spill_session.set_max_inflight(1);
    assert_eq!(
        spill_session.track_inflight_or_spill(inflight_entry(WINDOW_PACKET_ID)),
        InflightTrackOutcome::Tracked
    );
    assert_eq!(
        spill_session.track_inflight_or_spill(inflight_entry(RESERVED_PACKET_ID)),
        InflightTrackOutcome::Spilled
    );
    let expected_without_spill: Vec<u16> = (1..=MAX_PACKET_ID)
        .filter(|&pid| pid != WINDOW_PACKET_ID && pid != RESERVED_PACKET_ID)
        .collect();
    let spill_ids: Vec<u16> = (0..usize::from(MAX_PACKET_ID) - 2)
        .map(|_| spill_session.next_packet_id())
        .collect();
    assert_eq!(spill_ids, expected_without_spill);

    // Case 3: identifier held in the QoS 2 outbound table.
    let (qos2_session, _) = manager.get_or_create("tc051-skip-qos2", false);
    let Ok(topic) = Topic::new("tc051/qos2") else {
        panic!("static topic must parse");
    };
    assert!(qos2_session.track_qos2_outbound(Qos2OutboundEntry {
        packet_id: RESERVED_PACKET_ID,
        topic,
        retain: false,
        payload: Bytes::from_static(b"qos2"),
        rec_received: false,
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }));
    let qos2_ids: Vec<u16> = (0..usize::from(MAX_PACKET_ID) - 1)
        .map(|_| qos2_session.next_packet_id())
        .collect();
    assert_eq!(qos2_ids, expected_without_reserved);
}

/// DF-42: Prove packet-ID exhaustion returns `None` without hanging, and
/// that a single freed ID reallocates immediately. Also verify that runtime
/// setters clamp at `65_535` and concurrent `try_next_packet_id` calls do not
/// hang or panic.
#[test]
fn tc_051_packet_id_exhaustion_returns_none_without_hanging() {
    use broker_protocol::QoS;
    use bytes::Bytes;
    use std::sync::Arc;
    use std::thread;

    let manager = SessionManager::new();
    // A window of exactly 65 533 holds 65 533 inflight IDs; one more QoS 1
    // downlink spills and one QoS 2 outbound id occupies the last slot:
    // 65 535 distinct non-zero IDs in total, leaving none free.
    let (session, _) = manager.get_or_create("tc051-exhaust", false);
    session.set_max_inflight(65_533);
    let topic = Topic::new("tc051/exh").unwrap();
    let qos2_topic = Topic::new("tc051/qos2exh").unwrap();
    let payload = Bytes::from_static(b"x");

    for pid in 1..=65_533 {
        let entry = InflightMessage {
            packet_id: pid,
            topic: topic.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            payload: payload.clone(),
            enqueued_at: Instant::now(),
            publish_at_ms: Some(now_ms()),
            message_expiry_interval: None,
            v5_props: StoredV5Props::default(),
            from_rule: false,
        };
        assert!(
            matches!(
                session.track_inflight_or_spill(entry),
                InflightTrackOutcome::Tracked
            ),
            "pid {pid} must be tracked in the window"
        );
    }
    assert_eq!(session.inflight_len(), 65_533);

    let spill_entry = InflightMessage {
        packet_id: 65_534,
        topic,
        qos: QoS::AtLeastOnce,
        retain: false,
        payload,
        enqueued_at: Instant::now(),
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    };
    assert_eq!(
        session.track_inflight_or_spill(spill_entry),
        InflightTrackOutcome::Spilled,
        "the window is full so the next downlink spills"
    );
    assert_eq!(session.inflight_spill_len(), 1);

    assert!(session.track_qos2_outbound(Qos2OutboundEntry {
        packet_id: 65_535,
        topic: qos2_topic,
        retain: false,
        payload: Bytes::from_static(b"x"),
        rec_received: false,
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }));

    // --- All 65 535 non-zero IDs are occupied: allocation fails closed ---
    assert!(
        session.try_next_packet_id().is_none(),
        "try_next_packet_id must return None instead of looping forever"
    );
    assert_eq!(
        session.alloc_qos1_downlink_with_props(
            Topic::new("tc051/exh2").unwrap(),
            QoS::AtLeastOnce,
            false,
            Bytes::from_static(b"x"),
            Instant::now(),
            None,
            StoredV5Props::default(),
        ),
        (0, InflightTrackOutcome::Dropped),
        "the unchecked allocator returns id 0 with Dropped when exhausted"
    );

    // --- Freeing one occupied ID reallocates it immediately ---
    assert!(session.ack_inflight(1), "id 1 is tracked and can be acked");
    assert_eq!(
        session.try_next_packet_id(),
        Some(1),
        "the freed id must be the next allocation"
    );

    // --- Runtime setters clamp at 65 535 ---
    manager.set_max_qos1_inflight(100_000);
    assert_eq!(
        manager.max_qos1_inflight(),
        65_535,
        "set_max_qos1_inflight clamps at 65_535"
    );
    manager.set_max_qos1_spill(100_000);
    assert_eq!(
        manager.max_qos1_spill(),
        65_535,
        "set_max_qos1_spill clamps at 65_535"
    );

    // --- Concurrent calls do not hang or panic ---
    let session_a = Arc::new(manager.get_or_create("tc051-thr-a", false));
    let session_b = Arc::new(manager.get_or_create("tc051-thr-b", false));
    let mut handles = vec![];
    for _ in 0..10 {
        let sa = Arc::clone(&session_a);
        let sb = Arc::clone(&session_b);
        handles.push(thread::spawn(move || {
            sa.0.try_next_packet_id().unwrap_or(0)
        }));
        handles.push(thread::spawn(move || {
            sb.0.try_next_packet_id().unwrap_or(0)
        }));
    }
    for h in handles {
        let _ = h.join().unwrap();
    }
}
