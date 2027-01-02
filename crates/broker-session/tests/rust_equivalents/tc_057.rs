//! Integration tests for `broker-session` connection registry and channel metadata behaviour.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, InflightMessage, Qos2InboundEntry, QueuedMessage, Session, SessionKey,
    SessionManager, StoredV5Props, DEFAULT_CLIENT_RECEIVE_MAXIMUM, DEFAULT_MAX_PACKET_SIZE,
    DEFAULT_MAX_QOS1_INFLIGHT, MAX_EXPIRY_SWEEP, SESSION_EXPIRY_NEVER,
};
use bytes::Bytes;
use std::sync::Arc;
use std::time::Instant;

/// MQTT 3.1.1 protocol version identifier.
const MQTT_V4: u8 = 4;

/// MQTT 5.0 protocol version identifier.
const MQTT_V5: u8 = 5;

/// Default keepalive interval in seconds for test bindings.
const DEFAULT_KEEPALIVE_SECS: u16 = 60;

/// Updated keepalive interval in seconds for metadata mutation checks.
const UPDATED_KEEPALIVE_SECS: u16 = 90;

/// Session expiry interval in seconds for detached expiry checks.
const DURABLE_EXPIRY_SECS: u32 = 60;

/// Extra seconds added past expiry to force deterministic pruning.
const EXPIRY_SAFETY_MARGIN_SECS: u64 = 5;

/// Milliseconds per second for timestamp arithmetic.
const MS_PER_SEC: u64 = 1_000;

/// Configured QoS 1 inflight limit for reader consistency checks.
const READER_INFLIGHT_MAX: usize = 32;

/// Configured QoS 2 inbound limit for reader consistency checks.
const READER_AWAITING_REL_MAX: u32 = 64;

/// Configured offline queue limit for reader consistency checks.
const READER_MQUEUE_MAX: usize = 1_000;

/// Client Receive Maximum used for clean-start open-session checks.
const OPEN_SESSION_RECV_MAX: u16 = 100;

/// Expanded server inflight cap used to verify client Receive Maximum clamping.
const EXPANDED_SERVER_INFLIGHT_MAX: usize = 200;

/// Smaller client Receive Maximum used to verify effective limit clamping.
const CLAMPED_CLIENT_RECV_MAX: u16 = 40;

/// Number of connections in each live-connection group.
const LIVE_GROUP_COUNT: usize = 50;

/// Total expected bound live connections across both groups.
const TOTAL_LIVE_CONNECTIONS: usize = LIVE_GROUP_COUNT * 2;

/// Base connection identifier for the first live connection group.
const FIRST_GROUP_CONN_BASE: u64 = 1_000;

/// Base connection identifier for the second live connection group.
const SECOND_GROUP_CONN_BASE: u64 = 2_000;

/// Connection identifier for the detached durable peer in live-stream checks.
const DETACHED_PEER_CONN_ID: u64 = 3_000;

/// Unmatched connection identifier used for stale-unbind guard checks.
const WRONG_CONN_ID: u64 = 999;

fn parse_topic(raw: &str) -> Topic {
    match Topic::new(raw) {
        Ok(topic) => topic,
        Err(err) => panic!("static topic `{raw}` must parse: {err}"),
    }
}

fn parse_filter(raw: &str) -> TopicFilter {
    match TopicFilter::new(raw) {
        Ok(filter) => filter,
        Err(err) => panic!("static filter `{raw}` must parse: {err}"),
    }
}

fn make_bind_meta(conn_id: u64, username: Option<&str>, peerhost: Option<&str>) -> ConnectBindMeta {
    ConnectBindMeta {
        conn_id,
        username: username.map(str::to_string),
        verified_username: username.map(str::to_string),
        is_superuser: false,
        peerhost: peerhost.map(str::to_string),
        keepalive_secs: DEFAULT_KEEPALIVE_SECS,
        client_alias_max: 0,
        will: None,
    }
}

fn bind_v5_session(
    manager: &SessionManager,
    tenant: &str,
    client_id: &str,
    clean_start: bool,
    expiry: u32,
    receive_max: u16,
    conn_id: u64,
) -> (Arc<Session>, bool, Vec<TopicFilter>, Option<u64>) {
    manager.connect_bind_v5_in_tenant(
        tenant,
        client_id,
        clean_start,
        None,
        MQTT_V5,
        expiry,
        receive_max,
        DEFAULT_MAX_PACKET_SIZE,
        Some(make_bind_meta(conn_id, None, None)),
    )
}

fn make_queued_message(topic: &str, payload: &'static [u8]) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(payload),
        publish_at_ms: Some(now_ms()),
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn make_inflight_message(packet_id: u16, topic: &str, payload: &'static [u8]) -> InflightMessage {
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

fn make_qos2_inbound(topic: &str, payload: &'static [u8]) -> Qos2InboundEntry {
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

fn sorted_tenant_client_pairs(sessions: Vec<Arc<Session>>) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = sessions
        .into_iter()
        .map(|session| (session.tenant_id.read().clone(), session.client_id.clone()))
        .collect();
    pairs.sort();
    pairs
}

#[test]
fn tc_057_all_channels_lists_empty_then_connected_and_detached_sessions() {
    let manager = SessionManager::new();
    assert!(manager.all_sessions().is_empty());
    assert!(manager.active_client_ids().is_empty());
    assert!(manager
        .active_client_ids_in_tenant(DEFAULT_TENANT_ID)
        .is_empty());
    assert!(manager.active_sessions().is_empty());
    assert!(manager.connected_sessions().is_empty());
    assert!(manager.sessions_for_client("dup").is_empty());

    let (_clean, present_clean, swept_clean, superseded_clean) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "c-clean",
        true,
        0,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        101,
    );
    assert!(!present_clean);
    assert!(swept_clean.is_empty());
    assert!(superseded_clean.is_none());

    let (_durable, present_durable, swept_durable, superseded_durable) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "c-durable",
        false,
        SESSION_EXPIRY_NEVER,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        102,
    );
    assert!(!present_durable);
    assert!(swept_durable.is_empty());
    assert!(superseded_durable.is_none());

    let (dup_default, _, _, _) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "dup",
        true,
        0,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        103,
    );
    let (dup_tenant_a, _, _, _) = bind_v5_session(
        &manager,
        "tenant-a",
        "dup",
        false,
        SESSION_EXPIRY_NEVER,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        104,
    );
    assert_ne!(dup_default.id, dup_tenant_a.id);

    let expected_all_initial = vec![
        (DEFAULT_TENANT_ID.to_string(), "c-clean".to_string()),
        (DEFAULT_TENANT_ID.to_string(), "c-durable".to_string()),
        (DEFAULT_TENANT_ID.to_string(), "dup".to_string()),
        ("tenant-a".to_string(), "dup".to_string()),
    ];
    assert_eq!(
        sorted_tenant_client_pairs(manager.all_sessions()),
        expected_all_initial
    );
    assert_eq!(
        sorted_tenant_client_pairs(manager.active_sessions()),
        expected_all_initial
    );
    let mut connected_pairs: Vec<(String, String)> = manager
        .connected_sessions()
        .into_iter()
        .map(|(tenant, session)| (tenant, session.client_id.clone()))
        .collect();
    connected_pairs.sort();
    assert_eq!(connected_pairs, expected_all_initial);
    assert_eq!(
        manager.active_client_ids(),
        vec![
            "c-clean".to_string(),
            "c-durable".to_string(),
            "dup".to_string(),
            "dup".to_string(),
        ]
    );
    assert_eq!(
        manager.active_client_ids_in_tenant(DEFAULT_TENANT_ID),
        vec![
            "c-clean".to_string(),
            "c-durable".to_string(),
            "dup".to_string(),
        ]
    );
    assert_eq!(
        manager.active_client_ids_in_tenant("tenant-a"),
        vec!["dup".to_string()]
    );
    assert!(manager
        .active_client_ids_in_tenant("tenant-missing")
        .is_empty());

    let mut dup_entries: Vec<(String, u64)> = manager
        .sessions_for_client("dup")
        .into_iter()
        .map(|(tenant, session)| (tenant, session.id.0))
        .collect();
    dup_entries.sort();
    assert_eq!(
        dup_entries,
        vec![
            (DEFAULT_TENANT_ID.to_string(), dup_default.id.0),
            ("tenant-a".to_string(), dup_tenant_a.id.0),
        ]
    );

    assert!(manager.unbind_connection("c-clean", 101).is_empty());
    assert!(manager.unbind_connection("c-durable", 102).is_empty());

    let expected_all_after_unbind = vec![
        (DEFAULT_TENANT_ID.to_string(), "c-durable".to_string()),
        (DEFAULT_TENANT_ID.to_string(), "dup".to_string()),
        ("tenant-a".to_string(), "dup".to_string()),
    ];
    let expected_active_after_unbind = vec![
        (DEFAULT_TENANT_ID.to_string(), "dup".to_string()),
        ("tenant-a".to_string(), "dup".to_string()),
    ];
    assert_eq!(
        sorted_tenant_client_pairs(manager.all_sessions()),
        expected_all_after_unbind
    );
    assert_eq!(
        sorted_tenant_client_pairs(manager.active_sessions()),
        expected_active_after_unbind
    );
    let mut connected_after: Vec<(String, String)> = manager
        .connected_sessions()
        .into_iter()
        .map(|(tenant, session)| (tenant, session.client_id.clone()))
        .collect();
    connected_after.sort();
    assert_eq!(connected_after, expected_active_after_unbind);
    assert_eq!(
        manager.active_client_ids(),
        vec!["dup".to_string(), "dup".to_string()]
    );
    assert_eq!(
        manager.active_client_ids_in_tenant(DEFAULT_TENANT_ID),
        vec!["dup".to_string()]
    );

    assert!(manager
        .unbind_connection_in_tenant("tenant-a", "dup", 104)
        .is_empty());
    assert_eq!(
        sorted_tenant_client_pairs(manager.all_sessions()),
        expected_all_after_unbind
    );
    assert_eq!(manager.active_client_ids(), vec!["dup".to_string()]);
    assert!(manager.active_client_ids_in_tenant("tenant-a").is_empty());

    let mut dup_states: Vec<(String, bool)> = manager
        .sessions_for_client("dup")
        .into_iter()
        .map(|(tenant, session)| (tenant, *session.connected.read()))
        .collect();
    dup_states.sort();
    assert_eq!(
        dup_states,
        vec![
            (DEFAULT_TENANT_ID.to_string(), true),
            ("tenant-a".to_string(), false),
        ]
    );
}

#[test]
fn tc_057_channel_stats_readers_match_across_client_and_connection_lookups() {
    let manager = SessionManager::new();
    manager.set_max_qos1_inflight(READER_INFLIGHT_MAX);
    manager.set_max_awaiting_rel(READER_AWAITING_REL_MAX);
    manager.set_max_offline_queue(Some(READER_MQUEUE_MAX));

    let client_id = "reader-client";
    let conn_id = 201;
    let (session, present, swept, superseded) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        client_id,
        false,
        DURABLE_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        conn_id,
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert!(superseded.is_none());

    manager.add_subscription(client_id, parse_filter("sensors/b"), QoS::AtMostOnce);
    manager.add_subscription(client_id, parse_filter("sensors/a"), QoS::AtLeastOnce);

    let Some(info_default) = manager.client_info(client_id) else {
        panic!("default client_info must exist for bound session");
    };
    let Some(info_tenant) = manager.client_info_in_tenant(DEFAULT_TENANT_ID, client_id) else {
        panic!("tenant client_info must exist for bound session");
    };
    let Some(by_client) = manager.get(client_id) else {
        panic!("session lookup by client id must succeed");
    };
    let Some(by_conn) = manager.session_for_conn(conn_id) else {
        panic!("session lookup by connection id must succeed");
    };

    assert_eq!(info_default, info_tenant);
    assert_eq!(
        manager.key_for_conn(conn_id),
        Some(SessionKey::default_tenant(client_id))
    );
    assert_eq!(
        manager.client_id_for_conn(conn_id),
        Some(client_id.to_string())
    );
    assert_eq!(by_client.id, session.id);
    assert_eq!(by_conn.id, session.id);

    assert_eq!(
        info_default.subscriptions,
        vec!["sensors/a".to_string(), "sensors/b".to_string()]
    );
    assert_eq!(info_default.queued, 0);
    assert!(!info_default.clean_start);
    assert!(info_default.connected);
    assert_eq!(info_default.conn_id, Some(conn_id));
    assert_eq!(by_client.subscriptions.read().len(), 2);
    assert_eq!(by_conn.subscriptions.read().len(), 2);
    assert_eq!(by_client.offline_len(), 0);
    assert_eq!(by_conn.offline_len(), 0);
    assert_eq!(by_client.inflight_total_len(), 0);
    assert_eq!(by_conn.inflight_total_len(), 0);
    assert_eq!(by_client.qos2_inbound_len(), 0);
    assert_eq!(by_conn.qos2_inbound_len(), 0);

    // Static session bounds remain visible and consistent across readers.
    assert_eq!(by_client.max_inflight(), READER_INFLIGHT_MAX);
    assert_eq!(by_conn.max_inflight(), READER_INFLIGHT_MAX);
    assert_eq!(by_client.max_awaiting_rel(), READER_AWAITING_REL_MAX);
    assert_eq!(by_conn.max_awaiting_rel(), READER_AWAITING_REL_MAX);
    assert_eq!(by_client.session_expiry(), DURABLE_EXPIRY_SECS);
    assert_eq!(by_conn.session_expiry(), DURABLE_EXPIRY_SECS);
    assert_eq!(manager.max_offline_queue(), Some(READER_MQUEUE_MAX));

    assert!(manager.queue_offline(client_id, make_queued_message("sensors/a", b"q1")));
    assert!(session.track_inflight(make_inflight_message(1, "sensors/a", b"inf1")));
    assert!(session.store_qos2_inbound(2, make_qos2_inbound("sensors/b", b"qos2")));

    let Some(updated_info) = manager.client_info(client_id) else {
        panic!("client_info must exist after traffic updates");
    };
    let Some(updated_conn) = manager.session_for_conn(conn_id) else {
        panic!("session_for_conn must exist after traffic updates");
    };
    assert_eq!(updated_info.queued, 1);
    assert_eq!(updated_conn.offline_len(), 1);
    assert_eq!(updated_conn.inflight_total_len(), 1);
    assert_eq!(updated_conn.qos2_inbound_len(), 1);
    assert_eq!(updated_conn.max_inflight(), READER_INFLIGHT_MAX);
    assert_eq!(updated_conn.max_awaiting_rel(), READER_AWAITING_REL_MAX);

    assert!(manager.unbind_connection(client_id, conn_id).is_empty());
    assert!(manager.session_for_conn(conn_id).is_none());
    assert!(manager.key_for_conn(conn_id).is_none());
    assert!(manager.client_id_for_conn(conn_id).is_none());

    let Some(detached_info) = manager.client_info(client_id) else {
        panic!("durable session remains readable after detach");
    };
    assert!(!detached_info.connected);
    assert_eq!(detached_info.conn_id, None);
    assert_eq!(detached_info.queued, 1);
    assert_eq!(
        detached_info.subscriptions,
        vec!["sensors/a".to_string(), "sensors/b".to_string()]
    );
}

#[test]
fn tc_057_disconnected_session_count_tracks_bind_detach_and_removal() {
    let manager = SessionManager::new();
    let baseline_disconnected = manager.session_count() - manager.connected_count() as usize;
    assert_eq!(baseline_disconnected, 0);
    assert_eq!(manager.session_count_in_tenant(DEFAULT_TENANT_ID), 0);
    assert_eq!(
        manager.live_connection_count_in_tenant(DEFAULT_TENANT_ID),
        0
    );

    let durable_id = "disc-stat-durable";
    let (durable, present_durable, swept_durable, superseded_durable) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        durable_id,
        false,
        DURABLE_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        301,
    );
    assert!(!present_durable);
    assert!(swept_durable.is_empty());
    assert!(superseded_durable.is_none());

    // A live connected session does not increment the disconnected count.
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 1);
    assert_eq!(manager.session_count_in_tenant(DEFAULT_TENANT_ID), 1);
    assert_eq!(
        manager.live_connection_count_in_tenant(DEFAULT_TENANT_ID),
        1
    );
    assert_eq!(
        manager.session_count() - manager.connected_count() as usize,
        baseline_disconnected
    );

    let clean_id = "disc-stat-clean";
    let (_clean, _, _, _) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        clean_id,
        true,
        0,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        302,
    );
    assert_eq!(manager.session_count(), 2);
    assert_eq!(manager.connected_count(), 2);

    // Unbinding a clean session drops it immediately without adding a disconnected session.
    assert!(manager.unbind_connection(clean_id, 302).is_empty());
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 1);
    assert_eq!(
        manager.session_count() - manager.connected_count() as usize,
        baseline_disconnected
    );

    // Detaching the durable session increases the disconnected count by one.
    assert!(manager.unbind_connection(durable_id, 301).is_empty());
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 0);
    assert_eq!(manager.session_count_in_tenant(DEFAULT_TENANT_ID), 1);
    assert_eq!(
        manager.live_connection_count_in_tenant(DEFAULT_TENANT_ID),
        0
    );
    assert_eq!(
        manager.session_count() - manager.connected_count() as usize,
        baseline_disconnected + 1
    );
    let detached_in_all: Vec<String> = manager
        .all_sessions()
        .into_iter()
        .filter(|session| !*session.connected.read())
        .map(|session| session.client_id.clone())
        .collect();
    assert_eq!(detached_in_all, vec![durable_id.to_string()]);

    // Expiring and pruning the detached session returns the disconnected count to baseline.
    let expired_at = now_ms()
        .saturating_sub((u64::from(DURABLE_EXPIRY_SECS) + EXPIRY_SAFETY_MARGIN_SECS) * MS_PER_SEC);
    *durable.ended_at_ms.write() = Some(expired_at);
    let pruned = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(pruned.len(), 1);
    assert_eq!(pruned[0].0, durable_id);
    assert!(pruned[0].1.is_empty());

    assert_eq!(manager.session_count(), 0);
    assert_eq!(manager.connected_count(), 0);
    assert_eq!(manager.session_count_in_tenant(DEFAULT_TENANT_ID), 0);
    assert_eq!(
        manager.live_connection_count_in_tenant(DEFAULT_TENANT_ID),
        0
    );
    assert_eq!(
        manager.session_count() - manager.connected_count() as usize,
        baseline_disconnected
    );

    // Replacing a detached durable session with a clean bind and unbinding also returns to zero.
    let replace_id = "disc-stat-replace";
    let (_d2, _, _, _) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        replace_id,
        false,
        SESSION_EXPIRY_NEVER,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        303,
    );
    assert!(manager.unbind_connection(replace_id, 303).is_empty());
    assert_eq!(
        manager.session_count() - manager.connected_count() as usize,
        1
    );
    let (_fresh_clean, present_fresh, _, superseded_fresh) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        replace_id,
        true,
        0,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        304,
    );
    assert!(!present_fresh);
    assert!(superseded_fresh.is_none());
    assert_eq!(
        manager.session_count() - manager.connected_count() as usize,
        0
    );
    assert!(manager.unbind_connection(replace_id, 304).is_empty());
    assert_eq!(manager.session_count(), 0);
    assert_eq!(manager.connected_count(), 0);
}

#[test]
fn tc_057_get_set_channel_info_updates_metadata_and_clears_on_unbind() {
    let manager = SessionManager::new();
    let client_id = "info-client";
    assert!(manager.client_info(client_id).is_none());
    assert!(manager
        .client_info_in_tenant("tenant-b", client_id)
        .is_none());

    let (session, present, swept, superseded) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        client_id,
        true,
        None,
        MQTT_V4,
        0,
        OPEN_SESSION_RECV_MAX,
        DEFAULT_MAX_PACKET_SIZE,
        Some(make_bind_meta(401, Some("alice"), Some("127.0.0.1"))),
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert!(superseded.is_none());

    let (peer_session, _, _, _) = bind_v5_session(
        &manager,
        "tenant-b",
        client_id,
        true,
        0,
        OPEN_SESSION_RECV_MAX,
        402,
    );
    assert_ne!(session.id, peer_session.id);

    let Some(initial) = manager.client_info(client_id) else {
        panic!("client_info must return stored metadata after bind");
    };
    assert_eq!(initial.client_id, client_id);
    assert_eq!(initial.tenant_id, DEFAULT_TENANT_ID);
    assert_eq!(initial.session_id, session.id.0);
    assert_eq!(initial.conn_id, Some(401));
    assert_eq!(initial.keepalive_secs, DEFAULT_KEEPALIVE_SECS);
    assert!(initial.clean_start);
    assert!(initial.connected);
    assert_eq!(initial.queued, 0);
    assert!(initial.subscriptions.is_empty());
    assert_eq!(session.protocol_version(), MQTT_V4);
    assert_eq!(session.username.read().as_deref(), Some("alice"));
    assert_eq!(session.peerhost.read().as_deref(), Some("127.0.0.1"));

    // Mutate protocol version, keepalive, and subscriptions, then verify reads observe updates.
    session.set_protocol_version(MQTT_V5);
    *session.keepalive_secs.write() = UPDATED_KEEPALIVE_SECS;
    manager.add_subscription(client_id, parse_filter("chan/info"), QoS::AtLeastOnce);

    let Some(updated) = manager.client_info(client_id) else {
        panic!("client_info must return updated metadata");
    };
    assert_eq!(updated.keepalive_secs, UPDATED_KEEPALIVE_SECS);
    assert_eq!(updated.subscriptions, vec!["chan/info".to_string()]);
    let Some(fetched) = manager.get(client_id) else {
        panic!("session must remain retrievable after metadata update");
    };
    assert_eq!(fetched.protocol_version(), MQTT_V5);

    let Some(peer_info) = manager.client_info_in_tenant("tenant-b", client_id) else {
        panic!("other tenant session must stay isolated");
    };
    assert_eq!(peer_info.tenant_id, "tenant-b");
    assert_eq!(peer_info.conn_id, Some(402));
    assert_eq!(peer_info.keepalive_secs, DEFAULT_KEEPALIVE_SECS);
    assert!(peer_info.subscriptions.is_empty());
    assert_eq!(peer_session.protocol_version(), MQTT_V5);

    let unbind_swept = manager.unbind_connection(client_id, 401);
    assert_eq!(unbind_swept.len(), 1);
    assert_eq!(unbind_swept[0].as_str(), "chan/info");
    assert!(manager.client_info(client_id).is_none());
    assert!(manager.get(client_id).is_none());
    assert!(manager.session_for_conn(401).is_none());
    assert!(manager
        .client_info_in_tenant("tenant-b", client_id)
        .is_some());
}

#[test]
fn tc_057_get_set_channel_stats_starts_zero_tracks_counts_and_clears_on_unbind() {
    let manager = SessionManager::new();
    let client_id = "stats-client";
    let conn_id = 501;
    let (session, present, swept, superseded) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        client_id,
        true,
        0,
        OPEN_SESSION_RECV_MAX,
        conn_id,
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert!(superseded.is_none());

    let Some(initial_info) = manager.client_info(client_id) else {
        panic!("client_info must exist after bind");
    };
    let Some(initial_conn) = manager.session_for_conn(conn_id) else {
        panic!("session_for_conn must exist after bind");
    };
    assert_eq!(initial_info.queued, 0);
    assert!(initial_info.subscriptions.is_empty());
    assert_eq!(initial_conn.offline_len(), 0);
    assert_eq!(initial_conn.inflight_total_len(), 0);
    assert_eq!(initial_conn.qos2_inbound_len(), 0);

    // Record first update: one inflight QoS 1 message and one subscription.
    assert!(session.track_inflight(make_inflight_message(10, "stats/t", b"m1")));
    manager.add_subscription(client_id, parse_filter("stats/t"), QoS::AtLeastOnce);

    let Some(mid_info) = manager.client_info(client_id) else {
        panic!("client_info must exist after first update");
    };
    let Some(mid_conn) = manager.session_for_conn(conn_id) else {
        panic!("session_for_conn must exist after first update");
    };
    assert_eq!(mid_info.queued, 0);
    assert_eq!(mid_info.subscriptions, vec!["stats/t".to_string()]);
    assert_eq!(mid_conn.inflight_total_len(), 1);
    assert_eq!(mid_conn.qos2_inbound_len(), 0);

    // Record second update: three queued messages and two QoS 2 inbound entries.
    assert!(manager.queue_offline(client_id, make_queued_message("stats/t", b"q1")));
    assert!(manager.queue_offline(client_id, make_queued_message("stats/t", b"q2")));
    assert!(manager.queue_offline(client_id, make_queued_message("stats/t", b"q3")));
    assert!(session.store_qos2_inbound(21, make_qos2_inbound("stats/t", b"r1")));
    assert!(session.store_qos2_inbound(22, make_qos2_inbound("stats/t", b"r2")));

    let Some(final_info) = manager.client_info(client_id) else {
        panic!("client_info must exist after second update");
    };
    let Some(final_conn) = manager.session_for_conn(conn_id) else {
        panic!("session_for_conn must exist after second update");
    };
    assert_eq!(final_info.queued, 3);
    assert_eq!(final_conn.offline_len(), 3);
    assert_eq!(final_conn.inflight_total_len(), 1);
    assert_eq!(final_conn.qos2_inbound_len(), 2);
    assert_eq!(final_info.subscriptions, vec!["stats/t".to_string()]);

    let unbind_swept = manager.unbind_connection(client_id, conn_id);
    assert_eq!(unbind_swept.len(), 1);
    assert_eq!(unbind_swept[0].as_str(), "stats/t");
    assert!(manager.client_info(client_id).is_none());
    assert!(manager.get(client_id).is_none());
    assert!(manager.session_for_conn(conn_id).is_none());
}

#[test]
fn tc_057_live_connections_enumerates_all_bound_handles_and_excludes_detached() {
    let manager = SessionManager::new();
    let mut expected: Vec<(String, String, u64)> = Vec::with_capacity(TOTAL_LIVE_CONNECTIONS);

    for idx in 0..LIVE_GROUP_COUNT {
        let client_id = format!("tcp-conn-{idx:03}");
        let conn_id = FIRST_GROUP_CONN_BASE + idx as u64;
        let (_session, present, _, _) = bind_v5_session(
            &manager,
            DEFAULT_TENANT_ID,
            &client_id,
            true,
            0,
            DEFAULT_CLIENT_RECEIVE_MAXIMUM,
            conn_id,
        );
        assert!(!present);
        expected.push((DEFAULT_TENANT_ID.to_string(), client_id, conn_id));
    }

    for idx in 0..LIVE_GROUP_COUNT {
        let client_id = format!("ws-conn-{idx:03}");
        let conn_id = SECOND_GROUP_CONN_BASE + idx as u64;
        let (_session, present, _, _) = bind_v5_session(
            &manager,
            "ws-tenant",
            &client_id,
            true,
            0,
            DEFAULT_CLIENT_RECEIVE_MAXIMUM,
            conn_id,
        );
        assert!(!present);
        expected.push(("ws-tenant".to_string(), client_id, conn_id));
    }
    expected.sort();

    // Add one unbound connected session and one detached durable session.
    let (unbound, unbound_present) = manager.get_or_create("unbound-session", true);
    assert!(!unbound_present);
    assert!(unbound.conn_id.read().is_none());

    let (_detached, _, _, _) = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "detached-durable",
        false,
        SESSION_EXPIRY_NEVER,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DETACHED_PEER_CONN_ID,
    );
    assert!(manager
        .unbind_connection("detached-durable", DETACHED_PEER_CONN_ID)
        .is_empty());

    let mut actual: Vec<(String, String, u64)> = manager
        .connected_sessions()
        .into_iter()
        .map(|(tenant, session)| {
            let Some(cid) = *session.conn_id.read() else {
                panic!("connected_sessions must yield only bound handles");
            };
            (tenant, session.client_id.clone(), cid)
        })
        .collect();
    actual.sort();

    assert_eq!(actual.len(), TOTAL_LIVE_CONNECTIONS);
    assert_eq!(actual, expected);
    assert_eq!(manager.active_sessions().len(), TOTAL_LIVE_CONNECTIONS + 1);
    assert_eq!(manager.all_sessions().len(), TOTAL_LIVE_CONNECTIONS + 2);
    assert_eq!(
        manager.live_connection_count_in_tenant(DEFAULT_TENANT_ID),
        LIVE_GROUP_COUNT + 1
    );
    assert_eq!(
        manager.live_connection_count_in_tenant("ws-tenant"),
        LIVE_GROUP_COUNT
    );
    assert_eq!(
        manager.session_count_in_tenant("ws-tenant"),
        LIVE_GROUP_COUNT
    );

    for (tenant, client_id, conn_id) in &expected {
        assert!(manager
            .unbind_connection_in_tenant(tenant, client_id, *conn_id)
            .is_empty());
    }
    assert!(manager.connected_sessions().is_empty());
    assert_eq!(manager.live_connection_count_in_tenant("ws-tenant"), 0);
    assert_eq!(manager.session_count_in_tenant("ws-tenant"), 0);
    assert_eq!(
        manager.active_client_ids(),
        vec!["unbound-session".to_string()]
    );
}

#[test]
fn tc_057_open_session_clean_start_sets_inflight_limit_replaces_and_unbinds() {
    let manager = SessionManager::new();
    assert_eq!(manager.max_qos1_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);

    let client_id = "open-client";
    let (session1, present1, swept1, superseded1) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        client_id,
        true,
        None,
        MQTT_V5,
        0,
        OPEN_SESSION_RECV_MAX,
        DEFAULT_MAX_PACKET_SIZE,
        Some(make_bind_meta(601, Some("device-user"), Some("127.0.0.1"))),
    );
    assert!(!present1);
    assert!(swept1.is_empty());
    assert!(superseded1.is_none());
    assert_eq!(
        session1.effective_inflight_limit(),
        usize::from(OPEN_SESSION_RECV_MAX)
    );
    assert_eq!(session1.client_receive_maximum(), OPEN_SESSION_RECV_MAX);
    assert_eq!(session1.max_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert_eq!(session1.session_expiry(), 0);
    assert!(*session1.connected.read());
    assert_eq!(*session1.conn_id.read(), Some(601));
    assert_eq!(session1.username.read().as_deref(), Some("device-user"));
    assert_eq!(session1.peerhost.read().as_deref(), Some("127.0.0.1"));

    manager.add_subscription(client_id, parse_filter("open/stale"), QoS::AtLeastOnce);

    // Second clean-start open replaces the first session and keeps the inflight limit.
    let (session2, present2, swept2, superseded2) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        client_id,
        true,
        None,
        MQTT_V5,
        0,
        OPEN_SESSION_RECV_MAX,
        DEFAULT_MAX_PACKET_SIZE,
        Some(make_bind_meta(602, Some("device-user"), Some("127.0.0.1"))),
    );
    assert!(!present2);
    assert_ne!(session2.id, session1.id);
    assert_eq!(superseded2, Some(601));
    assert_eq!(swept2.len(), 1);
    assert_eq!(swept2[0].as_str(), "open/stale");
    assert_eq!(
        session2.effective_inflight_limit(),
        usize::from(OPEN_SESSION_RECV_MAX)
    );
    assert_eq!(session2.client_receive_maximum(), OPEN_SESSION_RECV_MAX);
    assert!(!*session1.connected.read());
    assert_eq!(*session1.conn_id.read(), None);
    assert!(manager.session_for_conn(601).is_none());
    let Some(resolved2) = manager.session_for_conn(602) else {
        panic!("replacement connection must resolve to session2");
    };
    assert_eq!(resolved2.id, session2.id);
    assert_eq!(manager.connected_count(), 1);
    assert_eq!(manager.session_count(), 1);

    // Lower client Receive Maximum clamps the effective inflight limit below server max.
    manager.set_max_qos1_inflight(EXPANDED_SERVER_INFLIGHT_MAX);
    let (session3, present3, swept3, superseded3) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        client_id,
        true,
        None,
        MQTT_V5,
        0,
        CLAMPED_CLIENT_RECV_MAX,
        DEFAULT_MAX_PACKET_SIZE,
        Some(make_bind_meta(603, Some("device-user"), Some("127.0.0.1"))),
    );
    assert!(!present3);
    assert!(swept3.is_empty());
    assert_eq!(superseded3, Some(602));
    assert_eq!(session3.max_inflight(), EXPANDED_SERVER_INFLIGHT_MAX);
    assert_eq!(session3.client_receive_maximum(), CLAMPED_CLIENT_RECV_MAX);
    assert_eq!(
        session3.effective_inflight_limit(),
        usize::from(CLAMPED_CLIENT_RECV_MAX)
    );

    assert!(manager.unbind_connection(client_id, 603).is_empty());
    assert!(manager.get(client_id).is_none());
    assert!(manager.session_for_conn(603).is_none());
    assert_eq!(manager.connected_count(), 0);
    assert_eq!(manager.session_count(), 0);
}

#[test]
fn tc_057_register_and_unregister_channel_binds_and_clears_all_lookups() {
    let manager = SessionManager::new();
    let client_id = "reg-client";

    assert!(manager.get(client_id).is_none());
    assert!(manager.client_info(client_id).is_none());
    assert!(manager.sessions_for_client(client_id).is_empty());
    assert!(manager.session_for_conn(701).is_none());
    assert!(manager.key_for_conn(701).is_none());
    assert!(manager.client_id_for_conn(701).is_none());
    assert_eq!(manager.connected_count(), 0);
    assert_eq!(manager.session_count(), 0);

    let (default_session, present_default) = manager.get_or_create(client_id, true);
    assert!(!present_default);
    manager.bind_session(&default_session, 701);

    let (tenant_session, present_tenant, swept_tenant, superseded_tenant) = bind_v5_session(
        &manager,
        "tenant-reg",
        client_id,
        true,
        0,
        OPEN_SESSION_RECV_MAX,
        702,
    );
    assert!(!present_tenant);
    assert!(swept_tenant.is_empty());
    assert!(superseded_tenant.is_none());
    assert_ne!(default_session.id, tenant_session.id);

    let Some(found_default) = manager.get(client_id) else {
        panic!("default tenant lookup must succeed after bind");
    };
    let Some(found_tenant) = manager.get_in_tenant("tenant-reg", client_id) else {
        panic!("named tenant lookup must succeed after bind");
    };
    assert_eq!(found_default.id, default_session.id);
    assert_eq!(found_tenant.id, tenant_session.id);

    let Some(by_conn_701) = manager.session_for_conn(701) else {
        panic!("conn 701 must resolve to default session");
    };
    let Some(by_conn_702) = manager.session_for_conn(702) else {
        panic!("conn 702 must resolve to tenant-reg session");
    };
    assert_eq!(by_conn_701.id, default_session.id);
    assert_eq!(by_conn_702.id, tenant_session.id);
    assert_eq!(
        manager.key_for_conn(701),
        Some(SessionKey::default_tenant(client_id))
    );
    assert_eq!(
        manager.key_for_conn(702),
        Some(SessionKey::new("tenant-reg", client_id))
    );
    assert_eq!(manager.client_id_for_conn(701), Some(client_id.to_string()));
    assert_eq!(manager.client_id_for_conn(702), Some(client_id.to_string()));

    let mut by_client: Vec<(String, u64)> = manager
        .sessions_for_client(client_id)
        .into_iter()
        .map(|(tenant, session)| (tenant, session.id.0))
        .collect();
    by_client.sort();
    assert_eq!(
        by_client,
        vec![
            (DEFAULT_TENANT_ID.to_string(), default_session.id.0),
            ("tenant-reg".to_string(), tenant_session.id.0),
        ]
    );

    let Some(info_default) = manager.client_info(client_id) else {
        panic!("client_info must exist after bind");
    };
    assert!(info_default.connected);
    assert_eq!(info_default.conn_id, Some(701));
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(manager.session_count(), 2);

    // Unbinding with a mismatched connection id leaves the active binding intact.
    assert!(manager
        .unbind_connection(client_id, WRONG_CONN_ID)
        .is_empty());
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(manager.session_count(), 2);
    assert!(manager.session_for_conn(701).is_some());

    // Unbinding default tenant clears only default lookups.
    assert!(manager.unbind_connection(client_id, 701).is_empty());
    assert!(manager.get(client_id).is_none());
    assert!(manager.client_info(client_id).is_none());
    assert!(manager.session_for_conn(701).is_none());
    assert!(manager.key_for_conn(701).is_none());
    assert!(manager.client_id_for_conn(701).is_none());
    assert_eq!(manager.connected_count(), 1);
    assert_eq!(manager.session_count(), 1);
    assert!(manager.session_for_conn(702).is_some());

    // Unbinding named tenant clears remaining lookups and session entries.
    assert!(manager
        .unbind_connection_in_tenant("tenant-reg", client_id, 702)
        .is_empty());
    assert!(manager.get_in_tenant("tenant-reg", client_id).is_none());
    assert!(manager.session_for_conn(702).is_none());
    assert!(manager.key_for_conn(702).is_none());
    assert!(manager.client_id_for_conn(702).is_none());
    assert!(manager.sessions_for_client(client_id).is_empty());
    assert_eq!(manager.connected_count(), 0);
    assert_eq!(manager.session_count(), 0);
}
