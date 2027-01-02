//! Integration tests for session zone configuration, subscription tracking, and takeover.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, Qos2InboundEntry, QueuedMessage, Session, SessionId, SessionManager,
    StoredV5Props, SubscriptionOptions, DEFAULT_AWAIT_REL_TIMEOUT, DEFAULT_MAX_QOS1_INFLIGHT,
    DEFAULT_MAX_QOS2_INBOUND,
};
use broker_storage::{OfflineQueueStore, SubscriptionRecord, SubscriptionStore};
use bytes::Bytes;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// Secondary tenant name for cross-tenant isolation assertions.
const SECONDARY_TENANT: &str = "tenant-b";
/// MQTT 5.0 protocol version wire identifier.
const MQTT_V5: u8 = 5;
/// Synthetic keepalive interval in seconds for bound test connections.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// Client Receive Maximum value advertised in test connects.
const CLIENT_RECEIVE_MAX: u16 = 3;
/// Unlimited client maximum packet size sentinel (`0` means no client cap).
const NO_CLIENT_MAX_PACKET: u32 = 0;
/// Zero session expiry interval for clean-disconnect MQTT 5.0 sessions.
const ZERO_SESSION_EXPIRY: u32 = 0;
/// Durable session expiry interval in seconds for restart and detach tests.
const DURABLE_SESSION_EXPIRY: u32 = 300;
/// Default manager per-session subscription quota before reconfiguration.
const DEFAULT_MAX_SUBSCRIPTIONS: usize = 10_000;
/// Default manager connected inflight retry interval in milliseconds.
const DEFAULT_RETRY_INTERVAL_MS: u64 = 30_000;
/// Reconfigured per-session subscription quota for zone config tests.
const UPDATED_MAX_SUBSCRIPTIONS: usize = 17;
/// Reconfigured connected inflight retry interval in milliseconds.
const UPDATED_RETRY_INTERVAL_MS: u64 = 100;
/// Reconfigured per-session awaiting-PUBREL cap for zone config tests.
const UPDATED_MAX_AWAITING_REL: u32 = 19;
/// Reconfigured awaiting-PUBREL timeout in seconds for zone config tests.
const UPDATED_AWAIT_REL_TIMEOUT: u64 = 200;
/// Reconfigured per-session QoS 1 inflight cap above client Receive Maximum.
const UPDATED_MAX_QOS1_INFLIGHT: usize = 25;
/// Zero value used to test floor clamping on awaiting-PUBREL cap.
const ZERO_U32: u32 = 0;
/// Zero value used to test unlimited subscription quota and inflight floor.
const ZERO_USIZE: usize = 0;
/// Zero value used to test disabled awaiting-PUBREL timeout.
const ZERO_U64: u64 = 0;
/// Floor applied to non-zero-only per-session QoS 2 inbound cap.
const FLOOR_ONE_U32: u32 = 1;
/// Floor applied to non-zero-only per-session QoS 1 inflight cap.
const FLOOR_ONE_USIZE: usize = 1;
/// Disabled MQTT 5.0 subscription flag value (`no_local`, `rap`, `rh`).
const FLAG_OFF: u8 = 0;
/// Enabled MQTT 5.0 boolean subscription flag value (`no_local`, `rap`).
const FLAG_ON: u8 = 1;
/// MQTT 5.0 Retain Handling value that suppresses retained replay.
const RETAIN_HANDLING_NONE: u8 = 2;
/// Synthetic session identifier guaranteed not to match a fresh session.
const MISMATCHED_SESSION_ID: u64 = 999_999;
/// Primary synthetic connection identifier.
const CONN_ID_1: u64 = 101;
/// Secondary synthetic connection identifier.
const CONN_ID_2: u64 = 102;
/// Third synthetic connection identifier for peer or follow-up binds.
const CONN_ID_3: u64 = 103;
/// Fourth synthetic connection identifier for durable takeover tests.
const CONN_ID_4: u64 = 201;
/// Fifth synthetic connection identifier for durable takeover hand-off.
const CONN_ID_5: u64 = 202;
/// Sixth synthetic connection identifier for owner-mismatch takeover.
const CONN_ID_6: u64 = 203;
/// First QoS 2 inbound packet identifier used in capacity loops.
const FIRST_PACKET_ID: u16 = 1;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Scoped temporary directory that deletes its test files on drop.
struct TempStoreDir {
    path: PathBuf,
}

impl TempStoreDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "indra-tc062-{label}-{}-{seq}-{}",
            std::process::id(),
            now_ms()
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

fn parse_filter(raw: &str) -> TopicFilter {
    let Ok(filter) = TopicFilter::new(raw) else {
        panic!("static topic filter {raw} must parse");
    };
    filter
}

fn parse_topic(raw: &str) -> Topic {
    let Ok(topic) = Topic::new(raw) else {
        panic!("static topic {raw} must parse");
    };
    topic
}

fn open_sub_store(dir: &TempStoreDir) -> Arc<SubscriptionStore> {
    let Ok(store) = SubscriptionStore::open(dir.path()) else {
        panic!("temporary subscription store must open");
    };
    Arc::new(store)
}

#[allow(clippy::too_many_arguments)]
fn bind_v5(
    manager: &SessionManager,
    tenant: &str,
    client_id: &str,
    clean_start: bool,
    owner: Option<&str>,
    expiry: u32,
    receive_max: u16,
    conn_id: u64,
) -> (Arc<Session>, bool, Vec<TopicFilter>, Option<u64>) {
    manager.connect_bind_v5_in_tenant(
        tenant,
        client_id,
        clean_start,
        owner.map(Some),
        MQTT_V5,
        expiry,
        receive_max,
        NO_CLIENT_MAX_PACKET,
        Some(ConnectBindMeta {
            conn_id,
            username: owner.map(str::to_string),
            verified_username: owner.map(str::to_string),
            is_superuser: false,
            peerhost: None,
            keepalive_secs: TEST_KEEPALIVE_SECS,
            client_alias_max: 0,
            will: None,
        }),
    )
}

fn make_qos2_inbound(topic: &str) -> Qos2InboundEntry {
    Qos2InboundEntry {
        topic: parse_topic(topic),
        retain: false,
        arrival_at: Instant::now(),
        payload: Bytes::from_static(b"qos2-payload"),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    }
}

/// Verifies new, restored, and reconfigured sessions inherit current manager limits.
#[test]
fn tc_062_session_zone_config_applies_to_new_restored_and_reconfigured_sessions() {
    let sub_dir = TempStoreDir::new("zone-subs");
    let offline_dir = TempStoreDir::new("zone-offline");
    let sub_store = open_sub_store(&sub_dir);
    let Ok(raw_offline_store) = OfflineQueueStore::open(offline_dir.path()) else {
        panic!("temporary offline queue store must open");
    };
    let offline_store = Arc::new(raw_offline_store);

    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&sub_store));
    manager.set_offline_store(Arc::clone(&offline_store));

    assert_eq!(manager.max_subscriptions(), DEFAULT_MAX_SUBSCRIPTIONS);
    assert_eq!(manager.retry_interval_ms(), DEFAULT_RETRY_INTERVAL_MS);
    assert_eq!(manager.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(manager.await_rel_timeout(), DEFAULT_AWAIT_REL_TIMEOUT);
    assert_eq!(manager.max_qos1_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);

    let mut timeout_rx = manager.subscribe_await_rel_timeout();
    assert_eq!(*timeout_rx.borrow(), DEFAULT_AWAIT_REL_TIMEOUT);

    // Create initial sessions under default manager limits and persist durable state.
    let (first, present_first, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "zone-first",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        CLIENT_RECEIVE_MAX,
        CONN_ID_1,
    );
    assert!(!present_first);
    assert_eq!(first.max_awaiting_rel(), DEFAULT_MAX_QOS2_INBOUND);
    assert_eq!(first.max_inflight(), DEFAULT_MAX_QOS1_INFLIGHT);
    assert_eq!(first.client_receive_maximum(), CLIENT_RECEIVE_MAX);
    assert_eq!(
        first.effective_inflight_limit(),
        usize::from(CLIENT_RECEIVE_MAX)
    );
    manager.add_subscription("zone-first", parse_filter("zone/sub"), QoS::AtLeastOnce);

    let (_, _, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "zone-offline",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        CLIENT_RECEIVE_MAX,
        CONN_ID_2,
    );
    let swept = manager.unbind_connection("zone-offline", CONN_ID_2);
    assert!(swept.is_empty());
    let queued = manager.queue_offline(
        "zone-offline",
        QueuedMessage {
            topic: parse_topic("zone/queued"),
            qos: QoS::AtLeastOnce,
            retain: false,
            payload: Bytes::from_static(b"offline-msg"),
            publish_at_ms: Some(now_ms()),
            message_expiry_interval: None,
            v5_props: StoredV5Props::default(),
            shared_group: None,
            from_rule: false,
        },
    );
    assert!(queued);

    // Update manager zone settings and verify live watch notification.
    manager.set_max_subscriptions(UPDATED_MAX_SUBSCRIPTIONS);
    manager.set_retry_interval_ms(UPDATED_RETRY_INTERVAL_MS);
    manager.set_max_awaiting_rel(UPDATED_MAX_AWAITING_REL);
    manager.set_await_rel_timeout(UPDATED_AWAIT_REL_TIMEOUT);
    manager.set_max_qos1_inflight(UPDATED_MAX_QOS1_INFLIGHT);

    assert_eq!(manager.max_subscriptions(), UPDATED_MAX_SUBSCRIPTIONS);
    assert_eq!(manager.retry_interval_ms(), UPDATED_RETRY_INTERVAL_MS);
    assert_eq!(manager.max_awaiting_rel(), UPDATED_MAX_AWAITING_REL);
    assert_eq!(manager.await_rel_timeout(), UPDATED_AWAIT_REL_TIMEOUT);
    assert_eq!(manager.max_qos1_inflight(), UPDATED_MAX_QOS1_INFLIGHT);
    assert!(matches!(timeout_rx.has_changed(), Ok(true)));
    assert_eq!(*timeout_rx.borrow_and_update(), UPDATED_AWAIT_REL_TIMEOUT);

    // New session obtains updated manager bounds while keeping client Receive Maximum.
    let (second, present_second, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "zone-second",
        true,
        None,
        ZERO_SESSION_EXPIRY,
        CLIENT_RECEIVE_MAX,
        CONN_ID_3,
    );
    assert!(!present_second);
    assert_eq!(second.max_awaiting_rel(), UPDATED_MAX_AWAITING_REL);
    assert_eq!(second.max_inflight(), UPDATED_MAX_QOS1_INFLIGHT);
    assert_ne!(first.max_awaiting_rel(), second.max_awaiting_rel());
    assert_ne!(first.max_inflight(), second.max_inflight());
    assert_eq!(second.client_receive_maximum(), CLIENT_RECEIVE_MAX);
    assert_eq!(
        second.effective_inflight_limit(),
        usize::from(CLIENT_RECEIVE_MAX)
    );

    let Ok(max_rel_u16) = u16::try_from(UPDATED_MAX_AWAITING_REL) else {
        panic!("updated awaiting-PUBREL cap must fit in u16");
    };
    for pid in FIRST_PACKET_ID..=max_rel_u16 {
        assert!(
            second.store_qos2_inbound(pid, make_qos2_inbound("zone/q2/second")),
            "packet id {pid} must fit within updated awaiting-PUBREL cap"
        );
    }
    assert_eq!(second.qos2_inbound_len(), UPDATED_MAX_AWAITING_REL as usize);
    assert_eq!(
        second.awaiting_rel_cnt.load(Ordering::Relaxed),
        UPDATED_MAX_AWAITING_REL
    );
    assert!(!second.store_qos2_inbound(max_rel_u16 + 1, make_qos2_inbound("zone/q2/overflow")));

    // Restoring persisted sessions into a reconfigured manager applies current bounds.
    let restored_mgr = SessionManager::new();
    restored_mgr.set_max_subscriptions(UPDATED_MAX_SUBSCRIPTIONS);
    restored_mgr.set_retry_interval_ms(UPDATED_RETRY_INTERVAL_MS);
    restored_mgr.set_max_awaiting_rel(UPDATED_MAX_AWAITING_REL);
    restored_mgr.set_await_rel_timeout(UPDATED_AWAIT_REL_TIMEOUT);
    restored_mgr.set_max_qos1_inflight(UPDATED_MAX_QOS1_INFLIGHT);
    restored_mgr.set_subscription_store(Arc::clone(&sub_store));
    restored_mgr.set_offline_store(Arc::clone(&offline_store));

    let mut restored_filters = Vec::new();
    let sub_stats = restored_mgr.restore_durable_subscriptions(|_, client, _, rec| {
        restored_filters.push((client.to_string(), rec.filter.as_str().to_string()));
    });
    assert_eq!(sub_stats.clients, 1);
    assert_eq!(sub_stats.subscriptions, 1);
    assert_eq!(sub_stats.torn, 0);
    assert_eq!(
        restored_filters,
        vec![("zone-first".to_string(), "zone/sub".to_string())]
    );

    let offline_stats = restored_mgr.restore_offline_queues();
    assert_eq!(offline_stats.clients, 1);
    assert_eq!(offline_stats.messages, 1);
    assert_eq!(offline_stats.torn, 0);
    assert_eq!(offline_stats.capped_dropped, 0);

    let Some(restored_sub_session) = restored_mgr.get("zone-first") else {
        panic!("restored subscription session must exist");
    };
    assert_eq!(
        restored_sub_session.max_awaiting_rel(),
        UPDATED_MAX_AWAITING_REL
    );
    assert_eq!(
        restored_sub_session.max_inflight(),
        UPDATED_MAX_QOS1_INFLIGHT
    );

    let Some(restored_offline_session) = restored_mgr.get("zone-offline") else {
        panic!("restored offline session must exist");
    };
    assert_eq!(
        restored_offline_session.max_awaiting_rel(),
        UPDATED_MAX_AWAITING_REL
    );
    assert_eq!(
        restored_offline_session.max_inflight(),
        UPDATED_MAX_QOS1_INFLIGHT
    );

    let (resumed, resumed_present, _, _) = bind_v5(
        &restored_mgr,
        DEFAULT_TENANT_ID,
        "zone-first",
        false,
        None,
        ZERO_SESSION_EXPIRY,
        CLIENT_RECEIVE_MAX,
        CONN_ID_4,
    );
    assert!(resumed_present);
    assert_eq!(resumed.id, restored_sub_session.id);
    assert_eq!(resumed.max_awaiting_rel(), UPDATED_MAX_AWAITING_REL);
    assert_eq!(resumed.max_inflight(), UPDATED_MAX_QOS1_INFLIGHT);
    assert_eq!(resumed.client_receive_maximum(), CLIENT_RECEIVE_MAX);
    assert_eq!(
        resumed.effective_inflight_limit(),
        usize::from(CLIENT_RECEIVE_MAX)
    );

    // Explicit manager reconfiguration updates an existing session to match new defaults.
    manager.apply_await_rel_limits(&first);
    manager.apply_qos1_limits(&first);
    assert_eq!(first.max_awaiting_rel(), second.max_awaiting_rel());
    assert_eq!(first.max_inflight(), second.max_inflight());
    assert_eq!(
        first.effective_inflight_limit(),
        usize::from(CLIENT_RECEIVE_MAX)
    );
    for pid in FIRST_PACKET_ID..=max_rel_u16 {
        assert!(
            first.store_qos2_inbound(pid, make_qos2_inbound("zone/q2/first")),
            "packet id {pid} must fit after reapplying awaiting-PUBREL cap"
        );
    }
    assert!(!first.store_qos2_inbound(max_rel_u16 + 1, make_qos2_inbound("zone/q2/first-over")));

    // Verify floor bounds and zero disable sentinels on manager setters.
    manager.set_max_awaiting_rel(ZERO_U32);
    manager.set_max_qos1_inflight(ZERO_USIZE);
    manager.set_max_subscriptions(ZERO_USIZE);
    manager.set_await_rel_timeout(ZERO_U64);
    assert_eq!(manager.max_awaiting_rel(), FLOOR_ONE_U32);
    assert_eq!(manager.max_qos1_inflight(), FLOOR_ONE_USIZE);
    assert_eq!(manager.max_subscriptions(), ZERO_USIZE);
    assert_eq!(manager.await_rel_timeout(), ZERO_U64);
    assert!(matches!(timeout_rx.has_changed(), Ok(true)));
    assert_eq!(*timeout_rx.borrow_and_update(), ZERO_U64);
}

/// Verifies wildcard subscription bookkeeping, default options, and session guards.
#[test]
fn tc_062_subscribe_wildcard_tracks_count_options_and_session_guards() {
    let manager = SessionManager::new();
    let (session, present, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "sub-wild",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_1,
    );
    assert!(!present);

    let (peer_tenant_session, _, _, _) = bind_v5(
        &manager,
        SECONDARY_TENANT,
        "sub-wild",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_2,
    );

    assert_eq!(session.subscriptions.read().len(), 0);
    assert!(manager.subscription_filters("sub-wild").is_empty());
    assert!(manager.global_subscriptions().is_empty());
    let Some(empty_info) = manager.client_info("sub-wild") else {
        panic!("bound client must produce client info");
    };
    assert!(empty_info.subscriptions.is_empty());

    let wild = parse_filter("#");
    manager.add_subscription("sub-wild", wild.clone(), QoS::AtMostOnce);

    let default_opts = SubscriptionOptions::new(QoS::AtMostOnce, FLAG_OFF, FLAG_OFF, FLAG_OFF);
    {
        let subs = session.subscriptions.read();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs.get(&wild), Some(&default_opts));
    }
    assert_eq!(manager.subscription_filters("sub-wild"), vec![wild.clone()]);

    let rows = manager.global_subscriptions();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tenant, DEFAULT_TENANT_ID);
    assert_eq!(rows[0].client_id, "sub-wild");
    assert_eq!(rows[0].filter, wild);
    assert_eq!(rows[0].options, default_opts);

    let Some(info_after) = manager.client_info("sub-wild") else {
        panic!("subscribed client must produce client info");
    };
    assert_eq!(info_after.subscriptions, vec!["#".to_string()]);
    assert!(peer_tenant_session.subscriptions.read().is_empty());
    assert!(manager
        .subscription_filters_in_tenant(SECONDARY_TENANT, "sub-wild")
        .is_empty());

    // Guarded subscribe ignores a mismatched session identifier.
    let stale_filter = parse_filter("stale/ignored");
    manager.add_subscription_if_session_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-wild",
        Some(SessionId(MISMATCHED_SESSION_ID)),
        stale_filter.clone(),
        QoS::AtLeastOnce,
        FLAG_OFF,
        FLAG_OFF,
        FLAG_OFF,
    );
    assert_eq!(session.subscriptions.read().len(), 1);
    assert!(!session.subscriptions.read().contains_key(&stale_filter));

    // Guarded subscribe accepts the matching live session identifier.
    let live_filter = parse_filter("guarded/live");
    manager.add_subscription_if_session_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-wild",
        Some(session.id),
        live_filter.clone(),
        QoS::AtLeastOnce,
        FLAG_ON,
        FLAG_ON,
        RETAIN_HANDLING_NONE,
    );
    assert_eq!(session.subscriptions.read().len(), 2);
    assert_eq!(
        session.subscriptions.read().get(&live_filter),
        Some(&SubscriptionOptions::new(
            QoS::AtLeastOnce,
            FLAG_ON,
            FLAG_ON,
            RETAIN_HANDLING_NONE
        ))
    );

    // Guarded subscribe refuses a detached session once ended_at_ms is stamped.
    let swept = manager.unbind_connection("sub-wild", CONN_ID_1);
    assert!(swept.is_empty());
    assert!(session.conn_id.read().is_none());
    assert!(session.ended_at_ms.read().is_some());

    let detached_filter = parse_filter("detached/ignored");
    manager.add_subscription_if_session_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-wild",
        Some(session.id),
        detached_filter.clone(),
        QoS::AtMostOnce,
        FLAG_OFF,
        FLAG_OFF,
        FLAG_OFF,
    );
    assert_eq!(session.subscriptions.read().len(), 2);
    assert!(!session.subscriptions.read().contains_key(&detached_filter));
}

/// Verifies takeover sweeps replaced subscriptions and transfers durable sessions cleanly.
#[test]
fn tc_062_takeover_sweeps_replaced_subscriptions_and_transfers_durable_session() {
    let dir = TempStoreDir::new("takeover");
    let store = open_sub_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    let filter_t = parse_filter("t");
    let filter_kept = parse_filter("kept/new");

    // Clean-start takeover replaces incumbent session and sweeps its subscriptions.
    let (incumbent, present_inc, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "takeover-clean",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_1,
    );
    assert!(!present_inc);
    let (other_tenant_sess, _, _, _) = bind_v5(
        &manager,
        SECONDARY_TENANT,
        "takeover-clean",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_3,
    );
    manager.add_subscription("takeover-clean", filter_t.clone(), QoS::AtMostOnce);
    manager.add_subscription_in_tenant(
        SECONDARY_TENANT,
        "takeover-clean",
        filter_t.clone(),
        QoS::AtMostOnce,
    );
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(
        store
            .load_in_tenant(DEFAULT_TENANT_ID, "takeover-clean")
            .0
            .len(),
        1
    );

    let (replacement, present_rep, swept, stale_conn) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "takeover-clean",
        true,
        None,
        ZERO_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_2,
    );
    assert!(!present_rep);
    assert_ne!(replacement.id, incumbent.id);
    assert_eq!(swept, vec![filter_t.clone()]);
    assert_eq!(stale_conn, Some(CONN_ID_1));
    assert_eq!(*incumbent.conn_id.read(), None);
    assert!(!*incumbent.connected.read());
    assert_eq!(manager.key_for_conn(CONN_ID_1), None);
    let Some(bound_rep) = manager.session_for_conn(CONN_ID_2) else {
        panic!("replacement connection must resolve in conn index");
    };
    assert_eq!(bound_rep.id, replacement.id);
    assert_eq!(manager.connected_count(), 2);
    assert!(replacement.subscriptions.read().is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "takeover-clean"),
        (Vec::new(), 0)
    );
    assert_eq!(
        store
            .load_in_tenant(SECONDARY_TENANT, "takeover-clean")
            .0
            .len(),
        1
    );

    // Sweeping unsubscribes stale filters while keeping newly added replacement filters.
    manager.add_subscription("takeover-clean", filter_kept.clone(), QoS::AtMostOnce);
    let mut unsubscribed = Vec::new();
    let sweep_candidates = vec![swept[0].clone(), filter_kept.clone()];
    manager.sweep_unsubscribed_filters_in_tenant(
        DEFAULT_TENANT_ID,
        "takeover-clean",
        &sweep_candidates,
        |f| unsubscribed.push(f.clone()),
    );
    assert_eq!(unsubscribed, vec![filter_t.clone()]);
    assert_eq!(
        manager.subscription_filters("takeover-clean"),
        vec![filter_kept]
    );

    // Racing teardown of the displaced connection does not detach the replacement.
    let stale_unbind = manager.unbind_connection("takeover-clean", CONN_ID_1);
    assert!(stale_unbind.is_empty());
    assert_eq!(*replacement.conn_id.read(), Some(CONN_ID_2));
    assert!(*replacement.connected.read());
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(
        other_tenant_sess.subscriptions.read().len(),
        1,
        "other tenant namesake must remain untouched"
    );

    // Durable same-owner takeover keeps session identity and subscriptions across hand-off.
    let (durable1, present_d1, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "takeover-durable",
        false,
        Some("alice"),
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_4,
    );
    assert!(!present_d1);
    manager.add_subscription("takeover-durable", filter_t.clone(), QoS::AtMostOnce);
    let gen_before = durable1.bind_generation();

    let (durable2, present_d2, swept_d2, stale_d2) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "takeover-durable",
        false,
        Some("alice"),
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_5,
    );
    assert!(present_d2);
    assert_eq!(durable2.id, durable1.id);
    assert!(swept_d2.is_empty());
    assert_eq!(stale_d2, Some(CONN_ID_4));
    assert_eq!(durable2.bind_generation(), gen_before + 1);
    assert_eq!(manager.key_for_conn(CONN_ID_4), None);
    let Some(bound_d2) = manager.session_for_conn(CONN_ID_5) else {
        panic!("durable takeover connection must resolve in conn index");
    };
    assert_eq!(bound_d2.id, durable2.id);
    assert_eq!(
        manager.subscription_filters("takeover-durable"),
        vec![filter_t.clone()]
    );
    assert!(manager
        .unbind_connection("takeover-durable", CONN_ID_4)
        .is_empty());
    assert_eq!(*durable2.conn_id.read(), Some(CONN_ID_5));
    assert_eq!(durable2.subscriptions.read().len(), 1);

    // Different verified owner forces discard and sweeps prior subscriptions.
    let (durable3, present_d3, swept_d3, stale_d3) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "takeover-durable",
        false,
        Some("bob"),
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_6,
    );
    assert!(!present_d3);
    assert_ne!(durable3.id, durable2.id);
    assert_eq!(swept_d3, vec![filter_t.clone()]);
    assert_eq!(stale_d3, Some(CONN_ID_5));
    assert_eq!(manager.key_for_conn(CONN_ID_5), None);
    let Some(bound_d3) = manager.session_for_conn(CONN_ID_6) else {
        panic!("owner-mismatch replacement connection must resolve in conn index");
    };
    assert_eq!(bound_d3.id, durable3.id);
    assert!(durable3.subscriptions.read().is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "takeover-durable"),
        (Vec::new(), 0)
    );

    let mut mismatch_unsub = Vec::new();
    manager.sweep_unsubscribed_filters_in_tenant(
        DEFAULT_TENANT_ID,
        "takeover-durable",
        &swept_d3,
        |f| mismatch_unsub.push(f.clone()),
    );
    assert_eq!(mismatch_unsub, vec![filter_t]);
}

/// Verifies removing a wildcard subscription clears it and repeating removal finds it absent.
#[test]
fn tc_062_unsubscribe_removes_wildcard_and_second_removal_is_absent() {
    let dir = TempStoreDir::new("unsubscribe");
    let store = open_sub_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    let (target, _, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "unsub-target",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_1,
    );
    let (peer, _, _, _) = bind_v5(
        &manager,
        DEFAULT_TENANT_ID,
        "unsub-peer",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_2,
    );
    let (other_tenant, _, _, _) = bind_v5(
        &manager,
        SECONDARY_TENANT,
        "unsub-target",
        false,
        None,
        DURABLE_SESSION_EXPIRY,
        u16::MAX,
        CONN_ID_3,
    );

    let wild = parse_filter("#");
    let expected_opts = SubscriptionOptions::new(QoS::AtMostOnce, FLAG_OFF, FLAG_OFF, FLAG_OFF);
    manager.add_subscription("unsub-target", wild.clone(), QoS::AtMostOnce);
    manager.add_subscription("unsub-peer", wild.clone(), QoS::AtMostOnce);
    manager.add_subscription_in_tenant(
        SECONDARY_TENANT,
        "unsub-target",
        wild.clone(),
        QoS::AtMostOnce,
    );

    // Verify presence and exact options before first removal.
    assert_eq!(target.subscriptions.read().get(&wild), Some(&expected_opts));
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "unsub-target"),
        (
            vec![SubscriptionRecord {
                filter: wild.clone(),
                qos: QoS::AtMostOnce,
                no_local: FLAG_OFF,
                rap: FLAG_OFF,
                rh: FLAG_OFF,
            }],
            0
        )
    );

    // First removal deletes the wildcard entry in memory and durable storage.
    manager.remove_subscription("unsub-target", &wild);
    assert!(!target.subscriptions.read().contains_key(&wild));
    assert_eq!(target.subscriptions.read().get(&wild), None);
    assert_eq!(target.subscriptions.read().len(), 0);
    assert!(manager.subscription_filters("unsub-target").is_empty());
    let Some(info_after_first) = manager.client_info("unsub-target") else {
        panic!("session must remain queryable after unsubscribe");
    };
    assert!(info_after_first.subscriptions.is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "unsub-target"),
        (Vec::new(), 0)
    );
    assert_eq!(store.persist_failed(), 0);

    let default_rows = manager.global_subscriptions_in_tenant(DEFAULT_TENANT_ID);
    assert_eq!(default_rows.len(), 1);
    assert_eq!(default_rows[0].client_id, "unsub-peer");
    assert_eq!(default_rows[0].filter, wild);
    assert_eq!(peer.subscriptions.read().get(&wild), Some(&expected_opts));
    assert_eq!(
        other_tenant.subscriptions.read().get(&wild),
        Some(&expected_opts)
    );

    // Second removal observes absent membership and leaves state and peers unchanged.
    assert!(!target.subscriptions.read().contains_key(&wild));
    manager.remove_subscription("unsub-target", &wild);
    assert!(target.subscriptions.read().is_empty());
    assert!(manager.subscription_filters("unsub-target").is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "unsub-target"),
        (Vec::new(), 0)
    );
    assert_eq!(store.persist_failed(), 0);
    assert_eq!(peer.subscriptions.read().get(&wild), Some(&expected_opts));
    assert_eq!(
        other_tenant.subscriptions.read().get(&wild),
        Some(&expected_opts)
    );
    assert_eq!(
        store
            .load_in_tenant(SECONDARY_TENANT, "unsub-target")
            .0
            .len(),
        1
    );
}
