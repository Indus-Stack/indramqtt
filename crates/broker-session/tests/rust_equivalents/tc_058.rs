//! Integration tests for stale session sweeps and publish quota buckets.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::quota_store::{AcquireSlot, QuotaStore, QUOTA_KEY_IDLE_TTL_SECS};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, QueuedMessage, Session, SessionManager, StoredV5Props, TokenBucket,
    ENDED_SESSION_TTL_SECS, MAX_EXPIRY_SWEEP,
};
use broker_storage::{OfflineQueueStore, SubscriptionStore};
use bytes::Bytes;

/// MQTT protocol version 5 wire identifier for session expiry checks.
const MQTT_V5: u8 = 5;

/// Default client receive maximum used when binding test sessions.
const TEST_RECEIVE_MAX: u16 = 16;

/// Zero client max packet size means no extra client-side shrink.
const UNBOUNDED_CLIENT_PACKET_SIZE: u32 = 0;

/// Standard keepalive interval in seconds for bound test sessions.
const TEST_KEEPALIVE_SECS: u16 = 60;

/// Immediate disconnect expiry interval in seconds for live v5 sessions.
const ZERO_EXPIRY_SECS: u32 = 0;

/// Short positive expiry interval in seconds for durable v5 sessions.
const ONE_SECOND_EXPIRY: u32 = 1;

/// Extra age margin in milliseconds past ended-session TTL for reaper checks.
const ENDED_AGE_MARGIN_MS: u64 = 60_000;

/// Worker thread count for concurrent stale-session sweep verification.
const CONCURRENT_SWEEP_WORKERS: usize = 4;

/// Number of detached expired sessions reaped across concurrent workers.
const CONCURRENT_EXPIRED_SESSIONS: usize = 32;

/// Zero rate opts into unlimited publish quota without bucket allocation.
const RATE_UNLIMITED: u32 = 0;

/// Slow refill rate of one token per second prevents sub-second refill jitter.
const RATE_ONE_PER_SEC: u32 = 1;

/// Burst capacity of two tokens for initial quota enforcement checks.
const BURST_TWO: u32 = 2;

/// Burst capacity of three tokens for hot-update bucket reset checks.
const BURST_THREE: u32 = 3;

/// Large burst value paired with zero rate to verify unlimited bypass.
const BURST_HUNDRED: u32 = 100;

/// Zero burst with positive rate denies immediately on first consume.
const BURST_ZERO: u32 = 0;

/// Repeated unlimited publish calls confirming zero shard materialization.
const UNLIMITED_PROBE_CALLS: usize = 1_000;

/// Single-slot quota table cap for saturated-table unlimited checks.
const ONE_KEY_CAPACITY: usize = 1;

/// Zero-slot quota table cap proving unlimited skips slot reservation.
const ZERO_KEY_CAPACITY: usize = 0;

/// Connection cap of one slot to saturate a single-key quota table.
const ONE_CONN_LIMIT: u32 = 1;

/// Repeated unlimited connection slot calls verifying no-op fast path.
const UNLIMITED_CONN_PROBES: usize = 10;

/// Parses a static topic filter and fails the test on malformed syntax.
fn parse_filter(raw: &str) -> TopicFilter {
    let Ok(filter) = TopicFilter::new(raw) else {
        panic!("invalid test topic filter: {raw}");
    };
    filter
}

/// Binds one MQTT 5 session in a tenant with explicit expiry and connection id.
fn bind_v5_session(
    manager: &SessionManager,
    tenant: &str,
    client_id: &str,
    clean_start: bool,
    expiry: u32,
    conn_id: u64,
) -> Arc<Session> {
    let meta = ConnectBindMeta {
        conn_id,
        username: None,
        verified_username: None,
        is_superuser: false,
        peerhost: None,
        keepalive_secs: TEST_KEEPALIVE_SECS,
        client_alias_max: 0,
        will: None,
    };
    let (session, _, _, _) = manager.connect_bind_v5_in_tenant(
        tenant,
        client_id,
        clean_start,
        None,
        MQTT_V5,
        expiry,
        TEST_RECEIVE_MAX,
        UNBOUNDED_CLIENT_PACKET_SIZE,
        Some(meta),
    );
    session
}

/// Keeps live connected sessions intact across expired and ended stale sweeps.
#[test]
fn tc_058_stale_sweep_keeps_live_connected_sessions() {
    let manager = SessionManager::new();
    let live_v5 = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "live-v5",
        true,
        ZERO_EXPIRY_SECS,
        101,
    );
    let live_filter = parse_filter("live/topic");
    manager.add_subscription("live-v5", live_filter.clone(), QoS::AtLeastOnce);
    *live_v5.ended_at_ms.write() = Some(0);

    let (live_v4, present) = manager.get_or_create("live-v4", true);
    assert!(!present);
    manager.bind_session(&live_v4, 102);
    *live_v4.ended_at_ms.write() = Some(0);

    assert!(!live_v5.session_expired(now_ms()));
    assert!(!live_v4.session_expired(now_ms()));

    let reaped = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert!(reaped.is_empty());
    manager.prune_ended_in_tenant(DEFAULT_TENANT_ID);

    let Some(kept_v5) = manager.get("live-v5") else {
        panic!("live v5 session must remain registered");
    };
    let Some(kept_v4) = manager.get("live-v4") else {
        panic!("live v4 session must remain registered");
    };
    assert_eq!(kept_v5.id, live_v5.id);
    assert_eq!(kept_v4.id, live_v4.id);

    let Some(conn_v5) = manager.session_for_conn(101) else {
        panic!("live v5 conn binding must remain intact");
    };
    let Some(conn_v4) = manager.session_for_conn(102) else {
        panic!("live v4 conn binding must remain intact");
    };
    assert_eq!(conn_v5.id, live_v5.id);
    assert_eq!(conn_v4.id, live_v4.id);
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(manager.session_count(), 2);

    let mut active = manager.active_client_ids();
    active.sort();
    assert_eq!(active, vec!["live-v4".to_string(), "live-v5".to_string()]);
    assert_eq!(
        manager.subscription_filters("live-v5"),
        vec![live_filter.clone()]
    );

    // Adding a detached expired peer in the same tenant prunes only that peer.
    let stale_peer = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "stale-peer",
        false,
        ONE_SECOND_EXPIRY,
        103,
    );
    assert!(manager.unbind_connection("stale-peer", 103).is_empty());
    *stale_peer.ended_at_ms.write() = Some(0);
    assert!(stale_peer.session_expired(now_ms()));

    let reaped_mixed = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(reaped_mixed, vec![("stale-peer".to_string(), Vec::new())]);
    assert!(manager.get("stale-peer").is_none());
    assert_eq!(manager.connected_count(), 2);
    assert_eq!(manager.session_count(), 2);
    assert_eq!(manager.subscription_filters("live-v5"), vec![live_filter]);
    assert!(manager.session_for_conn(101).is_some());
    assert!(manager.session_for_conn(102).is_some());
}

/// Serializes back-to-back and concurrent stale sweeps with zero duplicate reaps.
#[test]
fn tc_058_stale_sweeps_serialize_back_to_back_and_concurrent_calls() {
    let manager = SessionManager::new();
    let single = bind_v5_session(
        &manager,
        DEFAULT_TENANT_ID,
        "two-sweeps",
        false,
        ONE_SECOND_EXPIRY,
        201,
    );
    let sweep_filter = parse_filter("sweep/one");
    manager.add_subscription("two-sweeps", sweep_filter.clone(), QoS::AtLeastOnce);
    assert!(manager.unbind_connection("two-sweeps", 201).is_empty());
    *single.ended_at_ms.write() = Some(0);

    let first = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    let second = manager.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(first, vec![("two-sweeps".to_string(), vec![sweep_filter])]);
    assert!(second.is_empty());
    assert_eq!(manager.session_count(), 0);

    // Back-to-back ended-session sweeps clean once and stay empty.
    let (ended, _) = manager.get_or_create_in_tenant("tenant-ended", "ended-one", false);
    manager.bind_session(&ended, 202);
    assert!(manager
        .unbind_connection_in_tenant("tenant-ended", "ended-one", 202)
        .is_empty());
    let past = now_ms().saturating_sub(
        ENDED_SESSION_TTL_SECS
            .saturating_mul(1_000)
            .saturating_add(ENDED_AGE_MARGIN_MS),
    );
    *ended.ended_at_ms.write() = Some(past);

    manager.prune_ended_in_tenant("tenant-ended");
    assert!(manager.get_in_tenant("tenant-ended", "ended-one").is_none());
    assert_eq!(manager.session_count_in_tenant("tenant-ended"), 0);
    manager.prune_ended_in_tenant("tenant-ended");
    assert_eq!(manager.session_count_in_tenant("tenant-ended"), 0);

    // Concurrent sweeps over many expired sessions reap every entry exactly once.
    let live = bind_v5_session(
        &manager,
        "tenant-conc",
        "conc-live",
        true,
        ZERO_EXPIRY_SECS,
        250,
    );
    let mut expected_filters: HashMap<String, TopicFilter> = HashMap::new();
    for idx in 0..CONCURRENT_EXPIRED_SESSIONS {
        let cid = format!("conc-{idx:02}");
        let conn_id = 300 + idx as u64;
        let session = bind_v5_session(
            &manager,
            "tenant-conc",
            &cid,
            false,
            ONE_SECOND_EXPIRY,
            conn_id,
        );
        let filter = parse_filter(&format!("conc/{idx}"));
        manager.add_subscription_in_tenant("tenant-conc", &cid, filter.clone(), QoS::AtLeastOnce);
        assert!(manager
            .unbind_connection_in_tenant("tenant-conc", &cid, conn_id)
            .is_empty());
        *session.ended_at_ms.write() = Some(0);
        expected_filters.insert(cid, filter);
    }

    let barrier = Arc::new(Barrier::new(CONCURRENT_SWEEP_WORKERS));
    let mut all_reaped: Vec<(String, Vec<TopicFilter>)> = Vec::new();
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(CONCURRENT_SWEEP_WORKERS);
        for _ in 0..CONCURRENT_SWEEP_WORKERS {
            let mgr = &manager;
            let bar = Arc::clone(&barrier);
            handles.push(scope.spawn(move || {
                bar.wait();
                mgr.prune_expired_bounded("tenant-conc", MAX_EXPIRY_SWEEP)
            }));
        }
        for handle in handles {
            let Ok(batch) = handle.join() else {
                panic!("concurrent sweep worker panicked");
            };
            all_reaped.extend(batch);
        }
    });

    assert_eq!(all_reaped.len(), CONCURRENT_EXPIRED_SESSIONS);
    let mut seen: HashSet<String> = HashSet::with_capacity(CONCURRENT_EXPIRED_SESSIONS);
    for (cid, filters) in all_reaped {
        assert!(seen.insert(cid.clone()), "duplicate reaped client: {cid}");
        let Some(want) = expected_filters.get(&cid) else {
            panic!("unexpected reaped client: {cid}");
        };
        assert_eq!(filters, vec![want.clone()]);
    }
    assert_eq!(seen.len(), CONCURRENT_EXPIRED_SESSIONS);
    assert!(manager
        .prune_expired_bounded("tenant-conc", MAX_EXPIRY_SWEEP)
        .is_empty());
    assert_eq!(manager.session_count_in_tenant("tenant-conc"), 1);
    let Some(survivor) = manager.get_in_tenant("tenant-conc", "conc-live") else {
        panic!("live session must survive concurrent sweep");
    };
    assert_eq!(survivor.id, live.id);
    assert_eq!(manager.connected_count(), 1);
}

/// Purges detached expired and aged stateless sessions plus durable store files.
#[test]
fn tc_058_stale_sweep_purges_expired_and_ended_detached_sessions() {
    struct DirCleanup(PathBuf);
    impl Drop for DirCleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    static DIR_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let base_dir =
        std::env::temp_dir().join(format!("indra-tc058-purge-{}-{seq}", std::process::id()));
    let _cleanup = DirCleanup(base_dir.clone());
    let offline_dir = base_dir.join("offline");
    let subs_dir = base_dir.join("subs");

    let Ok(offline_store) = OfflineQueueStore::open(&offline_dir) else {
        panic!("open offline store");
    };
    let Ok(sub_store) = SubscriptionStore::open(&subs_dir) else {
        panic!("open subscription store");
    };
    let offline_store = Arc::new(offline_store);
    let sub_store = Arc::new(sub_store);

    let manager = SessionManager::new();
    manager.set_offline_store(Arc::clone(&offline_store));
    manager.set_subscription_store(Arc::clone(&sub_store));

    let dead = bind_v5_session(
        &manager,
        "tenant-purge",
        "local-dead",
        false,
        ONE_SECOND_EXPIRY,
        301,
    );
    let dead_filter = parse_filter("dead/topic");
    manager.add_subscription_in_tenant(
        "tenant-purge",
        "local-dead",
        dead_filter.clone(),
        QoS::AtLeastOnce,
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-purge", "local-dead", 301)
        .is_empty());
    let Ok(topic) = Topic::new("dead/topic") else {
        panic!("valid topic");
    };
    let msg = QueuedMessage {
        topic,
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(b"offline-payload"),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    };
    assert!(manager.queue_offline_in_tenant("tenant-purge", "local-dead", msg));
    *dead.ended_at_ms.write() = Some(0);
    assert!(dead.session_expired(now_ms()));

    assert_eq!(manager.session_count_in_tenant("tenant-purge"), 1);
    assert_eq!(
        offline_store
            .load_in_tenant("tenant-purge", "local-dead")
            .0
            .len(),
        1
    );
    assert_eq!(
        sub_store
            .load_in_tenant("tenant-purge", "local-dead")
            .0
            .len(),
        1
    );

    let reaped = manager.prune_expired_bounded("tenant-purge", MAX_EXPIRY_SWEEP);
    assert_eq!(reaped, vec![("local-dead".to_string(), vec![dead_filter])]);
    assert!(manager
        .get_in_tenant("tenant-purge", "local-dead")
        .is_none());
    assert_eq!(manager.session_count_in_tenant("tenant-purge"), 0);
    assert_eq!(manager.session_count(), 0);
    assert!(offline_store
        .load_in_tenant("tenant-purge", "local-dead")
        .0
        .is_empty());
    assert!(sub_store
        .load_in_tenant("tenant-purge", "local-dead")
        .0
        .is_empty());

    // Aged detached stateless session is kept while fresh and purged past TTL.
    let (ended, _) = manager.get_or_create_in_tenant("tenant-ended", "ended-dead", false);
    manager.bind_session(&ended, 302);
    assert!(manager
        .unbind_connection_in_tenant("tenant-ended", "ended-dead", 302)
        .is_empty());
    manager.prune_ended_in_tenant("tenant-ended");
    assert!(manager
        .get_in_tenant("tenant-ended", "ended-dead")
        .is_some());

    let past = now_ms().saturating_sub(
        ENDED_SESSION_TTL_SECS
            .saturating_mul(1_000)
            .saturating_add(ENDED_AGE_MARGIN_MS),
    );
    *ended.ended_at_ms.write() = Some(past);
    manager.prune_ended_in_tenant("tenant-ended");
    assert!(manager
        .get_in_tenant("tenant-ended", "ended-dead")
        .is_none());
    assert_eq!(manager.session_count_in_tenant("tenant-ended"), 0);
    assert!(manager.all_sessions().is_empty());
}

/// Applies publish quota hot updates from unlimited to limited and across limit changes.
#[test]
fn tc_058_publish_quota_hot_update_materializes_and_resets_bucket() {
    let store = QuotaStore::default();
    assert_eq!(store.tracked_keys(), 0);

    // Unlimited rate grants every consume without materializing a shard entry.
    for _ in 0..UNLIMITED_PROBE_CALLS {
        assert!(store.check_publish_budget(
            DEFAULT_TENANT_ID,
            "hot-client",
            RATE_UNLIMITED,
            BURST_ZERO,
        ));
    }
    assert_eq!(store.tracked_keys(), 0);

    // Hot-updating to a finite limit materializes on the next consume and enforces burst 2.
    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert_eq!(store.tracked_keys(), 1);
    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert!(!store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));

    // Reapplying unchanged config does not reset the exhausted bucket.
    assert!(!store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));

    // Hot-updating to burst 3 resets the materialized bucket immediately.
    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert!(!store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert_eq!(store.tracked_keys(), 1);

    // Returning to unlimited immediately grants publishes again.
    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-client",
        RATE_UNLIMITED,
        BURST_ZERO,
    ));

    // SessionManager publish buckets also keep state on identical config and reset on change.
    let manager = SessionManager::new();
    assert!(manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert!(manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert!(!manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert!(!manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert!(manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert!(manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert!(manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
    assert!(!manager.check_publish_budget_in_tenant(
        "tenant-hot",
        "hot-client",
        RATE_ONE_PER_SEC,
        BURST_THREE,
    ));
}

/// Materializes a limited publish bucket on first consume and enforces burst bounds.
#[test]
fn tc_058_publish_quota_materializes_on_first_consume_and_enforces_limit() {
    let store = QuotaStore::default();
    assert_eq!(store.tracked_keys(), 0);

    // First limited consume materializes one key and enforces burst 2.
    assert!(store.check_publish_budget("tenant-a", "mat-client", RATE_ONE_PER_SEC, BURST_TWO,));
    assert_eq!(store.tracked_keys(), 1);
    assert!(store.check_publish_budget("tenant-a", "mat-client", RATE_ONE_PER_SEC, BURST_TWO,));
    assert_eq!(store.tracked_keys(), 1);
    assert!(!store.check_publish_budget("tenant-a", "mat-client", RATE_ONE_PER_SEC, BURST_TWO,));

    // Same client id in another tenant materializes an independent bucket.
    assert!(store.check_publish_budget("tenant-b", "mat-client", RATE_ONE_PER_SEC, BURST_TWO,));
    assert_eq!(store.tracked_keys(), 2);
    assert!(store.check_publish_budget("tenant-b", "mat-client", RATE_ONE_PER_SEC, BURST_TWO,));
    assert!(!store.check_publish_budget("tenant-b", "mat-client", RATE_ONE_PER_SEC, BURST_TWO,));

    // Positive rate with zero burst materializes the key and denies immediately.
    assert!(!store.check_publish_budget("tenant-a", "zero-burst", RATE_ONE_PER_SEC, BURST_ZERO,));
    assert_eq!(store.tracked_keys(), 3);

    // Direct TokenBucket starts full at burst 2 and denies the third consume.
    let mut bucket = TokenBucket::new(RATE_ONE_PER_SEC, BURST_TWO);
    assert!(bucket.try_consume());
    assert!(bucket.try_consume());
    assert!(!bucket.try_consume());

    // SessionManager lazily allocates its bucket on consume and prunes it on unbind.
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("mat-client", true);
    manager.bind_session(&session, 401);
    assert!(manager.check_publish_budget("mat-client", RATE_ONE_PER_SEC, BURST_TWO));
    assert!(manager.check_publish_budget("mat-client", RATE_ONE_PER_SEC, BURST_TWO));
    assert!(!manager.check_publish_budget("mat-client", RATE_ONE_PER_SEC, BURST_TWO));
    assert!(manager.unbind_connection("mat-client", 401).is_empty());

    assert!(manager.check_publish_budget("mat-client", RATE_ONE_PER_SEC, BURST_TWO));
    assert!(manager.check_publish_budget("mat-client", RATE_ONE_PER_SEC, BURST_TWO));
    assert!(!manager.check_publish_budget("mat-client", RATE_ONE_PER_SEC, BURST_TWO));
}

/// Grants unlimited publish and connection quotas without allocating tracked keys.
#[test]
fn tc_058_unlimited_publish_quota_grants_without_materializing() {
    let store = QuotaStore::default();
    assert_eq!(store.tracked_keys(), 0);

    for _ in 0..UNLIMITED_PROBE_CALLS {
        assert!(store.check_publish_budget(
            DEFAULT_TENANT_ID,
            "unlim-a",
            RATE_UNLIMITED,
            BURST_ZERO,
        ));
    }
    assert_eq!(store.tracked_keys(), 0);

    assert!(store.check_publish_budget(
        DEFAULT_TENANT_ID,
        "unlim-b",
        RATE_UNLIMITED,
        BURST_HUNDRED,
    ));
    assert_eq!(store.tracked_keys(), 0);

    // Zero-capacity store still grants unlimited publish without counting a refusal.
    let zero_cap = QuotaStore::with_capacity_and_ttl(
        ZERO_KEY_CAPACITY,
        Duration::from_secs(QUOTA_KEY_IDLE_TTL_SECS),
    );
    assert!(zero_cap.check_publish_budget(
        DEFAULT_TENANT_ID,
        "unlim-zero-cap",
        RATE_UNLIMITED,
        BURST_ZERO,
    ));
    assert_eq!(zero_cap.tracked_keys(), 0);
    assert_eq!(zero_cap.table_full_refusals(), 0);

    // A limited publish against the same zero-capacity store fails closed and counts refusal.
    assert!(!zero_cap.check_publish_budget(
        DEFAULT_TENANT_ID,
        "lim-zero-cap",
        RATE_ONE_PER_SEC,
        BURST_TWO,
    ));
    assert_eq!(zero_cap.tracked_keys(), 0);
    assert_eq!(zero_cap.table_full_refusals(), 1);

    // A saturated one-key table still grants unlimited publish for another key.
    let one_cap = QuotaStore::with_capacity_and_ttl(
        ONE_KEY_CAPACITY,
        Duration::from_secs(QUOTA_KEY_IDLE_TTL_SECS),
    );
    assert_eq!(
        one_cap.acquire_connection(DEFAULT_TENANT_ID, "active-conn", Some(ONE_CONN_LIMIT)),
        AcquireSlot::Acquired
    );
    assert_eq!(one_cap.tracked_keys(), 1);
    assert!(one_cap.check_publish_budget(
        DEFAULT_TENANT_ID,
        "unlim-full",
        RATE_UNLIMITED,
        BURST_ZERO,
    ));
    assert_eq!(one_cap.tracked_keys(), 1);
    assert_eq!(one_cap.table_full_refusals(), 0);

    // Unlimited connection limits also bypass key materialization.
    assert_eq!(
        store.acquire_connection(DEFAULT_TENANT_ID, "unlim-conn", None),
        AcquireSlot::Unlimited
    );
    assert_eq!(
        store.acquire_connection(DEFAULT_TENANT_ID, "unlim-conn", Some(0)),
        AcquireSlot::Unlimited
    );
    assert_eq!(store.tracked_keys(), 0);

    let manager = SessionManager::new();
    for _ in 0..UNLIMITED_CONN_PROBES {
        assert!(manager.acquire_connection_slot("unlim-user", None));
    }
}
