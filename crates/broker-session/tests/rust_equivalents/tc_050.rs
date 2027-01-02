//! Behavioural tests for subscription storage, removal, concurrency, and session state queries.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, QueuedMessage, SessionManager, StoredV5Props,
    DEFAULT_CLIENT_RECEIVE_MAXIMUM, DEFAULT_MAX_PACKET_SIZE, DEFAULT_SESSION_EXPIRY_SECS,
    SESSION_EXPIRY_NEVER,
};
use broker_storage::{
    FsyncPolicy, OfflineConfig, OfflineQueueStore, SubscriptionConfig, SubscriptionStore,
};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// MQTT 5.0 protocol level constant from the MQTT 5.0 specification.
const MQTT_V5: u8 = 5;

/// Subscription count for the concurrent access test.
const CONCURRENT_SUBSCRIPTION_COUNT: usize = 10_000;

/// Bounded wait limit in seconds for concurrent worker completion.
const CONCURRENT_WAIT_SECS: u64 = 10;

/// Keepalive interval in seconds for test connection bindings.
const TEST_KEEPALIVE_SECS: u16 = 60;

/// Nonzero session expiry in seconds for retained durable sessions.
const DURABLE_EXPIRY_SECS: u32 = 60;

/// Short session expiry in seconds for lazy-expiry retention checks.
const SHORT_EXPIRY_SECS: u32 = 1;

/// Backdate offset in milliseconds that expires a 1-second session deterministically.
const EXPIRED_BACKDATE_MS: u64 = 5_000;

/// Process-local sequence counter that prevents temporary directory name collisions.
static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Guard that removes a temporary test directory on drop.
struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn unique_temp_dir(label: &str) -> TempDirGuard {
    let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "indra-tc050-{label}-{}-{seq}-{nanos}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    TempDirGuard(dir)
}

fn parse_filter(raw: &str) -> TopicFilter {
    let Ok(filter) = TopicFilter::new(raw) else {
        panic!("static topic filter must parse: {raw}");
    };
    filter
}

fn parse_topic(raw: &str) -> Topic {
    let Ok(topic) = Topic::new(raw) else {
        panic!("static topic must parse: {raw}");
    };
    topic
}

fn open_sub_store(dir: &Path) -> Arc<SubscriptionStore> {
    let cfg = SubscriptionConfig::default().with_fsync(FsyncPolicy::NoSync);
    let Ok(store) = SubscriptionStore::open_with_config(dir, cfg) else {
        panic!("subscription store must open at {}", dir.display());
    };
    Arc::new(store)
}

fn open_offline_store(dir: &Path) -> Arc<OfflineQueueStore> {
    let cfg = OfflineConfig::default().with_fsync(FsyncPolicy::NoSync);
    let Ok(store) = OfflineQueueStore::open_with_config(dir, cfg) else {
        panic!("offline queue store must open at {}", dir.display());
    };
    Arc::new(store)
}

fn bind_meta(conn_id: u64) -> ConnectBindMeta {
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

fn sorted_filters(filters: &[TopicFilter]) -> Vec<String> {
    let mut out: Vec<String> = filters.iter().map(|f| f.as_str().to_string()).collect();
    out.sort();
    out
}

#[test]
fn tc_050_concurrent_subscription_add_and_read() {
    let manager = Arc::new(SessionManager::new());
    let (_session, present) = manager.get_or_create("concurrent-client", false);
    assert!(!present);

    let barrier = Arc::new(Barrier::new(2));
    let adding = Arc::new(AtomicBool::new(true));
    let (writer_tx, writer_rx) = mpsc::channel();
    let (reader_tx, reader_rx) = mpsc::channel();

    let writer_mgr = Arc::clone(&manager);
    let writer_barrier = Arc::clone(&barrier);
    let writer_adding = Arc::clone(&adding);
    let writer_handle = std::thread::spawn(move || {
        writer_barrier.wait();
        for idx in 0..CONCURRENT_SUBSCRIPTION_COUNT {
            let filter = parse_filter(&format!("topic{idx}"));
            writer_mgr.add_subscription("concurrent-client", filter, QoS::AtLeastOnce);
        }
        writer_adding.store(false, Ordering::Release);
        let _ = writer_tx.send(());
    });

    let reader_mgr = Arc::clone(&manager);
    let reader_barrier = Arc::clone(&barrier);
    let reader_adding = Arc::clone(&adding);
    let reader_handle = std::thread::spawn(move || {
        reader_barrier.wait();
        let mut prev_len = 0usize;
        let mut read_passes = 0usize;
        loop {
            let still_adding = reader_adding.load(Ordering::Acquire);
            let snapshot = reader_mgr.subscription_filters("concurrent-client");
            let current_len = snapshot.len();
            assert!(
                current_len >= prev_len,
                "subscription count regressed from {prev_len} to {current_len}"
            );
            assert!(
                current_len <= CONCURRENT_SUBSCRIPTION_COUNT,
                "subscription count exceeded upper bound: {current_len}"
            );
            prev_len = current_len;
            read_passes += 1;
            if !still_adding {
                break;
            }
        }
        let _ = reader_tx.send(read_passes);
    });

    let timeout = Duration::from_secs(CONCURRENT_WAIT_SECS);
    assert!(
        writer_rx.recv_timeout(timeout).is_ok(),
        "writer thread did not finish within bounded timeout"
    );
    let read_passes = match reader_rx.recv_timeout(timeout) {
        Ok(passes) => passes,
        Err(err) => panic!("reader thread did not finish within bounded timeout: {err}"),
    };
    assert!(writer_handle.join().is_ok(), "writer thread panicked");
    assert!(reader_handle.join().is_ok(), "reader thread panicked");
    assert!(read_passes >= 1);

    let final_filters = manager.subscription_filters("concurrent-client");
    assert_eq!(final_filters.len(), CONCURRENT_SUBSCRIPTION_COUNT);

    let global_rows = manager.global_subscriptions();
    assert_eq!(global_rows.len(), CONCURRENT_SUBSCRIPTION_COUNT);

    let observed_topics: BTreeSet<String> = global_rows
        .iter()
        .map(|row| {
            assert_eq!(row.tenant, DEFAULT_TENANT_ID);
            assert_eq!(row.client_id, "concurrent-client");
            assert_eq!(row.options.qos, QoS::AtLeastOnce);
            row.filter.as_str().to_string()
        })
        .collect();
    let expected_topics: BTreeSet<String> = (0..CONCURRENT_SUBSCRIPTION_COUNT)
        .map(|idx| format!("topic{idx}"))
        .collect();
    assert_eq!(observed_topics, expected_topics);
}

#[test]
fn tc_050_get_subscriptions_nonexistent_client_returns_empty() {
    let dir = unique_temp_dir("get-missing");
    let store = open_sub_store(dir.path());
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    assert!(manager.subscription_filters("missing-client").is_empty());
    assert!(manager
        .subscription_filters_in_tenant("tenant-a", "missing-client")
        .is_empty());
    assert!(manager.client_info("missing-client").is_none());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "missing-client"),
        (Vec::new(), 0)
    );

    let (_existing, present) = manager.get_or_create("existing-client", false);
    assert!(!present);
    manager.add_subscription(
        "existing-client",
        parse_filter("sensors/temp"),
        QoS::AtLeastOnce,
    );

    assert_eq!(
        sorted_filters(&manager.subscription_filters("existing-client")),
        vec!["sensors/temp".to_string()]
    );
    assert!(manager.subscription_filters("missing-client").is_empty());
    assert!(manager
        .subscription_filters_in_tenant("tenant-a", "existing-client")
        .is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "missing-client"),
        (Vec::new(), 0)
    );
}

#[test]
fn tc_050_remove_single_subscription_preserves_remaining_and_other_clients() {
    let dir = unique_temp_dir("remove-single");
    let store = open_sub_store(dir.path());
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    let (_c1, _) = manager.get_or_create("client-a", false);
    let (_c2, _) = manager.get_or_create("client-b", false);
    manager.add_subscription("client-a", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("client-a", parse_filter("topic2"), QoS::ExactlyOnce);
    manager.add_subscription("client-a", parse_filter("topic4"), QoS::ExactlyOnce);
    manager.add_subscription("client-b", parse_filter("topic3"), QoS::AtMostOnce);

    assert_eq!(manager.subscription_filters("client-a").len(), 3);
    assert_eq!(manager.subscription_filters("client-b").len(), 1);

    manager.remove_subscription("client-a", &parse_filter("topic"));
    assert_eq!(
        sorted_filters(&manager.subscription_filters("client-a")),
        vec!["topic2".to_string(), "topic4".to_string()]
    );
    assert_eq!(
        sorted_filters(&manager.subscription_filters("client-b")),
        vec!["topic3".to_string()]
    );
    let after_first: BTreeMap<(String, String), QoS> = manager
        .global_subscriptions()
        .into_iter()
        .map(|row| {
            (
                (row.client_id, row.filter.as_str().to_string()),
                row.options.qos,
            )
        })
        .collect();
    assert_eq!(
        after_first,
        BTreeMap::from([
            (
                ("client-a".to_string(), "topic2".to_string()),
                QoS::ExactlyOnce
            ),
            (
                ("client-a".to_string(), "topic4".to_string()),
                QoS::ExactlyOnce
            ),
            (
                ("client-b".to_string(), "topic3".to_string()),
                QoS::AtMostOnce
            ),
        ])
    );

    manager.remove_subscription("client-a", &parse_filter("topic4"));
    assert_eq!(
        sorted_filters(&manager.subscription_filters("client-a")),
        vec!["topic2".to_string()]
    );
    assert_eq!(
        sorted_filters(&manager.subscription_filters("client-b")),
        vec!["topic3".to_string()]
    );

    let restored = SessionManager::new();
    restored.set_subscription_store(open_sub_store(dir.path()));
    let mut restored_entries: BTreeMap<(String, String), QoS> = BTreeMap::new();
    let stats = restored.restore_durable_subscriptions(|tenant, client_id, _sid, rec| {
        assert_eq!(tenant, DEFAULT_TENANT_ID);
        restored_entries.insert(
            (client_id.to_string(), rec.filter.as_str().to_string()),
            rec.qos,
        );
    });
    assert_eq!(stats.clients, 2);
    assert_eq!(stats.subscriptions, 2);
    assert_eq!(stats.torn, 0);
    assert_eq!(
        restored_entries,
        BTreeMap::from([
            (
                ("client-a".to_string(), "topic2".to_string()),
                QoS::ExactlyOnce
            ),
            (
                ("client-b".to_string(), "topic3".to_string()),
                QoS::AtMostOnce
            ),
        ])
    );
}

#[test]
fn tc_050_remove_all_subscriptions_for_client_preserves_other_clients() {
    let dir = unique_temp_dir("remove-all");
    let store = open_sub_store(dir.path());
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    // Clean session drain removes all filters for one client without affecting peers.
    let (_clean_a, _) = manager.get_or_create("clean-a", true);
    let (_clean_b, _) = manager.get_or_create("clean-b", true);
    manager.add_subscription("clean-a", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("clean-a", parse_filter("topic2"), QoS::ExactlyOnce);
    manager.add_subscription("clean-b", parse_filter("topic3"), QoS::AtMostOnce);
    assert_eq!(manager.subscription_filters("clean-a").len(), 2);
    assert_eq!(manager.subscription_filters("clean-b").len(), 1);

    let drained = manager.take_clean_subscriptions("clean-a");
    assert_eq!(
        sorted_filters(&drained),
        vec!["topic".to_string(), "topic2".to_string()]
    );
    assert!(manager.subscription_filters("clean-a").is_empty());
    assert_eq!(
        sorted_filters(&manager.subscription_filters("clean-b")),
        vec!["topic3".to_string()]
    );

    // Durable clean-start takeover wipes all subscriptions in memory and on disk for one client.
    let (_durable_a, _) = manager.get_or_create("durable-a", false);
    let (_durable_b, _) = manager.get_or_create("durable-b", false);
    manager.add_subscription("durable-a", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("durable-a", parse_filter("topic2"), QoS::ExactlyOnce);
    manager.add_subscription("durable-b", parse_filter("topic3"), QoS::AtMostOnce);
    assert_eq!(manager.subscription_filters("durable-a").len(), 2);
    assert_eq!(manager.subscription_filters("durable-b").len(), 1);

    assert!(manager.take_clean_subscriptions("durable-a").is_empty());
    assert_eq!(manager.subscription_filters("durable-a").len(), 2);

    let (_replaced, present) = manager.get_or_create("durable-a", true);
    assert!(!present);
    assert!(manager.subscription_filters("durable-a").is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "durable-a"),
        (Vec::new(), 0)
    );
    assert_eq!(
        sorted_filters(&manager.subscription_filters("durable-b")),
        vec!["topic3".to_string()]
    );
    let (persisted_b, torn_b) = store.load_in_tenant(DEFAULT_TENANT_ID, "durable-b");
    assert_eq!(torn_b, 0);
    assert_eq!(persisted_b.len(), 1);
    assert_eq!(persisted_b[0].filter.as_str(), "topic3");
    assert_eq!(persisted_b[0].qos, QoS::AtMostOnce);
}

#[test]
fn tc_050_remove_all_subscriptions_on_empty_client_is_noop() {
    let dir = unique_temp_dir("remove-all-empty");
    let store = open_sub_store(dir.path());
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    assert!(manager.subscription_filters("empty-a").is_empty());
    assert!(manager.subscription_filters("empty-b").is_empty());
    assert!(manager.take_clean_subscriptions("empty-a").is_empty());
    store.remove_in_tenant(DEFAULT_TENANT_ID, "empty-a");
    assert_eq!(store.persist_failed(), 0);
    assert!(manager.subscription_filters("empty-a").is_empty());
    assert!(manager.subscription_filters("empty-b").is_empty());

    let (clean_empty, _) = manager.get_or_create("clean-empty", true);
    manager.bind_session(&clean_empty, 10);
    let (clean_peer, _) = manager.get_or_create("clean-peer", true);
    manager.bind_session(&clean_peer, 11);
    manager.add_subscription("clean-peer", parse_filter("peer/keep"), QoS::AtMostOnce);

    assert!(manager.subscription_filters("clean-empty").is_empty());
    assert!(manager.take_clean_subscriptions("clean-empty").is_empty());
    assert!(manager.unbind_connection("clean-empty", 10).is_empty());
    assert_eq!(store.persist_failed(), 0);
    assert!(manager.subscription_filters("clean-empty").is_empty());
    assert_eq!(
        sorted_filters(&manager.subscription_filters("clean-peer")),
        vec!["peer/keep".to_string()]
    );
}

#[test]
fn tc_050_remove_multiple_subscriptions_preserves_remaining_and_peer_same_filter() {
    let dir = unique_temp_dir("remove-multi");
    let store = open_sub_store(dir.path());
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    let (_c1, _) = manager.get_or_create("client-a", false);
    let (_c2, _) = manager.get_or_create("client-b", false);
    manager.add_subscription("client-a", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("client-a", parse_filter("topic2"), QoS::ExactlyOnce);
    manager.add_subscription("client-a", parse_filter("topic3"), QoS::ExactlyOnce);
    manager.add_subscription("client-b", parse_filter("topic"), QoS::ExactlyOnce);
    assert_eq!(manager.subscription_filters("client-a").len(), 3);
    assert_eq!(manager.subscription_filters("client-b").len(), 1);

    for raw in ["topic", "topic2"] {
        manager.remove_subscription("client-a", &parse_filter(raw));
    }

    assert_eq!(
        sorted_filters(&manager.subscription_filters("client-a")),
        vec!["topic3".to_string()]
    );
    assert_eq!(
        sorted_filters(&manager.subscription_filters("client-b")),
        vec!["topic".to_string()]
    );

    let restored = SessionManager::new();
    restored.set_subscription_store(open_sub_store(dir.path()));
    let mut restored_entries: BTreeMap<(String, String), QoS> = BTreeMap::new();
    let stats = restored.restore_durable_subscriptions(|tenant, client_id, _sid, rec| {
        assert_eq!(tenant, DEFAULT_TENANT_ID);
        restored_entries.insert(
            (client_id.to_string(), rec.filter.as_str().to_string()),
            rec.qos,
        );
    });
    assert_eq!(stats.clients, 2);
    assert_eq!(stats.subscriptions, 2);
    assert_eq!(stats.torn, 0);
    assert_eq!(
        restored_entries,
        BTreeMap::from([
            (
                ("client-a".to_string(), "topic3".to_string()),
                QoS::ExactlyOnce
            ),
            (
                ("client-b".to_string(), "topic".to_string()),
                QoS::ExactlyOnce
            ),
        ])
    );
}

#[test]
fn tc_050_remove_nonexistent_subscriptions_leaves_count_zero() {
    let dir = unique_temp_dir("remove-nonexistent-multi");
    let store = open_sub_store(dir.path());
    let manager = SessionManager::new();
    manager.set_subscription_store(Arc::clone(&store));

    assert!(manager.subscription_filters("absent-client").is_empty());
    for raw in ["topic", "topic2"] {
        manager.remove_subscription("absent-client", &parse_filter(raw));
    }
    assert!(manager.subscription_filters("absent-client").is_empty());
    assert_eq!(store.persist_failed(), 0);

    let (_empty_durable, _) = manager.get_or_create("empty-durable", false);
    assert!(manager.subscription_filters("empty-durable").is_empty());
    for raw in ["topic", "topic2"] {
        manager.remove_subscription("empty-durable", &parse_filter(raw));
    }
    assert!(manager.subscription_filters("empty-durable").is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "empty-durable"),
        (Vec::new(), 0)
    );
    assert_eq!(store.persist_failed(), 0);

    let (_subscribed, _) = manager.get_or_create("subscribed-durable", false);
    manager.add_subscription(
        "subscribed-durable",
        parse_filter("kept/topic"),
        QoS::AtLeastOnce,
    );
    manager.remove_subscription("subscribed-durable", &parse_filter("missing/topic"));
    assert_eq!(
        sorted_filters(&manager.subscription_filters("subscribed-durable")),
        vec!["kept/topic".to_string()]
    );
    let (persisted, torn) = store.load_in_tenant(DEFAULT_TENANT_ID, "subscribed-durable");
    assert_eq!(torn, 0);
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].filter.as_str(), "kept/topic");
}

#[test]
fn tc_050_disconnected_durable_session_distinguished_from_connected() {
    let manager = SessionManager::new();
    let (_s1, present1, swept1, superseded1) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-connected",
        false,
        None,
        MQTT_V5,
        SESSION_EXPIRY_NEVER,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(101)),
    );
    assert!(!present1);
    assert!(swept1.is_empty());
    assert!(superseded1.is_none());

    let (_s2, present2, swept2, superseded2) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-disconnected",
        false,
        None,
        MQTT_V5,
        SESSION_EXPIRY_NEVER,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(102)),
    );
    assert!(!present2);
    assert!(swept2.is_empty());
    assert!(superseded2.is_none());

    assert_eq!(manager.connected_count(), 2);
    assert_eq!(manager.session_count(), 2);

    let unbind_swept = manager.unbind_connection("client-disconnected", 102);
    assert!(unbind_swept.is_empty());

    let mut disconnected_ids: Vec<String> = manager
        .all_sessions()
        .into_iter()
        .filter(|session| !*session.connected.read())
        .map(|session| {
            assert!(session.conn_id.read().is_none());
            assert!(session.ended_at_ms.read().is_some());
            assert!(!session.session_expired(now_ms()));
            session.client_id.clone()
        })
        .collect();
    disconnected_ids.sort();
    assert_eq!(disconnected_ids, vec!["client-disconnected".to_string()]);

    assert_eq!(
        manager.active_client_ids(),
        vec!["client-connected".to_string()]
    );
    assert_eq!(manager.connected_count(), 1);
    assert_eq!(manager.session_count(), 2);

    let Some(disconnected_info) = manager.client_info("client-disconnected") else {
        panic!("disconnected durable session must remain retrievable");
    };
    assert!(!disconnected_info.connected);
    assert_eq!(disconnected_info.conn_id, None);

    let Some(connected_info) = manager.client_info("client-connected") else {
        panic!("connected durable session must remain retrievable");
    };
    assert!(connected_info.connected);
    assert_eq!(connected_info.conn_id, Some(101));
}

#[test]
fn tc_050_restored_durable_session_starts_disconnected() {
    let sub_dir = unique_temp_dir("restored-subs");
    let offline_dir = unique_temp_dir("restored-offline");

    let initial_mgr = SessionManager::new();
    initial_mgr.set_subscription_store(open_sub_store(sub_dir.path()));
    initial_mgr.set_offline_store(open_offline_store(offline_dir.path()));

    let (_sub_sess, _) = initial_mgr.get_or_create("restored-sub-client", false);
    initial_mgr.add_subscription(
        "restored-sub-client",
        parse_filter("telemetry/#"),
        QoS::AtLeastOnce,
    );

    let (off_sess, _) = initial_mgr.get_or_create("restored-offline-client", false);
    initial_mgr.bind_session(&off_sess, 201);
    let _ = initial_mgr.unbind_connection("restored-offline-client", 201);
    let queued = initial_mgr.queue_offline(
        "restored-offline-client",
        QueuedMessage {
            topic: parse_topic("alerts/disk"),
            qos: QoS::AtLeastOnce,
            retain: false,
            payload: Bytes::from_static(b"warn"),
            publish_at_ms: Some(now_ms()),
            message_expiry_interval: None,
            v5_props: StoredV5Props::default(),
            shared_group: None,
            from_rule: false,
        },
    );
    assert!(queued);

    let restarted = SessionManager::new();
    restarted.set_subscription_store(open_sub_store(sub_dir.path()));
    restarted.set_offline_store(open_offline_store(offline_dir.path()));

    let sub_stats = restarted.restore_durable_subscriptions(|_tenant, _cid, _sid, _rec| {});
    assert_eq!(sub_stats.clients, 1);
    assert_eq!(sub_stats.subscriptions, 1);
    assert_eq!(sub_stats.torn, 0);

    let offline_stats = restarted.restore_offline_queues();
    assert_eq!(offline_stats.clients, 1);
    assert_eq!(offline_stats.messages, 1);
    assert_eq!(offline_stats.torn, 0);

    assert_eq!(restarted.connected_count(), 0);
    assert!(restarted.active_client_ids().is_empty());
    assert!(restarted.active_sessions().is_empty());
    assert_eq!(restarted.session_count(), 2);

    let mut disconnected_ids: Vec<String> = restarted
        .all_sessions()
        .into_iter()
        .filter(|session| !*session.connected.read())
        .map(|session| {
            assert!(session.conn_id.read().is_none());
            session.client_id.clone()
        })
        .collect();
    disconnected_ids.sort();
    assert_eq!(
        disconnected_ids,
        vec![
            "restored-offline-client".to_string(),
            "restored-sub-client".to_string(),
        ]
    );

    let Some(sub_info) = restarted.client_info("restored-sub-client") else {
        panic!("restored subscription session must exist");
    };
    assert!(!sub_info.connected);
    assert_eq!(sub_info.conn_id, None);
    assert_eq!(sub_info.subscriptions, vec!["telemetry/#".to_string()]);

    let Some(offline_info) = restarted.client_info("restored-offline-client") else {
        panic!("restored offline session must exist");
    };
    assert!(!offline_info.connected);
    assert_eq!(offline_info.conn_id, None);
    assert_eq!(offline_info.queued, 1);
}

#[test]
fn tc_050_all_sessions_lists_connected_and_disconnected_clients() {
    let manager = SessionManager::new();

    // Disconnected expiry-0 session ends immediately at detach without a tombstone.
    let (_ephemeral, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-ephemeral-disconnected",
        true,
        None,
        MQTT_V5,
        DEFAULT_SESSION_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(301)),
    );
    assert!(manager
        .unbind_connection("client-ephemeral-disconnected", 301)
        .is_empty());
    assert!(manager.get("client-ephemeral-disconnected").is_none());

    // Connected expiry-0 session stays in all_sessions and active_client_ids.
    let (_connected_zero, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-connected-zero-expiry",
        true,
        None,
        MQTT_V5,
        DEFAULT_SESSION_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(302)),
    );

    // Disconnected durable session stays in all_sessions while absent from active_client_ids.
    let (_durable, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-disconnected-durable",
        false,
        None,
        MQTT_V5,
        DURABLE_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(303)),
    );
    assert!(manager
        .unbind_connection("client-disconnected-durable", 303)
        .is_empty());

    // Disconnected durable session past expiry remains listed until lazy prune runs.
    let (expired_unpruned, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-disconnected-expired-unpruned",
        false,
        None,
        MQTT_V5,
        SHORT_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(304)),
    );
    assert!(manager
        .unbind_connection("client-disconnected-expired-unpruned", 304)
        .is_empty());
    *expired_unpruned.ended_at_ms.write() = Some(now_ms().saturating_sub(EXPIRED_BACKDATE_MS));
    assert!(expired_unpruned.session_expired(now_ms()));

    // Global all_sessions includes detached durable sessions in non-default tenants.
    let (_tenant_sess, _, _, _) = manager.connect_bind_v5_in_tenant(
        "tenant-beta",
        "client-tenant-beta",
        false,
        None,
        MQTT_V5,
        DURABLE_EXPIRY_SECS,
        DEFAULT_CLIENT_RECEIVE_MAXIMUM,
        DEFAULT_MAX_PACKET_SIZE,
        Some(bind_meta(305)),
    );
    assert!(manager
        .unbind_connection_in_tenant("tenant-beta", "client-tenant-beta", 305)
        .is_empty());

    let observed: BTreeMap<(String, String), bool> = manager
        .all_sessions()
        .into_iter()
        .map(|session| {
            let tenant = session.tenant_id.read().clone();
            let connected = *session.connected.read();
            ((tenant, session.client_id.clone()), connected)
        })
        .collect();
    assert_eq!(
        observed,
        BTreeMap::from([
            (
                (
                    DEFAULT_TENANT_ID.to_string(),
                    "client-connected-zero-expiry".to_string()
                ),
                true
            ),
            (
                (
                    DEFAULT_TENANT_ID.to_string(),
                    "client-disconnected-durable".to_string()
                ),
                false
            ),
            (
                (
                    DEFAULT_TENANT_ID.to_string(),
                    "client-disconnected-expired-unpruned".to_string()
                ),
                false
            ),
            (
                ("tenant-beta".to_string(), "client-tenant-beta".to_string()),
                false
            ),
        ])
    );
    assert_eq!(manager.session_count(), 4);
    assert_eq!(
        manager.active_client_ids(),
        vec!["client-connected-zero-expiry".to_string()]
    );
    assert_eq!(manager.connected_count(), 1);
}
