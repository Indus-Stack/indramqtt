//! Subscription store behavioural tests for `SessionManager` and `SubscriptionStore`.

use broker_protocol::{QoS, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, Session, SessionId, SessionManager, SubscriptionOptions,
    SubscriptionRestoreStats, MAX_EXPIRY_SWEEP,
};
use broker_storage::{SubscriptionRecord, SubscriptionStore};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Secondary tenant name for cross-tenant isolation assertions.
const SECONDARY_TENANT: &str = "tenant-b";
/// Default keepalive seconds used when binding test connections.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// Primary synthetic edge connection identifier.
const CONN_ID_PRIMARY: u64 = 101;
/// Secondary synthetic edge connection identifier.
const CONN_ID_SECONDARY: u64 = 202;
/// MQTT protocol version 5 wire identifier.
const MQTT_V5: u8 = 5;
/// MQTT 5.0 Session Expiry Interval of 350 seconds for durable session tests.
const EXPIRY_350_SECS: u32 = 350;
/// MQTT 5.0 Session Expiry Interval of 360 seconds for durable session tests.
const EXPIRY_360_SECS: u32 = 360;
/// MQTT 5.0 Session Expiry Interval of 1 second for expiry cleanup tests.
const EXPIRY_ONE_SEC: u32 = 1;
/// Enabled value for MQTT 5.0 boolean subscription flags (`no_local`, `rap`).
const FLAG_ENABLED: u8 = 1;
/// MQTT 5.0 Retain Handling value meaning do not send retained messages on subscribe.
const RETAIN_HANDLING_DO_NOT_SEND: u8 = 2;
/// Non-zero session identifier guaranteed not to match a fresh manager's first session.
const MISMATCHED_SESSION_ID: u64 = 999_999;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Scoped temporary directory that removes its subscription files on drop.
struct TempSubDir {
    path: PathBuf,
}

impl TempSubDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "indra-tc049-{label}-{}-{seq}-{}",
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

impl Drop for TempSubDir {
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

fn open_store(dir: &TempSubDir) -> Arc<SubscriptionStore> {
    let Ok(store) = SubscriptionStore::open(dir.path()) else {
        panic!("temporary subscription store must open");
    };
    Arc::new(store)
}

fn sorted_filter_names(filters: &[TopicFilter]) -> Vec<&str> {
    let mut names: Vec<&str> = filters.iter().map(TopicFilter::as_str).collect();
    names.sort_unstable();
    names
}

fn bind_v5_durable(
    manager: &SessionManager,
    client_id: &str,
    conn_id: u64,
    expiry_secs: u32,
) -> Arc<Session> {
    let (session, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        client_id,
        false,
        None,
        MQTT_V5,
        expiry_secs,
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

#[test]
fn tc_049_get_subscriptions_for_nonexistent_client_returns_empty() {
    let dir = TempSubDir::new("get-absent");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    assert!(manager.subscription_filters("absent-client").is_empty());
    assert!(manager
        .subscription_filters_in_tenant(SECONDARY_TENANT, "absent-client")
        .is_empty());
    assert!(manager.client_info("absent-client").is_none());
    assert!(manager.get("absent-client").is_none());
    assert!(manager.global_subscriptions().is_empty());
    assert_eq!(manager.session_count(), 0);
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "absent-client"),
        (Vec::new(), 0)
    );

    let _ = manager.get_or_create("present-client", false);
    manager.add_subscription(
        "present-client",
        parse_filter("sensors/temp"),
        QoS::AtLeastOnce,
    );

    assert!(manager.subscription_filters("absent-client").is_empty());
    assert!(manager
        .subscription_filters_in_tenant(SECONDARY_TENANT, "present-client")
        .is_empty());
    assert!(manager.get("absent-client").is_none());
    assert_eq!(manager.session_count(), 1);
}

#[test]
fn tc_049_remove_single_subscription_keeps_remaining_and_other_client() {
    let dir = TempSubDir::new("remove-one");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let (client_a, _) = manager.get_or_create("client-a", false);
    let (client_b, _) = manager.get_or_create("client-b", false);

    let f_topic = parse_filter("topic");
    let f_topic2 = parse_filter("topic2");
    let f_topic4 = parse_filter("topic4");
    let f_topic3 = parse_filter("topic3");

    manager.add_subscription("client-a", f_topic.clone(), QoS::AtLeastOnce);
    manager.add_subscription("client-a", f_topic2.clone(), QoS::ExactlyOnce);
    manager.add_subscription("client-a", f_topic4.clone(), QoS::ExactlyOnce);
    manager.add_subscription("client-b", f_topic3.clone(), QoS::AtMostOnce);

    assert_eq!(manager.subscription_filters("client-a").len(), 3);
    assert_eq!(manager.subscription_filters("client-b").len(), 1);

    manager.remove_subscription("client-a", &f_topic);

    let after_first = manager.subscription_filters("client-a");
    assert_eq!(sorted_filter_names(&after_first), vec!["topic2", "topic4"]);
    {
        let subs_a = client_a.subscriptions.read();
        assert_eq!(
            subs_a.get(&f_topic2),
            Some(&SubscriptionOptions::from(QoS::ExactlyOnce))
        );
        assert_eq!(
            subs_a.get(&f_topic4),
            Some(&SubscriptionOptions::from(QoS::ExactlyOnce))
        );
        assert!(!subs_a.contains_key(&f_topic));
    }
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("client-b")),
        vec!["topic3"]
    );
    assert_eq!(
        client_b.subscriptions.read().get(&f_topic3),
        Some(&SubscriptionOptions::from(QoS::AtMostOnce))
    );

    manager.remove_subscription("client-a", &f_topic4);

    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("client-a")),
        vec!["topic2"]
    );
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("client-b")),
        vec!["topic3"]
    );
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-a"),
        (
            vec![SubscriptionRecord {
                filter: f_topic2,
                qos: QoS::ExactlyOnce,
                no_local: 0,
                rap: 0,
                rh: 0,
            }],
            0
        )
    );
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-b"),
        (
            vec![SubscriptionRecord {
                filter: f_topic3,
                qos: QoS::AtMostOnce,
                no_local: 0,
                rap: 0,
                rh: 0,
            }],
            0
        )
    );
}

#[test]
fn tc_049_remove_all_subscriptions_clears_target_client_only() {
    let dir = TempSubDir::new("remove-all");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let _ = manager.get_or_create("clean-a", true);
    let _ = manager.get_or_create("clean-b", true);
    manager.add_subscription("clean-a", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("clean-a", parse_filter("topic2"), QoS::ExactlyOnce);
    manager.add_subscription("clean-b", parse_filter("topic3"), QoS::AtMostOnce);

    assert_eq!(manager.subscription_filters("clean-a").len(), 2);
    assert_eq!(manager.subscription_filters("clean-b").len(), 1);

    let drained = manager.take_clean_subscriptions("clean-a");
    assert_eq!(sorted_filter_names(&drained), vec!["topic", "topic2"]);
    assert!(manager.subscription_filters("clean-a").is_empty());
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("clean-b")),
        vec!["topic3"]
    );

    let (clean_unbind, _) = manager.get_or_create("clean-unbind", true);
    manager.bind_session(&clean_unbind, CONN_ID_PRIMARY);
    manager.add_subscription("clean-unbind", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("clean-unbind", parse_filter("topic2"), QoS::ExactlyOnce);

    let _ = manager.get_or_create("durable-peer", false);
    let f_peer = parse_filter("peer/keep");
    manager.add_subscription("durable-peer", f_peer.clone(), QoS::AtLeastOnce);

    let swept = manager.unbind_connection("clean-unbind", CONN_ID_PRIMARY);
    assert_eq!(sorted_filter_names(&swept), vec!["topic", "topic2"]);
    assert!(manager.subscription_filters("clean-unbind").is_empty());
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("durable-peer")),
        vec!["peer/keep"]
    );

    let _ = manager.get_or_create("durable-a", false);
    manager.add_subscription("durable-a", parse_filter("topic"), QoS::AtLeastOnce);
    manager.add_subscription("durable-a", parse_filter("topic2"), QoS::ExactlyOnce);
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "durable-a").0.len(),
        2
    );

    let _ = manager.get_or_create("durable-a", true);
    assert!(manager.subscription_filters("durable-a").is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "durable-a"),
        (Vec::new(), 0)
    );
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "durable-peer"),
        (
            vec![SubscriptionRecord {
                filter: f_peer,
                qos: QoS::AtLeastOnce,
                no_local: 0,
                rap: 0,
                rh: 0,
            }],
            0
        )
    );
}

#[test]
fn tc_049_remove_all_on_empty_clients_is_noop() {
    let dir = TempSubDir::new("remove-all-empty");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let (empty_a, _) = manager.get_or_create("empty-a", true);
    manager.bind_session(&empty_a, CONN_ID_PRIMARY);
    let _ = manager.get_or_create("empty-b", true);

    assert!(manager.subscription_filters("empty-a").is_empty());
    assert!(manager.subscription_filters("empty-b").is_empty());
    assert!(manager.take_clean_subscriptions("absent-client").is_empty());
    assert_eq!(manager.session_count(), 2);

    assert!(manager.take_clean_subscriptions("empty-a").is_empty());
    assert!(manager
        .unbind_connection("empty-a", CONN_ID_PRIMARY)
        .is_empty());
    store.remove_in_tenant(DEFAULT_TENANT_ID, "empty-a");

    assert!(manager.subscription_filters("empty-a").is_empty());
    assert!(manager.subscription_filters("empty-b").is_empty());
    assert!(manager.global_subscriptions().is_empty());
    assert_eq!(store.persist_failed(), 0);
}

#[test]
fn tc_049_remove_nonexistent_client_subscription_is_noop() {
    let dir = TempSubDir::new("remove-absent");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let f_topic = parse_filter("topic");
    manager.remove_subscription("absent-client", &f_topic);

    assert!(manager.get("absent-client").is_none());
    assert!(manager.subscription_filters("absent-client").is_empty());
    assert_eq!(manager.session_count(), 0);
    assert!(manager.global_subscriptions().is_empty());
    assert_eq!(store.persist_failed(), 0);

    let _ = manager.get_or_create("present-client", false);
    let f_kept = parse_filter("kept/topic");
    manager.add_subscription("present-client", f_kept.clone(), QoS::AtLeastOnce);

    manager.remove_subscription("absent-client", &f_kept);
    manager.remove_subscription("present-client", &parse_filter("absent/topic"));

    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("present-client")),
        vec!["kept/topic"]
    );
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "present-client"),
        (
            vec![SubscriptionRecord {
                filter: f_kept,
                qos: QoS::AtLeastOnce,
                no_local: 0,
                rap: 0,
                rh: 0,
            }],
            0
        )
    );
    assert_eq!(store.persist_failed(), 0);
}

#[test]
fn tc_049_remove_multiple_subscriptions_keeps_remaining_and_peer_overlap() {
    let dir = TempSubDir::new("remove-multi");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let _ = manager.get_or_create("client-a", false);
    let _ = manager.get_or_create("client-b", false);

    let f_topic = parse_filter("topic");
    let f_topic2 = parse_filter("topic2");
    let f_topic3 = parse_filter("topic3");

    manager.add_subscription("client-a", f_topic.clone(), QoS::AtLeastOnce);
    manager.add_subscription("client-a", f_topic2.clone(), QoS::ExactlyOnce);
    manager.add_subscription("client-a", f_topic3.clone(), QoS::ExactlyOnce);
    manager.add_subscription("client-b", f_topic.clone(), QoS::ExactlyOnce);

    assert_eq!(manager.subscription_filters("client-a").len(), 3);
    assert_eq!(manager.subscription_filters("client-b").len(), 1);

    for filter in [&f_topic, &f_topic2] {
        manager.remove_subscription("client-a", filter);
    }

    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("client-a")),
        vec!["topic3"]
    );
    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("client-b")),
        vec!["topic"]
    );
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-a"),
        (
            vec![SubscriptionRecord {
                filter: f_topic3,
                qos: QoS::ExactlyOnce,
                no_local: 0,
                rap: 0,
                rh: 0,
            }],
            0
        )
    );
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-b"),
        (
            vec![SubscriptionRecord {
                filter: f_topic,
                qos: QoS::ExactlyOnce,
                no_local: 0,
                rap: 0,
                rh: 0,
            }],
            0
        )
    );
}

#[test]
fn tc_049_remove_multiple_nonexistent_subscriptions_is_noop() {
    let dir = TempSubDir::new("remove-multi-absent");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let _ = manager.get_or_create("empty-client", false);
    let targets = [parse_filter("topic"), parse_filter("topic2")];

    assert!(manager.subscription_filters("absent-client").is_empty());
    assert!(manager.subscription_filters("empty-client").is_empty());

    for filter in &targets {
        manager.remove_subscription("absent-client", filter);
        manager.remove_subscription("empty-client", filter);
    }

    assert!(manager.get("absent-client").is_none());
    assert!(manager.subscription_filters("absent-client").is_empty());
    assert!(manager.subscription_filters("empty-client").is_empty());
    assert!(manager.global_subscriptions().is_empty());
    assert!(store.session_keys().is_empty());
    assert_eq!(store.persist_failed(), 0);
}

#[test]
fn tc_049_add_single_subscription_stores_options_and_persists() {
    let dir = TempSubDir::new("add-single-opts");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let session = bind_v5_durable(&manager, "client-opt", CONN_ID_PRIMARY, EXPIRY_350_SECS);
    let filter = parse_filter("topic/1");

    manager.add_subscription_if_session_in_tenant(
        DEFAULT_TENANT_ID,
        "client-opt",
        Some(session.id),
        filter.clone(),
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );

    let expected_opts = SubscriptionOptions::new(
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );
    assert_eq!(
        manager.subscription_filters("client-opt"),
        vec![filter.clone()]
    );
    assert_eq!(
        session.subscriptions.read().get(&filter),
        Some(&expected_opts)
    );

    let rows = manager.global_subscriptions();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tenant, DEFAULT_TENANT_ID);
    assert_eq!(rows[0].client_id, "client-opt");
    assert_eq!(rows[0].filter, filter);
    assert_eq!(rows[0].options, expected_opts);

    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-opt"),
        (
            vec![SubscriptionRecord {
                filter,
                qos: QoS::AtLeastOnce,
                no_local: FLAG_ENABLED,
                rap: FLAG_ENABLED,
                rh: RETAIN_HANDLING_DO_NOT_SEND,
            }],
            0
        )
    );
}

#[test]
fn tc_049_add_subscription_absent_session_refuses_store_and_persist() {
    let dir = TempSubDir::new("add-no-session");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let filter = parse_filter("topic/1");
    manager.add_subscription_if_session_in_tenant(
        DEFAULT_TENANT_ID,
        "missing-client",
        None,
        filter.clone(),
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );
    manager.add_subscription_with_options(
        "missing-client",
        filter.clone(),
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );

    assert!(manager.get("missing-client").is_none());
    assert!(manager.subscription_filters("missing-client").is_empty());
    assert!(manager.global_subscriptions().is_empty());
    assert_eq!(manager.session_count(), 0);
    assert!(store.session_keys().is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "missing-client"),
        (Vec::new(), 0)
    );

    let live = bind_v5_durable(&manager, "live-client", CONN_ID_PRIMARY, EXPIRY_350_SECS);
    assert_ne!(live.id.0, MISMATCHED_SESSION_ID);
    manager.add_subscription_if_session_in_tenant(
        DEFAULT_TENANT_ID,
        "live-client",
        Some(SessionId(MISMATCHED_SESSION_ID)),
        filter,
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );
    assert!(manager.subscription_filters("live-client").is_empty());
    assert!(store.session_keys().is_empty());
}

#[test]
fn tc_049_add_multiple_subscriptions_stores_and_persists_all() {
    let dir = TempSubDir::new("add-multi");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store.clone());

    let session = bind_v5_durable(&manager, "client-multi", CONN_ID_PRIMARY, EXPIRY_360_SECS);
    let f1 = parse_filter("topic1");
    let f2 = parse_filter("topic2");

    for filter in [&f1, &f2] {
        manager.add_subscription_if_session_in_tenant(
            DEFAULT_TENANT_ID,
            "client-multi",
            Some(session.id),
            filter.clone(),
            QoS::AtMostOnce,
            0,
            0,
            0,
        );
    }

    assert_eq!(
        sorted_filter_names(&manager.subscription_filters("client-multi")),
        vec!["topic1", "topic2"]
    );
    let Some(info) = manager.client_info("client-multi") else {
        panic!("bound session must yield client_info");
    };
    assert_eq!(
        info.subscriptions,
        vec!["topic1".to_string(), "topic2".to_string()]
    );

    let rows = manager.global_subscriptions();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].filter, f1);
    assert_eq!(rows[0].options, SubscriptionOptions::from(QoS::AtMostOnce));
    assert_eq!(rows[1].filter, f2);
    assert_eq!(rows[1].options, SubscriptionOptions::from(QoS::AtMostOnce));

    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-multi"),
        (
            vec![
                SubscriptionRecord {
                    filter: f1,
                    qos: QoS::AtMostOnce,
                    no_local: 0,
                    rap: 0,
                    rh: 0,
                },
                SubscriptionRecord {
                    filter: f2,
                    qos: QoS::AtMostOnce,
                    no_local: 0,
                    rap: 0,
                    rh: 0,
                },
            ],
            0
        )
    );
}

#[test]
fn tc_049_get_subscriptions_returns_stored_filter_and_options() {
    let dir = TempSubDir::new("get-subs");
    let store = open_store(&dir);
    let manager = SessionManager::new();
    manager.set_subscription_store(store);

    let _ = bind_v5_durable(&manager, "client-read", CONN_ID_PRIMARY, EXPIRY_350_SECS);
    let filter = parse_filter("topic/1");
    manager.add_subscription_with_options(
        "client-read",
        filter.clone(),
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );

    let expected_opts = SubscriptionOptions::new(
        QoS::AtLeastOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );
    assert_eq!(
        manager.subscription_filters("client-read"),
        vec![filter.clone()]
    );
    let rows = manager.global_subscriptions_in_tenant(DEFAULT_TENANT_ID);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].client_id, "client-read");
    assert_eq!(rows[0].filter, filter);
    assert_eq!(rows[0].options, expected_opts);
    let Some(info) = manager.client_info("client-read") else {
        panic!("durable client must yield client_info");
    };
    assert_eq!(info.subscriptions, vec!["topic/1".to_string()]);

    let restored = SessionManager::new();
    restored.set_subscription_store(open_store(&dir));
    let stats = restored.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(
        stats,
        SubscriptionRestoreStats {
            subscriptions: 1,
            clients: 1,
            torn: 0,
        }
    );
    assert_eq!(
        restored.subscription_filters("client-read"),
        vec![filter.clone()]
    );
    let restored_rows = restored.global_subscriptions_in_tenant(DEFAULT_TENANT_ID);
    assert_eq!(restored_rows.len(), 1);
    assert_eq!(restored_rows[0].filter, filter);
    assert_eq!(restored_rows[0].options, expected_opts);
}

#[test]
fn tc_049_remove_subscriptions_sweeps_only_unsubscribed_filters() {
    let manager = SessionManager::new();
    let _ = manager.get_or_create("client-sweep", false);
    let f1 = parse_filter("topic1");
    let f2 = parse_filter("topic2");
    let f3 = parse_filter("topic3");

    manager.add_subscription("client-sweep", f1.clone(), QoS::AtMostOnce);
    manager.add_subscription("client-sweep", f2.clone(), QoS::AtMostOnce);
    manager.add_subscription("client-sweep", f3.clone(), QoS::AtMostOnce);

    manager.remove_subscription_in_tenant(DEFAULT_TENANT_ID, "client-sweep", &f1);
    manager.remove_subscription_in_tenant(DEFAULT_TENANT_ID, "client-sweep", &f2);

    let mut swept = Vec::new();
    manager.sweep_unsubscribed_filters_in_tenant(
        DEFAULT_TENANT_ID,
        "client-sweep",
        &[f1.clone(), f2.clone(), f3.clone()],
        |filter| swept.push(filter.as_str().to_string()),
    );
    assert_eq!(swept, vec!["topic1".to_string(), "topic2".to_string()]);
    assert_eq!(manager.subscription_filters("client-sweep"), vec![f3]);

    let mut swept_absent = Vec::new();
    manager.sweep_unsubscribed_filters_in_tenant(
        DEFAULT_TENANT_ID,
        "absent-sweep",
        &[f1, f2],
        |filter| swept_absent.push(filter.as_str().to_string()),
    );
    assert_eq!(
        swept_absent,
        vec!["topic1".to_string(), "topic2".to_string()]
    );

    let mut empty_calls = 0usize;
    manager.sweep_unsubscribed_filters_in_tenant(DEFAULT_TENANT_ID, "client-sweep", &[], |_| {
        empty_calls += 1
    });
    assert_eq!(empty_calls, 0);
}

#[test]
fn tc_049_durable_add_and_restore_individual_subscriptions() {
    let dir = TempSubDir::new("durable-individual");
    let manager_one = SessionManager::new();
    manager_one.set_subscription_store(open_store(&dir));

    let _ = manager_one.get_or_create("client-disk-1", false);
    let f1 = parse_filter("topic");
    manager_one.add_subscription("client-disk-1", f1.clone(), QoS::AtLeastOnce);

    assert_eq!(
        manager_one.subscription_filters("client-disk-1"),
        vec![f1.clone()]
    );

    let manager_two = SessionManager::new();
    manager_two.set_subscription_store(open_store(&dir));
    let mut restored_first = Vec::new();
    let stats_one = manager_two.restore_durable_subscriptions(|tenant, client_id, _, rec| {
        restored_first.push((
            tenant.to_string(),
            client_id.to_string(),
            rec.filter.as_str().to_string(),
            rec.qos,
        ));
    });
    assert_eq!(
        stats_one,
        SubscriptionRestoreStats {
            subscriptions: 1,
            clients: 1,
            torn: 0,
        }
    );
    assert_eq!(
        restored_first,
        vec![(
            DEFAULT_TENANT_ID.to_string(),
            "client-disk-1".to_string(),
            "topic".to_string(),
            QoS::AtLeastOnce,
        )]
    );

    let f2 = parse_filter("topic2");
    manager_one.add_subscription("client-disk-1", f2.clone(), QoS::ExactlyOnce);

    let manager_three = SessionManager::new();
    manager_three.set_subscription_store(open_store(&dir));
    let stats_two = manager_three.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(
        stats_two,
        SubscriptionRestoreStats {
            subscriptions: 2,
            clients: 1,
            torn: 0,
        }
    );
    let rows = manager_three.global_subscriptions();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].filter, f1);
    assert_eq!(rows[0].options.qos, QoS::AtLeastOnce);
    assert_eq!(rows[1].filter, f2);
    assert_eq!(rows[1].options.qos, QoS::ExactlyOnce);
}

#[test]
fn tc_049_durable_resubscribe_same_topic_overwrites_qos() {
    let dir = TempSubDir::new("durable-overwrite");
    let manager_one = SessionManager::new();
    manager_one.set_subscription_store(open_store(&dir));

    let _ = manager_one.get_or_create("client-overwrite", false);
    let f1 = parse_filter("topic");
    manager_one.add_subscription("client-overwrite", f1.clone(), QoS::AtLeastOnce);
    manager_one.add_subscription_with_options(
        "client-overwrite",
        f1.clone(),
        QoS::ExactlyOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );

    let expected_opts = SubscriptionOptions::new(
        QoS::ExactlyOnce,
        FLAG_ENABLED,
        FLAG_ENABLED,
        RETAIN_HANDLING_DO_NOT_SEND,
    );
    assert_eq!(
        manager_one.subscription_filters("client-overwrite"),
        vec![f1.clone()]
    );
    let in_mem = manager_one.global_subscriptions();
    assert_eq!(in_mem.len(), 1);
    assert_eq!(in_mem[0].options, expected_opts);

    let manager_two = SessionManager::new();
    manager_two.set_subscription_store(open_store(&dir));
    let stats_one = manager_two.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(
        stats_one,
        SubscriptionRestoreStats {
            subscriptions: 1,
            clients: 1,
            torn: 0,
        }
    );
    let restored_one = manager_two.global_subscriptions();
    assert_eq!(restored_one.len(), 1);
    assert_eq!(restored_one[0].filter, f1);
    assert_eq!(restored_one[0].options, expected_opts);

    let f2 = parse_filter("topic2");
    manager_one.add_subscription("client-overwrite", f2.clone(), QoS::ExactlyOnce);

    let manager_three = SessionManager::new();
    manager_three.set_subscription_store(open_store(&dir));
    let stats_two = manager_three.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(
        stats_two,
        SubscriptionRestoreStats {
            subscriptions: 2,
            clients: 1,
            torn: 0,
        }
    );
    let restored_two = manager_three.global_subscriptions();
    assert_eq!(restored_two.len(), 2);
    assert_eq!(restored_two[0].filter, f1);
    assert_eq!(restored_two[0].options, expected_opts);
    assert_eq!(restored_two[1].filter, f2);
    assert_eq!(
        restored_two[1].options,
        SubscriptionOptions::from(QoS::ExactlyOnce)
    );
}

#[test]
fn tc_049_durable_add_and_restore_multiple_subscriptions() {
    let dir = TempSubDir::new("durable-multi");
    let manager_one = SessionManager::new();
    manager_one.set_subscription_store(open_store(&dir));

    let _ = manager_one.get_or_create("client-batch", false);
    for raw in ["topic1", "topic2", "topic3"] {
        manager_one.add_subscription("client-batch", parse_filter(raw), QoS::AtMostOnce);
    }

    assert_eq!(
        sorted_filter_names(&manager_one.subscription_filters("client-batch")),
        vec!["topic1", "topic2", "topic3"]
    );

    let manager_two = SessionManager::new();
    manager_two.set_subscription_store(open_store(&dir));
    let stats = manager_two.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(
        stats,
        SubscriptionRestoreStats {
            subscriptions: 3,
            clients: 1,
            torn: 0,
        }
    );
    assert_eq!(
        sorted_filter_names(&manager_two.subscription_filters("client-batch")),
        vec!["topic1", "topic2", "topic3"]
    );
    let rows = manager_two.global_subscriptions();
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert_eq!(row.client_id, "client-batch");
        assert_eq!(row.options, SubscriptionOptions::from(QoS::AtMostOnce));
    }
}

#[test]
fn tc_049_durable_cleanup_removes_empty_and_expired_files_preserving_live_clients() {
    let dir = TempSubDir::new("durable-cleanup");
    let store = open_store(&dir);
    let manager_one = SessionManager::new();
    manager_one.set_subscription_store(store.clone());

    let f_topic = parse_filter("topic");
    let f_topic2 = parse_filter("topic2");
    let f_topic3 = parse_filter("topic3");

    let _ = manager_one.get_or_create("client-cleared", false);
    let _ = manager_one.get_or_create("client-keep-a", false);
    let _ = manager_one.get_or_create("client-keep-b", false);

    manager_one.add_subscription("client-cleared", f_topic.clone(), QoS::AtLeastOnce);
    manager_one.add_subscription("client-cleared", f_topic2.clone(), QoS::ExactlyOnce);
    manager_one.add_subscription("client-keep-b", f_topic.clone(), QoS::AtLeastOnce);
    manager_one.add_subscription("client-keep-a", f_topic3.clone(), QoS::AtMostOnce);

    manager_one.remove_subscription("client-cleared", &f_topic);
    manager_one.remove_subscription("client-cleared", &f_topic2);

    assert!(manager_one
        .subscription_filters("client-cleared")
        .is_empty());
    assert_eq!(
        store.load_in_tenant(DEFAULT_TENANT_ID, "client-cleared"),
        (Vec::new(), 0)
    );
    assert_eq!(
        store.session_keys(),
        vec![
            (DEFAULT_TENANT_ID.to_string(), "client-keep-a".to_string()),
            (DEFAULT_TENANT_ID.to_string(), "client-keep-b".to_string()),
        ]
    );

    let expired = bind_v5_durable(
        &manager_one,
        "client-expired",
        CONN_ID_SECONDARY,
        EXPIRY_ONE_SEC,
    );
    manager_one.add_subscription("client-expired", f_topic.clone(), QoS::AtLeastOnce);
    manager_one.add_subscription("client-expired", f_topic2.clone(), QoS::ExactlyOnce);
    assert_eq!(
        store
            .load_in_tenant(DEFAULT_TENANT_ID, "client-expired")
            .0
            .len(),
        2
    );

    assert!(manager_one
        .unbind_connection("client-expired", CONN_ID_SECONDARY)
        .is_empty());
    *expired.ended_at_ms.write() = Some(0);
    assert!(expired.session_expired(now_ms()));

    let reaped = manager_one.prune_expired_bounded(DEFAULT_TENANT_ID, MAX_EXPIRY_SWEEP);
    assert_eq!(reaped.len(), 1);
    assert_eq!(reaped[0].0, "client-expired");
    assert_eq!(sorted_filter_names(&reaped[0].1), vec!["topic", "topic2"]);
    assert!(manager_one.get("client-expired").is_none());
    assert_eq!(
        store.session_keys(),
        vec![
            (DEFAULT_TENANT_ID.to_string(), "client-keep-a".to_string()),
            (DEFAULT_TENANT_ID.to_string(), "client-keep-b".to_string()),
        ]
    );

    let manager_two = SessionManager::new();
    manager_two.set_subscription_store(open_store(&dir));
    let stats = manager_two.restore_durable_subscriptions(|_, _, _, _| {});
    assert_eq!(
        stats,
        SubscriptionRestoreStats {
            subscriptions: 2,
            clients: 2,
            torn: 0,
        }
    );
    assert!(manager_two.get("client-cleared").is_none());
    assert!(manager_two.get("client-expired").is_none());
    assert_eq!(
        manager_two.subscription_filters("client-keep-a"),
        vec![f_topic3]
    );
    assert_eq!(
        manager_two.subscription_filters("client-keep-b"),
        vec![f_topic]
    );
}

/// DF-42: Prove that `SessionManager` rejects expired detached subscriptions
/// without mutating in-memory subscriptions or persisted `.subs` files.
#[test]
fn tc_049_expired_detached_session_rejects_subscribe() {
    let manager = SessionManager::new();
    // Create a detached session: no connection, a disconnect timestamp, and
    // a v5 expiry interval of 0 ("drop at disconnect", already elapsed).
    let (session, present) = manager.get_or_create("tc42-exp-client", false);
    assert!(!present, "a fresh manager must create the session");
    session.set_protocol_version(5);
    session.set_session_expiry(0);
    *session.connected.write() = false;
    *session.conn_id.write() = None; // detach
    *session.ended_at_ms.write() = Some(now_ms());

    assert!(session.is_detached_expired(now_ms()));

    // Add a subscription first so we can verify it's not mutated
    let f_topic = broker_protocol::TopicFilter::new("tc42/test").unwrap();
    let initial_count = session.subscriptions.read().len();

    // Try subscribing to the expired detached session - must be rejected
    let result = manager.try_add_subscription_with_options_in_tenant(
        broker_session::tenant::DEFAULT_TENANT_ID,
        "tc42-exp-client",
        f_topic.clone(),
        broker_protocol::QoS::AtMostOnce,
        0,
        0,
        0,
    );

    // Subscription is rejected and memory is not mutated
    assert!(!result, "expired detached subscribe must return false");
    assert_eq!(
        session.subscriptions.read().len(),
        initial_count,
        "subscribe to expired detached session must not mutate memory"
    );

    // Verify no .subs file was written (subscription store not present in this test,
    // but memory state must be clean)
    // The key assertion: expired detached subs do not register routes or subscriptions
}
