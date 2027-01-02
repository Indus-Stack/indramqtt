//! Tests for in-memory session storage, timestamps, offline queue caps,
//! and subscription tracking in `broker-session`.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_session::{
    now_ms, ConnectBindMeta, QueuedMessage, SessionManager, StoredV5Props, SubscriptionOptions,
    DEFAULT_MAX_OFFLINE_QUEUE, SESSION_EXPIRY_NEVER,
};
use bytes::Bytes;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::Duration;

/// Subscription count for the concurrent write-and-read stress check.
/// Matches the 10,000-entry concurrency workload without exceeding the default global snapshot cap.
const CONCURRENT_SUBSCRIPTION_COUNT: usize = 10_000;

/// Maximum wait in seconds for each worker thread to finish.
/// Bounds thread joins so a deadlock fails the test instead of hanging.
const CONCURRENT_THREAD_TIMEOUT_SECS: u64 = 10;

/// Configured offline queue cap used by the queue-limit check.
const TEST_OFFLINE_QUEUE_LIMIT: usize = 10;

/// Messages pushed past the configured queue cap to prove oldest-first eviction.
const TEST_OFFLINE_QUEUE_PUSH_COUNT: u32 = 15;

/// Updated MQTT 5 session expiry interval in seconds applied on reconnect.
const UPDATED_SESSION_EXPIRY_SECS: u32 = 500;

/// Persistent MQTT 5 session expiry interval in seconds used by the queue-limit check.
const PERSISTENT_SESSION_EXPIRY_SECS: u32 = 1_000;

/// Synthetic backdated timestamp in epoch milliseconds to prove timestamp refresh.
const BACKDATED_TIMESTAMP_MS: u64 = 1;

fn parse_filter(raw: &str) -> TopicFilter {
    match TopicFilter::new(raw) {
        Ok(filter) => filter,
        Err(err) => panic!("static filter `{raw}` must parse: {err:?}"),
    }
}

fn bind_meta(conn_id: u64) -> ConnectBindMeta {
    ConnectBindMeta {
        conn_id,
        username: None,
        verified_username: None,
        is_superuser: false,
        peerhost: None,
        keepalive_secs: 60,
        client_alias_max: 0,
        will: None,
    }
}

#[test]
fn tc_048_session_timestamp_absent_then_recorded() {
    let manager = SessionManager::new();
    assert!(
        manager.get("ts-client").is_none(),
        "absent client must have no session or timestamp"
    );

    let before_create = now_ms();
    let (created, present) = manager.get_or_create("ts-client", false);
    let after_create = now_ms();
    assert!(!present, "first connect must create a new session");

    let Some(fetched) = manager.get("ts-client") else {
        panic!("created session must resolve via SessionManager::get");
    };
    assert_eq!(fetched.id, created.id);
    let Some(connect_ts) = *fetched.connected_at_ms.read() else {
        panic!("created session must record connected_at_ms");
    };
    assert!(connect_ts > 0, "connected_at_ms must be positive");
    assert!(
        connect_ts >= before_create && connect_ts <= after_create,
        "connected_at_ms ({connect_ts}) must lie within [{before_create}, {after_create}]"
    );
    assert!(
        fetched.ended_at_ms.read().is_none(),
        "connected session must not record ended_at_ms"
    );

    // Backdate connected_at_ms so bind_session proves an actual refresh.
    *fetched.connected_at_ms.write() = Some(BACKDATED_TIMESTAMP_MS);
    let before_bind = now_ms();
    manager.bind_session(&fetched, 401);
    let after_bind = now_ms();
    let Some(bind_ts) = *fetched.connected_at_ms.read() else {
        panic!("bind_session must record connected_at_ms");
    };
    assert!(
        bind_ts >= before_bind && bind_ts <= after_bind && bind_ts > BACKDATED_TIMESTAMP_MS,
        "bind_session must refresh connected_at_ms ({bind_ts}) into [{before_bind}, {after_bind}]"
    );

    let before_detach = now_ms();
    let swept = manager.unbind_connection("ts-client", 401);
    let after_detach = now_ms();
    assert!(
        swept.is_empty(),
        "durable session detach must not sweep subscriptions"
    );
    assert!(
        !*fetched.connected.read(),
        "detached session must report connected=false"
    );
    let Some(ended_ts) = *fetched.ended_at_ms.read() else {
        panic!("unbind_connection must stamp ended_at_ms");
    };
    assert!(
        ended_ts >= before_detach && ended_ts <= after_detach,
        "ended_at_ms ({ended_ts}) must lie within [{before_detach}, {after_detach}]"
    );

    // Backdate connected_at_ms again so reconnect proves both refresh and ended_at_ms clear.
    *fetched.connected_at_ms.write() = Some(BACKDATED_TIMESTAMP_MS);
    let before_reconnect = now_ms();
    let (resumed, resumed_present) = manager.get_or_create("ts-client", false);
    let after_reconnect = now_ms();
    assert!(
        resumed_present,
        "durable reconnect must report present=true"
    );
    assert_eq!(resumed.id, created.id);
    assert!(*resumed.connected.read());
    assert!(
        resumed.ended_at_ms.read().is_none(),
        "reconnect must clear ended_at_ms"
    );
    let Some(reconnect_ts) = *resumed.connected_at_ms.read() else {
        panic!("reconnect must record connected_at_ms");
    };
    assert!(
        reconnect_ts >= before_reconnect
            && reconnect_ts <= after_reconnect
            && reconnect_ts > BACKDATED_TIMESTAMP_MS,
        "reconnect must refresh connected_at_ms ({reconnect_ts}) into [{before_reconnect}, {after_reconnect}]"
    );
}

#[test]
fn tc_048_session_connect_disconnect_reconnect_updates_expiry() {
    let manager = SessionManager::new();
    manager.set_max_session_expiry_secs(u64::from(SESSION_EXPIRY_NEVER));

    let (first, present1, swept1, superseded1) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "reconnect-client",
        false,
        None,
        5,
        SESSION_EXPIRY_NEVER,
        u16::MAX,
        0,
        Some(bind_meta(501)),
    );
    assert!(!present1);
    assert!(swept1.is_empty());
    assert_eq!(superseded1, None);
    assert!(*first.connected.read());
    assert_eq!(first.session_expiry(), SESSION_EXPIRY_NEVER);
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 1);

    let swept_detach = manager.unbind_connection("reconnect-client", 501);
    assert!(swept_detach.is_empty());
    assert!(!*first.connected.read());
    assert!(first.ended_at_ms.read().is_some());
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 0);

    *first.connected_at_ms.write() = Some(BACKDATED_TIMESTAMP_MS);
    let before_reconnect = now_ms();
    let (resumed, present2, swept2, superseded2) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "reconnect-client",
        false,
        None,
        5,
        UPDATED_SESSION_EXPIRY_SECS,
        u16::MAX,
        0,
        Some(bind_meta(502)),
    );
    let after_reconnect = now_ms();
    assert!(
        present2,
        "detached durable session must resume on reconnect"
    );
    assert!(swept2.is_empty());
    assert_eq!(superseded2, None);
    assert_eq!(resumed.id, first.id);

    let Some(by_default) = manager.get("reconnect-client") else {
        panic!("reconnected session must resolve via get");
    };
    let Some(by_tenant) = manager.get_in_tenant(DEFAULT_TENANT_ID, "reconnect-client") else {
        panic!("reconnected session must resolve via get_in_tenant");
    };
    assert_eq!(by_default.id, by_tenant.id);
    assert!(*by_default.connected.read());
    assert_eq!(by_default.session_expiry(), UPDATED_SESSION_EXPIRY_SECS);
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 1);
    assert!(by_default.ended_at_ms.read().is_none());
    let Some(reconn_ts) = *by_default.connected_at_ms.read() else {
        panic!("reconnected session must carry connected_at_ms");
    };
    assert!(
        reconn_ts >= before_reconnect
            && reconn_ts <= after_reconnect
            && reconn_ts > BACKDATED_TIMESTAMP_MS,
        "reconnect must update connected_at_ms"
    );

    // Clean-start replacement after disconnect replaces the session while keeping count exact.
    let (clean_old, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "replace-client",
        false,
        None,
        5,
        SESSION_EXPIRY_NEVER,
        u16::MAX,
        0,
        Some(bind_meta(503)),
    );
    assert!(manager.unbind_connection("replace-client", 503).is_empty());
    let (clean_new, present3, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "replace-client",
        true,
        None,
        5,
        UPDATED_SESSION_EXPIRY_SECS,
        u16::MAX,
        0,
        Some(bind_meta(504)),
    );
    assert!(!present3, "clean_start=true must create a fresh session");
    assert_ne!(clean_new.id, clean_old.id);
    assert!(*clean_new.connected.read());
    assert_eq!(clean_new.session_expiry(), UPDATED_SESSION_EXPIRY_SECS);
    assert_eq!(manager.session_count(), 2);
    assert_eq!(manager.connected_count(), 2);
}

#[test]
fn tc_048_session_create_and_get_returns_connected_state() {
    let manager = SessionManager::new();
    manager.set_max_session_expiry_secs(u64::from(SESSION_EXPIRY_NEVER));
    assert!(manager.get("stored-client").is_none());
    assert_eq!(manager.session_count(), 0);
    assert_eq!(manager.connected_count(), 0);

    let before = now_ms();
    let (created, present, swept, superseded) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "stored-client",
        true,
        None,
        5,
        SESSION_EXPIRY_NEVER,
        u16::MAX,
        0,
        Some(bind_meta(601)),
    );
    let after = now_ms();
    assert!(!present);
    assert!(swept.is_empty());
    assert_eq!(superseded, None);
    assert_eq!(manager.session_count(), 1);
    assert_eq!(manager.connected_count(), 1);

    let Some(by_default) = manager.get("stored-client") else {
        panic!("stored session must resolve via get");
    };
    let Some(by_tenant) = manager.get_in_tenant(DEFAULT_TENANT_ID, "stored-client") else {
        panic!("stored session must resolve via get_in_tenant");
    };
    assert_eq!(by_default.id, created.id);
    assert_eq!(by_tenant.id, created.id);
    assert_eq!(by_default.client_id, "stored-client");
    assert!(*by_default.connected.read());
    assert_eq!(*by_default.conn_id.read(), Some(601));
    assert_eq!(by_default.protocol_version(), 5);
    assert_eq!(by_default.session_expiry(), SESSION_EXPIRY_NEVER);
    let Some(ts) = *by_default.connected_at_ms.read() else {
        panic!("stored session must record connected_at_ms");
    };
    assert!(
        ts >= before && ts <= after,
        "connected_at_ms ({ts}) must lie within [{before}, {after}]"
    );

    assert!(
        manager
            .get_in_tenant("other-tenant", "stored-client")
            .is_none(),
        "default-tenant session must not leak into another tenant"
    );
    assert!(
        manager.get("absent-client").is_none(),
        "absent client must return None"
    );
}

#[test]
fn tc_048_offline_queue_limit_configures_and_enforces_cap() {
    let manager = SessionManager::new();
    assert_eq!(
        manager.max_offline_queue(),
        Some(DEFAULT_MAX_OFFLINE_QUEUE),
        "default manager must start at DEFAULT_MAX_OFFLINE_QUEUE"
    );

    manager.set_max_offline_queue(Some(TEST_OFFLINE_QUEUE_LIMIT));
    assert_eq!(
        manager.max_offline_queue(),
        Some(TEST_OFFLINE_QUEUE_LIMIT),
        "set_max_offline_queue must store the configured cap"
    );

    let (session, present, swept) = manager.get_or_create_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "queue-limit-client",
        false,
        5,
        PERSISTENT_SESSION_EXPIRY_SECS,
        u16::MAX,
        0,
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert_eq!(session.session_expiry(), PERSISTENT_SESSION_EXPIRY_SECS);
    manager.bind_session(&session, 701);
    assert!(manager
        .unbind_connection("queue-limit-client", 701)
        .is_empty());

    let topic = match Topic::new("queue/limit") {
        Ok(topic) => topic,
        Err(err) => panic!("static topic must parse: {err:?}"),
    };
    for seq in 0..TEST_OFFLINE_QUEUE_PUSH_COUNT {
        let queued = manager.queue_offline(
            "queue-limit-client",
            QueuedMessage {
                topic: topic.clone(),
                qos: QoS::AtLeastOnce,
                retain: false,
                payload: Bytes::from(seq.to_be_bytes().to_vec()),
                publish_at_ms: None,
                message_expiry_interval: None,
                v5_props: StoredV5Props::default(),
                shared_group: None,
                from_rule: false,
            },
        );
        assert!(queued, "queue_offline must accept message {seq}");
    }

    let Some(stored) = manager.get("queue-limit-client") else {
        panic!("persistent detached session must remain in SessionManager");
    };
    assert_eq!(
        stored.offline_len(),
        TEST_OFFLINE_QUEUE_LIMIT,
        "offline queue must retain exactly TEST_OFFLINE_QUEUE_LIMIT entries"
    );
    let drained = stored.drain_offline();
    assert_eq!(drained.len(), TEST_OFFLINE_QUEUE_LIMIT);
    let expected_first = TEST_OFFLINE_QUEUE_PUSH_COUNT - TEST_OFFLINE_QUEUE_LIMIT as u32;
    for (idx, msg) in drained.iter().enumerate() {
        let expected_seq = expected_first + idx as u32;
        assert_eq!(
            msg.payload,
            Bytes::from(expected_seq.to_be_bytes().to_vec()),
            "oldest entries past cap must evict in FIFO order"
        );
    }

    // Zero floors to one; None disables eviction.
    manager.set_max_offline_queue(Some(0));
    assert_eq!(manager.max_offline_queue(), Some(1));
    for seq in 0..3u32 {
        assert!(manager.queue_offline(
            "queue-limit-client",
            QueuedMessage {
                topic: topic.clone(),
                qos: QoS::AtLeastOnce,
                retain: false,
                payload: Bytes::from(seq.to_be_bytes().to_vec()),
                publish_at_ms: None,
                message_expiry_interval: None,
                v5_props: StoredV5Props::default(),
                shared_group: None,
                from_rule: false,
            },
        ));
    }
    assert_eq!(stored.offline_len(), 1);
    let floored = stored.drain_offline();
    assert_eq!(floored.len(), 1);
    assert_eq!(floored[0].payload, Bytes::from(2u32.to_be_bytes().to_vec()));

    manager.set_max_offline_queue(None);
    assert_eq!(manager.max_offline_queue(), None);
    for seq in 0..12u32 {
        assert!(manager.queue_offline(
            "queue-limit-client",
            QueuedMessage {
                topic: topic.clone(),
                qos: QoS::AtLeastOnce,
                retain: false,
                payload: Bytes::from(seq.to_be_bytes().to_vec()),
                publish_at_ms: None,
                message_expiry_interval: None,
                v5_props: StoredV5Props::default(),
                shared_group: None,
                from_rule: false,
            },
        ));
    }
    assert_eq!(stored.offline_len(), 12);
}

#[test]
fn tc_048_add_and_get_individual_subscriptions() {
    let manager = SessionManager::new();
    let (session, _) = manager.get_or_create("sub-single", false);

    let f1 = parse_filter("topic");
    let f2 = parse_filter("topic2");

    manager.add_subscription("sub-single", f1.clone(), QoS::AtLeastOnce);
    let filters1 = manager.subscription_filters("sub-single");
    assert_eq!(filters1, vec![f1.clone()]);
    let rows1 = manager.global_subscriptions();
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0].client_id, "sub-single");
    assert_eq!(rows1[0].filter, f1);
    assert_eq!(
        rows1[0].options,
        SubscriptionOptions::from(QoS::AtLeastOnce)
    );

    manager.add_subscription("sub-single", f2.clone(), QoS::ExactlyOnce);
    let filters2 = manager.subscription_filters("sub-single");
    assert_eq!(filters2.len(), 2);
    let rows2 = manager.global_subscriptions();
    assert_eq!(rows2.len(), 2);
    assert_eq!(rows2[0].filter, f1);
    assert_eq!(
        rows2[0].options,
        SubscriptionOptions::from(QoS::AtLeastOnce)
    );
    assert_eq!(rows2[1].filter, f2);
    assert_eq!(
        rows2[1].options,
        SubscriptionOptions::from(QoS::ExactlyOnce)
    );

    let subs = session.subscriptions.read();
    assert_eq!(subs.len(), 2);
    assert_eq!(
        subs.get(&f1),
        Some(&SubscriptionOptions::from(QoS::AtLeastOnce))
    );
    assert_eq!(
        subs.get(&f2),
        Some(&SubscriptionOptions::from(QoS::ExactlyOnce))
    );
}

#[test]
fn tc_048_resubscribe_same_topic_overwrites_qos_without_duplicate() {
    let manager = SessionManager::new();
    manager.get_or_create("sub-same-topic", false);

    let filter = parse_filter("topic");
    manager.add_subscription("sub-same-topic", filter.clone(), QoS::AtLeastOnce);
    let before = manager.global_subscriptions();
    assert_eq!(before.len(), 1);
    assert_eq!(
        before[0].options,
        SubscriptionOptions::from(QoS::AtLeastOnce)
    );

    manager.add_subscription_with_options(
        "sub-same-topic",
        filter.clone(),
        QoS::ExactlyOnce,
        1,
        1,
        2,
    );
    let filters = manager.subscription_filters("sub-same-topic");
    assert_eq!(filters, vec![filter.clone()]);

    let after = manager.global_subscriptions();
    assert_eq!(
        after.len(),
        1,
        "resubscribing the same filter must not create a duplicate row"
    );
    assert_eq!(after[0].client_id, "sub-same-topic");
    assert_eq!(after[0].filter, filter);
    assert_eq!(
        after[0].options,
        SubscriptionOptions::new(QoS::ExactlyOnce, 1, 1, 2)
    );

    let Some(info) = manager.client_info("sub-same-topic") else {
        panic!("known client must produce ClientInfo");
    };
    assert_eq!(info.subscriptions, vec!["topic".to_string()]);
}

#[test]
fn tc_048_add_and_get_multiple_subscriptions() {
    let manager = SessionManager::new();
    manager.get_or_create("sub-three", false);

    let f1 = parse_filter("topic1");
    let f2 = parse_filter("topic2");
    let f3 = parse_filter("topic3");

    // Insert out of lexicographical order to confirm deterministic snapshot ordering.
    manager.add_subscription("sub-three", f3.clone(), QoS::AtMostOnce);
    manager.add_subscription("sub-three", f1.clone(), QoS::AtMostOnce);
    manager.add_subscription("sub-three", f2.clone(), QoS::AtMostOnce);

    assert_eq!(manager.subscription_filters("sub-three").len(), 3);

    let rows = manager.global_subscriptions_in_tenant(DEFAULT_TENANT_ID);
    assert_eq!(rows.len(), 3);
    let expected_filters = [f1, f2, f3];
    for (row, expected) in rows.iter().zip(expected_filters.iter()) {
        assert_eq!(row.tenant, DEFAULT_TENANT_ID);
        assert_eq!(row.client_id, "sub-three");
        assert_eq!(&row.filter, expected);
        assert_eq!(row.options, SubscriptionOptions::from(QoS::AtMostOnce));
    }

    let Some(info) = manager.client_info("sub-three") else {
        panic!("known client must produce ClientInfo");
    };
    assert_eq!(
        info.subscriptions,
        vec![
            "topic1".to_string(),
            "topic2".to_string(),
            "topic3".to_string()
        ]
    );
}

#[test]
fn tc_048_remove_all_subscriptions_leaves_none_remaining() {
    let manager = SessionManager::new();
    manager.get_or_create("sub-clear", false);
    manager.get_or_create("sub-peer", false);

    let f1 = parse_filter("topic1");
    let f2 = parse_filter("topic2");
    let f3 = parse_filter("topic3");

    manager.add_subscription("sub-clear", f1.clone(), QoS::AtMostOnce);
    manager.add_subscription("sub-clear", f2.clone(), QoS::AtMostOnce);
    manager.add_subscription("sub-clear", f3.clone(), QoS::AtMostOnce);
    manager.add_subscription("sub-peer", f1.clone(), QoS::AtLeastOnce);

    assert_eq!(manager.subscription_filters("sub-clear").len(), 3);
    assert_eq!(manager.subscription_filters("sub-peer").len(), 1);

    manager.remove_subscription("sub-clear", &f1);
    manager.remove_subscription("sub-clear", &f2);
    manager.remove_subscription("sub-clear", &f3);

    assert!(
        manager.subscription_filters("sub-clear").is_empty(),
        "removing every filter must leave zero subscriptions for target client"
    );
    let Some(info) = manager.client_info("sub-clear") else {
        panic!("session must remain after removing all its subscriptions");
    };
    assert!(info.subscriptions.is_empty());

    let global = manager.global_subscriptions();
    assert_eq!(
        global.len(),
        1,
        "peer client subscription must remain intact"
    );
    assert_eq!(global[0].client_id, "sub-peer");
    assert_eq!(global[0].filter, f1);
    assert_eq!(
        global[0].options,
        SubscriptionOptions::from(QoS::AtLeastOnce)
    );
}

#[test]
fn tc_048_remove_subset_of_subscriptions_keeps_remaining() {
    let manager = SessionManager::new();
    manager.get_or_create("sub-partial", false);

    let f1 = parse_filter("topic1");
    let f2 = parse_filter("topic2");
    let f3 = parse_filter("topic3");

    manager.add_subscription("sub-partial", f1.clone(), QoS::AtMostOnce);
    manager.add_subscription("sub-partial", f2.clone(), QoS::AtLeastOnce);
    manager.add_subscription_with_options("sub-partial", f3.clone(), QoS::ExactlyOnce, 1, 0, 2);
    assert_eq!(manager.subscription_filters("sub-partial").len(), 3);

    manager.remove_subscription("sub-partial", &f1);
    manager.remove_subscription("sub-partial", &f2);

    let remaining_filters = manager.subscription_filters("sub-partial");
    assert_eq!(remaining_filters, vec![f3.clone()]);

    let global = manager.global_subscriptions();
    assert_eq!(global.len(), 1);
    assert_eq!(global[0].client_id, "sub-partial");
    assert_eq!(global[0].filter, f3);
    assert_eq!(
        global[0].options,
        SubscriptionOptions::new(QoS::ExactlyOnce, 1, 0, 2)
    );

    let Some(info) = manager.client_info("sub-partial") else {
        panic!("known client must produce ClientInfo");
    };
    assert_eq!(info.subscriptions, vec!["topic3".to_string()]);
}

#[test]
fn tc_048_add_duplicate_topic_batch_overwrites_all_qos() {
    let manager = SessionManager::new();
    manager.get_or_create("sub-dup-batch", false);

    let f1 = parse_filter("topic");
    let f2 = parse_filter("topic1");

    for filter in [&f1, &f2] {
        manager.add_subscription("sub-dup-batch", filter.clone(), QoS::AtLeastOnce);
    }
    let initial = manager.global_subscriptions();
    assert_eq!(initial.len(), 2);
    for row in &initial {
        assert_eq!(row.options, SubscriptionOptions::from(QoS::AtLeastOnce));
    }

    for filter in [&f1, &f2] {
        manager.add_subscription("sub-dup-batch", filter.clone(), QoS::ExactlyOnce);
    }

    assert_eq!(manager.subscription_filters("sub-dup-batch").len(), 2);
    let updated = manager.global_subscriptions();
    assert_eq!(updated.len(), 2);
    assert_eq!(updated[0].filter, f1);
    assert_eq!(updated[1].filter, f2);
    for row in &updated {
        assert_eq!(
            row.options,
            SubscriptionOptions::from(QoS::ExactlyOnce),
            "duplicate topic resubscribe must upgrade QoS to ExactlyOnce"
        );
    }
}

#[test]
fn tc_048_concurrent_subscription_writes_and_reads_preserve_all() {
    let manager = Arc::new(SessionManager::new());
    manager.get_or_create("concurrent-client", false);

    let barrier = Arc::new(Barrier::new(2));
    let adding = Arc::new(AtomicBool::new(true));
    let read_passes = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = mpsc::channel::<&'static str>();

    let writer_mgr = Arc::clone(&manager);
    let writer_barrier = Arc::clone(&barrier);
    let writer_adding = Arc::clone(&adding);
    let writer_tx = done_tx.clone();
    let writer = std::thread::spawn(move || {
        writer_barrier.wait();
        for idx in 0..CONCURRENT_SUBSCRIPTION_COUNT {
            let filter = parse_filter(&format!("topic{idx}"));
            writer_mgr.add_subscription("concurrent-client", filter, QoS::AtLeastOnce);
        }
        writer_adding.store(false, Ordering::Release);
        let _ = writer_tx.send("writer");
    });

    let reader_mgr = Arc::clone(&manager);
    let reader_barrier = Arc::clone(&barrier);
    let reader_adding = Arc::clone(&adding);
    let reader_passes = Arc::clone(&read_passes);
    let reader_tx = done_tx;
    let reader = std::thread::spawn(move || {
        reader_barrier.wait();
        let mut prev_len = 0usize;
        loop {
            let filters = reader_mgr.subscription_filters("concurrent-client");
            let len = filters.len();
            assert!(
                len >= prev_len,
                "subscription count must not regress during add-only workload ({len} < {prev_len})"
            );
            assert!(
                len <= CONCURRENT_SUBSCRIPTION_COUNT,
                "subscription count ({len}) must not exceed inserted total"
            );
            if let Some(first) = filters.first() {
                assert!(
                    first.as_str().starts_with("topic"),
                    "observed filter `{}` must match inserted prefix",
                    first.as_str()
                );
            }
            prev_len = len;
            reader_passes.fetch_add(1, Ordering::AcqRel);
            if !reader_adding.load(Ordering::Acquire) {
                break;
            }
        }
        let _ = reader_tx.send("reader");
    });

    let timeout = Duration::from_secs(CONCURRENT_THREAD_TIMEOUT_SECS);
    for _ in 0..2 {
        match done_rx.recv_timeout(timeout) {
            Ok(_) => {}
            Err(err) => panic!("concurrent subscription worker timed out: {err}"),
        }
    }
    if let Err(err) = writer.join() {
        panic!("writer thread panicked: {err:?}");
    }
    if let Err(err) = reader.join() {
        panic!("reader thread panicked: {err:?}");
    }

    assert!(
        read_passes.load(Ordering::Acquire) >= 1,
        "reader thread must execute at least one concurrent read pass"
    );

    let final_filters = manager.subscription_filters("concurrent-client");
    assert_eq!(final_filters.len(), CONCURRENT_SUBSCRIPTION_COUNT);

    let global = manager.global_subscriptions();
    assert_eq!(global.len(), CONCURRENT_SUBSCRIPTION_COUNT);

    let mut seen = HashSet::with_capacity(CONCURRENT_SUBSCRIPTION_COUNT);
    for row in &global {
        assert_eq!(row.client_id, "concurrent-client");
        assert_eq!(row.options, SubscriptionOptions::from(QoS::AtLeastOnce));
        assert!(
            seen.insert(row.filter.as_str().to_string()),
            "duplicate subscription `{}` found after concurrent writes",
            row.filter.as_str()
        );
    }
    assert_eq!(seen.len(), CONCURRENT_SUBSCRIPTION_COUNT);
    for idx in 0..CONCURRENT_SUBSCRIPTION_COUNT {
        let key = format!("topic{idx}");
        assert!(
            seen.contains(&key),
            "missing subscription `{key}` after concurrent writes"
        );
    }
}
