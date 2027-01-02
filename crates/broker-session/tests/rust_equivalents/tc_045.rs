//! Integration tests for `broker-session` offline and deferred retained queues.
//!
//! Covers batched offline enqueue ordering, durable restore, and separate
//! queue bounds for detached offline messages and per-connection deferred
//! retained messages.

use broker_protocol::{QoS, Topic};
use broker_session::tenant::{
    is_reserved_tenant_namespace, is_valid_tenant_id, ConnectContext, TenantAssignError,
    TenantRegistry, TenantRule, DEFAULT_TENANT_ID, RESERVED_TENANT_NAMESPACES,
};
use broker_session::{PendingRetained, QueuedMessage, SessionManager, StoredV5Props};
use broker_storage::OfflineQueueStore;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Queue cap of 100 entries for batched QoS 1 enqueue and FIFO drain checks.
const BATCH_QUEUE_CAP: usize = 100;

/// Number of QoS 1 entries pushed in the batched enqueue test.
const BATCH_MESSAGE_COUNT: usize = 10;

/// Per-queue cap of 5 entries for the mixed offline and retained test.
const MIX_PER_QUEUE_CAP: usize = 5;

/// Total interleaved deliveries (6 offline and 6 deferred retained).
const MIX_TOTAL_DELIVERIES: usize = 12;

/// Expected combined surviving count across both isolated queues (5 + 5).
const MIX_COMBINED_SURVIVING: usize = 10;

/// Connection identifier bound to the session in the mixed queue test.
const MIX_CONN_ID: u64 = 4501;

/// Base subscription identifier assigned to deferred retained entries.
const BASE_SUB_ID: u32 = 100;

/// Monotonic suffix so parallel test runs use distinct temporary directories.
static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Removes its temporary offline queue directory when dropped.
struct TempQueueDir {
    path: PathBuf,
}

impl TempQueueDir {
    fn create(tag: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("indra-tc045-{tag}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        if let Err(err) = std::fs::create_dir_all(&path) {
            panic!("create temp offline dir {}: {err}", path.display());
        }
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempQueueDir {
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

fn open_store(dir: &Path) -> Arc<OfflineQueueStore> {
    match OfflineQueueStore::open(dir) {
        Ok(store) => Arc::new(store),
        Err(err) => panic!("open offline store {}: {err}", dir.display()),
    }
}

fn make_queued(topic: &str, qos: QoS, retain: bool, payload: String) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos,
        retain,
        payload: Bytes::from(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn make_pending_retained(topic: &str, qos: QoS, sub_id: u32, payload: String) -> PendingRetained {
    PendingRetained {
        topic: parse_topic(topic),
        qos,
        payload: Bytes::from(payload),
        sub_id,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
    }
}

/// Checks that offline messages and deferred retained matches keep independent
/// five-entry bounds, hold ten entries combined, and drain without cross-eviction.
#[test]
fn tc_045_mixed_offline_and_deferred_retained_queues_keep_separate_bounds() {
    let dir = TempQueueDir::create("mixed-retained");
    let manager = SessionManager::new_with_limits(Some(MIX_PER_QUEUE_CAP));
    manager.set_offline_store(open_store(dir.path()));

    let (session, _) = manager.get_or_create("mix-client", false);
    manager.bind_session(&session, MIX_CONN_ID);

    let mut dropped_retained = 0usize;
    for index in 0..MIX_TOTAL_DELIVERIES {
        let topic = format!("topic{index}");
        let payload = format!("msg-{index}");
        if index % 2 == 0 {
            let queued = manager.queue_offline(
                "mix-client",
                make_queued(&topic, QoS::ExactlyOnce, false, payload),
            );
            assert!(queued, "offline QoS 2 message {index} must enqueue");
        } else {
            let entry = make_pending_retained(
                &topic,
                QoS::ExactlyOnce,
                BASE_SUB_ID + index as u32,
                payload,
            );
            let outcome =
                session.defer_retained_for_conn(Some(MIX_CONN_ID), MIX_PER_QUEUE_CAP, vec![entry]);
            let Some(dropped) = outcome else {
                panic!("bound connection must admit or cap retained item {index}");
            };
            dropped_retained += dropped;
        }
    }

    assert_eq!(dropped_retained, 1, "sixth deferred retained item drops");
    assert_eq!(
        session.offline_len(),
        MIX_PER_QUEUE_CAP,
        "offline queue keeps five newest entries"
    );
    assert_eq!(
        session.pending_retained_len(),
        MIX_PER_QUEUE_CAP,
        "deferred retained queue keeps five entries"
    );
    assert_eq!(
        session.offline_len() + session.pending_retained_len(),
        MIX_COMBINED_SURVIVING,
        "combined queues hold ten entries"
    );
    assert!(
        session.has_pending_replay_or_offline(),
        "session reports pending work while both queues hold entries"
    );

    let offline_drained = session.drain_offline();
    assert_eq!(offline_drained.len(), MIX_PER_QUEUE_CAP);
    let offline_topics: Vec<&str> = offline_drained
        .iter()
        .map(|entry| entry.topic.as_str())
        .collect();
    assert_eq!(
        offline_topics,
        vec!["topic2", "topic4", "topic6", "topic8", "topic10"],
        "oldest non-retained entry drops and five newest survive in FIFO order"
    );
    for (entry, expected_index) in offline_drained.iter().zip([2usize, 4, 6, 8, 10]) {
        assert_eq!(entry.qos, QoS::ExactlyOnce);
        assert!(!entry.retain);
        assert_eq!(entry.payload, Bytes::from(format!("msg-{expected_index}")));
        assert!(entry.publish_at_ms.is_some());
    }
    assert_eq!(session.offline_len(), 0);
    assert_eq!(
        session.pending_retained_len(),
        MIX_PER_QUEUE_CAP,
        "draining offline queue leaves deferred retained entries intact"
    );
    assert!(
        session.has_pending_replay_or_offline(),
        "session still reports pending work while deferred retained entries remain"
    );

    let mut retained_drained = Vec::new();
    for _ in 0..MIX_TOTAL_DELIVERIES {
        match session.pop_next_pending_retained() {
            Some(item) => retained_drained.push(item),
            None => break,
        }
    }
    assert_eq!(retained_drained.len(), MIX_PER_QUEUE_CAP);
    let retained_topics: Vec<&str> = retained_drained
        .iter()
        .map(|entry| entry.topic.as_str())
        .collect();
    assert_eq!(
        retained_topics,
        vec!["topic1", "topic3", "topic5", "topic7", "topic9"],
        "five admitted retained entries drain in FIFO order"
    );
    for (entry, expected_index) in retained_drained.iter().zip([1usize, 3, 5, 7, 9]) {
        assert_eq!(entry.qos, QoS::ExactlyOnce);
        assert_eq!(entry.sub_id, BASE_SUB_ID + expected_index as u32);
        assert_eq!(entry.payload, Bytes::from(format!("msg-{expected_index}")));
    }
    assert_eq!(session.pending_retained_len(), 0);
    assert!(
        !session.has_pending_replay_or_offline(),
        "session clears pending state after both queues drain"
    );

    // Durable offline store preserves the retain flag across restart.
    let persisted = manager.queue_offline(
        "mix-client",
        make_queued(
            "retained/durable",
            QoS::ExactlyOnce,
            true,
            "keep".to_string(),
        ),
    );
    assert!(persisted, "retained offline entry must persist");

    let restored_mgr = SessionManager::new_with_limits(Some(MIX_PER_QUEUE_CAP));
    restored_mgr.set_offline_store(open_store(dir.path()));
    let stats = restored_mgr.restore_offline_queues();
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.messages, 1);
    assert_eq!(stats.torn, 0);
    assert_eq!(stats.capped_dropped, 0);

    let Some(restored_session) = restored_mgr.get("mix-client") else {
        panic!("restored session must exist for mix-client");
    };
    let restored_items = restored_session.drain_offline();
    assert_eq!(restored_items.len(), 1);
    assert_eq!(restored_items[0].topic.as_str(), "retained/durable");
    assert_eq!(restored_items[0].qos, QoS::ExactlyOnce);
    assert!(restored_items[0].retain);
    assert_eq!(restored_items[0].payload, Bytes::from_static(b"keep"));
}

/// Checks that enqueueing ten QoS 1 messages under cap 100 stores all ten
/// entries on memory and disk, restores them cleanly, and drains in FIFO order.
#[test]
fn tc_045_batched_offline_enqueue_stores_and_drains_in_fifo_order() {
    let dir = TempQueueDir::create("batched-add");
    let manager = SessionManager::new_with_limits(Some(BATCH_QUEUE_CAP));
    assert_eq!(manager.max_offline_queue(), Some(BATCH_QUEUE_CAP));
    manager.set_offline_store(open_store(dir.path()));

    let (session, _) = manager.get_or_create("batch-client", false);
    for index in 0..BATCH_MESSAGE_COUNT {
        let queued = manager.queue_offline(
            "batch-client",
            make_queued(
                &format!("topic{index}"),
                QoS::AtLeastOnce,
                false,
                format!("payload-{index}"),
            ),
        );
        assert!(queued, "QoS 1 entry {index} must enqueue under limit 100");
    }
    assert_eq!(session.offline_len(), BATCH_MESSAGE_COUNT);

    // A fresh manager restores all ten persisted entries in FIFO order.
    let restored_mgr = SessionManager::new_with_limits(Some(BATCH_QUEUE_CAP));
    restored_mgr.set_offline_store(open_store(dir.path()));
    let stats = restored_mgr.restore_offline_queues();
    assert_eq!(stats.clients, 1);
    assert_eq!(stats.messages, BATCH_MESSAGE_COUNT);
    assert_eq!(stats.torn, 0);
    assert_eq!(stats.capped_dropped, 0);

    let Some(restored_session) = restored_mgr.get("batch-client") else {
        panic!("restored session must exist for batch-client");
    };
    assert_eq!(restored_session.offline_len(), BATCH_MESSAGE_COUNT);
    let restored_drained = restored_session.drain_offline();
    assert_eq!(restored_drained.len(), BATCH_MESSAGE_COUNT);
    for (index, entry) in restored_drained.iter().enumerate() {
        assert_eq!(entry.topic.as_str(), format!("topic{index}"));
        assert_eq!(entry.qos, QoS::AtLeastOnce);
        assert!(!entry.retain);
        assert_eq!(entry.payload, Bytes::from(format!("payload-{index}")));
        assert!(entry.publish_at_ms.is_some());
    }
    assert_eq!(restored_session.offline_len(), 0);
    assert!(restored_session.drain_offline().is_empty());

    // Draining deletes the durable file so a later restart restores zero entries.
    let post_drain_mgr = SessionManager::new_with_limits(Some(BATCH_QUEUE_CAP));
    post_drain_mgr.set_offline_store(open_store(dir.path()));
    let post_stats = post_drain_mgr.restore_offline_queues();
    assert_eq!(post_stats.clients, 0);
    assert_eq!(post_stats.messages, 0);

    // The original in-memory queue also drains all ten entries in FIFO order.
    let live_drained = session.drain_offline();
    assert_eq!(live_drained.len(), BATCH_MESSAGE_COUNT);
    assert_eq!(live_drained[0].topic.as_str(), "topic0");
    assert_eq!(live_drained[1].topic.as_str(), "topic1");
    assert_eq!(
        live_drained[BATCH_MESSAGE_COUNT - 1].topic.as_str(),
        "topic9"
    );
    assert_eq!(session.offline_len(), 0);

    // Batch vector insertion via push_restored_with_limit preserves all ten entries.
    let batch: Vec<QueuedMessage> = (0..BATCH_MESSAGE_COUNT)
        .map(|index| {
            make_queued(
                &format!("topic{index}"),
                QoS::AtLeastOnce,
                false,
                format!("batch-{index}"),
            )
        })
        .collect();
    let dropped = session.push_restored_with_limit(batch, Some(BATCH_QUEUE_CAP));
    assert_eq!(dropped, 0);
    assert_eq!(session.offline_len(), BATCH_MESSAGE_COUNT);
    let batch_drained = session.drain_offline();
    assert_eq!(batch_drained.len(), BATCH_MESSAGE_COUNT);
    for (index, entry) in batch_drained.iter().enumerate() {
        assert_eq!(entry.topic.as_str(), format!("topic{index}"));
        assert_eq!(entry.qos, QoS::AtLeastOnce);
        assert_eq!(entry.payload, Bytes::from(format!("batch-{index}")));
    }
    assert_eq!(session.offline_len(), 0);
}

// ---------------------------------------------------------------------------
// DF-41: reserved tenant namespaces and strict tenant resolution.
// ---------------------------------------------------------------------------

/// Connect context with the short hierarchical id the fall-through rule
/// renders into `${clientid}/${username}`.
fn df41_ctx(username: &str) -> ConnectContext {
    ConnectContext {
        client_id: "dev-1".to_string(),
        username: Some(username.to_string()),
        ..Default::default()
    }
}

/// Registry whose single rule renders `${username}` verbatim.
fn df41_registry() -> TenantRegistry {
    let registry = TenantRegistry::new();
    registry
        .replace(vec![TenantRule::new("", "tenant", "${username}")])
        .expect("tenant rule stores");
    registry
}

/// The four reserved namespaces fail validation and strict resolution in
/// any ASCII casing, and none of them moves the fallback counter.
#[test]
fn df41_reserved_namespaces_fail_validation_and_strict_resolution() {
    assert_eq!(
        RESERVED_TENANT_NAMESPACES,
        ["global", "undefined", "null", "none"]
    );
    for reserved in [
        "global",
        "undefined",
        "null",
        "none",
        "GLOBAL",
        "NULL",
        "nUlL",
        "Undefined",
    ] {
        assert!(
            is_reserved_tenant_namespace(reserved),
            "{reserved} must be reserved"
        );
        assert!(
            !is_valid_tenant_id(reserved),
            "{reserved} must fail is_valid_tenant_id"
        );
    }
    assert!(!is_reserved_tenant_namespace("default"));
    assert!(
        is_valid_tenant_id("default"),
        "the default tenant stays valid"
    );
    assert!(
        is_valid_tenant_id("dev-1/alice"),
        "hierarchical ids keep their slash"
    );

    let registry = df41_registry();
    for reserved in ["global", "undefined", "null", "none", "GLOBAL", "NULL"] {
        let err = registry
            .resolve(&df41_ctx(reserved))
            .expect_err("reserved render must refuse");
        assert_eq!(
            err,
            TenantAssignError::ReservedNamespace(reserved.to_string()),
            "{reserved} must name itself in the error"
        );
    }
    assert_eq!(
        registry.fallback_count(),
        0,
        "a reserved render never increments the fallback counter"
    );
}

/// Empty and unrenderable rule results continue to the next rule, and a
/// hierarchical id still resolves without an increment.
#[test]
fn df41_empty_and_unrenderable_rules_continue_to_the_next_rule() {
    let registry = TenantRegistry::new();
    registry
        .replace(vec![
            TenantRule::new("", "tenant", ""),
            TenantRule::new("", "tenant", "   "),
            TenantRule::new("", "tenant", "t-${unknown_var}"),
            TenantRule::new("", "tenant", "${clientid}/${username}"),
        ])
        .expect("fall-through rules store");
    assert_eq!(
        registry.resolve(&df41_ctx("alice")).expect("resolves"),
        "dev-1/alice"
    );
    assert_eq!(
        registry.fallback_count(),
        0,
        "fall-through renders never increment the fallback counter"
    );
    assert_eq!(registry.assign(&df41_ctx("alice")), "dev-1/alice");
    assert_eq!(registry.fallback_count(), 0);

    let empty = TenantRegistry::new();
    empty
        .replace(vec![TenantRule::new("", "tenant", "${unknown_var}")])
        .expect("unrenderable rule stores");
    assert_eq!(
        empty.resolve(&df41_ctx("alice")).expect("resolves"),
        DEFAULT_TENANT_ID
    );
    assert_eq!(empty.fallback_count(), 0);
}

/// A non-empty invalid render counts one fallback and lands on the
/// default tenant; the legacy `assign` counts a reserved name too.
#[test]
fn df41_invalid_render_counts_a_fallback_and_assign_refuses_reserved() {
    let registry = TenantRegistry::new();
    let overlong = "t-".to_string() + &"x".repeat(200);
    registry
        .replace(vec![TenantRule::new("", "tenant", overlong)])
        .expect("overlong template stores");
    assert_eq!(
        registry.resolve(&df41_ctx("alice")).expect("resolves"),
        DEFAULT_TENANT_ID
    );
    assert_eq!(registry.fallback_count(), 1, "overlong counts once");

    registry
        .replace(vec![TenantRule::new("", "tenant", "bad-\u{0001}-id")])
        .expect("control template stores");
    assert_eq!(
        registry.resolve(&df41_ctx("alice")).expect("resolves"),
        DEFAULT_TENANT_ID
    );
    assert_eq!(registry.fallback_count(), 2, "control counts once");

    let reserved = df41_registry();
    assert_eq!(reserved.assign(&df41_ctx("GLOBAL")), DEFAULT_TENANT_ID);
    assert_eq!(
        reserved.fallback_count(),
        1,
        "assign increments the fallback counter on a reserved name"
    );
    assert_eq!(reserved.assign(&df41_ctx("alice")), "alice");
    assert_eq!(
        reserved.fallback_count(),
        1,
        "a valid render never increments"
    );
}
