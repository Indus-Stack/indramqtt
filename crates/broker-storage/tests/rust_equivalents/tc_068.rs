//! Integration tests for retained store clearing, empty lookup, full lookup, and expiry eviction.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_storage::{
    MemoryStore, RetainedStore, RetainedWriteOutcome, StoredV5Props,
    DEFAULT_MAX_RETAINED_PER_TENANT, DEFAULT_TENANT_ID,
};
use bytes::Bytes;
use parking_lot::Mutex;
use std::sync::Arc;

/// Number of retained topics stored before clear assertions.
/// Reason: proves multi-entry clear resets both total and per-tenant counts.
const CLEAR_TOPIC_COUNT: usize = 4;

/// Number of retained topics stored in the peer tenant during empty-store checks.
/// Reason: proves an empty tenant lookup ignores populated sibling tenants.
const PEER_ENTRY_COUNT: usize = 2;

/// Number of live retained topics stored for full sorted lookup checks.
/// Reason: three out-of-order entries prove lexicographical sorting on read.
const FULL_LOOKUP_COUNT: usize = 3;

/// Per-tenant cap override installed before bulk tenant clear.
/// Reason: equals the topic batch count so the next write hits the per-tenant cap.
const TENANT_CAP_OVERRIDE: usize = 4;

/// Generous match limit for untruncated bounded wildcard lookups.
/// Reason: exceeds every test dataset size so bounded lookups stay untruncated.
const MATCH_LIMIT_ALL: usize = 64;

/// Generous scan budget for untruncated bounded wildcard lookups.
/// Reason: exceeds every test dataset size so bounded lookups scan every entry.
const SCAN_BUDGET_ALL: usize = 64;

/// Live MQTT 5.0 message expiry interval in seconds.
/// Reason: twenty minutes keeps live test entries far above zero.
const LIVE_EXPIRY_SECS: u32 = 1_200;

/// Maximum elapsed-second slack permitted during live remaining-expiry checks.
/// Reason: ten seconds covers runner scheduling delay while rejecting default or zero values.
const EXPIRY_CLOCK_SLACK_SECS: u32 = 10;

/// Maximum drop events accepted by the test expiry hook buffer.
/// Reason: bounds the test callback buffer above the three expected evictions.
const MAX_RECORDED_DROPS: usize = 8;

/// Zero MQTT 5.0 message expiry interval in seconds.
/// Reason: elapses immediately so lookup paths observe an expired entry without sleep.
const EXPIRED_INTERVAL_SECS: u32 = 0;

/// Non-default MQTT 5.0 UTF-8 payload format indicator.
/// Reason: differs from the default zero indicator to prove property preservation.
const UTF8_PAYLOAD_FORMAT: u8 = 1;

/// Non-default correlation bytes attached to MQTT 5.0 retained properties.
/// Reason: differs from empty bytes so correlation preservation fails under mutation.
const CORRELATION_BYTES: &[u8] = &[7, 8, 9];

/// Expected count when a store or tenant holds zero retained messages.
/// Reason: named constant for empty count assertions.
const ZERO_COUNT: usize = 0;

/// Expected count for a single retained entry or single drop event.
/// Reason: named constant for single-entry assertions.
const ONE_COUNT: usize = 1;

/// Expected count after storing two entries or inspecting two topics.
/// Reason: named constant for two-entry assertions.
const TWO_COUNT: usize = 2;

/// Expected count for three expiry drop events across all lookup modes.
/// Reason: named constant for cumulative expiry-hook assertions.
const THREE_COUNT: usize = 3;

/// Expected total count before clearing four default entries plus one peer entry.
/// Reason: four default topics plus one peer topic equal five stored entries.
const FIVE_COUNT: usize = 5;

/// Expected total count before bulk clearing four target entries plus two preserved entries.
/// Reason: four target topics plus one peer topic plus one default topic equal six entries.
const SIX_COUNT: usize = 6;

/// Secondary tenant name for cross-tenant isolation assertions.
const PEER_TENANT: &str = "tenant-peer";

/// Empty tenant name used to verify tenant-scoped empty lookups.
const EMPTY_TENANT: &str = "tenant-empty";

/// Tenant name used for full sorted retained lookup checks.
const FULL_TENANT: &str = "tenant-full";

/// Tenant name used for unbounded wildcard expiry eviction checks.
const EXPIRY_WILDCARD_TENANT: &str = "tenant-exp-wild";

/// Tenant name used for bounded wildcard expiry eviction checks.
const EXPIRY_BOUNDED_TENANT: &str = "tenant-exp-bounded";

/// Tenant name used for bounded exact-filter expiry eviction checks.
const EXPIRY_EXACT_TENANT: &str = "tenant-exp-exact";

/// Tenant name cleared in bulk during tenant clear checks.
const CLEAR_TENANT: &str = "tenant-clear";

/// Preserved sibling tenant name during bulk tenant clear checks.
const KEEP_TENANT: &str = "tenant-keep";

fn must_ok<T, E: std::fmt::Debug>(result: Result<T, E>, context: &str) -> T {
    match result {
        Ok(value) => value,
        Err(err) => panic!("{context}: {err:?}"),
    }
}

fn must_some<T>(option: Option<T>, context: &str) -> T {
    match option {
        Some(value) => value,
        None => panic!("{context}: missing value"),
    }
}

fn topic(name: &str) -> Topic {
    must_ok(Topic::new(name), "valid topic")
}

fn filter(pattern: &str) -> TopicFilter {
    must_ok(TopicFilter::new(pattern), "valid topic filter")
}

/// Clear removes every default-tenant retained topic and resets counts while keeping peers.
#[tokio::test]
async fn tc_068_clear_retained_removes_all_entries_and_resets_counts() {
    let store = MemoryStore::new();
    let entries = [
        ("fleet/unit/delta", b"delta-online".as_slice()),
        ("fleet/unit/beta", b"beta-online".as_slice()),
        ("fleet/unit/alpha", b"alpha-online".as_slice()),
        ("fleet/unit/gamma", b"gamma-online".as_slice()),
    ];
    assert_eq!(entries.len(), CLEAR_TOPIC_COUNT);

    for (name, payload) in entries {
        must_ok(
            store
                .set_retained(
                    topic(name),
                    QoS::AtLeastOnce,
                    Bytes::copy_from_slice(payload),
                    None,
                )
                .await,
            "store default retained entry",
        );
    }

    let peer_topic = topic("fleet/peer/status");
    let peer_outcome = must_ok(
        store
            .set_retained_in_tenant_checked(
                peer_topic.clone(),
                QoS::ExactlyOnce,
                Bytes::from_static(b"peer-active"),
                None,
                PEER_TENANT,
            )
            .await,
        "store peer retained entry",
    );
    assert_eq!(peer_outcome, RetainedWriteOutcome::Stored);

    assert_eq!(
        must_ok(store.count_retained().await, "count total before clear"),
        FIVE_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "count default before clear",
        ),
        CLEAR_TOPIC_COUNT
    );
    assert_eq!(
        store.count_retained_in_tenant_sync(DEFAULT_TENANT_ID),
        CLEAR_TOPIC_COUNT
    );

    let all_filter = filter("#");
    let before = must_ok(
        store.find_matching(&all_filter).await,
        "match default topics before clear",
    );
    assert_eq!(before.len(), CLEAR_TOPIC_COUNT);
    let before_pairs: Vec<(&str, QoS, &[u8], bool)> = before
        .iter()
        .map(|msg| {
            (
                msg.topic.as_str(),
                msg.qos,
                msg.payload.as_ref(),
                msg.retain,
            )
        })
        .collect();
    assert_eq!(
        before_pairs,
        vec![
            (
                "fleet/unit/alpha",
                QoS::AtLeastOnce,
                b"alpha-online".as_slice(),
                true
            ),
            (
                "fleet/unit/beta",
                QoS::AtLeastOnce,
                b"beta-online".as_slice(),
                true
            ),
            (
                "fleet/unit/delta",
                QoS::AtLeastOnce,
                b"delta-online".as_slice(),
                true
            ),
            (
                "fleet/unit/gamma",
                QoS::AtLeastOnce,
                b"gamma-online".as_slice(),
                true
            ),
        ]
    );

    for (name, _) in entries {
        must_ok(
            store.clear_retained(&topic(name)).await,
            "clear default retained entry",
        );
    }

    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "count default after clear",
        ),
        ZERO_COUNT
    );
    assert_eq!(
        store.count_retained_in_tenant_sync(DEFAULT_TENANT_ID),
        ZERO_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained().await,
            "count total with peer remaining"
        ),
        ONE_COUNT
    );

    for (name, _) in entries {
        assert!(must_ok(store.get_retained(&topic(name)).await, "read cleared topic").is_none());
    }
    assert!(must_ok(store.find_matching(&all_filter).await, "match after clear").is_empty());

    let (after_bounded, truncated, scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all_filter,
                DEFAULT_TENANT_ID,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "bounded match after clear",
    );
    assert!(after_bounded.is_empty());
    assert!(!truncated);
    assert_eq!(scanned, ZERO_COUNT);

    // Clearing an already absent topic keeps counts unchanged.
    must_ok(
        store.clear_retained(&topic("fleet/unit/alpha")).await,
        "idempotent clear of absent topic",
    );
    assert_eq!(
        must_ok(store.count_retained().await, "count after idempotent clear"),
        ONE_COUNT
    );

    let peer_kept = must_some(
        must_ok(
            store.get_retained_in_tenant(&peer_topic, PEER_TENANT).await,
            "read preserved peer topic",
        ),
        "peer topic remains stored",
    );
    assert_eq!(peer_kept.qos, QoS::ExactlyOnce);
    assert_eq!(peer_kept.payload, Bytes::from_static(b"peer-active"));

    must_ok(
        store
            .clear_retained_in_tenant(&peer_topic, PEER_TENANT)
            .await,
        "clear peer retained entry",
    );
    assert_eq!(
        must_ok(store.count_retained().await, "count total after peer clear"),
        ZERO_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(PEER_TENANT).await,
            "count peer after peer clear",
        ),
        ZERO_COUNT
    );
    assert!(must_ok(
        store
            .find_matching_in_tenant(&all_filter, PEER_TENANT)
            .await,
        "match peer after peer clear",
    )
    .is_empty());
}

/// Wildcard and exact lookups on an empty store or empty tenant finish with zero entries.
#[tokio::test]
async fn tc_068_empty_retained_store_lookup_returns_empty_untruncated() {
    let store = MemoryStore::new();
    let all_filter = filter("#");
    let exact_filter = filter("plant/status/main");

    assert_eq!(
        must_ok(store.count_retained().await, "empty store total count"),
        ZERO_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "empty default tenant count",
        ),
        ZERO_COUNT
    );
    assert!(must_ok(
        store.find_matching(&all_filter).await,
        "empty wildcard lookup"
    )
    .is_empty());

    let (wild_rows, wild_trunc, wild_scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all_filter,
                DEFAULT_TENANT_ID,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "empty bounded wildcard lookup",
    );
    assert!(wild_rows.is_empty());
    assert!(!wild_trunc);
    assert_eq!(wild_scanned, ZERO_COUNT);

    let (exact_rows, exact_trunc, exact_scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &exact_filter,
                DEFAULT_TENANT_ID,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "empty bounded exact lookup",
    );
    assert!(exact_rows.is_empty());
    assert!(!exact_trunc);
    assert_eq!(exact_scanned, ZERO_COUNT);

    // Populate a sibling tenant so empty tenant queries prove strict scope isolation.
    let peer_entries = [
        (
            "plant/status/main",
            QoS::AtLeastOnce,
            b"peer-main".as_slice(),
        ),
        ("plant/status/aux", QoS::ExactlyOnce, b"peer-aux".as_slice()),
    ];
    assert_eq!(peer_entries.len(), PEER_ENTRY_COUNT);
    for (name, qos, payload) in peer_entries {
        let outcome = must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic(name),
                    qos,
                    Bytes::copy_from_slice(payload),
                    Some(LIVE_EXPIRY_SECS),
                    PEER_TENANT,
                )
                .await,
            "store peer entry",
        );
        assert_eq!(outcome, RetainedWriteOutcome::Stored);
    }

    assert_eq!(
        must_ok(
            store.count_retained().await,
            "total count with peer entries"
        ),
        PEER_ENTRY_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(PEER_TENANT).await,
            "peer tenant count",
        ),
        PEER_ENTRY_COUNT
    );

    let (peer_rows, peer_trunc, peer_scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all_filter,
                PEER_TENANT,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "peer bounded lookup",
    );
    assert_eq!(peer_rows.len(), PEER_ENTRY_COUNT);
    assert!(!peer_trunc);
    assert_eq!(peer_scanned, PEER_ENTRY_COUNT);

    for empty_scope in [DEFAULT_TENANT_ID, EMPTY_TENANT] {
        assert_eq!(
            must_ok(
                store.count_retained_in_tenant(empty_scope).await,
                "isolated empty tenant count",
            ),
            ZERO_COUNT
        );
        assert!(must_ok(
            store
                .find_matching_in_tenant(&all_filter, empty_scope)
                .await,
            "isolated empty wildcard lookup",
        )
        .is_empty());

        let (rows, trunc, scanned) = must_ok(
            store
                .find_matching_in_tenant_bounded(
                    &all_filter,
                    empty_scope,
                    MATCH_LIMIT_ALL,
                    SCAN_BUDGET_ALL,
                )
                .await,
            "isolated empty bounded wildcard lookup",
        );
        assert!(rows.is_empty());
        assert!(!trunc);
        assert_eq!(scanned, ZERO_COUNT);

        let (ex_rows, ex_trunc, ex_scanned) = must_ok(
            store
                .find_matching_in_tenant_bounded(
                    &exact_filter,
                    empty_scope,
                    MATCH_LIMIT_ALL,
                    SCAN_BUDGET_ALL,
                )
                .await,
            "isolated empty bounded exact lookup",
        );
        assert!(ex_rows.is_empty());
        assert!(!ex_trunc);
        assert_eq!(ex_scanned, ZERO_COUNT);
    }
}

/// Full retained lookup returns every live entry sorted by topic with all metadata preserved.
#[tokio::test]
async fn tc_068_retained_full_lookup_returns_all_live_entries_sorted() {
    let store = MemoryStore::new();

    let west_props = StoredV5Props {
        payload_format: UTF8_PAYLOAD_FORMAT,
        content_type: Some("text/plain".to_string()),
        response_topic: Some("reply/west".to_string()),
        correlation_data: Some(CORRELATION_BYTES.to_vec()),
        user_properties: vec![("site".to_string(), "west".to_string())],
    };
    let east_props = StoredV5Props {
        payload_format: UTF8_PAYLOAD_FORMAT,
        content_type: Some("application/json".to_string()),
        response_topic: None,
        correlation_data: None,
        user_properties: vec![("site".to_string(), "east".to_string())],
    };

    // Insert topics in reverse order so lookups sort them deterministically.
    let west_out = must_ok(
        store
            .set_retained_in_tenant_checked_with_props(
                topic("plant/zone/west"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"west-online"),
                Some(LIVE_EXPIRY_SECS),
                west_props.clone(),
                FULL_TENANT,
            )
            .await,
        "store west entry",
    );
    assert_eq!(west_out, RetainedWriteOutcome::Stored);

    let east_out = must_ok(
        store
            .set_retained_in_tenant_checked_with_props(
                topic("plant/zone/east"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"east-online"),
                Some(LIVE_EXPIRY_SECS),
                east_props.clone(),
                FULL_TENANT,
            )
            .await,
        "store east entry",
    );
    assert_eq!(east_out, RetainedWriteOutcome::Stored);

    let central_out = must_ok(
        store
            .set_retained_in_tenant_checked_with_props(
                topic("plant/zone/central"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"central-online"),
                None,
                StoredV5Props::default(),
                FULL_TENANT,
            )
            .await,
        "store central entry",
    );
    assert_eq!(central_out, RetainedWriteOutcome::Stored);

    // Add one entry to the default tenant to confirm full lookup stays tenant-scoped.
    must_ok(
        store
            .set_retained(
                topic("plant/zone/default"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"default-online"),
                None,
            )
            .await,
        "store default entry",
    );

    let all_filter = filter("#");
    let unbounded = must_ok(
        store
            .find_matching_in_tenant(&all_filter, FULL_TENANT)
            .await,
        "unbounded full lookup",
    );
    let (bounded, truncated, scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(&all_filter, FULL_TENANT, usize::MAX, usize::MAX)
            .await,
        "bounded full lookup",
    );
    assert!(!truncated);
    assert_eq!(scanned, FULL_LOOKUP_COUNT);

    for rows in [&unbounded, &bounded] {
        assert_eq!(rows.len(), FULL_LOOKUP_COUNT);
        let topics: Vec<&str> = rows.iter().map(|m| m.topic.as_str()).collect();
        assert_eq!(
            topics,
            vec!["plant/zone/central", "plant/zone/east", "plant/zone/west"]
        );

        assert_eq!(rows[0].qos, QoS::AtLeastOnce);
        assert_eq!(rows[0].payload, Bytes::from_static(b"central-online"));
        assert!(rows[0].retain);
        assert!(rows[0].publish_at_ms.is_some());
        assert_eq!(rows[0].message_expiry_interval, None);
        assert!(rows[0].v5_props.is_empty());

        assert_eq!(rows[1].qos, QoS::AtLeastOnce);
        assert_eq!(rows[1].payload, Bytes::from_static(b"east-online"));
        assert!(rows[1].retain);
        assert!(rows[1].publish_at_ms.is_some());
        let east_rem = must_some(rows[1].message_expiry_interval, "east remaining expiry");
        assert!(
            (LIVE_EXPIRY_SECS - EXPIRY_CLOCK_SLACK_SECS..=LIVE_EXPIRY_SECS).contains(&east_rem)
        );
        assert_eq!(rows[1].v5_props, east_props);
        assert!(!rows[1].v5_props.is_empty());

        assert_eq!(rows[2].qos, QoS::ExactlyOnce);
        assert_eq!(rows[2].payload, Bytes::from_static(b"west-online"));
        assert!(rows[2].retain);
        assert!(rows[2].publish_at_ms.is_some());
        let west_rem = must_some(rows[2].message_expiry_interval, "west remaining expiry");
        assert!(
            (LIVE_EXPIRY_SECS - EXPIRY_CLOCK_SLACK_SECS..=LIVE_EXPIRY_SECS).contains(&west_rem)
        );
        assert_eq!(rows[2].v5_props, west_props);
        assert!(!rows[2].v5_props.is_empty());
    }

    let default_rows = must_ok(
        store.find_matching(&all_filter).await,
        "default tenant lookup",
    );
    assert_eq!(default_rows.len(), ONE_COUNT);
    assert_eq!(default_rows[0].topic.as_str(), "plant/zone/default");
    assert_eq!(default_rows[0].qos, QoS::AtLeastOnce);
    assert_eq!(
        default_rows[0].payload,
        Bytes::from_static(b"default-online")
    );
}

/// Wildcard and exact retained lookups omit expired entries, evict them, and invoke the drop hook.
#[tokio::test]
async fn tc_068_retained_lookup_filters_and_evicts_expired_messages() {
    let store = MemoryStore::new();
    let drops: Arc<Mutex<Vec<(String, QoS, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let drops_hook = Arc::clone(&drops);
    store.set_expiry_drop_hook(Arc::new(move |dropped_topic, qos, tenant| {
        let mut guard = drops_hook.lock();
        assert!(
            guard.len() < MAX_RECORDED_DROPS,
            "expiry drop hook exceeded test bound"
        );
        guard.push((dropped_topic.as_str().to_string(), qos, tenant.to_string()));
    }));

    let all_filter = filter("#");

    // Check unbounded wildcard lookup expiry eviction.
    assert_eq!(
        must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic("meter/live/a"),
                    QoS::AtLeastOnce,
                    Bytes::from_static(b"live-a"),
                    Some(LIVE_EXPIRY_SECS),
                    EXPIRY_WILDCARD_TENANT,
                )
                .await,
            "store live entry a",
        ),
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic("meter/stale/a"),
                    QoS::ExactlyOnce,
                    Bytes::from_static(b"stale-a"),
                    Some(EXPIRED_INTERVAL_SECS),
                    EXPIRY_WILDCARD_TENANT,
                )
                .await,
            "store expired entry a",
        ),
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(EXPIRY_WILDCARD_TENANT).await,
            "count before wildcard expiry lookup",
        ),
        TWO_COUNT
    );

    let live_a = must_ok(
        store
            .find_matching_in_tenant(&all_filter, EXPIRY_WILDCARD_TENANT)
            .await,
        "wildcard lookup with expired entry",
    );
    assert_eq!(live_a.len(), ONE_COUNT);
    assert_eq!(live_a[0].topic.as_str(), "meter/live/a");
    assert_eq!(live_a[0].qos, QoS::AtLeastOnce);
    assert_eq!(live_a[0].payload, Bytes::from_static(b"live-a"));
    assert!(live_a[0].retain);
    let rem_a = must_some(live_a[0].message_expiry_interval, "live a remaining expiry");
    assert!((LIVE_EXPIRY_SECS - EXPIRY_CLOCK_SLACK_SECS..=LIVE_EXPIRY_SECS).contains(&rem_a));
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(EXPIRY_WILDCARD_TENANT).await,
            "count after wildcard expiry eviction",
        ),
        ONE_COUNT
    );
    assert_eq!(
        must_ok(store.count_retained().await, "total after part a eviction"),
        ONE_COUNT
    );
    assert_eq!(
        drops.lock().as_slice(),
        &[(
            "meter/stale/a".to_string(),
            QoS::ExactlyOnce,
            EXPIRY_WILDCARD_TENANT.to_string(),
        )]
    );
    assert!(must_ok(
        store
            .get_retained_in_tenant(&topic("meter/stale/a"), EXPIRY_WILDCARD_TENANT)
            .await,
        "read evicted stale a",
    )
    .is_none());
    assert_eq!(drops.lock().len(), ONE_COUNT);

    // Check bounded wildcard lookup expiry eviction.
    assert_eq!(
        must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic("meter/live/b"),
                    QoS::AtLeastOnce,
                    Bytes::from_static(b"live-b"),
                    Some(LIVE_EXPIRY_SECS),
                    EXPIRY_BOUNDED_TENANT,
                )
                .await,
            "store live entry b",
        ),
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic("meter/stale/b"),
                    QoS::ExactlyOnce,
                    Bytes::from_static(b"stale-b"),
                    Some(EXPIRED_INTERVAL_SECS),
                    EXPIRY_BOUNDED_TENANT,
                )
                .await,
            "store expired entry b",
        ),
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(EXPIRY_BOUNDED_TENANT).await,
            "count before bounded wildcard expiry lookup",
        ),
        TWO_COUNT
    );

    let (live_b, truncated_b, scanned_b) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all_filter,
                EXPIRY_BOUNDED_TENANT,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "bounded wildcard lookup with expired entry",
    );
    assert!(!truncated_b);
    assert_eq!(scanned_b, TWO_COUNT);
    assert_eq!(live_b.len(), ONE_COUNT);
    assert_eq!(live_b[0].topic.as_str(), "meter/live/b");
    assert_eq!(live_b[0].qos, QoS::AtLeastOnce);
    assert_eq!(live_b[0].payload, Bytes::from_static(b"live-b"));
    let rem_b = must_some(live_b[0].message_expiry_interval, "live b remaining expiry");
    assert!((LIVE_EXPIRY_SECS - EXPIRY_CLOCK_SLACK_SECS..=LIVE_EXPIRY_SECS).contains(&rem_b));
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(EXPIRY_BOUNDED_TENANT).await,
            "count after bounded wildcard expiry eviction",
        ),
        ONE_COUNT
    );
    assert_eq!(drops.lock().len(), TWO_COUNT);
    assert_eq!(
        drops.lock()[ONE_COUNT],
        (
            "meter/stale/b".to_string(),
            QoS::ExactlyOnce,
            EXPIRY_BOUNDED_TENANT.to_string(),
        )
    );

    // Check bounded exact-topic lookup expiry eviction.
    assert_eq!(
        must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic("meter/stale/exact"),
                    QoS::AtLeastOnce,
                    Bytes::from_static(b"stale-exact"),
                    Some(EXPIRED_INTERVAL_SECS),
                    EXPIRY_EXACT_TENANT,
                )
                .await,
            "store expired exact entry",
        ),
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(EXPIRY_EXACT_TENANT).await,
            "count before bounded exact expiry lookup",
        ),
        ONE_COUNT
    );

    let (exact_rows, exact_trunc, exact_scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &filter("meter/stale/exact"),
                EXPIRY_EXACT_TENANT,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "bounded exact lookup on expired entry",
    );
    assert!(exact_rows.is_empty());
    assert!(!exact_trunc);
    assert_eq!(exact_scanned, ONE_COUNT);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(EXPIRY_EXACT_TENANT).await,
            "count after bounded exact expiry eviction",
        ),
        ZERO_COUNT
    );
    assert_eq!(drops.lock().len(), THREE_COUNT);
    assert_eq!(
        drops.lock()[TWO_COUNT],
        (
            "meter/stale/exact".to_string(),
            QoS::AtLeastOnce,
            EXPIRY_EXACT_TENANT.to_string(),
        )
    );
}

/// Bulk tenant clear removes all entries, resets counts and cap overrides, and preserves other tenants.
#[tokio::test]
async fn tc_068_clear_tenant_removes_all_entries_resets_counts_and_caps() {
    let store = MemoryStore::new();
    store.set_retained_per_tenant_cap(CLEAR_TENANT, TENANT_CAP_OVERRIDE);
    assert_eq!(
        RetainedStore::retained_cap_for_tenant(&store, CLEAR_TENANT),
        TENANT_CAP_OVERRIDE
    );
    assert_eq!(
        store.retained_cap_for_tenant_sync(CLEAR_TENANT),
        TENANT_CAP_OVERRIDE
    );

    let target_entries = [
        ("grid/node/north", b"north-ready".as_slice()),
        ("grid/node/south", b"south-ready".as_slice()),
        ("grid/node/east", b"east-ready".as_slice()),
        ("grid/node/west", b"west-ready".as_slice()),
    ];
    assert_eq!(target_entries.len(), CLEAR_TOPIC_COUNT);
    for (name, payload) in target_entries {
        let outcome = must_ok(
            store
                .set_retained_in_tenant_checked(
                    topic(name),
                    QoS::AtLeastOnce,
                    Bytes::copy_from_slice(payload),
                    None,
                    CLEAR_TENANT,
                )
                .await,
            "store target tenant entry",
        );
        assert_eq!(outcome, RetainedWriteOutcome::Stored);
    }

    // Confirm the per-tenant cap override blocks a fifth distinct topic before clear.
    let overflow_outcome = must_ok(
        store
            .set_retained_in_tenant_checked(
                topic("grid/node/overflow"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"blocked"),
                None,
                CLEAR_TENANT,
            )
            .await,
        "check per-tenant cap before clear",
    );
    assert_eq!(
        overflow_outcome,
        RetainedWriteOutcome::DroppedPerTenantLimit
    );

    let keep_topic = topic("grid/keep/status");
    assert_eq!(
        must_ok(
            store
                .set_retained_in_tenant_checked(
                    keep_topic.clone(),
                    QoS::ExactlyOnce,
                    Bytes::from_static(b"keep-active"),
                    None,
                    KEEP_TENANT,
                )
                .await,
            "store keep tenant entry",
        ),
        RetainedWriteOutcome::Stored
    );

    let default_topic = topic("grid/default/status");
    must_ok(
        store
            .set_retained(
                default_topic.clone(),
                QoS::AtLeastOnce,
                Bytes::from_static(b"default-active"),
                None,
            )
            .await,
        "store default tenant entry",
    );

    let all_filter = filter("#");
    assert_eq!(
        must_ok(store.count_retained().await, "total before tenant clear"),
        SIX_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(CLEAR_TENANT).await,
            "target count before tenant clear",
        ),
        CLEAR_TOPIC_COUNT
    );
    assert_eq!(
        must_ok(
            store
                .find_matching_in_tenant(&all_filter, CLEAR_TENANT)
                .await,
            "target wildcard before clear",
        )
        .len(),
        CLEAR_TOPIC_COUNT
    );

    let removed = must_ok(
        store.clear_tenant(CLEAR_TENANT).await,
        "clear target tenant",
    );
    assert_eq!(removed, CLEAR_TOPIC_COUNT);
    assert_eq!(
        must_ok(store.count_retained().await, "total after tenant clear"),
        TWO_COUNT
    );
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(CLEAR_TENANT).await,
            "target count after tenant clear",
        ),
        ZERO_COUNT
    );
    assert_eq!(
        store.count_retained_in_tenant_sync(CLEAR_TENANT),
        ZERO_COUNT
    );
    assert!(must_ok(
        store
            .find_matching_in_tenant(&all_filter, CLEAR_TENANT)
            .await,
        "target wildcard after clear",
    )
    .is_empty());

    let (cleared_bounded, cleared_trunc, cleared_scanned) = must_ok(
        store
            .find_matching_in_tenant_bounded(
                &all_filter,
                CLEAR_TENANT,
                MATCH_LIMIT_ALL,
                SCAN_BUDGET_ALL,
            )
            .await,
        "target bounded lookup after clear",
    );
    assert!(cleared_bounded.is_empty());
    assert!(!cleared_trunc);
    assert_eq!(cleared_scanned, ZERO_COUNT);

    // Clearing the tenant also drops its per-tenant cap override.
    assert_eq!(
        RetainedStore::retained_cap_for_tenant(&store, CLEAR_TENANT),
        DEFAULT_MAX_RETAINED_PER_TENANT
    );
    assert_eq!(
        store.retained_cap_for_tenant_sync(CLEAR_TENANT),
        DEFAULT_MAX_RETAINED_PER_TENANT
    );

    // A second clear on the emptied tenant returns zero.
    assert_eq!(
        must_ok(
            store.clear_tenant(CLEAR_TENANT).await,
            "idempotent clear of empty tenant",
        ),
        ZERO_COUNT
    );

    // Sibling and default tenants stay intact, and clear_tenant protects the default tenant.
    let kept_msg = must_some(
        must_ok(
            store.get_retained_in_tenant(&keep_topic, KEEP_TENANT).await,
            "read preserved keep tenant entry",
        ),
        "keep tenant entry remains stored",
    );
    assert_eq!(kept_msg.qos, QoS::ExactlyOnce);
    assert_eq!(kept_msg.payload, Bytes::from_static(b"keep-active"));

    let default_removed = must_ok(
        store.clear_tenant(DEFAULT_TENANT_ID).await,
        "attempt clear of default tenant",
    );
    assert_eq!(default_removed, ZERO_COUNT);
    assert_eq!(
        must_ok(
            store.count_retained_in_tenant(DEFAULT_TENANT_ID).await,
            "default count remains one",
        ),
        ONE_COUNT
    );
    let default_msg = must_some(
        must_ok(
            store.get_retained(&default_topic).await,
            "read preserved default entry",
        ),
        "default entry remains stored",
    );
    assert_eq!(default_msg.qos, QoS::AtLeastOnce);
    assert_eq!(default_msg.payload, Bytes::from_static(b"default-active"));
}
