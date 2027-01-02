//! Integration tests for `broker-session` publish token buckets and client registry walks.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::quota_store::{compute_burst, quota_key, AcquireSlot, QuotaStore};
use broker_session::{QueuedMessage, SessionManager, StoredV5Props, TokenBucket};
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

/// Rate of one token per second for single-token interval checks.
const RATE_ONE_PER_SEC: u32 = 1;

/// Rate of five tokens per second (200 ms per token) for reconfigured intervals.
const RATE_FIVE_PER_SEC: u32 = 5;

/// Rate of ten tokens per second (100 ms per token) for fast refill checks.
const RATE_TEN_PER_SEC: u32 = 10;

/// Zero burst capacity for explicit zero-cap denial checks.
const ZERO_CAPACITY: u32 = 0;

/// Single-token capacity for tight initial throttling checks.
const CAPACITY_ONE: u32 = 1;

/// Two-token capacity for paired consumption and refill checks.
const CAPACITY_TWO: u32 = 2;

/// Five-token capacity for multi-round concurrent refill checks.
const CAPACITY_FIVE: u32 = 5;

/// Ten-token burst capacity for partial and full burst recovery checks.
const BURST_TEN: u32 = 10;

/// Large burst capacity for high-contention concurrent consumption checks.
const LARGE_BURST_CAPACITY: u32 = 333;

/// Unlimited publish rate sentinel accepted by the shared quota store.
const UNLIMITED_RATE: u32 = 0;

/// Zero burst multiplier for computing zero extra burst above rate.
const ZERO_MULTIPLIER: f64 = 0.0;

/// Unit burst multiplier for computing capacity equal to rate.
const UNIT_MULTIPLIER: f64 = 1.0;

/// Unlimited-mode probe count proving immediate uncapped admission.
const UNLIMITED_PROBE_COUNT: usize = 100;

/// Worker thread count for shared concurrent bucket contention tests.
const CONCURRENT_WORKERS: usize = 10;

/// Per-worker attempt count for the large concurrent burst check.
const LARGE_ATTEMPTS_PER_WORKER: usize = 100;

/// Per-worker attempt count for each round of the refill concurrency check.
const REFILL_ATTEMPTS_PER_WORKER: usize = 20;

/// Wait duration in ms refilling two tokens at ten per second.
const REFILL_TWO_AT_TEN_MS: u64 = 230;

/// Wait duration in ms refilling one token at five per second.
const REFILL_ONE_AT_FIVE_MS: u64 = 240;

/// Wait duration in ms refilling two tokens at five per second.
const REFILL_TWO_AT_FIVE_MS: u64 = 440;

/// Wait duration in ms refilling five tokens at ten per second.
const REFILL_FIVE_AT_TEN_MS: u64 = 550;

/// Wait duration in ms refilling one token at one per second.
const REFILL_ONE_AT_ONE_MS: u64 = 1_050;

/// Wait duration in ms refilling all ten burst tokens at ten per second.
const REFILL_TEN_AT_TEN_MS: u64 = 1_050;

/// Upper bound in ms proving no refill occurred during a burst contention wave.
const NO_REFILL_WINDOW_MS: u64 = 500;

/// Upper bound in ms for concurrent registry insertion visibility.
const CONCURRENT_INSERT_WAIT_MS: u64 = 2_000;

/// Short writer delay in ms before inserting a client during active walks.
const CONCURRENT_WRITER_DELAY_MS: u64 = 5;

/// Poll pause in ms while waiting for a concurrent registry insert.
const CONCURRENT_POLL_PAUSE_MS: u64 = 1;

/// Number of initial clients seeded before a mid-walk insertion.
const INITIAL_WALK_CLIENTS: usize = 8;

/// Connection limit used when seeding a tracked key in the quota store.
const TWO_CONNECTION_LIMIT: u32 = 2;

/// Connection id base for batch-walk registry tests.
const WALK_CONN_BASE: u64 = 100;

/// Connection id for the mid-walk inserted client.
const WALK_INSERTED_CONN_ID: u64 = 115;

/// Connection id for the threaded mid-walk inserted client.
const WALK_THREADED_CONN_ID: u64 = 125;

/// Connection id for the live client in channel-gone checks.
const LIVE_CLIENT_CONN_ID: u64 = 201;

/// Connection id for the detached durable client in channel-gone checks.
const DURABLE_GONE_CONN_ID: u64 = 202;

/// Connection id for the detached clean client in channel-gone checks.
const CLEAN_GONE_CONN_ID: u64 = 203;

/// Connection id base for active-id mid-walk unbind checks.
const DELETE_WALK_BASE_IDS: u64 = 300;

/// Connection id base for active-session mid-walk unbind checks.
const DELETE_WALK_BASE_ACTIVE: u64 = 310;

/// Connection id base for connected-session mid-walk unbind checks.
const DELETE_WALK_BASE_CONNECTED: u64 = 320;

/// Connection id base for tenant-scoped mid-walk unbind checks.
const DELETE_WALK_BASE_TENANT: u64 = 330;

/// Connection id for the surviving peer tenant session.
const PEER_TENANT_CONN_ID: u64 = 399;

fn parse_topic(raw: &str) -> Topic {
    match Topic::new(raw) {
        Ok(topic) => topic,
        Err(err) => panic!("static topic `{raw}` must parse: {err:?}"),
    }
}

fn parse_filter(raw: &str) -> TopicFilter {
    match TopicFilter::new(raw) {
        Ok(filter) => filter,
        Err(err) => panic!("static filter `{raw}` must parse: {err:?}"),
    }
}

fn make_queued_message(topic: &str, payload: &'static [u8]) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn run_concurrent_quota_wave(
    store: &Arc<QuotaStore>,
    tenant: &'static str,
    key: &'static str,
    rate: u32,
    burst: u32,
    workers: usize,
    attempts_per_worker: usize,
) -> (usize, usize, Duration) {
    let barrier = Arc::new(Barrier::new(workers));
    let allowed = Arc::new(AtomicUsize::new(0));
    let denied = Arc::new(AtomicUsize::new(0));
    let start = Instant::now();
    let mut handles = Vec::with_capacity(workers);

    for _ in 0..workers {
        let store = Arc::clone(store);
        let barrier = Arc::clone(&barrier);
        let allowed = Arc::clone(&allowed);
        let denied = Arc::clone(&denied);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut local_allowed = 0usize;
            let mut local_denied = 0usize;
            for _ in 0..attempts_per_worker {
                if store.check_publish_budget(tenant, key, rate, burst) {
                    local_allowed += 1;
                } else {
                    local_denied += 1;
                }
            }
            allowed.fetch_add(local_allowed, Ordering::SeqCst);
            denied.fetch_add(local_denied, Ordering::SeqCst);
        }));
    }

    for handle in handles {
        if let Err(err) = handle.join() {
            panic!("concurrent quota worker panicked: {err:?}");
        }
    }

    (
        allowed.load(Ordering::SeqCst),
        denied.load(Ordering::SeqCst),
        start.elapsed(),
    )
}

/// Checks exclusive bucket reconfiguration for both rate and capacity changes.
#[test]
fn tc_059_exclusive_bucket_reconfigures_rate_and_capacity() {
    let manager = SessionManager::new();
    let quota = QuotaStore::default();

    // Exhaust initial one-token capacity on two independent exclusive clients.
    assert!(manager.check_publish_budget("excl-reconf-a", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(!manager.check_publish_budget("excl-reconf-a", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(manager.check_publish_budget("excl-reconf-b", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(!manager.check_publish_budget("excl-reconf-b", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(quota.check_publish_budget("default", "excl-q-reconf", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(!quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_TEN_PER_SEC,
        CAPACITY_ONE
    ));

    // Reconfigure client A to five per second with capacity two; peer B stays untouched.
    assert!(manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-reconf-b", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));

    // After one new interval (240 ms), only one token refills at five per second.
    std::thread::sleep(Duration::from_millis(REFILL_ONE_AT_FIVE_MS));
    assert!(manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-reconf-b", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(!manager.check_publish_budget("excl-reconf-b", RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));

    // After two new intervals (440 ms), full new capacity of two refills.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_FIVE_MS));
    assert!(manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-reconf-a", RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "excl-q-reconf",
        RATE_FIVE_PER_SEC,
        CAPACITY_TWO
    ));
}

/// Checks independent token consumption and refill across two exclusive clients.
#[test]
fn tc_059_exclusive_buckets_isolate_and_refill_per_client() {
    let mut bucket_a = TokenBucket::new(RATE_TEN_PER_SEC, CAPACITY_TWO);
    let mut bucket_b = TokenBucket::new(RATE_TEN_PER_SEC, CAPACITY_TWO);
    let manager = SessionManager::new();
    let quota = QuotaStore::default();

    let key_a = quota_key(None, "excl-client-a");
    let key_b = quota_key(None, "excl-client-b");
    assert_eq!(key_a, "excl-client-a");
    assert_eq!(key_b, "excl-client-b");

    // Both clients independently consume their full two-token allowance and then throttle.
    assert!(bucket_a.try_consume());
    assert!(bucket_b.try_consume());
    assert!(bucket_a.try_consume());
    assert!(bucket_b.try_consume());
    assert!(!bucket_a.try_consume());
    assert!(!bucket_b.try_consume());

    assert!(manager.check_publish_budget("excl-client-a", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-client-b", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-client-a", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-client-b", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-client-a", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-client-b", RATE_TEN_PER_SEC, CAPACITY_TWO));

    // Same client id in a second tenant keeps an isolated bucket.
    assert!(manager.check_publish_budget_in_tenant(
        "tenant-b",
        "excl-client-a",
        RATE_TEN_PER_SEC,
        CAPACITY_TWO
    ));

    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));

    // Wait past one full refill window so every client refills two tokens independently.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_TEN_MS));

    assert!(bucket_a.try_consume());
    assert!(bucket_b.try_consume());
    assert!(bucket_a.try_consume());
    assert!(bucket_b.try_consume());
    assert!(!bucket_a.try_consume());
    assert!(!bucket_b.try_consume());

    assert!(manager.check_publish_budget("excl-client-a", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-client-b", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-client-a", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(manager.check_publish_budget("excl-client-b", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-client-a", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!manager.check_publish_budget("excl-client-b", RATE_TEN_PER_SEC, CAPACITY_TWO));

    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
}

/// Checks exclusive burst exhaustion, partial regular refill, and full burst recovery.
#[test]
fn tc_059_exclusive_bucket_burst_refills_regular_then_full() {
    let mut bucket = TokenBucket::new(RATE_TEN_PER_SEC, BURST_TEN);
    let manager = SessionManager::new();

    // Consume all ten initial burst tokens, then reject the eleventh.
    for index in 0..BURST_TEN {
        assert!(bucket.try_consume(), "direct burst token {index} must pass");
        assert!(
            manager.check_publish_budget("excl-burst-client", RATE_TEN_PER_SEC, BURST_TEN),
            "manager burst token {index} must pass"
        );
    }
    assert!(!bucket.try_consume());
    assert!(!manager.check_publish_budget("excl-burst-client", RATE_TEN_PER_SEC, BURST_TEN));

    // After 230 ms at ten per second, only two regular tokens refill.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_TEN_MS));
    for index in 0..CAPACITY_TWO {
        assert!(
            bucket.try_consume(),
            "direct regular refill token {index} must pass"
        );
        assert!(
            manager.check_publish_budget("excl-burst-client", RATE_TEN_PER_SEC, BURST_TEN),
            "manager regular refill token {index} must pass"
        );
    }
    assert!(!bucket.try_consume());
    assert!(!manager.check_publish_budget("excl-burst-client", RATE_TEN_PER_SEC, BURST_TEN));

    // After a full burst refill window (1050 ms), all ten burst tokens return.
    std::thread::sleep(Duration::from_millis(REFILL_TEN_AT_TEN_MS));
    for index in 0..BURST_TEN {
        assert!(
            bucket.try_consume(),
            "direct recovered burst token {index} must pass"
        );
        assert!(
            manager.check_publish_budget("excl-burst-client", RATE_TEN_PER_SEC, BURST_TEN),
            "manager recovered burst token {index} must pass"
        );
    }
    assert!(!bucket.try_consume());
    assert!(!manager.check_publish_budget("excl-burst-client", RATE_TEN_PER_SEC, BURST_TEN));
}

/// Checks zero extra burst above rate and explicit zero-capacity refusal.
#[test]
fn tc_059_zero_extra_burst_allows_single_rate_token_per_interval() {
    let burst_from_zero = compute_burst(RATE_ONE_PER_SEC, ZERO_MULTIPLIER);
    let burst_from_unit = compute_burst(RATE_ONE_PER_SEC, UNIT_MULTIPLIER);
    assert_eq!(burst_from_zero, CAPACITY_ONE);
    assert_eq!(burst_from_unit, CAPACITY_ONE);

    // Explicit zero burst denies consumption immediately on both bucket types.
    let mut zero_bucket = TokenBucket::new(RATE_ONE_PER_SEC, ZERO_CAPACITY);
    let manager = SessionManager::new();
    let quota = QuotaStore::default();
    assert!(!zero_bucket.try_consume());
    assert!(!manager.check_publish_budget("zero-cap-client", RATE_ONE_PER_SEC, ZERO_CAPACITY));
    assert!(!quota.check_publish_budget(
        "default",
        "zero-cap-key",
        RATE_ONE_PER_SEC,
        ZERO_CAPACITY
    ));

    // Zero extra burst allows only one regular token per one-second interval.
    let mut bucket = TokenBucket::new(RATE_ONE_PER_SEC, burst_from_zero);
    assert!(bucket.try_consume());
    assert!(!bucket.try_consume());
    assert!(manager.check_publish_budget("zero-extra-client", RATE_ONE_PER_SEC, burst_from_zero));
    assert!(!manager.check_publish_budget("zero-extra-client", RATE_ONE_PER_SEC, burst_from_zero));
    assert!(quota.check_publish_budget(
        "default",
        "zero-extra-key",
        RATE_ONE_PER_SEC,
        burst_from_unit
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "zero-extra-key",
        RATE_ONE_PER_SEC,
        burst_from_unit
    ));

    std::thread::sleep(Duration::from_millis(REFILL_ONE_AT_ONE_MS));

    assert!(bucket.try_consume());
    assert!(!bucket.try_consume());
    assert!(manager.check_publish_budget("zero-extra-client", RATE_ONE_PER_SEC, burst_from_zero));
    assert!(!manager.check_publish_budget("zero-extra-client", RATE_ONE_PER_SEC, burst_from_zero));
    assert!(quota.check_publish_budget(
        "default",
        "zero-extra-key",
        RATE_ONE_PER_SEC,
        burst_from_unit
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "zero-extra-key",
        RATE_ONE_PER_SEC,
        burst_from_unit
    ));
}

/// Checks shared bucket option updates across finite rate changes and immediate unlimited mode.
#[test]
fn tc_059_shared_bucket_reconfigures_rate_capacity_and_unlimited() {
    let quota = QuotaStore::default();
    let key_a = quota_key(Some("shared-reconf-user"), "client-a");
    let key_b = quota_key(Some("shared-reconf-user"), "client-b");
    assert_eq!(key_a, "shared-reconf-user");
    assert_eq!(key_b, "shared-reconf-user");

    // Exhaust initial one-token shared capacity.
    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_ONE));
    assert!(!quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_ONE));

    // Reconfigure to five per second with capacity two; reset applies immediately.
    assert!(quota.check_publish_budget("default", key_a, RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_a, RATE_FIVE_PER_SEC, CAPACITY_TWO));

    // After 240 ms, only one token refills at the new five-per-second rate.
    std::thread::sleep(Duration::from_millis(REFILL_ONE_AT_FIVE_MS));
    assert!(quota.check_publish_budget("default", key_a, RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_b, RATE_FIVE_PER_SEC, CAPACITY_TWO));

    // After 440 ms, both tokens of the new capacity refill across the shared clients.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_FIVE_MS));
    assert!(quota.check_publish_budget("default", key_a, RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_FIVE_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_a, RATE_FIVE_PER_SEC, CAPACITY_TWO));

    // Switching to unlimited rate applies immediately without waiting for refill.
    for index in 0..UNLIMITED_PROBE_COUNT {
        let key = if index % 2 == 0 { key_a } else { key_b };
        assert!(
            quota.check_publish_budget("default", key, UNLIMITED_RATE, ZERO_CAPACITY),
            "unlimited probe {index} must succeed immediately"
        );
    }
}

/// Checks shared bucket conversion from unlimited mode to a finite enforced limit.
#[test]
fn tc_059_shared_bucket_transitions_from_unlimited_to_finite() {
    let quota = QuotaStore::default();

    // Path A: cold key starts unlimited without allocating a tracked table entry.
    assert!(quota.check_publish_budget("default", "unlim-cold", UNLIMITED_RATE, ZERO_CAPACITY));
    assert_eq!(quota.tracked_keys(), 0);

    // Path B: connection-tracked key starts with unlimited publish rate.
    assert_eq!(
        quota.acquire_connection("default", "unlim-conn", Some(TWO_CONNECTION_LIMIT)),
        AcquireSlot::Acquired
    );
    assert_eq!(quota.tracked_keys(), 1);
    assert!(quota.check_publish_budget("default", "unlim-conn", UNLIMITED_RATE, ZERO_CAPACITY));

    // Convert both keys to a finite two-token limit at ten per second.
    assert!(quota.check_publish_budget("default", "unlim-cold", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", "unlim-cold", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", "unlim-cold", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert_eq!(quota.tracked_keys(), 2);

    assert!(quota.check_publish_budget("default", "unlim-conn", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", "unlim-conn", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", "unlim-conn", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert_eq!(quota.tracked_keys(), 2);

    // After one refill window, both converted finite buckets refill and enforce capacity two.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_TEN_MS));
    assert!(quota.check_publish_budget("default", "unlim-cold", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", "unlim-cold", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", "unlim-cold", RATE_TEN_PER_SEC, CAPACITY_TWO));

    assert!(quota.check_publish_budget("default", "unlim-conn", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", "unlim-conn", RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", "unlim-conn", RATE_TEN_PER_SEC, CAPACITY_TWO));

    // Releasing the connection keeps the active publish bucket tracked until idle eviction.
    quota.release_connection("default", "unlim-conn");
    assert_eq!(quota.tracked_keys(), 2);
}

/// Checks exact shared token accounting across ten concurrent consumer threads.
#[test]
fn tc_059_shared_bucket_enforces_exact_budget_under_concurrency() {
    let quota = Arc::new(QuotaStore::default());

    // Wave 1: ten threads contend for a 333-token burst within a one-second interval.
    let (allowed_large, denied_large, elapsed_large) = run_concurrent_quota_wave(
        &quota,
        "default",
        "shared-conc-large",
        RATE_ONE_PER_SEC,
        LARGE_BURST_CAPACITY,
        CONCURRENT_WORKERS,
        LARGE_ATTEMPTS_PER_WORKER,
    );
    assert!(
        elapsed_large < Duration::from_millis(NO_REFILL_WINDOW_MS),
        "large wave took {elapsed_large:?}, exceeding the no-refill window"
    );
    let expected_large_allowed = LARGE_BURST_CAPACITY as usize;
    let total_large = CONCURRENT_WORKERS * LARGE_ATTEMPTS_PER_WORKER;
    assert_eq!(allowed_large, expected_large_allowed);
    assert_eq!(denied_large, total_large - expected_large_allowed);

    // Wave 2: ten threads exhaust a five-token shared bucket, sleep for full refill, and repeat.
    let (allowed_r1, denied_r1, _elapsed_r1) = run_concurrent_quota_wave(
        &quota,
        "default",
        "shared-conc-refill",
        RATE_TEN_PER_SEC,
        CAPACITY_FIVE,
        CONCURRENT_WORKERS,
        REFILL_ATTEMPTS_PER_WORKER,
    );
    let expected_small_allowed = CAPACITY_FIVE as usize;
    let total_small = CONCURRENT_WORKERS * REFILL_ATTEMPTS_PER_WORKER;
    assert_eq!(allowed_r1, expected_small_allowed);
    assert_eq!(denied_r1, total_small - expected_small_allowed);

    std::thread::sleep(Duration::from_millis(REFILL_FIVE_AT_TEN_MS));

    let (allowed_r2, denied_r2, _elapsed_r2) = run_concurrent_quota_wave(
        &quota,
        "default",
        "shared-conc-refill",
        RATE_TEN_PER_SEC,
        CAPACITY_FIVE,
        CONCURRENT_WORKERS,
        REFILL_ATTEMPTS_PER_WORKER,
    );
    assert_eq!(allowed_r2, expected_small_allowed);
    assert_eq!(denied_r2, total_small - expected_small_allowed);

    // A sibling key in the same store keeps an independent full budget.
    assert!(quota.check_publish_budget(
        "default",
        "shared-conc-other",
        RATE_ONE_PER_SEC,
        CAPACITY_ONE
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "shared-conc-other",
        RATE_ONE_PER_SEC,
        CAPACITY_ONE
    ));
}

/// Checks shared bucket pooling across two clients and independent refill afterward.
#[test]
fn tc_059_shared_bucket_pools_and_refills_across_clients() {
    let quota = QuotaStore::default();
    let key_a = quota_key(Some("shared-pool-user"), "client-a");
    let key_b = quota_key(Some("shared-pool-user"), "client-b");
    assert_eq!(key_a, "shared-pool-user");
    assert_eq!(key_b, "shared-pool-user");

    // Two clients sharing one username exhaust the two-token pool together.
    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));

    // Sibling username and sibling tenant keep independent two-token pools.
    assert!(quota.check_publish_budget(
        "default",
        "shared-other-user",
        RATE_TEN_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(quota.check_publish_budget(
        "default",
        "shared-other-user",
        RATE_TEN_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(!quota.check_publish_budget(
        "default",
        "shared-other-user",
        RATE_TEN_PER_SEC,
        CAPACITY_TWO
    ));
    assert!(quota.check_publish_budget("tenant-b", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("tenant-b", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("tenant-b", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));

    // After one refill interval, both clients again share the refilled two tokens.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_TEN_MS));
    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, CAPACITY_TWO));
    assert!(!quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, CAPACITY_TWO));
}

/// Checks shared burst exhaustion, partial regular refill, and full burst recovery.
#[test]
fn tc_059_shared_bucket_burst_refills_regular_then_full() {
    let quota = QuotaStore::default();
    let key_a = quota_key(Some("shared-burst-user"), "burst-client-a");
    let key_b = quota_key(Some("shared-burst-user"), "burst-client-b");
    assert_eq!(key_a, "shared-burst-user");
    assert_eq!(key_b, "shared-burst-user");

    // Both clients consume all ten burst tokens together, then the eleventh fails.
    for index in 0..BURST_TEN {
        let key = if index % 2 == 0 { key_a } else { key_b };
        assert!(
            quota.check_publish_budget("default", key, RATE_TEN_PER_SEC, BURST_TEN),
            "shared initial burst token {index} must pass"
        );
    }
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, BURST_TEN));
    assert!(!quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, BURST_TEN));

    // After 230 ms, only two regularly refilled tokens are available.
    std::thread::sleep(Duration::from_millis(REFILL_TWO_AT_TEN_MS));
    assert!(quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, BURST_TEN));
    assert!(quota.check_publish_budget("default", key_b, RATE_TEN_PER_SEC, BURST_TEN));
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, BURST_TEN));

    // After 1050 ms, the full ten-token burst recovers across both clients.
    std::thread::sleep(Duration::from_millis(REFILL_TEN_AT_TEN_MS));
    for index in 0..BURST_TEN {
        let key = if index % 2 == 0 { key_a } else { key_b };
        assert!(
            quota.check_publish_budget("default", key, RATE_TEN_PER_SEC, BURST_TEN),
            "shared recovered burst token {index} must pass"
        );
    }
    assert!(!quota.check_publish_budget("default", key_a, RATE_TEN_PER_SEC, BURST_TEN));
}

/// Checks sorted registry walks when new clients connect between batches and concurrently.
#[test]
fn tc_059_client_registry_walk_includes_client_added_between_batches() {
    let manager = Arc::new(SessionManager::new());
    let mut initial_expected = Vec::with_capacity(INITIAL_WALK_CLIENTS);

    for index in 1..=INITIAL_WALK_CLIENTS {
        let client_id = format!("walk-client-{index}");
        let (session, present) = manager.get_or_create(&client_id, false);
        assert!(!present);
        manager.bind_session(&session, WALK_CONN_BASE + index as u64);
        initial_expected.push(client_id);
    }
    manager.add_subscription("walk-client-1", parse_filter("walk/1"), QoS::AtLeastOnce);

    // Batch 1 reads the first sorted client and checks its detail row.
    let batch1 = manager.active_client_ids();
    assert_eq!(batch1, initial_expected);
    let first_key = batch1[0].clone();
    assert_eq!(first_key, "walk-client-1");
    let Some(first_info) = manager.client_info(&first_key) else {
        panic!("walk-client-1 must exist in registry");
    };
    assert!(first_info.connected);
    assert_eq!(first_info.conn_id, Some(WALK_CONN_BASE + 1));
    assert_eq!(first_info.queued, 0);
    assert_eq!(first_info.subscriptions, vec!["walk/1".to_string()]);

    // Insert a client whose id sorts strictly between walk-client-1 and walk-client-2.
    let (inserted, present) = manager.get_or_create("walk-client-15", false);
    assert!(!present);
    manager.bind_session(&inserted, WALK_INSERTED_CONN_ID);
    manager.add_subscription("walk-client-15", parse_filter("walk/15"), QoS::AtLeastOnce);
    assert!(manager.queue_offline(
        "walk-client-15",
        make_queued_message("walk/15", b"queued-during-walk")
    ));

    // Batch 2 resumes after walk-client-1 and observes the inserted client plus all peers.
    let batch2_global = manager.active_client_ids();
    let batch2_tenant = manager.active_client_ids_in_tenant("default");
    let expected_after_insert = vec![
        "walk-client-1".to_string(),
        "walk-client-15".to_string(),
        "walk-client-2".to_string(),
        "walk-client-3".to_string(),
        "walk-client-4".to_string(),
        "walk-client-5".to_string(),
        "walk-client-6".to_string(),
        "walk-client-7".to_string(),
        "walk-client-8".to_string(),
    ];
    assert_eq!(batch2_global, expected_after_insert);
    assert_eq!(batch2_tenant, expected_after_insert);

    let mut walked = vec![first_key.clone()];
    for client_id in batch2_global.into_iter().filter(|id| id > &first_key) {
        let Some(info) = manager.client_info(&client_id) else {
            panic!("client `{client_id}` must yield detail row");
        };
        assert!(info.connected);
        assert!(info.conn_id.is_some());
        if client_id == "walk-client-15" {
            assert_eq!(info.conn_id, Some(WALK_INSERTED_CONN_ID));
            assert_eq!(info.queued, 1);
            assert_eq!(info.subscriptions, vec!["walk/15".to_string()]);
        }
        walked.push(client_id);
    }
    assert_eq!(walked, expected_after_insert);
    assert_eq!(
        manager.connected_sessions().len(),
        expected_after_insert.len()
    );
    assert_eq!(manager.all_sessions().len(), expected_after_insert.len());

    // Repeat with a background thread inserting walk-client-25 while snapshots run.
    let writer_mgr = Arc::clone(&manager);
    let writer = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(CONCURRENT_WRITER_DELAY_MS));
        let (session, _) = writer_mgr.get_or_create("walk-client-25", false);
        writer_mgr.bind_session(&session, WALK_THREADED_CONN_ID);
    });

    let deadline = Instant::now() + Duration::from_millis(CONCURRENT_INSERT_WAIT_MS);
    let mut saw_threaded = false;
    while Instant::now() < deadline {
        let snap = manager.active_client_ids();
        let mut sorted_copy = snap.clone();
        sorted_copy.sort();
        assert_eq!(snap, sorted_copy, "snapshot must stay strictly sorted");
        for existing in &expected_after_insert {
            assert!(
                snap.contains(existing),
                "pre-existing client `{existing}` must stay visible"
            );
        }
        if snap.iter().any(|id| id == "walk-client-25") {
            assert_eq!(snap.len(), expected_after_insert.len() + 1);
            assert_eq!(snap[3], "walk-client-25");
            saw_threaded = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(CONCURRENT_POLL_PAUSE_MS));
    }

    if let Err(err) = writer.join() {
        panic!("concurrent registry writer panicked: {err:?}");
    }
    assert!(
        saw_threaded,
        "concurrently added client must appear before deadline"
    );
}

/// Checks client listings skip detached durable, dropped clean, and unbound-channel rows.
#[test]
fn tc_059_client_registry_listing_skips_detached_and_unbound_sessions() {
    let manager = SessionManager::new();

    // Seed one live bound session, one durable detached session, and one clean dropped session.
    let (alive, _) = manager.get_or_create("list-alive", false);
    manager.bind_session(&alive, LIVE_CLIENT_CONN_ID);

    let (durable_gone, _) = manager.get_or_create("list-durable-gone", false);
    manager.bind_session(&durable_gone, DURABLE_GONE_CONN_ID);
    let swept_durable = manager.unbind_connection("list-durable-gone", DURABLE_GONE_CONN_ID);
    assert!(swept_durable.is_empty());

    let (clean_gone, _) = manager.get_or_create("list-clean-gone", true);
    manager.bind_session(&clean_gone, CLEAN_GONE_CONN_ID);
    let swept_clean = manager.unbind_connection("list-clean-gone", CLEAN_GONE_CONN_ID);
    assert!(swept_clean.is_empty());

    // Seed one session present in the map with no bound connection id (channel absent).
    let (channel_unbound, _) = manager.get_or_create("list-channel-unbound", false);
    assert!(*channel_unbound.connected.read());
    assert_eq!(*channel_unbound.conn_id.read(), None);

    // connected_sessions requires both connected=true and conn_id=Some, skipping all three gone rows.
    let connected_ids: Vec<String> = manager
        .connected_sessions()
        .into_iter()
        .map(|(tenant, sess)| {
            assert_eq!(tenant, "default");
            sess.client_id.clone()
        })
        .collect();
    assert_eq!(connected_ids, vec!["list-alive".to_string()]);

    // active listings already skip detached durable and dropped clean sessions.
    assert_eq!(
        manager.active_client_ids(),
        vec!["list-alive".to_string(), "list-channel-unbound".to_string()]
    );
    assert_eq!(
        manager.active_client_ids_in_tenant("default"),
        vec!["list-alive".to_string(), "list-channel-unbound".to_string()]
    );

    // Once the unbound session marks disconnected, every active listing returns only list-alive.
    *channel_unbound.connected.write() = false;
    assert_eq!(manager.active_client_ids(), vec!["list-alive".to_string()]);
    assert_eq!(
        manager.active_client_ids_in_tenant("default"),
        vec!["list-alive".to_string()]
    );
    let active_ids: Vec<String> = manager
        .active_sessions()
        .into_iter()
        .map(|sess| sess.client_id.clone())
        .collect();
    assert_eq!(active_ids, vec!["list-alive".to_string()]);

    // Dropped clean session returns None cleanly while live and durable rows report exact state.
    assert!(manager.client_info("list-clean-gone").is_none());
    let Some(durable_info) = manager.client_info("list-durable-gone") else {
        panic!("detached durable session must remain queryable");
    };
    assert!(!durable_info.connected);
    assert_eq!(durable_info.conn_id, None);
    let Some(alive_info) = manager.client_info("list-alive") else {
        panic!("live session must remain queryable");
    };
    assert!(alive_info.connected);
    assert_eq!(alive_info.conn_id, Some(LIVE_CLIENT_CONN_ID));

    let mut all_ids: Vec<String> = manager
        .all_sessions()
        .into_iter()
        .map(|sess| sess.client_id.clone())
        .collect();
    all_ids.sort();
    assert_eq!(
        all_ids,
        vec![
            "list-alive".to_string(),
            "list-channel-unbound".to_string(),
            "list-durable-gone".to_string(),
        ]
    );
}

/// Checks client registry walks visit every client when each row unbinds during the walk.
#[test]
fn tc_059_client_registry_walk_completes_when_rows_unbind_mid_walk() {
    let manager = SessionManager::new();
    let expected = vec![
        "walk-del-1".to_string(),
        "walk-del-2".to_string(),
        "walk-del-3".to_string(),
    ];

    // Walk active_client_ids while deleting each visited clean row immediately.
    for (offset, client_id) in expected.iter().enumerate() {
        let (session, _) = manager.get_or_create(client_id, true);
        manager.bind_session(&session, DELETE_WALK_BASE_IDS + offset as u64 + 1);
    }
    let snapshot_ids = manager.active_client_ids();
    assert_eq!(snapshot_ids, expected);
    let mut visited_ids = Vec::new();
    for client_id in &snapshot_ids {
        let Some(info) = manager.client_info(client_id) else {
            panic!("client `{client_id}` must exist before unbind");
        };
        assert!(info.connected);
        let Some(conn_id) = info.conn_id else {
            panic!("client `{client_id}` must hold a conn_id");
        };
        visited_ids.push(client_id.clone());
        let _ = manager.unbind_connection(client_id, conn_id);
        assert!(manager.client_info(client_id).is_none());
    }
    assert_eq!(visited_ids, expected);
    assert!(manager.active_client_ids().is_empty());
    assert!(manager.active_sessions().is_empty());
    assert!(manager.connected_sessions().is_empty());
    assert!(manager.all_sessions().is_empty());
    assert_eq!(manager.session_count(), 0);

    // Walk active_sessions while deleting each visited clean row immediately.
    for (offset, client_id) in expected.iter().enumerate() {
        let (session, _) = manager.get_or_create(client_id, true);
        manager.bind_session(&session, DELETE_WALK_BASE_ACTIVE + offset as u64 + 1);
    }
    let mut visited_active = Vec::new();
    for session in manager.active_sessions() {
        let Some(conn_id) = *session.conn_id.read() else {
            panic!("active session `{}` must hold a conn_id", session.client_id);
        };
        visited_active.push(session.client_id.clone());
        let _ = manager.unbind_connection(&session.client_id, conn_id);
    }
    visited_active.sort();
    assert_eq!(visited_active, expected);
    assert_eq!(manager.session_count(), 0);

    // Walk connected_sessions while deleting each visited clean row immediately.
    for (offset, client_id) in expected.iter().enumerate() {
        let (session, _) = manager.get_or_create(client_id, true);
        manager.bind_session(&session, DELETE_WALK_BASE_CONNECTED + offset as u64 + 1);
    }
    let mut visited_connected = Vec::new();
    for (_tenant, session) in manager.connected_sessions() {
        let Some(conn_id) = *session.conn_id.read() else {
            panic!(
                "connected session `{}` must hold a conn_id",
                session.client_id
            );
        };
        visited_connected.push(session.client_id.clone());
        let _ = manager.unbind_connection(&session.client_id, conn_id);
    }
    visited_connected.sort();
    assert_eq!(visited_connected, expected);
    assert_eq!(manager.session_count(), 0);

    // Tenant-scoped walk deletes every row in tenant-alpha while preserving tenant-beta.
    for (offset, client_id) in expected.iter().enumerate() {
        let (session, _) = manager.get_or_create_in_tenant("tenant-alpha", client_id, true);
        manager.bind_session(&session, DELETE_WALK_BASE_TENANT + offset as u64 + 1);
    }
    let (peer_beta, _) = manager.get_or_create_in_tenant("tenant-beta", "peer-beta", true);
    manager.bind_session(&peer_beta, PEER_TENANT_CONN_ID);

    let alpha_ids = manager.active_client_ids_in_tenant("tenant-alpha");
    assert_eq!(alpha_ids, expected);
    let mut visited_alpha = Vec::new();
    for client_id in &alpha_ids {
        let Some(info) = manager.client_info_in_tenant("tenant-alpha", client_id) else {
            panic!("tenant-alpha client `{client_id}` must exist before unbind");
        };
        let Some(conn_id) = info.conn_id else {
            panic!("tenant-alpha client `{client_id}` must hold a conn_id");
        };
        visited_alpha.push(client_id.clone());
        let _ = manager.unbind_connection_in_tenant("tenant-alpha", client_id, conn_id);
    }
    assert_eq!(visited_alpha, expected);
    assert!(manager
        .active_client_ids_in_tenant("tenant-alpha")
        .is_empty());
    assert_eq!(
        manager.active_client_ids_in_tenant("tenant-beta"),
        vec!["peer-beta".to_string()]
    );
    assert_eq!(manager.session_count(), 1);
}
