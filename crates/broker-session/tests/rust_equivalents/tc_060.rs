//! Integration tests for `broker-session` offline and live delivery queue FIFO order.

use broker_protocol::{QoS, Topic};
use broker_session::{QueuedMessage, Session, SessionId, SessionManager, StoredV5Props};
use bytes::Bytes;

/// Session identifier for standalone alternating-QoS queue checks.
const SESSION_ID_ALTERNATING: u64 = 6001;

/// Session identifier for standalone empty-state transition checks.
const SESSION_ID_EMPTY_CHECK: u64 = 6002;

/// Small queue cap that holds all entries in three-item and two-item checks.
const SMALL_QUEUE_CAP: usize = 8;

/// Batch queue cap that holds all seven mixed-QoS entries without eviction.
const BATCH_QUEUE_CAP: usize = 16;

/// Queue cap that holds the longest generated mixed-QoS trial without eviction.
const GENERATED_QUEUE_CAP: usize = 128;

/// Number of deterministic mixed-QoS FIFO trials run in the sequence test.
const GENERATED_TRIAL_COUNT: usize = 200;

/// Upper bound on generated sequence length per trial.
const MAX_GENERATED_LEN: usize = 64;

/// Fixed homogeneous boundary sequence length for all-QoS-0 and all-reliable checks.
const HOMOGENEOUS_BOUNDARY_LEN: usize = 8;

/// Fixed alternating boundary sequence length covering all three MQTT QoS levels.
const ALTERNATING_BOUNDARY_LEN: usize = 12;

/// Non-zero seed for the deterministic xorshift64 sequence generator.
const PRNG_INITIAL_SEED: u64 = 0x5EED_0060_A5A5_1234;

/// First left-shift parameter of the standard 64-bit xorshift generator.
const XORSHIFT_SHIFT_A: u32 = 13;

/// Middle right-shift parameter of the standard 64-bit xorshift generator.
const XORSHIFT_SHIFT_B: u32 = 7;

/// Final left-shift parameter of the standard 64-bit xorshift generator.
const XORSHIFT_SHIFT_C: u32 = 17;

/// Number of enqueue paths cycled across generated FIFO trials.
const ENQUEUE_PATH_COUNT: usize = 3;

/// Number of MQTT QoS levels rotated by the sequence generator.
const QOS_LEVEL_COUNT: u64 = 3;

/// Value range span (`-20..=20`, 41 signed integers) for generated payloads.
const GENERATED_VALUE_SPAN: u64 = 41;

/// Lower bound offset that maps `0..41` onto `-20..=20`.
const GENERATED_VALUE_OFFSET: i32 = 20;

fn parse_topic(name: &str) -> Topic {
    match Topic::new(name) {
        Ok(topic) => topic,
        Err(err) => panic!("static topic `{name}` fails validation: {err}"),
    }
}

fn make_queued_static(topic: &str, qos: QoS, payload: &'static [u8]) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos,
        retain: false,
        payload: Bytes::from_static(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn make_queued_bytes(topic: &str, qos: QoS, payload: Vec<u8>) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos,
        retain: false,
        payload: Bytes::from(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

fn next_u64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << XORSHIFT_SHIFT_A;
    x ^= x >> XORSHIFT_SHIFT_B;
    x ^= x << XORSHIFT_SHIFT_C;
    *state = x;
    x
}

fn qos_from_index(idx: u64) -> QoS {
    match idx % QOS_LEVEL_COUNT {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    }
}

fn build_trial_entries(trial: usize, rng: &mut u64) -> Vec<(i32, QoS)> {
    match trial {
        0 => Vec::new(),
        1 => vec![(0, QoS::AtMostOnce)],
        2 => vec![(1, QoS::AtLeastOnce)],
        3 => (0..HOMOGENEOUS_BOUNDARY_LEN)
            .map(|i| (i as i32, QoS::AtMostOnce))
            .collect(),
        4 => (0..HOMOGENEOUS_BOUNDARY_LEN)
            .map(|i| {
                let qos = if i % 2 == 0 {
                    QoS::AtLeastOnce
                } else {
                    QoS::ExactlyOnce
                };
                (i as i32, qos)
            })
            .collect(),
        5 => (0..ALTERNATING_BOUNDARY_LEN)
            .map(|i| (i as i32, qos_from_index(i as u64)))
            .collect(),
        _ => {
            let len = (next_u64(rng) as usize) % (MAX_GENERATED_LEN + 1);
            let mut entries = Vec::with_capacity(len);
            for _ in 0..len {
                let raw = (next_u64(rng) % GENERATED_VALUE_SPAN) as i32;
                let value = raw - GENERATED_VALUE_OFFSET;
                let qos = qos_from_index(next_u64(rng));
                entries.push((value, qos));
            }
            entries
        }
    }
}

/// Checks FIFO drain order for alternating QoS 0 and QoS 1 entries.
#[test]
fn tc_060_alternating_qos0_and_qos1_entries_drain_in_fifo_order() {
    let expected: [(&[u8], QoS); 3] = [
        (b"0", QoS::AtMostOnce),
        (b"1", QoS::AtLeastOnce),
        (b"2", QoS::AtMostOnce),
    ];

    let offline_session = Session::new(
        SessionId(SESSION_ID_ALTERNATING),
        "tc60-alternating-offline".to_string(),
        false,
    );
    assert_eq!(offline_session.offline_len(), 0);
    assert!(!offline_session.has_pending_replay_or_offline());

    for (payload, qos) in expected {
        assert!(offline_session.push_offline_with_limit(
            make_queued_static("queue/alternating", qos, payload),
            Some(SMALL_QUEUE_CAP),
        ));
    }
    assert_eq!(offline_session.offline_len(), expected.len());
    assert!(offline_session.has_pending_replay_or_offline());

    let drained = offline_session.drain_offline();
    let observed: Vec<(&[u8], QoS)> = drained
        .iter()
        .map(|msg| (msg.payload.as_ref(), msg.qos))
        .collect();
    assert_eq!(observed, expected);
    assert!(drained
        .iter()
        .all(|msg| msg.topic.as_str() == "queue/alternating"));
    assert!(drained.iter().all(|msg| msg.publish_at_ms.is_some()));
    assert_eq!(offline_session.offline_len(), 0);
    assert!(!offline_session.has_pending_replay_or_offline());

    let manager = SessionManager::new();
    let (live_session, resumed) = manager.get_or_create("tc60-alternating-live", false);
    assert!(!resumed);

    for (payload, qos) in expected {
        assert!(live_session.push_live_mqueue_with_limit(
            make_queued_static("queue/alternating-live", qos, payload),
            SMALL_QUEUE_CAP,
        ));
    }
    assert_eq!(live_session.offline_len(), expected.len());

    let live_drained = live_session.take_offline_retained();
    let live_observed: Vec<(&[u8], QoS)> = live_drained
        .iter()
        .map(|msg| (msg.payload.as_ref(), msg.qos))
        .collect();
    assert_eq!(live_observed, expected);
    assert!(live_drained.iter().all(|msg| msg.publish_at_ms.is_some()));
    assert_eq!(live_session.offline_len(), 0);
}

/// Checks FIFO drain order after inserting seven mixed QoS 0 and QoS 1 entries.
#[test]
fn tc_060_mixed_qos_batch_insert_drains_in_exact_fifo_order() {
    let items: [(&[u8], QoS); 7] = [
        (b"a", QoS::AtLeastOnce),
        (b"b", QoS::AtLeastOnce),
        (b"c", QoS::AtMostOnce),
        (b"d", QoS::AtMostOnce),
        (b"e", QoS::AtLeastOnce),
        (b"f", QoS::AtMostOnce),
        (b"g", QoS::AtLeastOnce),
    ];

    let manager = SessionManager::new_with_limits(Some(BATCH_QUEUE_CAP));
    let (push_session, _) = manager.get_or_create("tc60-mixed-push", false);

    for (payload, qos) in items {
        assert!(push_session.push_offline_with_limit(
            make_queued_static("queue/mixed", qos, payload),
            Some(BATCH_QUEUE_CAP),
        ));
    }
    assert_eq!(push_session.offline_len(), items.len());

    let drained_push = push_session.drain_offline();
    let observed_push: Vec<(&[u8], QoS)> = drained_push
        .iter()
        .map(|msg| (msg.payload.as_ref(), msg.qos))
        .collect();
    assert_eq!(observed_push, items);
    assert!(drained_push.iter().all(|msg| msg.publish_at_ms.is_some()));
    assert_eq!(push_session.offline_len(), 0);
    assert!(push_session.drain_offline().is_empty());

    let (batch_session, _) = manager.get_or_create("tc60-mixed-batch", false);
    let batch: Vec<QueuedMessage> = items
        .iter()
        .map(|(payload, qos)| make_queued_static("queue/mixed-batch", *qos, payload))
        .collect();
    let dropped = batch_session.push_restored_with_limit(batch, Some(BATCH_QUEUE_CAP));
    assert_eq!(dropped, 0);
    assert_eq!(batch_session.offline_len(), items.len());

    let drained_batch = batch_session.drain_offline();
    let observed_batch: Vec<(&[u8], QoS)> = drained_batch
        .iter()
        .map(|msg| (msg.payload.as_ref(), msg.qos))
        .collect();
    assert_eq!(observed_batch, items);
    assert!(drained_batch.iter().all(|msg| msg.publish_at_ms.is_none()));
    assert_eq!(batch_session.offline_len(), 0);
}

/// Checks exact FIFO ordering across 200 generated mixed-QoS sequences.
#[test]
fn tc_060_generated_mixed_qos_sequences_preserve_fifo_order() {
    let mut rng = PRNG_INITIAL_SEED;
    let manager = SessionManager::new_with_limits(Some(GENERATED_QUEUE_CAP));

    for trial in 0..GENERATED_TRIAL_COUNT {
        let entries = build_trial_entries(trial, &mut rng);
        let client_id = format!("tc60-seq-{trial}");
        let (session, resumed) = manager.get_or_create(&client_id, false);
        assert!(!resumed);

        match trial % ENQUEUE_PATH_COUNT {
            0 => {
                for (value, qos) in &entries {
                    assert!(session.push_offline_with_limit(
                        make_queued_bytes("queue/seq", *qos, value.to_be_bytes().to_vec()),
                        Some(GENERATED_QUEUE_CAP),
                    ));
                }
            }
            1 => {
                let batch: Vec<QueuedMessage> = entries
                    .iter()
                    .map(|(value, qos)| {
                        make_queued_bytes("queue/seq", *qos, value.to_be_bytes().to_vec())
                    })
                    .collect();
                let dropped = session.push_restored_with_limit(batch, Some(GENERATED_QUEUE_CAP));
                assert_eq!(dropped, 0);
            }
            _ => {
                for (value, qos) in &entries {
                    assert!(manager.queue_offline(
                        &client_id,
                        make_queued_bytes("queue/seq", *qos, value.to_be_bytes().to_vec()),
                    ));
                }
            }
        }

        assert_eq!(session.offline_len(), entries.len());
        assert_eq!(session.has_pending_replay_or_offline(), !entries.is_empty());

        let drained = session.drain_offline();
        assert_eq!(drained.len(), entries.len());

        let observed: Vec<(i32, QoS)> = drained
            .iter()
            .map(|msg| {
                let bytes: [u8; 4] = match msg.payload.as_ref().try_into() {
                    Ok(arr) => arr,
                    Err(_) => panic!("expected 4-byte payload in trial {trial}"),
                };
                (i32::from_be_bytes(bytes), msg.qos)
            })
            .collect();
        assert_eq!(observed, entries, "trial {trial} must preserve FIFO order");
        assert_eq!(session.offline_len(), 0);
        assert!(!session.has_pending_replay_or_offline());
    }
}

/// Checks that a new offline queue starts empty and turns non-empty after one push.
#[test]
fn tc_060_new_offline_queue_is_empty_and_non_empty_after_push() {
    let direct = Session::new(
        SessionId(SESSION_ID_EMPTY_CHECK),
        "tc60-empty-direct".to_string(),
        false,
    );
    assert_eq!(direct.offline_len(), 0);
    assert!(!direct.has_pending_replay_or_offline());
    assert!(direct.drain_offline().is_empty());

    assert!(direct.push_offline(make_queued_static("queue/single", QoS::AtLeastOnce, b"a")));
    assert_eq!(direct.offline_len(), 1);
    assert!(direct.has_pending_replay_or_offline());

    let drained = direct.drain_offline();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].topic.as_str(), "queue/single");
    assert_eq!(drained[0].qos, QoS::AtLeastOnce);
    assert_eq!(drained[0].payload.as_ref(), b"a");
    assert!(drained[0].publish_at_ms.is_some());
    assert_eq!(direct.offline_len(), 0);
    assert!(!direct.has_pending_replay_or_offline());
    assert!(direct.drain_offline().is_empty());

    let manager = SessionManager::new();
    let (managed, resumed) = manager.get_or_create("tc60-empty-managed", false);
    assert!(!resumed);
    assert_eq!(managed.offline_len(), 0);
    assert!(!managed.has_pending_replay_or_offline());

    assert!(manager.queue_offline(
        "tc60-empty-managed",
        make_queued_static("queue/managed", QoS::AtMostOnce, b"a"),
    ));
    assert_eq!(managed.offline_len(), 1);
    assert!(managed.has_pending_replay_or_offline());

    let managed_drained = managed.drain_offline();
    assert_eq!(managed_drained.len(), 1);
    assert_eq!(managed_drained[0].payload.as_ref(), b"a");
    assert_eq!(managed_drained[0].qos, QoS::AtMostOnce);
    assert_eq!(managed.offline_len(), 0);
    assert!(!managed.has_pending_replay_or_offline());
}

/// Checks FIFO dequeue of mixed QoS 1 and QoS 0 entries until empty.
#[test]
fn tc_060_same_priority_mixed_qos_dequeues_fifo_until_empty() {
    let manager = SessionManager::new();
    let (step_session, _) = manager.get_or_create("tc60-fifo-step", false);

    let dropped = step_session.push_restored_with_limit(
        vec![
            make_queued_static("queue/out", QoS::AtLeastOnce, b"a"),
            make_queued_static("queue/out", QoS::AtMostOnce, b"b"),
        ],
        Some(SMALL_QUEUE_CAP),
    );
    assert_eq!(dropped, 0);
    assert_eq!(step_session.offline_len(), 2);

    let mut first_batch = step_session.take_offline_retained();
    assert_eq!(first_batch.len(), 2);
    let first = first_batch.remove(0);
    assert_eq!(first.payload.as_ref(), b"a");
    assert_eq!(first.qos, QoS::AtLeastOnce);

    step_session.confirm_offline_consumed(first_batch);
    assert_eq!(step_session.offline_len(), 1);
    assert!(step_session.has_pending_replay_or_offline());

    let second_batch = step_session.take_offline_retained();
    assert_eq!(second_batch.len(), 1);
    assert_eq!(second_batch[0].payload.as_ref(), b"b");
    assert_eq!(second_batch[0].qos, QoS::AtMostOnce);

    step_session.confirm_offline_consumed(Vec::new());
    assert_eq!(step_session.offline_len(), 0);
    assert!(!step_session.has_pending_replay_or_offline());
    assert!(step_session.take_offline_retained().is_empty());

    let (drain_session, _) = manager.get_or_create("tc60-fifo-drain", false);
    assert!(drain_session.push_offline(make_queued_static("queue/out", QoS::AtLeastOnce, b"a")));
    assert!(drain_session.push_offline(make_queued_static("queue/out", QoS::AtMostOnce, b"b")));
    assert_eq!(drain_session.offline_len(), 2);

    let drained = drain_session.drain_offline();
    let observed: Vec<(&[u8], QoS)> = drained
        .iter()
        .map(|msg| (msg.payload.as_ref(), msg.qos))
        .collect();
    assert_eq!(
        observed,
        vec![
            (b"a".as_slice(), QoS::AtLeastOnce),
            (b"b".as_slice(), QoS::AtMostOnce),
        ]
    );
    assert_eq!(drain_session.offline_len(), 0);
    assert!(!drain_session.has_pending_replay_or_offline());
    assert!(drain_session.drain_offline().is_empty());
}
