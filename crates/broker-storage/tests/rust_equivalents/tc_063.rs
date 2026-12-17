//! Integration tests for durable stream open, append, iteration, ordering, and restart behaviour.

use broker_protocol::{QoS, Topic};
use broker_storage::{
    now_ms, DurableStreamStore, FsyncPolicy, StorageError, StreamConfig, StreamRecord,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Zero segment roll threshold rejected when opening a durable stream store.
const ZERO_SEGMENT_BYTES: u64 = 0;
/// Non-default segment roll threshold verifying custom configuration storage on reopen.
const CUSTOM_SEGMENT_MAX_BYTES: u64 = 4_096;
/// Small non-default segment threshold forcing multiple segment rolls during batch writes.
const ROLL_SEGMENT_MAX_BYTES: u64 = 256;
/// Minimum on-disk segment files proving that batch appends cross a segment roll.
const MIN_ROLLED_SEGMENTS: usize = 2;
/// Fixed event-time anchor in milliseconds for deterministic timestamp seeks.
const BASE_TIMESTAMP_MS: u64 = 1_745_000_100_000;
/// Monotonic millisecond step between consecutive explicit stream timestamps.
const TIMESTAMP_STEP_MS: u64 = 1_000;
/// Half-step millisecond offset probing timestamp seeks between two adjacent records.
const MIDPOINT_OFFSET_MS: u64 = 500;
/// Offset past the final written timestamp verifying empty timestamp seek results.
const PAST_TIMESTAMP_MARGIN_MS: u64 = 50_000;
/// Wall-clock skew tolerance in milliseconds around default wall-clock appends.
const CLOCK_SKEW_TOLERANCE_MS: u64 = 1_000;
/// Initial sequence offset assigned to the first record of every topic partition.
const ZERO_OFFSET: u64 = 0;
/// Sequence offset outside any populated partition for not-found and empty-seek checks.
const MISSING_OFFSET: u64 = 99;
/// Small page size exercising multi-page offset and timestamp iteration.
const PAGE_LIMIT: usize = 2;
/// Hard bound on paginated replay iterations so loops always terminate.
const MAX_ITERATION_PAGES: usize = 8;
/// Zero limit verifying empty replay results without error.
const ZERO_LIMIT: usize = 0;
/// Record limit exceeding all test partition sizes for full-partition reads.
const ALL_RECORDS_LIMIT: usize = 16;
/// Record index targeted by exact-match timestamp seeks.
const EXACT_SEEK_INDEX: u64 = 3;
/// Number of records read before restart to establish a mid-stream resume cursor.
const RESTART_PRE_PAGE: usize = 2;
/// First surviving offset after retention purge removes the initial two records.
const PURGE_KEEP_START_INDEX: u64 = 2;
/// Expected next offset allocated after six total records and a retention purge restart.
const POST_PURGE_NEXT_OFFSET: u64 = 6;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Scoped temporary directory that deletes its test files on drop.
struct TempStoreDir {
    path: PathBuf,
}

impl TempStoreDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "indra-tc063-{label}-{}-{seq}-{}",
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

#[track_caller]
fn must_ok<T, E: Debug>(result: std::result::Result<T, E>, context: &str) -> T {
    match result {
        Ok(value) => value,
        Err(err) => panic!("{context}: {err:?}"),
    }
}

fn parse_topic(raw: &str) -> Topic {
    must_ok(Topic::new(raw), raw)
}

fn build_headers(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    let mut headers = HashMap::with_capacity(pairs.len());
    for &(key, value) in pairs {
        headers.insert(key.to_string(), value.to_string());
    }
    headers
}

fn count_segment_files(root: &Path) -> usize {
    let mut count = 0usize;
    for entry_res in must_ok(std::fs::read_dir(root), "read stream root dir") {
        let entry = must_ok(entry_res, "read stream root entry");
        if !entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        for sub_res in must_ok(std::fs::read_dir(entry.path()), "read partition dir") {
            let sub = must_ok(sub_res, "read partition file entry");
            if sub.file_name().to_string_lossy().ends_with(".log") {
                count += 1;
            }
        }
    }
    count
}

#[test]
fn tc_063_open_reopen_durable_stream_preserves_state_and_rejects_zero_segment() {
    let dir = TempStoreDir::new("open-reopen");
    let topic_str = "plant/boiler/pressure";

    // Ephemeral store reports non-persistent metadata and drops cleanly.
    let ephemeral = DurableStreamStore::new();
    assert!(!ephemeral.is_persistent());
    assert_eq!(ephemeral.dir(), None);
    assert_eq!(ephemeral.config(), StreamConfig::default());
    let ephemeral_offset = must_ok(
        ephemeral.append_with_timestamp(
            parse_topic(topic_str),
            QoS::AtLeastOnce,
            Bytes::from_static(b"ephemeral-check"),
            build_headers(&[("mode", "memory")]),
            BASE_TIMESTAMP_MS,
        ),
        "append to ephemeral store",
    );
    assert_eq!(ephemeral_offset, ZERO_OFFSET);
    assert_eq!(ephemeral.stream_len(topic_str), 1);
    drop(ephemeral);

    // Zero segment threshold fails closed before creating store state.
    let zero_cfg = StreamConfig::default().with_segment_max_bytes(ZERO_SEGMENT_BYTES);
    match DurableStreamStore::open_with_config(dir.path(), zero_cfg) {
        Err(StorageError::Engine(msg)) => {
            assert_eq!(msg, "segment_max_bytes must be non-zero");
        }
        other => panic!("expected Engine error for zero segment size, got {other:?}"),
    }

    // Durable open initializes directory metadata and empty partition counters.
    let store = must_ok(DurableStreamStore::open(dir.path()), "open durable store");
    assert!(store.is_persistent());
    assert_eq!(store.dir(), Some(dir.path()));
    assert_eq!(store.config(), StreamConfig::default());
    assert_eq!(store.stream_len(topic_str), 0);
    assert_eq!(store.earliest_offset(topic_str), None);
    assert_eq!(store.latest_offset(topic_str), None);
    assert_eq!(count_segment_files(dir.path()), 0);

    // Reopening the same empty directory is idempotent.
    let second_open = must_ok(
        DurableStreamStore::open(dir.path()),
        "idempotent open on empty dir",
    );
    assert!(second_open.is_persistent());
    assert_eq!(second_open.dir(), Some(dir.path()));
    assert_eq!(second_open.stream_len(topic_str), 0);
    drop(second_open);

    // Persist one record, drop the handle, and reopen with custom settings.
    let expected_headers = build_headers(&[("origin", "boiler-a"), ("unit", "kpa")]);
    let written_offset = must_ok(
        store.append_with_timestamp(
            parse_topic(topic_str),
            QoS::ExactlyOnce,
            Bytes::from_static(b"pressure-104kpa"),
            expected_headers.clone(),
            BASE_TIMESTAMP_MS,
        ),
        "append durable record",
    );
    assert_eq!(written_offset, ZERO_OFFSET);
    assert_eq!(count_segment_files(dir.path()), 1);
    drop(store);

    let custom_cfg = StreamConfig::default()
        .with_segment_max_bytes(CUSTOM_SEGMENT_MAX_BYTES)
        .with_fsync(FsyncPolicy::NoSync);
    let reopened = must_ok(
        DurableStreamStore::open_with_config(dir.path(), custom_cfg),
        "reopen with custom config",
    );
    assert!(reopened.is_persistent());
    assert_eq!(reopened.dir(), Some(dir.path()));
    assert_eq!(reopened.config(), custom_cfg);
    assert_eq!(reopened.stream_len(topic_str), 1);
    assert_eq!(reopened.earliest_offset(topic_str), Some(ZERO_OFFSET));
    assert_eq!(reopened.latest_offset(topic_str), Some(ZERO_OFFSET));

    let recovered = must_ok(reopened.get(topic_str, ZERO_OFFSET), "get recovered record");
    assert_eq!(
        recovered,
        StreamRecord {
            offset: ZERO_OFFSET,
            timestamp_ms: BASE_TIMESTAMP_MS,
            topic: parse_topic(topic_str),
            qos: QoS::ExactlyOnce,
            payload: Bytes::from_static(b"pressure-104kpa"),
            headers: expected_headers,
        }
    );
}

#[test]
fn tc_063_durable_store_append_every_write_and_nosync_persists_records() {
    let sync_dir = TempStoreDir::new("store-every-write");
    let sync_topic = "plant/valve/state";

    let store = must_ok(
        DurableStreamStore::open(sync_dir.path()),
        "open EveryWrite store",
    );
    assert_eq!(store.config().fsync, FsyncPolicy::EveryWrite);

    let before_ms = now_ms();
    let headers_a = build_headers(&[("zone", "north"), ("unit", "bar")]);
    let off0 = must_ok(
        store.append(
            parse_topic(sync_topic),
            QoS::AtLeastOnce,
            Bytes::from_static(b"valve-open"),
            headers_a.clone(),
        ),
        "wall-clock append",
    );
    let after_ms = now_ms();
    assert_eq!(off0, ZERO_OFFSET);

    let rec0 = must_ok(store.get(sync_topic, ZERO_OFFSET), "get offset 0");
    assert_eq!(rec0.offset, ZERO_OFFSET);
    assert_eq!(rec0.topic.as_str(), sync_topic);
    assert_eq!(rec0.qos, QoS::AtLeastOnce);
    assert_eq!(rec0.payload, Bytes::from_static(b"valve-open"));
    assert_eq!(rec0.headers, headers_a);
    assert!(rec0.timestamp_ms > 0);
    let min_ms = before_ms.saturating_sub(CLOCK_SKEW_TOLERANCE_MS);
    let max_ms = after_ms.saturating_add(CLOCK_SKEW_TOLERANCE_MS);
    assert!(
        (min_ms..=max_ms).contains(&rec0.timestamp_ms),
        "wall-clock timestamp {} outside [{min_ms}, {max_ms}]",
        rec0.timestamp_ms
    );

    let ts1 = rec0.timestamp_ms.saturating_add(TIMESTAMP_STEP_MS);
    let headers_b = build_headers(&[("zone", "south")]);
    let off1 = must_ok(
        store.append_with_timestamp(
            parse_topic(sync_topic),
            QoS::ExactlyOnce,
            Bytes::from_static(b"valve-closed"),
            headers_b.clone(),
            ts1,
        ),
        "explicit-timestamp append",
    );
    assert_eq!(off1, 1);
    assert_eq!(store.stream_len(sync_topic), 2);
    assert_eq!(store.earliest_offset(sync_topic), Some(ZERO_OFFSET));
    assert_eq!(store.latest_offset(sync_topic), Some(1));

    match store.get(sync_topic, MISSING_OFFSET) {
        Err(StorageError::NotFound(got)) => assert_eq!(got, MISSING_OFFSET),
        other => panic!("expected NotFound({}), got {other:?}", MISSING_OFFSET),
    }
    match store.get("plant/valve/absent", ZERO_OFFSET) {
        Err(StorageError::NotFound(got)) => assert_eq!(got, ZERO_OFFSET),
        other => panic!(
            "expected NotFound({}) for absent topic, got {other:?}",
            ZERO_OFFSET
        ),
    }
    drop(store);

    let reopened_sync = must_ok(
        DurableStreamStore::open(sync_dir.path()),
        "reopen EveryWrite store",
    );
    assert_eq!(reopened_sync.stream_len(sync_topic), 2);
    assert_eq!(
        must_ok(
            reopened_sync.get(sync_topic, ZERO_OFFSET),
            "read persisted offset 0"
        ),
        rec0
    );
    assert_eq!(
        must_ok(reopened_sync.get(sync_topic, 1), "read persisted offset 1"),
        StreamRecord {
            offset: 1,
            timestamp_ms: ts1,
            topic: parse_topic(sync_topic),
            qos: QoS::ExactlyOnce,
            payload: Bytes::from_static(b"valve-closed"),
            headers: headers_b,
        }
    );
    drop(reopened_sync);

    // Repeat write and reopen under FsyncPolicy::NoSync.
    let nosync_dir = TempStoreDir::new("store-nosync");
    let nosync_topic = "plant/pump/rpm";
    let nosync_cfg = StreamConfig::default().with_fsync(FsyncPolicy::NoSync);
    let nosync_store = must_ok(
        DurableStreamStore::open_with_config(nosync_dir.path(), nosync_cfg),
        "open NoSync store",
    );
    assert_eq!(nosync_store.config().fsync, FsyncPolicy::NoSync);

    let nosync_headers_0 = build_headers(&[("pump", "a")]);
    let nosync_headers_1 = build_headers(&[("pump", "b")]);
    let ns_off0 = must_ok(
        nosync_store.append_with_timestamp(
            parse_topic(nosync_topic),
            QoS::AtMostOnce,
            Bytes::from_static(b"rpm-1450"),
            nosync_headers_0.clone(),
            BASE_TIMESTAMP_MS,
        ),
        "NoSync append 0",
    );
    let ns_off1 = must_ok(
        nosync_store.append_with_timestamp(
            parse_topic(nosync_topic),
            QoS::AtLeastOnce,
            Bytes::from_static(b"rpm-1520"),
            nosync_headers_1.clone(),
            BASE_TIMESTAMP_MS + TIMESTAMP_STEP_MS,
        ),
        "NoSync append 1",
    );
    assert_eq!(ns_off0, ZERO_OFFSET);
    assert_eq!(ns_off1, 1);
    drop(nosync_store);

    let reopened_nosync = must_ok(
        DurableStreamStore::open_with_config(nosync_dir.path(), nosync_cfg),
        "reopen NoSync store",
    );
    assert_eq!(reopened_nosync.stream_len(nosync_topic), 2);
    assert_eq!(
        must_ok(
            reopened_nosync.get(nosync_topic, ZERO_OFFSET),
            "read NoSync offset 0"
        ),
        StreamRecord {
            offset: ZERO_OFFSET,
            timestamp_ms: BASE_TIMESTAMP_MS,
            topic: parse_topic(nosync_topic),
            qos: QoS::AtMostOnce,
            payload: Bytes::from_static(b"rpm-1450"),
            headers: nosync_headers_0,
        }
    );
    assert_eq!(
        must_ok(reopened_nosync.get(nosync_topic, 1), "read NoSync offset 1"),
        StreamRecord {
            offset: 1,
            timestamp_ms: BASE_TIMESTAMP_MS + TIMESTAMP_STEP_MS,
            topic: parse_topic(nosync_topic),
            qos: QoS::AtLeastOnce,
            payload: Bytes::from_static(b"rpm-1520"),
            headers: nosync_headers_1,
        }
    );
}

#[test]
fn tc_063_durable_stream_iterates_by_offset_and_timestamp_in_pages() {
    let dir = TempStoreDir::new("iterate-pages");
    let primary_topic = "fleet/bus/telemetry";
    let secondary_topic = "fleet/rail/telemetry";
    let store = must_ok(DurableStreamStore::open(dir.path()), "open durable store");

    let items: [(QoS, &'static str, &'static str); 5] = [
        (QoS::AtMostOnce, "frame-alpha", "alpha"),
        (QoS::AtLeastOnce, "frame-beta", "beta"),
        (QoS::ExactlyOnce, "frame-gamma", "gamma"),
        (QoS::AtLeastOnce, "frame-delta", "delta"),
        (QoS::AtMostOnce, "frame-epsilon", "epsilon"),
    ];
    for (idx, &(qos, payload, tag)) in items.iter().enumerate() {
        let ts = BASE_TIMESTAMP_MS + (idx as u64) * TIMESTAMP_STEP_MS;
        let offset = must_ok(
            store.append_with_timestamp(
                parse_topic(primary_topic),
                qos,
                Bytes::from_static(payload.as_bytes()),
                build_headers(&[("tag", tag)]),
                ts,
            ),
            "append primary item",
        );
        assert_eq!(offset, idx as u64);
    }

    let secondary_payloads: [&'static str; 2] = ["rail-north", "rail-south"];
    for (idx, &payload) in secondary_payloads.iter().enumerate() {
        let offset = must_ok(
            store.append_with_timestamp(
                parse_topic(secondary_topic),
                QoS::AtLeastOnce,
                Bytes::from_static(payload.as_bytes()),
                HashMap::new(),
                BASE_TIMESTAMP_MS + (idx as u64) * TIMESTAMP_STEP_MS,
            ),
            "append secondary item",
        );
        assert_eq!(offset, idx as u64);
    }

    // Iterate primary topic in bounded pages until exhaustion.
    let mut cursor = ZERO_OFFSET;
    let mut page_sizes = Vec::new();
    let mut collected = Vec::new();
    for _ in 0..MAX_ITERATION_PAGES {
        let page = must_ok(
            store.seek_offset(primary_topic, cursor, PAGE_LIMIT),
            "seek_offset page",
        );
        if page.is_empty() {
            break;
        }
        page_sizes.push(page.len());
        let Some(last) = page.last() else {
            panic!("non-empty page must contain a final record");
        };
        cursor = last.offset + 1;
        collected.extend(page);
    }
    assert_eq!(page_sizes, [PAGE_LIMIT, PAGE_LIMIT, 1]);
    assert_eq!(collected.len(), items.len());
    for (idx, (record, &(qos, payload, tag))) in collected.iter().zip(items.iter()).enumerate() {
        assert_eq!(record.offset, idx as u64);
        assert_eq!(
            record.timestamp_ms,
            BASE_TIMESTAMP_MS + (idx as u64) * TIMESTAMP_STEP_MS
        );
        assert_eq!(record.topic.as_str(), primary_topic);
        assert_eq!(record.qos, qos);
        assert_eq!(record.payload, Bytes::from_static(payload.as_bytes()));
        assert_eq!(record.headers.get("tag").map(String::as_str), Some(tag));
    }

    // Verify zero limit, past-end offset, and absent topic return empty slices.
    assert!(must_ok(
        store.seek_offset(primary_topic, ZERO_OFFSET, ZERO_LIMIT),
        "seek_offset zero limit",
    )
    .is_empty());
    assert!(must_ok(
        store.seek_offset(primary_topic, MISSING_OFFSET, PAGE_LIMIT),
        "seek_offset past end",
    )
    .is_empty());
    assert!(must_ok(
        store.seek_offset("fleet/absent/topic", ZERO_OFFSET, PAGE_LIMIT),
        "seek_offset absent topic",
    )
    .is_empty());

    // Verify timestamp seeks from zero, between records, exact match, past end, and absent topic.
    let from_zero = must_ok(
        store.seek_timestamp(primary_topic, ZERO_OFFSET, ALL_RECORDS_LIMIT),
        "seek_timestamp from zero",
    );
    assert_eq!(from_zero, collected);

    let mid_ts = BASE_TIMESTAMP_MS + TIMESTAMP_STEP_MS + MIDPOINT_OFFSET_MS;
    let mid_page = must_ok(
        store.seek_timestamp(primary_topic, mid_ts, PAGE_LIMIT),
        "seek_timestamp midpoint",
    );
    assert_eq!(mid_page.len(), PAGE_LIMIT);
    assert_eq!(mid_page[0], collected[2]);
    assert_eq!(mid_page[1], collected[3]);

    let exact_ts = BASE_TIMESTAMP_MS + EXACT_SEEK_INDEX * TIMESTAMP_STEP_MS;
    let exact_tail = must_ok(
        store.seek_timestamp(primary_topic, exact_ts, ALL_RECORDS_LIMIT),
        "seek_timestamp exact match",
    );
    assert_eq!(exact_tail.len(), 2);
    assert_eq!(exact_tail[0], collected[3]);
    assert_eq!(exact_tail[1], collected[4]);

    assert!(must_ok(
        store.seek_timestamp(
            primary_topic,
            BASE_TIMESTAMP_MS + PAST_TIMESTAMP_MARGIN_MS,
            PAGE_LIMIT,
        ),
        "seek_timestamp past end",
    )
    .is_empty());
    assert!(must_ok(
        store.seek_timestamp("fleet/absent/topic", ZERO_OFFSET, PAGE_LIMIT),
        "seek_timestamp absent topic",
    )
    .is_empty());

    // Secondary topic partition stays isolated from primary topic records.
    let secondary_records = must_ok(
        store.seek_offset(secondary_topic, ZERO_OFFSET, ALL_RECORDS_LIMIT),
        "seek_offset secondary topic",
    );
    assert_eq!(secondary_records.len(), secondary_payloads.len());
    assert_eq!(
        secondary_records[0].payload,
        Bytes::from_static(secondary_payloads[0].as_bytes())
    );
    assert_eq!(
        secondary_records[1].payload,
        Bytes::from_static(secondary_payloads[1].as_bytes())
    );
}

#[test]
fn tc_063_consecutive_append_batches_preserve_order_across_roll_and_reopen() {
    let dir = TempStoreDir::new("batch-ordering");
    let topic_str = "grid/substation/events";
    let roll_cfg = StreamConfig::default().with_segment_max_bytes(ROLL_SEGMENT_MAX_BYTES);
    let store = must_ok(
        DurableStreamStore::open_with_config(dir.path(), roll_cfg),
        "open rolling stream store",
    );

    let batches: [&[&'static str]; 4] = [
        &["batch-1-item-0", "batch-1-item-1", "batch-1-item-2"],
        &["batch-2-item-3", "batch-2-item-4"],
        &["batch-3-item-5", "batch-3-item-6"],
        &["batch-4-item-7"],
    ];
    let mut expected_payloads: Vec<&'static str> = Vec::new();
    for batch in batches {
        for &payload in batch {
            let expected_offset = expected_payloads.len() as u64;
            let ts = BASE_TIMESTAMP_MS + expected_offset * TIMESTAMP_STEP_MS;
            let assigned = must_ok(
                store.append_with_timestamp(
                    parse_topic(topic_str),
                    QoS::AtLeastOnce,
                    Bytes::from_static(payload.as_bytes()),
                    HashMap::new(),
                    ts,
                ),
                "append batch record",
            );
            assert_eq!(assigned, expected_offset);
            expected_payloads.push(payload);
        }
    }

    assert!(
        count_segment_files(dir.path()) >= MIN_ROLLED_SEGMENTS,
        "expected segment roll across consecutive batches"
    );
    let total = expected_payloads.len() as u64;
    assert_eq!(store.stream_len(topic_str), total);
    assert_eq!(store.earliest_offset(topic_str), Some(ZERO_OFFSET));
    assert_eq!(store.latest_offset(topic_str), Some(total - 1));

    let by_offset = must_ok(
        store.seek_offset(topic_str, ZERO_OFFSET, ALL_RECORDS_LIMIT),
        "seek_offset ordered batch",
    );
    let by_timestamp = must_ok(
        store.seek_timestamp(topic_str, BASE_TIMESTAMP_MS, ALL_RECORDS_LIMIT),
        "seek_timestamp ordered batch",
    );
    assert_eq!(by_offset.len(), expected_payloads.len());
    assert_eq!(by_offset, by_timestamp);
    for (idx, (record, &expected)) in by_offset.iter().zip(expected_payloads.iter()).enumerate() {
        assert_eq!(record.offset, idx as u64);
        assert_eq!(
            record.timestamp_ms,
            BASE_TIMESTAMP_MS + (idx as u64) * TIMESTAMP_STEP_MS
        );
        assert_eq!(record.payload, Bytes::from_static(expected.as_bytes()));
    }

    // Reopen from disk and verify file recovery keeps exact batch order and next offset.
    drop(store);
    let reopened = must_ok(
        DurableStreamStore::open_with_config(dir.path(), roll_cfg),
        "reopen rolling stream store",
    );
    assert_eq!(reopened.stream_len(topic_str), total);
    assert_eq!(reopened.earliest_offset(topic_str), Some(ZERO_OFFSET));
    assert_eq!(reopened.latest_offset(topic_str), Some(total - 1));
    assert_eq!(
        must_ok(
            reopened.seek_offset(topic_str, ZERO_OFFSET, ALL_RECORDS_LIMIT),
            "seek_offset after reopen",
        ),
        by_offset
    );

    let post_reopen_offset = must_ok(
        reopened.append_with_timestamp(
            parse_topic(topic_str),
            QoS::AtLeastOnce,
            Bytes::from_static(b"post-reopen-item-8"),
            HashMap::new(),
            BASE_TIMESTAMP_MS + total * TIMESTAMP_STEP_MS,
        ),
        "append after reopen",
    );
    assert_eq!(post_reopen_offset, total);
    let latest_record = must_ok(reopened.get(topic_str, total), "get post-reopen record");
    assert_eq!(
        latest_record.payload,
        Bytes::from_static(b"post-reopen-item-8")
    );
}

#[test]
fn tc_063_replay_cursor_resumes_after_store_restart() {
    let dir = TempStoreDir::new("restart-cursor");
    let topic_str = "coldroom/unit/reading";
    let store = must_ok(
        DurableStreamStore::open(dir.path()),
        "open store before restart",
    );

    let initial_payloads: [&'static str; 4] =
        ["reading-00", "reading-01", "reading-02", "reading-03"];
    for (idx, &payload) in initial_payloads.iter().enumerate() {
        let offset = must_ok(
            store.append_with_timestamp(
                parse_topic(topic_str),
                QoS::AtLeastOnce,
                Bytes::from_static(payload.as_bytes()),
                build_headers(&[("stage", "pre-restart")]),
                BASE_TIMESTAMP_MS + (idx as u64) * TIMESTAMP_STEP_MS,
            ),
            "append initial item",
        );
        assert_eq!(offset, idx as u64);
    }

    // Consume first page before restart and capture offset and timestamp resume cursors.
    let first_page = must_ok(
        store.seek_offset(topic_str, ZERO_OFFSET, RESTART_PRE_PAGE),
        "pre-restart seek_offset",
    );
    assert_eq!(first_page.len(), RESTART_PRE_PAGE);
    assert_eq!(first_page[0].offset, ZERO_OFFSET);
    assert_eq!(
        first_page[0].payload,
        Bytes::from_static(initial_payloads[0].as_bytes())
    );
    assert_eq!(first_page[1].offset, 1);
    assert_eq!(
        first_page[1].payload,
        Bytes::from_static(initial_payloads[1].as_bytes())
    );

    let Some(last_seen) = first_page.last() else {
        panic!("pre-restart page must contain a last record");
    };
    let resume_offset = last_seen.offset + 1;
    let resume_ts_ms = last_seen.timestamp_ms + 1;

    // Restart the store and resume replay from both pre-restart cursors.
    drop(store);
    let reopened = must_ok(
        DurableStreamStore::open(dir.path()),
        "reopen store after restart",
    );
    let resumed_by_offset = must_ok(
        reopened.seek_offset(topic_str, resume_offset, ALL_RECORDS_LIMIT),
        "post-restart seek_offset",
    );
    assert_eq!(
        resumed_by_offset.len(),
        initial_payloads.len() - RESTART_PRE_PAGE
    );
    assert_eq!(resumed_by_offset[0].offset, resume_offset);
    assert_eq!(
        resumed_by_offset[0].payload,
        Bytes::from_static(initial_payloads[2].as_bytes())
    );
    assert_eq!(
        resumed_by_offset[0]
            .headers
            .get("stage")
            .map(String::as_str),
        Some("pre-restart")
    );
    assert_eq!(resumed_by_offset[1].offset, resume_offset + 1);
    assert_eq!(
        resumed_by_offset[1].payload,
        Bytes::from_static(initial_payloads[3].as_bytes())
    );

    let resumed_by_time = must_ok(
        reopened.seek_timestamp(topic_str, resume_ts_ms, ALL_RECORDS_LIMIT),
        "post-restart seek_timestamp",
    );
    assert_eq!(resumed_by_time, resumed_by_offset);

    // Append post-restart records and continue advancing the saved cursor.
    let Some(last_resumed) = resumed_by_offset.last() else {
        panic!("resumed page must contain a final record");
    };
    let post_cursor = last_resumed.offset + 1;
    let post_payloads: [&'static str; 2] = ["reading-04", "reading-05"];
    for (idx, &payload) in post_payloads.iter().enumerate() {
        let seq = post_cursor + idx as u64;
        let offset = must_ok(
            reopened.append_with_timestamp(
                parse_topic(topic_str),
                QoS::ExactlyOnce,
                Bytes::from_static(payload.as_bytes()),
                build_headers(&[("stage", "post-restart")]),
                BASE_TIMESTAMP_MS + seq * TIMESTAMP_STEP_MS,
            ),
            "post-restart append",
        );
        assert_eq!(offset, seq);
    }

    let post_page = must_ok(
        reopened.seek_offset(topic_str, post_cursor, ALL_RECORDS_LIMIT),
        "seek_offset post-restart records",
    );
    assert_eq!(post_page.len(), post_payloads.len());
    assert_eq!(post_page[0].offset, post_cursor);
    assert_eq!(
        post_page[0].payload,
        Bytes::from_static(post_payloads[0].as_bytes())
    );
    assert_eq!(
        post_page[0].headers.get("stage").map(String::as_str),
        Some("post-restart")
    );
    assert_eq!(post_page[1].offset, post_cursor + 1);
    assert_eq!(
        post_page[1].payload,
        Bytes::from_static(post_payloads[1].as_bytes())
    );

    // Purge first two records, restart again, and verify compacted cursor bounds and next offset.
    let purge_cutoff = BASE_TIMESTAMP_MS + PURGE_KEEP_START_INDEX * TIMESTAMP_STEP_MS;
    let purged = must_ok(
        reopened.purge_retention(topic_str, purge_cutoff),
        "purge_retention before second restart",
    );
    assert_eq!(purged, PURGE_KEEP_START_INDEX as usize);
    drop(reopened);

    let after_purge = must_ok(
        DurableStreamStore::open(dir.path()),
        "reopen after retention purge",
    );
    let surviving_expected = POST_PURGE_NEXT_OFFSET - PURGE_KEEP_START_INDEX;
    assert_eq!(after_purge.stream_len(topic_str), surviving_expected);
    assert_eq!(
        after_purge.earliest_offset(topic_str),
        Some(PURGE_KEEP_START_INDEX)
    );
    assert_eq!(
        after_purge.latest_offset(topic_str),
        Some(POST_PURGE_NEXT_OFFSET - 1)
    );
    match after_purge.get(topic_str, ZERO_OFFSET) {
        Err(StorageError::NotFound(got)) => assert_eq!(got, ZERO_OFFSET),
        other => panic!("expected purged offset 0 to return NotFound, got {other:?}"),
    }

    let surviving = must_ok(
        after_purge.seek_offset(topic_str, ZERO_OFFSET, ALL_RECORDS_LIMIT),
        "seek_offset after purge restart",
    );
    assert_eq!(surviving.len(), surviving_expected as usize);
    assert_eq!(surviving[0].offset, PURGE_KEEP_START_INDEX);
    assert_eq!(
        surviving.last().map(|rec| rec.offset),
        Some(POST_PURGE_NEXT_OFFSET - 1)
    );

    let next_after_purge = must_ok(
        after_purge.append_with_timestamp(
            parse_topic(topic_str),
            QoS::AtLeastOnce,
            Bytes::from_static(b"reading-06"),
            HashMap::new(),
            BASE_TIMESTAMP_MS + POST_PURGE_NEXT_OFFSET * TIMESTAMP_STEP_MS,
        ),
        "append after purge restart",
    );
    assert_eq!(next_after_purge, POST_PURGE_NEXT_OFFSET);
}
