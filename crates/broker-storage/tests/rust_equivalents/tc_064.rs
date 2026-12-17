//! Stream boundary seek and invalid data rejection tests for durable storage.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use broker_protocol::{ProtocolError, QoS, Topic};
use broker_storage::{DurableStreamStore, FsyncPolicy, StorageError, StreamConfig};
use bytes::Bytes;

/// Non-default segment roll limit for isolated test directories.
///
/// The default is 64 MiB; 4096 bytes avoids default masking in tests.
const TEST_SEGMENT_MAX_BYTES: u64 = 4096;

/// Single-record step limit for sequential replay assertions.
const STEP_LIMIT: usize = 1;

/// Two-record window limit for multi-record timestamp seek assertions.
const PAIR_LIMIT: usize = 2;

/// Non-zero event timestamp base in milliseconds since the Unix epoch.
const BASE_TS_MS: u64 = 1_745_000_100_000;

/// Second non-zero event timestamp base for multi-record boundary tests.
const SECOND_BASE_TS_MS: u64 = 1_745_000_200_000;

/// Step interval in milliseconds between adjacent test records.
const TS_STEP_MS: u64 = 500;

/// Out-of-range MQTT QoS byte used to verify frame validation.
const INVALID_QOS_BYTE: u8 = 3;

/// Fixed record header byte count: two u64, one u8, three u32 lengths.
const MIN_RAW_RECORD_BYTES: usize = 29;

/// Frame framing overhead in bytes: u32 length prefix plus u32 CRC-32 trailer.
const FRAME_OVERHEAD_BYTES: usize = 8;

/// Standard IEEE 802.3 CRC-32 initial accumulator value.
const CRC32_INIT: u32 = 0xFFFF_FFFF;

/// Standard IEEE 802.3 CRC-32 reversed polynomial.
const CRC32_POLY: u32 = 0xEDB8_8320;

/// Temporary directory guard that deletes its path on drop.
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    /// Allocate a unique path under the OS temporary directory.
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let slot = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "indramqtt-tc064-{label}-{}-{nanos}-{slot}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        Self { path }
    }

    /// Return the directory path.
    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Build a valid concrete topic or panic on unexpected error.
fn valid_topic(name: &str) -> Topic {
    let Ok(topic) = Topic::new(name) else {
        panic!("expected valid concrete topic: {name}");
    };
    topic
}

/// Build a non-empty header map with one key-value pair.
fn single_header(key: &str, value: &str) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert(key.to_string(), value.to_string());
    headers
}

/// Open a durable stream store with non-default test configuration.
fn open_test_store(dir: &Path) -> DurableStreamStore {
    let config = StreamConfig::default()
        .with_segment_max_bytes(TEST_SEGMENT_MAX_BYTES)
        .with_fsync(FsyncPolicy::NoSync);
    let Ok(store) = DurableStreamStore::open_with_config(dir, config) else {
        panic!("open durable stream store at {}", dir.display());
    };
    store
}

/// Compute IEEE 802.3 CRC-32 for a raw stream record buffer.
fn ieee_crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = CRC32_INIT;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            if crc & 1 == 1 {
                crc = (crc >> 1) ^ CRC32_POLY;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

/// Encode a topic string using the segment directory percent-encoding layout.
fn encode_topic_dir(topic: &str) -> String {
    let mut out = String::with_capacity(topic.len());
    for byte in topic.bytes() {
        if matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.'
        ) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Encode one framed stream record with optional CRC corruption.
fn build_raw_frame(
    offset: u64,
    timestamp_ms: u64,
    qos_byte: u8,
    topic: &[u8],
    payload: &[u8],
    corrupt_crc: bool,
) -> Vec<u8> {
    let mut rec = Vec::with_capacity(MIN_RAW_RECORD_BYTES + topic.len() + payload.len());
    rec.extend_from_slice(&offset.to_le_bytes());
    rec.extend_from_slice(&timestamp_ms.to_le_bytes());
    rec.push(qos_byte);
    rec.extend_from_slice(&(topic.len() as u32).to_le_bytes());
    rec.extend_from_slice(topic);
    rec.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    rec.extend_from_slice(payload);
    rec.extend_from_slice(&0u32.to_le_bytes());

    let mut crc = ieee_crc32(&rec);
    if corrupt_crc {
        crc ^= 1;
    }

    let mut frame = Vec::with_capacity(FRAME_OVERHEAD_BYTES + rec.len());
    frame.extend_from_slice(&(rec.len() as u32).to_le_bytes());
    frame.extend_from_slice(&rec);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame
}

/// Append raw bytes directly to a segment file on disk.
fn append_raw_bytes(path: &Path, bytes: &[u8]) {
    let Ok(mut file) = OpenOptions::new().append(true).open(path) else {
        panic!("open segment for raw append: {}", path.display());
    };
    if let Err(err) = file.write_all(bytes) {
        panic!("write raw frame bytes to {}: {err}", path.display());
    }
}

/// Read the byte length of an existing file on disk.
fn file_len(path: &Path) -> u64 {
    let Ok(meta) = fs::metadata(path) else {
        panic!("read metadata for {}", path.display());
    };
    meta.len()
}

/// Verify exact-timestamp seek and single-step replay on both test topics.
fn assert_exact_boundary_replay(
    store: &DurableStreamStore,
    topic_a: &str,
    topic_b: &str,
    ts_a0: u64,
    ts_a1: u64,
    ts_b1: u64,
    ts_b2: u64,
) {
    let Ok(a_first) = store.seek_timestamp(topic_a, ts_a0, STEP_LIMIT) else {
        panic!("seek topic_a at exact ts_a0");
    };
    assert_eq!(a_first.len(), 1);
    assert_eq!(a_first[0].offset, 0);
    assert_eq!(a_first[0].timestamp_ms, ts_a0);
    assert_eq!(a_first[0].topic.as_str(), topic_a);
    assert_eq!(a_first[0].qos, QoS::AtLeastOnce);
    assert_eq!(a_first[0].payload, Bytes::from_static(b"reading-first"));
    assert_eq!(
        a_first[0].headers.get("unit").map(String::as_str),
        Some("rpm")
    );

    let Ok(a_second) = store.seek_offset(topic_a, 1, STEP_LIMIT) else {
        panic!("seek topic_a at offset 1");
    };
    assert_eq!(a_second.len(), 1);
    assert_eq!(a_second[0].offset, 1);
    assert_eq!(a_second[0].timestamp_ms, ts_a1);
    assert_eq!(a_second[0].qos, QoS::ExactlyOnce);
    assert_eq!(a_second[0].payload, Bytes::from_static(b"reading-second"));
    assert_eq!(
        a_second[0].headers.get("unit").map(String::as_str),
        Some("rpm")
    );

    let Ok(a_end) = store.seek_offset(topic_a, 2, STEP_LIMIT) else {
        panic!("seek topic_a past end offset");
    };
    assert!(a_end.is_empty());

    let Ok(a_past_ts) = store.seek_timestamp(topic_a, ts_a1 + 1, STEP_LIMIT) else {
        panic!("seek topic_a past last timestamp");
    };
    assert!(a_past_ts.is_empty());

    let Ok(b_exact) = store.seek_timestamp(topic_b, ts_b1, STEP_LIMIT) else {
        panic!("seek topic_b at exact middle timestamp");
    };
    assert_eq!(b_exact.len(), 1);
    assert_eq!(b_exact[0].offset, 1);
    assert_eq!(b_exact[0].timestamp_ms, ts_b1);
    assert_eq!(b_exact[0].topic.as_str(), topic_b);
    assert_eq!(b_exact[0].qos, QoS::ExactlyOnce);
    assert_eq!(b_exact[0].payload, Bytes::from_static(b"pressure-target"));
    assert_eq!(
        b_exact[0].headers.get("zone").map(String::as_str),
        Some("north")
    );

    let Ok(b_mid) = store.seek_offset(topic_b, 1, STEP_LIMIT) else {
        panic!("seek topic_b at offset 1");
    };
    assert_eq!(b_mid.len(), 1);
    assert_eq!(b_mid[0].offset, 1);
    assert_eq!(b_mid[0].timestamp_ms, ts_b1);
    assert_eq!(b_mid[0].payload, Bytes::from_static(b"pressure-target"));

    let Ok(b_next) = store.seek_offset(topic_b, 2, STEP_LIMIT) else {
        panic!("seek topic_b at offset 2");
    };
    assert_eq!(b_next.len(), 1);
    assert_eq!(b_next[0].offset, 2);
    assert_eq!(b_next[0].timestamp_ms, ts_b2);
    assert_eq!(b_next[0].qos, QoS::AtLeastOnce);
    assert_eq!(b_next[0].payload, Bytes::from_static(b"pressure-after"));
    assert_eq!(
        b_next[0].headers.get("zone").map(String::as_str),
        Some("east")
    );

    let Ok(b_end) = store.seek_offset(topic_b, 3, STEP_LIMIT) else {
        panic!("seek topic_b past end offset");
    };
    assert!(b_end.is_empty());

    let Ok(b_pair) = store.seek_timestamp(topic_b, ts_b1, PAIR_LIMIT) else {
        panic!("seek topic_b pair from exact timestamp");
    };
    assert_eq!(b_pair.len(), 2);
    assert_eq!(b_pair[0].offset, 1);
    assert_eq!(b_pair[0].timestamp_ms, ts_b1);
    assert_eq!(b_pair[0].payload, Bytes::from_static(b"pressure-target"));
    assert_eq!(b_pair[1].offset, 2);
    assert_eq!(b_pair[1].timestamp_ms, ts_b2);
    assert_eq!(b_pair[1].payload, Bytes::from_static(b"pressure-after"));
}

#[test]
fn tc_064_seek_timestamp_exact_boundary_includes_matching_record() {
    let guard = TempDirGuard::new("exact-ts");
    let topic_a = "telemetry/turbine/rpm";
    let topic_b = "plant/boiler/pressure";
    let ts_a0 = BASE_TS_MS;
    let ts_a1 = BASE_TS_MS + TS_STEP_MS;
    let ts_b0 = SECOND_BASE_TS_MS;
    let ts_b1 = SECOND_BASE_TS_MS + TS_STEP_MS;
    let ts_b2 = SECOND_BASE_TS_MS + TS_STEP_MS * 2;

    let store = open_test_store(guard.path());
    assert!(store.is_persistent());

    let Ok(absent) = store.seek_timestamp(topic_a, ts_a0, STEP_LIMIT) else {
        panic!("seek absent topic");
    };
    assert!(absent.is_empty());

    let Ok(off_a0) = store.append_with_timestamp(
        valid_topic(topic_a),
        QoS::AtLeastOnce,
        Bytes::from_static(b"reading-first"),
        single_header("unit", "rpm"),
        ts_a0,
    ) else {
        panic!("append topic_a record 0");
    };
    assert_eq!(off_a0, 0);

    let Ok(off_a1) = store.append_with_timestamp(
        valid_topic(topic_a),
        QoS::ExactlyOnce,
        Bytes::from_static(b"reading-second"),
        single_header("unit", "rpm"),
        ts_a1,
    ) else {
        panic!("append topic_a record 1");
    };
    assert_eq!(off_a1, 1);

    let Ok(off_b0) = store.append_with_timestamp(
        valid_topic(topic_b),
        QoS::AtLeastOnce,
        Bytes::from_static(b"pressure-before"),
        single_header("zone", "west"),
        ts_b0,
    ) else {
        panic!("append topic_b record 0");
    };
    assert_eq!(off_b0, 0);

    let Ok(off_b1) = store.append_with_timestamp(
        valid_topic(topic_b),
        QoS::ExactlyOnce,
        Bytes::from_static(b"pressure-target"),
        single_header("zone", "north"),
        ts_b1,
    ) else {
        panic!("append topic_b record 1");
    };
    assert_eq!(off_b1, 1);

    let Ok(off_b2) = store.append_with_timestamp(
        valid_topic(topic_b),
        QoS::AtLeastOnce,
        Bytes::from_static(b"pressure-after"),
        single_header("zone", "east"),
        ts_b2,
    ) else {
        panic!("append topic_b record 2");
    };
    assert_eq!(off_b2, 2);

    assert_exact_boundary_replay(&store, topic_a, topic_b, ts_a0, ts_a1, ts_b1, ts_b2);

    drop(store);
    let reopened = open_test_store(guard.path());
    assert_eq!(reopened.stream_len(topic_a), 2);
    assert_eq!(reopened.stream_len(topic_b), 3);
    assert_exact_boundary_replay(&reopened, topic_a, topic_b, ts_a0, ts_a1, ts_b1, ts_b2);

    let ephemeral = DurableStreamStore::new();
    assert!(!ephemeral.is_persistent());
    let Ok(e0) = ephemeral.append_with_timestamp(
        valid_topic(topic_a),
        QoS::AtLeastOnce,
        Bytes::from_static(b"reading-first"),
        single_header("unit", "rpm"),
        ts_a0,
    ) else {
        panic!("append ephemeral topic_a record 0");
    };
    let Ok(e1) = ephemeral.append_with_timestamp(
        valid_topic(topic_a),
        QoS::ExactlyOnce,
        Bytes::from_static(b"reading-second"),
        single_header("unit", "rpm"),
        ts_a1,
    ) else {
        panic!("append ephemeral topic_a record 1");
    };
    let Ok(eb0) = ephemeral.append_with_timestamp(
        valid_topic(topic_b),
        QoS::AtLeastOnce,
        Bytes::from_static(b"pressure-before"),
        single_header("zone", "west"),
        ts_b0,
    ) else {
        panic!("append ephemeral topic_b record 0");
    };
    let Ok(eb1) = ephemeral.append_with_timestamp(
        valid_topic(topic_b),
        QoS::ExactlyOnce,
        Bytes::from_static(b"pressure-target"),
        single_header("zone", "north"),
        ts_b1,
    ) else {
        panic!("append ephemeral topic_b record 1");
    };
    let Ok(eb2) = ephemeral.append_with_timestamp(
        valid_topic(topic_b),
        QoS::AtLeastOnce,
        Bytes::from_static(b"pressure-after"),
        single_header("zone", "east"),
        ts_b2,
    ) else {
        panic!("append ephemeral topic_b record 2");
    };
    assert_eq!((e0, e1, eb0, eb1, eb2), (0, 1, 0, 1, 2));
    assert_exact_boundary_replay(&ephemeral, topic_a, topic_b, ts_a0, ts_a1, ts_b1, ts_b2);
}

#[test]
fn tc_064_invalid_topics_and_corrupt_frames_rejected_store_stays_operational() {
    match Topic::new("") {
        Err(ProtocolError::InvalidTopic(msg)) => assert_eq!(msg, "topic cannot be empty"),
        other => panic!("expected empty-topic error, got {other:?}"),
    }

    for wildcard in [
        "#",
        "telemetry/#",
        "plant/unit/#",
        "+",
        "telemetry/+/status",
        "+/alerts",
    ] {
        match Topic::new(wildcard) {
            Err(ProtocolError::InvalidTopic(msg)) => {
                assert_eq!(msg, "concrete topic cannot contain wildcards");
            }
            other => panic!("expected wildcard rejection for {wildcard}, got {other:?}"),
        }
    }

    let guard = TempDirGuard::new("invalid-data");
    let control_topic = "devices/meter/control";
    let qos_topic = "devices/meter/qos";
    let wild_hash_topic = "devices/meter/wildhash";
    let wild_plus_topic = "devices/meter/wildplus";
    let empty_topic = "devices/meter/emptytopic";
    let bad_crc_topic = "devices/meter/badcrc";
    let topics = [
        control_topic,
        qos_topic,
        wild_hash_topic,
        wild_plus_topic,
        empty_topic,
        bad_crc_topic,
    ];

    {
        let store = open_test_store(guard.path());
        for (idx, topic_name) in topics.iter().enumerate() {
            let Ok(offset) = store.append_with_timestamp(
                valid_topic(topic_name),
                QoS::AtLeastOnce,
                Bytes::from(format!("baseline-{idx}")),
                single_header("slot", &idx.to_string()),
                BASE_TS_MS + (idx as u64) * TS_STEP_MS,
            ) else {
                panic!("append baseline record for {topic_name}");
            };
            assert_eq!(offset, 0);
        }
    }

    let mut good_lens = HashMap::new();
    for topic_name in topics {
        let seg = guard
            .path()
            .join(encode_topic_dir(topic_name))
            .join("00000000.log");
        good_lens.insert(topic_name, file_len(&seg));
    }

    let manual_ts = SECOND_BASE_TS_MS;
    let control_seg = guard
        .path()
        .join(encode_topic_dir(control_topic))
        .join("00000000.log");
    append_raw_bytes(
        &control_seg,
        &build_raw_frame(
            1,
            manual_ts,
            u8::from(QoS::ExactlyOnce),
            control_topic.as_bytes(),
            b"manual-valid",
            false,
        ),
    );

    struct InvalidFrameCase<'a> {
        topic_name: &'a str,
        qos_byte: u8,
        frame_topic: &'a [u8],
        payload: &'a [u8],
        corrupt_crc: bool,
    }

    let invalid_cases = [
        InvalidFrameCase {
            topic_name: qos_topic,
            qos_byte: INVALID_QOS_BYTE,
            frame_topic: qos_topic.as_bytes(),
            payload: b"bad-qos",
            corrupt_crc: false,
        },
        InvalidFrameCase {
            topic_name: wild_hash_topic,
            qos_byte: u8::from(QoS::AtLeastOnce),
            frame_topic: b"devices/#",
            payload: b"bad-hash",
            corrupt_crc: false,
        },
        InvalidFrameCase {
            topic_name: wild_plus_topic,
            qos_byte: u8::from(QoS::AtLeastOnce),
            frame_topic: b"devices/+/reading",
            payload: b"bad-plus",
            corrupt_crc: false,
        },
        InvalidFrameCase {
            topic_name: empty_topic,
            qos_byte: u8::from(QoS::AtLeastOnce),
            frame_topic: b"",
            payload: b"bad-empty",
            corrupt_crc: false,
        },
        InvalidFrameCase {
            topic_name: bad_crc_topic,
            qos_byte: u8::from(QoS::AtLeastOnce),
            frame_topic: bad_crc_topic.as_bytes(),
            payload: b"bad-crc",
            corrupt_crc: true,
        },
    ];

    for case in invalid_cases {
        let seg = guard
            .path()
            .join(encode_topic_dir(case.topic_name))
            .join("00000000.log");
        let frame = build_raw_frame(
            1,
            manual_ts,
            case.qos_byte,
            case.frame_topic,
            case.payload,
            case.corrupt_crc,
        );
        append_raw_bytes(&seg, &frame);
    }

    let valid_seed_frame = build_raw_frame(
        0,
        manual_ts,
        u8::from(QoS::AtLeastOnce),
        b"devices/meter/seed",
        b"seed-payload",
        false,
    );
    for bad_dir in ["broken%ZZ", "bad%23topic", "bad%2F%2B%2Fleaf"] {
        let dir_path = guard.path().join(bad_dir);
        if let Err(err) = fs::create_dir_all(&dir_path) {
            panic!("create invalid topic directory {bad_dir}: {err}");
        }
        if let Err(err) = fs::write(dir_path.join("00000000.log"), &valid_seed_frame) {
            panic!("write seed segment in {bad_dir}: {err}");
        }
    }

    let recovered = open_test_store(guard.path());

    assert_eq!(recovered.stream_len(control_topic), 2);
    assert_eq!(recovered.latest_offset(control_topic), Some(1));
    let Ok(ctrl_rec) = recovered.get(control_topic, 1) else {
        panic!("read manually encoded valid frame from control topic");
    };
    assert_eq!(ctrl_rec.offset, 1);
    assert_eq!(ctrl_rec.timestamp_ms, manual_ts);
    assert_eq!(ctrl_rec.qos, QoS::ExactlyOnce);
    assert_eq!(ctrl_rec.payload, Bytes::from_static(b"manual-valid"));

    let rejected_topics = [
        (qos_topic, 1usize),
        (wild_hash_topic, 2usize),
        (wild_plus_topic, 3usize),
        (empty_topic, 4usize),
        (bad_crc_topic, 5usize),
    ];
    for (topic_name, idx) in rejected_topics {
        assert_eq!(recovered.stream_len(topic_name), 1);
        assert_eq!(recovered.earliest_offset(topic_name), Some(0));
        assert_eq!(recovered.latest_offset(topic_name), Some(0));

        let Ok(base_rec) = recovered.get(topic_name, 0) else {
            panic!("read surviving baseline record for {topic_name}");
        };
        assert_eq!(base_rec.offset, 0);
        assert_eq!(
            base_rec.timestamp_ms,
            BASE_TS_MS + (idx as u64) * TS_STEP_MS
        );
        assert_eq!(base_rec.topic.as_str(), topic_name);
        assert_eq!(base_rec.qos, QoS::AtLeastOnce);
        assert_eq!(base_rec.payload, Bytes::from(format!("baseline-{idx}")));
        assert_eq!(
            base_rec.headers.get("slot").map(String::as_str),
            Some(idx.to_string().as_str())
        );

        match recovered.get(topic_name, 1) {
            Err(StorageError::NotFound(missing)) => assert_eq!(missing, 1),
            other => panic!("expected NotFound(1) for {topic_name}, got {other:?}"),
        }

        let seg = guard
            .path()
            .join(encode_topic_dir(topic_name))
            .join("00000000.log");
        let Some(&expected_len) = good_lens.get(topic_name) else {
            panic!("lookup baseline length for {topic_name}");
        };
        assert_eq!(file_len(&seg), expected_len);
    }

    for skipped_topic in ["broken%ZZ", "bad#topic", "bad/+/leaf"] {
        assert_eq!(recovered.stream_len(skipped_topic), 0);
        let Ok(rows) = recovered.seek_offset(skipped_topic, 0, PAIR_LIMIT) else {
            panic!("seek skipped directory topic {skipped_topic}");
        };
        assert!(rows.is_empty());
    }

    let post_ts = SECOND_BASE_TS_MS + TS_STEP_MS;
    let Ok(next_off) = recovered.append_with_timestamp(
        valid_topic(qos_topic),
        QoS::ExactlyOnce,
        Bytes::from_static(b"recovered-ok"),
        single_header("state", "healthy"),
        post_ts,
    ) else {
        panic!("append valid record after recovery");
    };
    assert_eq!(next_off, 1);

    let fresh_topic = "devices/meter/fresh";
    let fresh_ts = post_ts + TS_STEP_MS;
    let Ok(fresh_off) = recovered.append_with_timestamp(
        valid_topic(fresh_topic),
        QoS::AtLeastOnce,
        Bytes::from_static(b"fresh-ok"),
        single_header("state", "active"),
        fresh_ts,
    ) else {
        panic!("append to fresh topic after recovery");
    };
    assert_eq!(fresh_off, 0);

    drop(recovered);
    let reopened = open_test_store(guard.path());
    assert_eq!(reopened.stream_len(qos_topic), 2);
    let Ok(after_rec) = reopened.get(qos_topic, 1) else {
        panic!("read post-recovery record after reopen");
    };
    assert_eq!(after_rec.offset, 1);
    assert_eq!(after_rec.timestamp_ms, post_ts);
    assert_eq!(after_rec.qos, QoS::ExactlyOnce);
    assert_eq!(after_rec.payload, Bytes::from_static(b"recovered-ok"));
    assert_eq!(
        after_rec.headers.get("state").map(String::as_str),
        Some("healthy")
    );

    let Ok(fresh_rows) = reopened.seek_offset(fresh_topic, 0, PAIR_LIMIT) else {
        panic!("seek fresh topic after reopen");
    };
    assert_eq!(fresh_rows.len(), 1);
    assert_eq!(fresh_rows[0].offset, 0);
    assert_eq!(fresh_rows[0].timestamp_ms, fresh_ts);
    assert_eq!(fresh_rows[0].qos, QoS::AtLeastOnce);
    assert_eq!(fresh_rows[0].payload, Bytes::from_static(b"fresh-ok"));
    assert_eq!(
        fresh_rows[0].headers.get("state").map(String::as_str),
        Some("active")
    );
}
