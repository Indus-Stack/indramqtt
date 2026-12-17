//! Wire packet type, unsubscribe/unsuback, connect will, and topic-filter matching tests.

use broker_protocol::wire::{
    self, kind, prop, ConnackProperties, ProblemInfo, PublishOut, Will, WireError,
};
use broker_protocol::{ProtocolError, Topic, TopicFilter};

/// Protocol level constant for MQTT 3.1.
const MQTT_LEVEL_3: u8 = 3;
/// Protocol level constant for MQTT 3.1.1.
const MQTT_LEVEL_4: u8 = 4;
/// Protocol level constant for MQTT 5.0.
const MQTT_LEVEL_5: u8 = 5;
/// Non-zero xorshift64 seed for deterministic topic-filter property checks.
const PRNG_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
/// Number of generated topic-and-filter pairs that the property test checks.
const GENERATED_PAIR_COUNT: usize = 2_000;
/// Maximum generated topic or filter depth in levels.
const MAX_GENERATED_DEPTH: usize = 5;
/// Denominator for generating a standalone `#` filter (1 in 16 cases).
const STANDALONE_HASH_DENOM: usize = 16;
/// Denominator for appending a trailing `#` level to a generated filter (1 in 3 cases).
const TRAILING_HASH_DENOM: usize = 3;

/// Deterministic xorshift64 generator for reproducible topic-filter pairs.
struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() % (upper as u64)) as usize
    }
}

/// Decodes a complete packet's fixed header and asserts it covers the full slice.
fn parse_complete_header(packet: &[u8]) -> wire::FixedHeader {
    let header = match wire::fixed_header(packet) {
        Ok(Some(h)) => h,
        Ok(None) => panic!("expected complete fixed header for packet {packet:?}"),
        Err(err) => panic!("unexpected fixed header error {err} for packet {packet:?}"),
    };
    assert_eq!(
        header.packet_len(),
        packet.len(),
        "encoded packet length must match fixed header"
    );
    header
}

/// Appends a big-endian length-prefixed byte slice to a wire test buffer.
fn push_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = match u16::try_from(bytes.len()) {
        Ok(v) => v,
        Err(_) => panic!("test string exceeds u16 length"),
    };
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Independent level-by-level MQTT wildcard matcher without the `$`-prefix guard.
fn oracle_match_levels(filter_levels: &[&str], topic_levels: &[&str]) -> bool {
    match (filter_levels.first(), topic_levels.first()) {
        (Some(&"#"), _) => true,
        (None, None) => true,
        (None, Some(_)) | (Some(_), None) => false,
        (Some(&"+"), Some(_)) => oracle_match_levels(&filter_levels[1..], &topic_levels[1..]),
        (Some(&f), Some(&t)) if f == t => {
            oracle_match_levels(&filter_levels[1..], &topic_levels[1..])
        }
        (Some(_), Some(_)) => false,
    }
}

/// Independent MQTT 5.0 section 4.7 matcher including `$`-prefix isolation.
fn oracle_match_mqtt(filter: &str, topic: &str) -> bool {
    let filter_levels: Vec<&str> = filter.split('/').collect();
    let topic_levels: Vec<&str> = topic.split('/').collect();
    if topic.starts_with('$') && matches!(filter_levels.first(), Some(&"#") | Some(&"+")) {
        return false;
    }
    oracle_match_levels(&filter_levels, &topic_levels)
}

/// Builds one valid concrete topic string from edge-case level tokens.
fn generate_concrete_topic(rng: &mut XorShift64) -> String {
    const TOKENS: [&str; 7] = ["a", "b", "$SYS", "$", "", "abcdef", "abcdefgh"];
    let depth = 1 + rng.gen_range(MAX_GENERATED_DEPTH);
    let mut parts = Vec::with_capacity(depth);
    for _ in 0..depth {
        parts.push(TOKENS[rng.gen_range(TOKENS.len())]);
    }
    let candidate = parts.join("/");
    if candidate.is_empty() {
        "/".to_string()
    } else {
        candidate
    }
}

/// Builds one valid topic filter string from edge-case level tokens and wildcards.
fn generate_topic_filter(rng: &mut XorShift64) -> String {
    const TOKENS: [&str; 8] = ["a", "b", "$SYS", "$", "+", "", "abcdef", "abcdefgh"];
    if rng.gen_range(STANDALONE_HASH_DENOM) == 0 {
        return "#".to_string();
    }
    let depth = 1 + rng.gen_range(MAX_GENERATED_DEPTH);
    let mut parts = Vec::with_capacity(depth + 1);
    for _ in 0..depth {
        parts.push(TOKENS[rng.gen_range(TOKENS.len())]);
    }
    if rng.gen_range(TRAILING_HASH_DENOM) == 0 {
        parts.push("#");
    }
    let candidate = parts.join("/");
    if candidate.is_empty() {
        "/".to_string()
    } else {
        candidate
    }
}

/// Fixed-header decoding and packet encoders produce exact control packet type codes 1 through 15.
#[test]
fn tc_044_fixed_header_extracts_all_control_packet_types() {
    let fixed_cases: &[(u8, u8, u8, u8)] = &[
        (0x10, kind::CONNECT, 1, 0x00),
        (0x20, kind::CONNACK, 2, 0x00),
        (0x30, kind::PUBLISH, 3, 0x00),
        (0x32, kind::PUBLISH, 3, 0x02),
        (0x3D, kind::PUBLISH, 3, 0x0D),
        (0x40, kind::PUBACK, 4, 0x00),
        (0x50, kind::PUBREC, 5, 0x00),
        (0x62, kind::PUBREL, 6, 0x02),
        (0x70, kind::PUBCOMP, 7, 0x00),
        (0x82, kind::SUBSCRIBE, 8, 0x02),
        (0x90, kind::SUBACK, 9, 0x00),
        (0xA2, kind::UNSUBSCRIBE, 10, 0x02),
        (0xB0, kind::UNSUBACK, 11, 0x00),
        (0xC0, kind::PINGREQ, 12, 0x00),
        (0xD0, kind::PINGRESP, 13, 0x00),
        (0xE0, kind::DISCONNECT, 14, 0x00),
        (0xF0, kind::AUTH, 15, 0x00),
    ];

    for &(first_byte, kind_const, expected_numeric, expected_flags) in fixed_cases {
        let packet = [first_byte, 0x00];
        let header = parse_complete_header(&packet);
        assert_eq!(
            header.kind, kind_const,
            "packet kind constant mismatch for first byte {first_byte:#04x}"
        );
        assert_eq!(
            header.kind, expected_numeric,
            "numeric packet type mismatch for first byte {first_byte:#04x}"
        );
        assert_eq!(
            header.flags, expected_flags,
            "fixed header flags mismatch for first byte {first_byte:#04x}"
        );
        assert_eq!(header.header_len, 2);
        assert_eq!(header.remaining, 0);
    }

    assert_eq!(
        wire::fixed_header(&[0x00, 0x00]),
        Err(WireError::Malformed("packet type 0 is reserved")),
        "reserved packet type 0 must fail as malformed"
    );

    // Every encoder emits a frame whose decoded fixed-header kind matches its constant.
    let mut encoded_cases: Vec<(u8, Vec<u8>)> = Vec::new();

    let mut buf = Vec::new();
    wire::encode_connack(false, 0x00, MQTT_LEVEL_4, &mut buf);
    encoded_cases.push((kind::CONNACK, buf));

    let mut buf = Vec::new();
    wire::encode_connack_v5(false, 0x00, &ConnackProperties::default(), &mut buf);
    encoded_cases.push((kind::CONNACK, buf));

    let mut buf = Vec::new();
    let pub_out = PublishOut {
        dup: false,
        qos: 1,
        retain: false,
        topic: "t",
        packet_id: 1,
        alias: 0,
        subscription_id: 0,
        subscription_ids: &[],
        payload_format: 0,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: &[],
        payload: b"p",
    };
    if let Err(err) = wire::encode_publish(&pub_out, MQTT_LEVEL_5, &mut buf) {
        panic!("encode_publish failed: {err}");
    }
    encoded_cases.push((kind::PUBLISH, buf));

    for ack_kind in [kind::PUBACK, kind::PUBREC, kind::PUBREL, kind::PUBCOMP] {
        let mut buf = Vec::new();
        wire::encode_ack(ack_kind, 1, 0x00, MQTT_LEVEL_5, &mut buf);
        encoded_cases.push((ack_kind, buf));
    }

    let mut buf = Vec::new();
    wire::encode_suback(1, &[0x00], MQTT_LEVEL_5, &mut buf);
    encoded_cases.push((kind::SUBACK, buf));

    let mut buf = Vec::new();
    wire::encode_unsuback(1, &[0x00], MQTT_LEVEL_5, &mut buf);
    encoded_cases.push((kind::UNSUBACK, buf));

    let mut buf = Vec::new();
    wire::encode_pingresp(&mut buf);
    encoded_cases.push((kind::PINGRESP, buf));

    let mut buf = Vec::new();
    wire::encode_disconnect_v5(0x00, &mut buf);
    encoded_cases.push((kind::DISCONNECT, buf));

    let mut buf = Vec::new();
    wire::encode_auth(0x00, None, None, &mut buf);
    encoded_cases.push((kind::AUTH, buf));

    for (expected_kind, frame) in encoded_cases {
        let header = parse_complete_header(&frame);
        assert_eq!(
            header.kind, expected_kind,
            "encoded packet must parse with kind {expected_kind}"
        );
    }
}

/// UNSUBACK encoding carries packet identifier, empty or populated properties, and reason codes.
#[test]
fn tc_044_unsuback_encodes_packet_id_properties_and_reason_codes() {
    // MQTT 5.0 UNSUBACK with packet id 1, empty properties, and reason code [0].
    let mut v5_default = Vec::new();
    wire::encode_unsuback(1, &[0x00], MQTT_LEVEL_5, &mut v5_default);
    assert_eq!(
        v5_default,
        &[0xB0, 0x04, 0x00, 0x01, 0x00, 0x00],
        "v5 UNSUBACK with default properties must encode packet id 1, 0 props, reason code 0"
    );
    let header = parse_complete_header(&v5_default);
    assert_eq!(header.kind, kind::UNSUBACK);
    assert_eq!(header.flags, 0x00);
    let body = &v5_default[header.header_len..];
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 1);
    assert_eq!(body[2], 0x00);
    assert_eq!(&body[3..], &[0x00]);

    // MQTT 5.0 UNSUBACK with problem properties enabled encodes reason string and user properties.
    let users = vec![("k".to_string(), "v".to_string())];
    let problem = ProblemInfo {
        reason_string: Some("no sub"),
        user_properties: &users,
    };
    let codes = [0x00u8, 0x11, 0x87];
    let mut v5_with_props = Vec::new();
    wire::encode_unsuback_v5(1, &codes, &problem, true, &mut v5_with_props);
    let header = parse_complete_header(&v5_with_props);
    assert_eq!(header.kind, kind::UNSUBACK);
    let body = &v5_with_props[header.header_len..];
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 1);
    let (prop_len, used) = match wire::decode_varint(&body[2..]) {
        Ok(Some(pair)) => pair,
        Ok(None) => panic!("expected complete UNSUBACK properties length"),
        Err(err) => panic!("UNSUBACK properties length decode error: {err}"),
    };
    let prop_start = 2 + used;
    let prop_end = prop_start + prop_len as usize;
    let mut expected_props = Vec::new();
    expected_props.push(prop::REASON_STRING as u8);
    push_prefixed(&mut expected_props, b"no sub");
    expected_props.push(prop::USER_PROPERTY as u8);
    push_prefixed(&mut expected_props, b"k");
    push_prefixed(&mut expected_props, b"v");
    assert_eq!(
        &body[prop_start..prop_end],
        expected_props.as_slice(),
        "v5 UNSUBACK property section bytes mismatch"
    );
    assert_eq!(
        &body[prop_end..],
        &codes,
        "v5 UNSUBACK reason codes must follow properties section"
    );

    // Suppressing problem information emits an empty property section while keeping reason codes.
    let mut v5_suppressed = Vec::new();
    wire::encode_unsuback_v5(1, &codes, &problem, false, &mut v5_suppressed);
    assert_eq!(
        v5_suppressed,
        &[0xB0, 0x06, 0x00, 0x01, 0x00, 0x00, 0x11, 0x87],
        "suppressed v5 UNSUBACK must emit zero-length properties and retain reason codes"
    );

    // MQTT 3.1 and 3.1.1 UNSUBACK encode only the two-byte packet identifier.
    for level in [MQTT_LEVEL_3, MQTT_LEVEL_4] {
        let mut legacy = Vec::new();
        wire::encode_unsuback(1, &codes, level, &mut legacy);
        assert_eq!(
            legacy,
            &[0xB0, 0x02, 0x00, 0x01],
            "level {level} UNSUBACK must encode packet id only"
        );
    }
}

/// UNSUBSCRIBE decoding extracts packet identifier and topic filters and validates MQTT 5 properties.
#[test]
fn tc_044_unsubscribe_decodes_packet_id_filters_and_v5_properties() {
    // MQTT 5.0 UNSUBSCRIBE with packet id 1, empty properties, and filter "t/#".
    let mut body_v5 = vec![0x00, 0x01, 0x00];
    push_prefixed(&mut body_v5, b"t/#");
    let decoded_v5 = match wire::decode_unsubscribe(&body_v5, MQTT_LEVEL_5) {
        Ok(u) => u,
        Err(err) => panic!("valid v5 UNSUBSCRIBE must decode: {err}"),
    };
    assert_eq!(decoded_v5.packet_id, 1);
    assert_eq!(decoded_v5.filters, vec!["t/#"]);

    // MQTT 5.0 UNSUBSCRIBE accepts USER_PROPERTY and decodes multiple topic filters in order.
    let mut prop_section = vec![prop::USER_PROPERTY as u8];
    push_prefixed(&mut prop_section, b"k");
    push_prefixed(&mut prop_section, b"v");
    let mut body_v5_props = vec![0x00, 0x01];
    wire::encode_varint(prop_section.len() as u32, &mut body_v5_props);
    body_v5_props.extend_from_slice(&prop_section);
    push_prefixed(&mut body_v5_props, b"t/#");
    push_prefixed(&mut body_v5_props, b"a/+/b");
    let decoded_v5_props = match wire::decode_unsubscribe(&body_v5_props, MQTT_LEVEL_5) {
        Ok(u) => u,
        Err(err) => panic!("v5 UNSUBSCRIBE with user property must decode: {err}"),
    };
    assert_eq!(decoded_v5_props.packet_id, 1);
    assert_eq!(decoded_v5_props.filters, vec!["t/#", "a/+/b"]);

    // MQTT 5.0 UNSUBSCRIBE rejects disallowed properties such as Reason String.
    let mut bad_prop_section = vec![prop::REASON_STRING as u8];
    push_prefixed(&mut bad_prop_section, b"bad");
    let mut bad_prop_body = vec![0x00, 0x01];
    wire::encode_varint(bad_prop_section.len() as u32, &mut bad_prop_body);
    bad_prop_body.extend_from_slice(&bad_prop_section);
    push_prefixed(&mut bad_prop_body, b"t/#");
    assert_eq!(
        wire::decode_unsubscribe(&bad_prop_body, MQTT_LEVEL_5),
        Err(WireError::Malformed(
            "property is not permitted in UNSUBSCRIBE"
        ))
    );

    // MQTT 3.1 and 3.1.1 UNSUBSCRIBE decode packet id and topic filter without properties.
    let mut body_legacy = vec![0x00, 0x01];
    push_prefixed(&mut body_legacy, b"t/#");
    for level in [MQTT_LEVEL_3, MQTT_LEVEL_4] {
        let decoded = match wire::decode_unsubscribe(&body_legacy, level) {
            Ok(u) => u,
            Err(err) => panic!("level {level} UNSUBSCRIBE must decode: {err}"),
        };
        assert_eq!(decoded.packet_id, 1);
        assert_eq!(decoded.filters, vec!["t/#"]);
    }

    // Invalid UNSUBSCRIBE packets fail closed with exact WireError variants.
    assert_eq!(
        wire::decode_unsubscribe(&[0x00, 0x00, 0x00, 0x00, 0x01, b't'], MQTT_LEVEL_5),
        Err(WireError::Malformed("packet identifier is 0"))
    );
    assert_eq!(
        wire::decode_unsubscribe(&[0x00, 0x01, 0x00], MQTT_LEVEL_5),
        Err(WireError::Protocol("UNSUBSCRIBE without a topic filter"))
    );
    assert_eq!(
        wire::decode_unsubscribe(&[0x00, 0x01, 0x00, 0x00, 0x00], MQTT_LEVEL_5),
        Err(WireError::Malformed("empty topic filter"))
    );
}

/// CONNECT decoding returns `None` when the will flag is clear and populates `Will` when set.
#[test]
fn tc_044_connect_decodes_absent_and_present_will_across_levels() {
    // Absent will (will_flag = false) returns `None` on level 4 and level 5.
    let mut no_will_v4 = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        MQTT_LEVEL_4,
        0x02,
        0x00,
        60,
    ];
    push_prefixed(&mut no_will_v4, b"clientid");
    let conn_no_will_v4 = match wire::decode_connect(&no_will_v4) {
        Ok(c) => c,
        Err(err) => panic!("level 4 CONNECT without will must decode: {err}"),
    };
    assert_eq!(conn_no_will_v4.client_id, "clientid");
    assert_eq!(conn_no_will_v4.will, None);

    let mut no_will_v5 = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        MQTT_LEVEL_5,
        0x02,
        0x00,
        60,
        0x00,
    ];
    push_prefixed(&mut no_will_v5, b"clientid");
    let conn_no_will_v5 = match wire::decode_connect(&no_will_v5) {
        Ok(c) => c,
        Err(err) => panic!("level 5 CONNECT without will must decode: {err}"),
    };
    assert_eq!(conn_no_will_v5.client_id, "clientid");
    assert_eq!(conn_no_will_v5.will, None);

    // Flags: clean_start (0x02) | will_flag (0x04) | will_qos=2 (0x10) | will_retain (0x20) | username (0x80).
    let connect_flags: u8 = 0xB6;
    let expected_will = Will {
        topic: "topic".to_string(),
        payload: b"payload".to_vec(),
        qos: 2,
        retain: true,
        will_delay_interval: 0,
        payload_format: 0,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: Vec::new(),
    };

    // MQTT 5.0 CONNECT with will flag set and empty will properties.
    let mut with_will_v5 = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        MQTT_LEVEL_5,
        connect_flags,
        0x00,
        60,
        0x00, // CONNECT properties length
    ];
    push_prefixed(&mut with_will_v5, b"clientid");
    with_will_v5.push(0x00); // Will properties length
    push_prefixed(&mut with_will_v5, b"topic");
    push_prefixed(&mut with_will_v5, b"payload");
    push_prefixed(&mut with_will_v5, b"test");
    let conn_v5 = match wire::decode_connect(&with_will_v5) {
        Ok(c) => c,
        Err(err) => panic!("level 5 CONNECT with will must decode: {err}"),
    };
    assert_eq!(conn_v5.level, MQTT_LEVEL_5);
    assert_eq!(conn_v5.client_id, "clientid");
    assert_eq!(conn_v5.username.as_deref(), Some("test"));
    assert_eq!(conn_v5.password, None);
    assert_eq!(conn_v5.will, Some(expected_will.clone()));

    // MQTT 3.1.1 CONNECT with will flag set and no will properties section.
    let mut with_will_v4 = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        MQTT_LEVEL_4,
        connect_flags,
        0x00,
        60,
    ];
    push_prefixed(&mut with_will_v4, b"clientid");
    push_prefixed(&mut with_will_v4, b"topic");
    push_prefixed(&mut with_will_v4, b"payload");
    push_prefixed(&mut with_will_v4, b"test");
    let conn_v4 = match wire::decode_connect(&with_will_v4) {
        Ok(c) => c,
        Err(err) => panic!("level 4 CONNECT with will must decode: {err}"),
    };
    assert_eq!(conn_v4.level, MQTT_LEVEL_4);
    assert_eq!(conn_v4.client_id, "clientid");
    assert_eq!(conn_v4.username.as_deref(), Some("test"));
    assert_eq!(conn_v4.password, None);
    assert_eq!(conn_v4.will, Some(expected_will));

    // Level 4 and level 5 reject non-zero will QoS or will retain when will_flag is false.
    let mut bad_will_v4 = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        MQTT_LEVEL_4,
        0x22,
        0x00,
        60,
    ];
    push_prefixed(&mut bad_will_v4, b"clientid");
    assert_eq!(
        wire::decode_connect(&bad_will_v4),
        Err(WireError::Malformed("will flags"))
    );

    let mut bad_will_v5 = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        MQTT_LEVEL_5,
        0x12,
        0x00,
        60,
        0x00,
    ];
    push_prefixed(&mut bad_will_v5, b"clientid");
    assert_eq!(
        wire::decode_connect(&bad_will_v5),
        Err(WireError::Malformed("will flags"))
    );
}

/// Generated topic-and-filter pairs prove `TopicFilter::matches` and `matches_for_rule_engine`
/// agree with an independent MQTT 5.0 level-matching oracle.
#[test]
fn tc_044_topic_filter_matches_agrees_with_level_oracle() {
    let mut rng = XorShift64(PRNG_SEED);
    let mut matched_true = 0usize;
    let mut matched_false = 0usize;
    let mut dollar_guard_divergences = 0usize;

    for idx in 0..GENERATED_PAIR_COUNT {
        let topic_str = generate_concrete_topic(&mut rng);
        let filter_str = generate_topic_filter(&mut rng);
        let topic = match Topic::new(&topic_str) {
            Ok(t) => t,
            Err(err) => panic!("case {idx}: valid topic {topic_str:?} failed: {err}"),
        };
        let filter = match TopicFilter::new(&filter_str) {
            Ok(f) => f,
            Err(err) => panic!("case {idx}: valid filter {filter_str:?} failed: {err}"),
        };

        let expected_mqtt = oracle_match_mqtt(&filter_str, &topic_str);
        let actual_mqtt = filter.matches(&topic);
        assert_eq!(
            actual_mqtt, expected_mqtt,
            "case {idx}: TopicFilter::matches mismatch for topic={topic_str:?} filter={filter_str:?}"
        );

        let filter_levels: Vec<&str> = filter_str.split('/').collect();
        let topic_levels: Vec<&str> = topic_str.split('/').collect();
        let expected_rule = oracle_match_levels(&filter_levels, &topic_levels);
        let actual_rule = filter.matches_for_rule_engine(&topic);
        assert_eq!(
            actual_rule, expected_rule,
            "case {idx}: TopicFilter::matches_for_rule_engine mismatch for topic={topic_str:?} filter={filter_str:?}"
        );

        if !topic_str.starts_with('$') {
            assert_eq!(
                actual_mqtt, actual_rule,
                "case {idx}: non-$ topic must give identical result on matches and matches_for_rule_engine"
            );
        } else if actual_rule && !actual_mqtt {
            dollar_guard_divergences += 1;
        }

        if actual_mqtt {
            matched_true += 1;
        } else {
            matched_false += 1;
        }
    }

    assert!(matched_true > 0, "generator must exercise matching pairs");
    assert!(
        matched_false > 0,
        "generator must exercise non-matching pairs"
    );
    assert!(
        dollar_guard_divergences > 0,
        "generator must exercise $-prefix wildcard guard divergence"
    );

    // Topic::new and TopicFilter::new reject invalid wildcard usage.
    for invalid_topic in ["", "+", "#", "a/+", "a/#"] {
        assert!(
            matches!(
                Topic::new(invalid_topic),
                Err(ProtocolError::InvalidTopic(_))
            ),
            "Topic::new must reject {invalid_topic:?}"
        );
    }
    for invalid_filter in ["", "a+", "+a", "a#", "a/#/b", "#/+", "a/b+c/d"] {
        assert!(
            matches!(
                TopicFilter::new(invalid_filter),
                Err(ProtocolError::InvalidTopic(_))
            ),
            "TopicFilter::new must reject {invalid_filter:?}"
        );
    }
}

/// Topic matching evaluates normal, leading, trailing, and interior empty levels accurately.
#[test]
fn tc_044_topic_filter_matches_normal_and_empty_levels() {
    let cases: &[(&str, &str, bool)] = &[
        ("a/b/c", "a/+/c", true),
        ("a//c", "a/+/c", true),
        ("a//c/", "a/+/c", false),
        ("a//c/", "a/+/c/#", true),
        ("a//c", "a/+/c/#", true),
        ("/", "+/+", true),
        ("/", "+", false),
        ("/", "/+", true),
        ("/a", "+/a", true),
        ("/a", "+", false),
        ("a/", "a/+", true),
        ("a", "a/+", false),
        ("a//b/", "a//b/+", true),
        ("a//b", "a//b/+", false),
    ];

    for &(topic_str, filter_str, expected) in cases {
        let topic = match Topic::new(topic_str) {
            Ok(t) => t,
            Err(err) => panic!("valid topic {topic_str:?} failed: {err}"),
        };
        let filter = match TopicFilter::new(filter_str) {
            Ok(f) => f,
            Err(err) => panic!("valid filter {filter_str:?} failed: {err}"),
        };
        assert_eq!(
            filter.matches(&topic),
            expected,
            "topic={topic_str:?} filter={filter_str:?} expected={expected}"
        );
    }
}
