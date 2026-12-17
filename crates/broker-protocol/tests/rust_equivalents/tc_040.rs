//! Wire codec tests for CONNECT fields, reason tables, packet types, options, and lengths.

use broker_protocol::v5;
use broker_protocol::wire::{
    self, kind, prop, Connect, ConnectProperties, Disconnect, FixedHeader, PublishOut, WireError,
    MAX_PROP_STRING, MAX_REMAINING, MAX_SUB_ID, MAX_USER_PROPS,
};

fn push_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = match u16::try_from(bytes.len()) {
        Ok(n) => n,
        Err(_) => panic!("length exceeds u16"),
    };
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn build_connect_v5(
    flags: u8,
    keepalive: u16,
    props: &[u8],
    client_id: &str,
    tail: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 5, flags]);
    body.extend_from_slice(&keepalive.to_be_bytes());
    let props_len = match u32::try_from(props.len()) {
        Ok(n) => n,
        Err(_) => panic!("property section length overflow"),
    };
    wire::encode_varint(props_len, &mut body);
    body.extend_from_slice(props);
    push_prefixed(&mut body, client_id.as_bytes());
    body.extend_from_slice(tail);
    body
}

fn decode_connect_ok(body: &[u8], label: &str) -> Connect {
    match wire::decode_connect(body) {
        Ok(connect) => connect,
        Err(err) => panic!("{label}: decode_connect failed: {err}"),
    }
}

fn connect_props_ok<'a>(connect: &'a Connect, label: &str) -> &'a ConnectProperties {
    match connect.properties.as_ref() {
        Some(props) => props,
        None => panic!("{label}: missing MQTT 5.0 CONNECT properties"),
    }
}

fn fixed_header_ok(packet: &[u8], label: &str) -> FixedHeader {
    match wire::fixed_header(packet) {
        Ok(Some(header)) => header,
        Ok(None) => panic!("{label}: fixed_header returned None"),
        Err(err) => panic!("{label}: fixed_header failed: {err}"),
    }
}

/// MQTT 5.0 CONNECT exposes password bytes when present and returns None when absent.
#[test]
fn tc_040_connect_password_present_and_absent() {
    let mut tail = Vec::new();
    push_prefixed(&mut tail, b"user");
    push_prefixed(&mut tail, b"password");
    let full_body = build_connect_v5(0xC2, 60, &[], "client", &tail);
    let full = decode_connect_ok(&full_body, "full v5 connect");
    assert_eq!(full.level, 5);
    assert_eq!(full.client_id, "client");
    assert_eq!(full.username.as_deref(), Some("user"));
    assert_eq!(full.password.as_deref(), Some(&b"password"[..]));

    let empty_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let empty = decode_connect_ok(&empty_body, "empty v5 connect");
    assert_eq!(empty.password, None);

    // MQTT 5.0 permits binary password bytes without a username.
    let raw_pw: &[u8] = &[0x00, 0xFF, 0x80, 0x7F];
    let mut pw_only_tail = Vec::new();
    push_prefixed(&mut pw_only_tail, raw_pw);
    let pw_only_body = build_connect_v5(0x42, 60, &[], "client", &pw_only_tail);
    let pw_only = decode_connect_ok(&pw_only_body, "v5 password without username");
    assert_eq!(pw_only.username, None);
    assert_eq!(pw_only.password.as_deref(), Some(raw_pw));

    // MQTT 3.1.1 rejects a password when the username flag is clear.
    let mut v4_bad = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 4, 0x42, 0x00, 60];
    push_prefixed(&mut v4_bad, b"client");
    push_prefixed(&mut v4_bad, b"password");
    assert_eq!(
        wire::decode_connect(&v4_bad),
        Err(WireError::Malformed("password without a user name"))
    );

    // Truncated password payload fails as malformed.
    let trunc_body = build_connect_v5(0x42, 60, &[], "client", &[0x00, 0x04, b'a', b'b']);
    assert_eq!(
        wire::decode_connect(&trunc_body),
        Err(WireError::Malformed("packet is truncated"))
    );
}

/// MQTT 5.0 CONNECT decodes Request Problem Information values 0 and 1 and rejects others.
#[test]
fn tc_040_connect_request_problem_information() {
    assert_eq!(prop::REQUEST_PROBLEM_INFO, 23);

    let one_body = build_connect_v5(0x02, 60, &[23, 1], "client", &[]);
    let one = decode_connect_ok(&one_body, "problem info 1");
    assert_eq!(
        connect_props_ok(&one, "problem info 1").request_problem_info,
        Some(1)
    );

    let zero_body = build_connect_v5(0x02, 60, &[23, 0], "client", &[]);
    let zero = decode_connect_ok(&zero_body, "problem info 0");
    assert_eq!(
        connect_props_ok(&zero, "problem info 0").request_problem_info,
        Some(0)
    );

    let absent_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let absent = decode_connect_ok(&absent_body, "problem info absent");
    assert_eq!(
        connect_props_ok(&absent, "problem info absent").request_problem_info,
        None
    );

    for invalid in [2u8, 3, 255] {
        let bad_body = build_connect_v5(0x02, 60, &[23, invalid], "client", &[]);
        assert_eq!(
            wire::decode_connect(&bad_body),
            Err(WireError::Protocol(
                "request problem information is not 0 or 1"
            ))
        );
    }

    let dup_body = build_connect_v5(0x02, 60, &[23, 1, 23, 0], "client", &[]);
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );
}

/// MQTT 5.0 CONNECT decodes Receive Maximum across 1..=65535 and rejects zero or duplicates.
#[test]
fn tc_040_connect_receive_maximum() {
    assert_eq!(prop::RECEIVE_MAXIMUM, 33);

    let max_body = build_connect_v5(0x02, 60, &[33, 0xFF, 0xFF], "client", &[]);
    let max_conn = decode_connect_ok(&max_body, "receive maximum u16::MAX");
    assert_eq!(
        connect_props_ok(&max_conn, "receive maximum u16::MAX").receive_maximum,
        Some(u16::MAX)
    );

    let min_body = build_connect_v5(0x02, 60, &[33, 0x00, 0x01], "client", &[]);
    let min_conn = decode_connect_ok(&min_body, "receive maximum 1");
    assert_eq!(
        connect_props_ok(&min_conn, "receive maximum 1").receive_maximum,
        Some(1)
    );

    let mid_body = build_connect_v5(0x02, 60, &[33, 0x01, 0x02], "client", &[]);
    let mid_conn = decode_connect_ok(&mid_body, "receive maximum 258");
    assert_eq!(
        connect_props_ok(&mid_conn, "receive maximum 258").receive_maximum,
        Some(0x0102)
    );

    let absent_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let absent_conn = decode_connect_ok(&absent_body, "receive maximum absent");
    assert_eq!(
        connect_props_ok(&absent_conn, "receive maximum absent").receive_maximum,
        None
    );

    let zero_body = build_connect_v5(0x02, 60, &[33, 0x00, 0x00], "client", &[]);
    assert_eq!(
        wire::decode_connect(&zero_body),
        Err(WireError::Protocol("receive maximum is 0"))
    );

    let dup_body = build_connect_v5(0x02, 60, &[33, 0x00, 0x01, 33, 0x00, 0x02], "client", &[]);
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );
}

/// MQTT 5.0 CONNECT decodes Request Response Information values 0 and 1 and rejects others.
#[test]
fn tc_040_connect_request_response_information() {
    assert_eq!(prop::REQUEST_RESPONSE_INFO, 25);

    let one_body = build_connect_v5(0x02, 60, &[25, 1], "client", &[]);
    let one = decode_connect_ok(&one_body, "response info 1");
    assert_eq!(
        connect_props_ok(&one, "response info 1").request_response_info,
        Some(1)
    );

    let zero_body = build_connect_v5(0x02, 60, &[25, 0], "client", &[]);
    let zero = decode_connect_ok(&zero_body, "response info 0");
    assert_eq!(
        connect_props_ok(&zero, "response info 0").request_response_info,
        Some(0)
    );

    let absent_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let absent = decode_connect_ok(&absent_body, "response info absent");
    assert_eq!(
        connect_props_ok(&absent, "response info absent").request_response_info,
        None
    );

    for invalid in [2u8, 3, 255] {
        let bad_body = build_connect_v5(0x02, 60, &[25, invalid], "client", &[]);
        assert_eq!(
            wire::decode_connect(&bad_body),
            Err(WireError::Protocol(
                "request response information is not 0 or 1"
            ))
        );
    }

    let dup_body = build_connect_v5(0x02, 60, &[25, 0, 25, 1], "client", &[]);
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );
}

/// MQTT 5.0 CONNECT decodes Session Expiry Interval across u32 bounds and rejects duplicates.
#[test]
fn tc_040_connect_session_expiry_interval() {
    assert_eq!(prop::SESSION_EXPIRY, 17);

    let max_body = build_connect_v5(0x02, 60, &[17, 0xFF, 0xFF, 0xFF, 0xFF], "client", &[]);
    let max_conn = decode_connect_ok(&max_body, "session expiry u32::MAX");
    assert_eq!(
        connect_props_ok(&max_conn, "session expiry u32::MAX").session_expiry,
        Some(u32::MAX)
    );

    let zero_body = build_connect_v5(0x02, 60, &[17, 0x00, 0x00, 0x00, 0x00], "client", &[]);
    let zero_conn = decode_connect_ok(&zero_body, "session expiry 0");
    assert_eq!(
        connect_props_ok(&zero_conn, "session expiry 0").session_expiry,
        Some(0)
    );

    let be_body = build_connect_v5(0x02, 60, &[17, 0x01, 0x02, 0x03, 0x04], "client", &[]);
    let be_conn = decode_connect_ok(&be_body, "session expiry big endian");
    assert_eq!(
        connect_props_ok(&be_conn, "session expiry big endian").session_expiry,
        Some(0x0102_0304)
    );

    let absent_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let absent_conn = decode_connect_ok(&absent_body, "session expiry absent");
    assert_eq!(
        connect_props_ok(&absent_conn, "session expiry absent").session_expiry,
        None
    );

    let dup_body = build_connect_v5(0x02, 60, &[17, 0, 0, 0, 1, 17, 0, 0, 0, 2], "client", &[]);
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );
}

/// MQTT 5.0 CONNECT decodes Topic Alias Maximum across u16 bounds and rejects duplicates.
#[test]
fn tc_040_connect_topic_alias_maximum() {
    assert_eq!(prop::TOPIC_ALIAS_MAXIMUM, 34);
    assert_eq!(v5::TOPIC_ALIAS_MAXIMUM_PROPERTY_ID, 34);

    let max_body = build_connect_v5(0x02, 60, &[34, 0xFF, 0xFF], "client", &[]);
    let max_conn = decode_connect_ok(&max_body, "topic alias maximum u16::MAX");
    assert_eq!(
        connect_props_ok(&max_conn, "topic alias maximum u16::MAX").topic_alias_maximum,
        Some(u16::MAX)
    );

    let zero_body = build_connect_v5(0x02, 60, &[34, 0x00, 0x00], "client", &[]);
    let zero_conn = decode_connect_ok(&zero_body, "topic alias maximum 0");
    assert_eq!(
        connect_props_ok(&zero_conn, "topic alias maximum 0").topic_alias_maximum,
        Some(0)
    );

    let be_body = build_connect_v5(0x02, 60, &[34, 0x02, 0x03], "client", &[]);
    let be_conn = decode_connect_ok(&be_body, "topic alias maximum big endian");
    assert_eq!(
        connect_props_ok(&be_conn, "topic alias maximum big endian").topic_alias_maximum,
        Some(0x0203)
    );

    let absent_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let absent_conn = decode_connect_ok(&absent_body, "topic alias maximum absent");
    assert_eq!(
        connect_props_ok(&absent_conn, "topic alias maximum absent").topic_alias_maximum,
        None
    );

    let dup_body = build_connect_v5(0x02, 60, &[34, 0x00, 0x01, 34, 0x00, 0x02], "client", &[]);
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );
}

/// MQTT 5.0 CONNECT exposes username when present, None when absent, and rejects bad UTF-8.
#[test]
fn tc_040_connect_user_name_present_and_absent() {
    let mut user_tail = Vec::new();
    push_prefixed(&mut user_tail, b"user");
    let present_body = build_connect_v5(0x82, 60, &[], "client", &user_tail);
    let present = decode_connect_ok(&present_body, "v5 connect with username");
    assert_eq!(present.username.as_deref(), Some("user"));
    assert_eq!(present.password, None);

    let empty_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let empty = decode_connect_ok(&empty_body, "v5 connect without username");
    assert_eq!(empty.username, None);

    let empty_str_body = build_connect_v5(0x82, 60, &[], "client", &[0x00, 0x00]);
    let empty_str = decode_connect_ok(&empty_str_body, "v5 connect empty username");
    assert_eq!(empty_str.username.as_deref(), Some(""));

    let trunc_body = build_connect_v5(0x82, 60, &[], "client", &[]);
    assert_eq!(
        wire::decode_connect(&trunc_body),
        Err(WireError::Malformed("packet is truncated"))
    );

    let bad_utf8_body = build_connect_v5(0x82, 60, &[], "client", &[0x00, 0x02, 0xFF, 0xFE]);
    assert_eq!(
        wire::decode_connect(&bad_utf8_body),
        Err(WireError::Malformed("string is not UTF-8"))
    );
}

/// MQTT 5.0 CONNECT preserves ordered user properties and enforces the maximum count bound.
#[test]
fn tc_040_connect_user_properties() {
    assert_eq!(prop::USER_PROPERTY, 38);
    assert_eq!(MAX_USER_PROPS, 16);
    assert_eq!(MAX_PROP_STRING, 1024);

    let mut single_props = vec![38];
    push_prefixed(&mut single_props, b"one");
    push_prefixed(&mut single_props, b"one");
    let single_body = build_connect_v5(0x02, 60, &single_props, "client", &[]);
    let single = decode_connect_ok(&single_body, "single user property");
    assert_eq!(
        connect_props_ok(&single, "single user property").user_properties,
        vec![("one".to_string(), "one".to_string())]
    );

    // Repeated keys keep their exact wire arrival order.
    let mut multi_props = Vec::new();
    for (k, v) in [("one", "first"), ("two", "second"), ("one", "third")] {
        multi_props.push(38);
        push_prefixed(&mut multi_props, k.as_bytes());
        push_prefixed(&mut multi_props, v.as_bytes());
    }
    let multi_body = build_connect_v5(0x02, 60, &multi_props, "client", &[]);
    let multi = decode_connect_ok(&multi_body, "ordered user properties");
    assert_eq!(
        connect_props_ok(&multi, "ordered user properties").user_properties,
        vec![
            ("one".to_string(), "first".to_string()),
            ("two".to_string(), "second".to_string()),
            ("one".to_string(), "third".to_string()),
        ]
    );

    let empty_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let empty = decode_connect_ok(&empty_body, "no user properties");
    assert!(connect_props_ok(&empty, "no user properties")
        .user_properties
        .is_empty());

    // Exact bound: 16 user properties succeed, and 17 fail as unsupported.
    let mut sixteen_props = Vec::new();
    for idx in 0..MAX_USER_PROPS {
        sixteen_props.push(38);
        push_prefixed(&mut sixteen_props, format!("k{idx}").as_bytes());
        push_prefixed(&mut sixteen_props, format!("v{idx}").as_bytes());
    }
    let sixteen_body = build_connect_v5(0x02, 60, &sixteen_props, "client", &[]);
    let sixteen = decode_connect_ok(&sixteen_body, "sixteen user properties");
    assert_eq!(
        connect_props_ok(&sixteen, "sixteen user properties")
            .user_properties
            .len(),
        16
    );

    let mut seventeen_props = sixteen_props;
    seventeen_props.push(38);
    push_prefixed(&mut seventeen_props, b"k16");
    push_prefixed(&mut seventeen_props, b"v16");
    let seventeen_body = build_connect_v5(0x02, 60, &seventeen_props, "client", &[]);
    assert_eq!(
        wire::decode_connect(&seventeen_body),
        Err(WireError::Unsupported("too many user properties"))
    );

    // Exact string bound: 1024-byte key succeeds, and 1025-byte key fails.
    let ok_key = "k".repeat(MAX_PROP_STRING);
    let mut ok_str_props = vec![38];
    push_prefixed(&mut ok_str_props, ok_key.as_bytes());
    push_prefixed(&mut ok_str_props, b"v");
    let ok_str_body = build_connect_v5(0x02, 60, &ok_str_props, "client", &[]);
    let ok_str = decode_connect_ok(&ok_str_body, "max user property string");
    assert_eq!(
        connect_props_ok(&ok_str, "max user property string").user_properties,
        vec![(ok_key, "v".to_string())]
    );

    let big_key = "k".repeat(MAX_PROP_STRING + 1);
    let mut big_str_props = vec![38];
    push_prefixed(&mut big_str_props, big_key.as_bytes());
    push_prefixed(&mut big_str_props, b"v");
    let big_str_body = build_connect_v5(0x02, 60, &big_str_props, "client", &[]);
    assert_eq!(
        wire::decode_connect(&big_str_body),
        Err(WireError::Unsupported("user property is too large"))
    );
}

/// MQTT 5.0 CONNECT decodes Will topic, QoS, payload, default delay 0, and absent Will.
#[test]
fn tc_040_connect_will_publish_present_and_absent() {
    // Flags 0x0E sets clean_start, will_flag, and will_qos 1 with will_retain clear.
    let mut will_tail = vec![0x00];
    push_prefixed(&mut will_tail, b"topic");
    push_prefixed(&mut will_tail, b"payload");
    let present_body = build_connect_v5(0x0E, 60, &[], "client", &will_tail);
    let present = decode_connect_ok(&present_body, "v5 connect with qos1 will");
    let will = match present.will.as_ref() {
        Some(w) => w,
        None => panic!("v5 connect with qos1 will: missing Will"),
    };
    assert_eq!(will.topic, "topic");
    assert_eq!(will.payload, b"payload");
    assert_eq!(will.qos, 1);
    assert!(!will.retain);
    assert_eq!(will.will_delay_interval, 0);
    assert_eq!(will.payload_format, 0);
    assert_eq!(will.message_expiry, None);
    assert_eq!(will.content_type, None);
    assert_eq!(will.response_topic, None);
    assert_eq!(will.correlation_data, None);
    assert!(will.user_properties.is_empty());

    // Flags 0x36 sets clean_start, will_flag, will_qos 2, and will_retain.
    assert_eq!(prop::WILL_DELAY_INTERVAL, 24);
    let mut qos2_tail = vec![0x05, 24, 0, 0, 0, 15];
    push_prefixed(&mut qos2_tail, b"topic/qos2");
    push_prefixed(&mut qos2_tail, b"bye");
    let qos2_body = build_connect_v5(0x36, 60, &[], "client", &qos2_tail);
    let qos2_conn = decode_connect_ok(&qos2_body, "v5 connect with qos2 retained will");
    let qos2_will = match qos2_conn.will.as_ref() {
        Some(w) => w,
        None => panic!("v5 connect with qos2 retained will: missing Will"),
    };
    assert_eq!(qos2_will.topic, "topic/qos2");
    assert_eq!(qos2_will.payload, b"bye");
    assert_eq!(qos2_will.qos, 2);
    assert!(qos2_will.retain);
    assert_eq!(qos2_will.will_delay_interval, 15);

    let empty_body = build_connect_v5(0x02, 60, &[], "client", &[]);
    let empty = decode_connect_ok(&empty_body, "v5 connect without will");
    assert_eq!(empty.will, None);

    // Reserved will QoS 3 and stray will retain without will flag both fail.
    let bad_qos_body = build_connect_v5(0x1E, 60, &[], "client", &will_tail);
    assert_eq!(
        wire::decode_connect(&bad_qos_body),
        Err(WireError::Malformed("will flags"))
    );
    let bad_retain_body = build_connect_v5(0x22, 60, &[], "client", &[]);
    assert_eq!(
        wire::decode_connect(&bad_retain_body),
        Err(WireError::Malformed("will flags"))
    );
}

/// MQTT 5.0 DISCONNECT accepts all 29 specification reason codes and rejects all other bytes.
#[test]
fn tc_040_disconnect_reason_code_table_accepts_all_mqtt5_codes_and_rejects_others() {
    assert_eq!(wire::DISCONNECT_WITH_WILL, 0x04);
    assert_eq!(kind::DISCONNECT, 14);

    // All 29 MQTT 5.0 DISCONNECT reason codes per specification section 3.14.2.1.
    const VALID_DISCONNECT_CODES: [u8; 29] = [
        0x00, 0x04, 0x80, 0x81, 0x82, 0x83, 0x87, 0x89, 0x8B, 0x8D, 0x8E, 0x8F, 0x90, 0x93, 0x94,
        0x95, 0x96, 0x97, 0x98, 0x99, 0x9A, 0x9B, 0x9C, 0x9D, 0x9E, 0x9F, 0xA0, 0xA1, 0xA2,
    ];

    let mut accepted = 0usize;
    let mut rejected = 0usize;
    for code in 0u8..=255 {
        if VALID_DISCONNECT_CODES.contains(&code) {
            accepted += 1;
            let decoded = match wire::decode_disconnect(&[code], 5) {
                Ok(d) => d,
                Err(err) => panic!("valid DISCONNECT code {code:#04X} failed: {err}"),
            };
            assert_eq!(
                decoded,
                Disconnect {
                    reason: code,
                    session_expiry: None,
                }
            );

            let mut encoded = Vec::new();
            wire::encode_disconnect_v5(code, &mut encoded);
            if code == 0x00 {
                assert_eq!(encoded, [0xE0, 0x00]);
            } else {
                assert_eq!(encoded, [0xE0, 0x01, code]);
            }
            let header = fixed_header_ok(&encoded, "encoded v5 disconnect");
            assert_eq!(header.kind, 14);
            assert_eq!(header.flags, 0x00);
            assert_eq!(header.packet_len(), encoded.len());
            assert_eq!(
                wire::decode_disconnect(&encoded[header.header_len..], 5),
                Ok(Disconnect {
                    reason: code,
                    session_expiry: None,
                })
            );
        } else {
            rejected += 1;
            assert_eq!(
                wire::decode_disconnect(&[code], 5),
                Err(WireError::Protocol("invalid DISCONNECT reason code")),
                "non-DISCONNECT code {code:#04X} must fail"
            );
        }
    }
    assert_eq!(accepted, 29);
    assert_eq!(rejected, 227);
}

/// Control packet type constants 1..=15 match fixed-header decoding and reserved type 0 fails.
#[test]
fn tc_040_packet_type_constants_and_fixed_header_mapping() {
    const PACKET_TYPES: [(u8, u8, u8); 15] = [
        (kind::CONNECT, 1, 0x00),
        (kind::CONNACK, 2, 0x00),
        (kind::PUBLISH, 3, 0x00),
        (kind::PUBACK, 4, 0x00),
        (kind::PUBREC, 5, 0x00),
        (kind::PUBREL, 6, 0x02),
        (kind::PUBCOMP, 7, 0x00),
        (kind::SUBSCRIBE, 8, 0x02),
        (kind::SUBACK, 9, 0x00),
        (kind::UNSUBSCRIBE, 10, 0x02),
        (kind::UNSUBACK, 11, 0x00),
        (kind::PINGREQ, 12, 0x00),
        (kind::PINGRESP, 13, 0x00),
        (kind::DISCONNECT, 14, 0x00),
        (kind::AUTH, 15, 0x00),
    ];

    for (constant, expected_num, valid_flags) in PACKET_TYPES {
        assert_eq!(constant, expected_num);
        let first = (expected_num << 4) | valid_flags;
        let header = fixed_header_ok(&[first, 0x00], "valid packet type");
        assert_eq!(header.kind, expected_num);
        assert_eq!(header.flags, valid_flags);
        assert_eq!(header.header_len, 2);
        assert_eq!(header.remaining, 0);

        if expected_num != kind::PUBLISH {
            let bad_first = (expected_num << 4) | (valid_flags ^ 0x01);
            assert_eq!(
                wire::fixed_header(&[bad_first, 0x00]),
                Err(WireError::Protocol("incorrect fixed header flags"))
            );
        }
    }

    // PUBLISH permits any 4-bit flag combination at fixed-header parse time.
    for flags in 0u8..=0x0F {
        let header = fixed_header_ok(&[(kind::PUBLISH << 4) | flags, 0x00], "publish flags");
        assert_eq!(header.kind, 3);
        assert_eq!(header.flags, flags);
    }

    // Packet type 0 is reserved across all flag nibble values.
    for flags in 0u8..=0x0F {
        assert_eq!(
            wire::fixed_header(&[flags, 0x00]),
            Err(WireError::Malformed("packet type 0 is reserved"))
        );
    }
}

/// MQTT 5.0 Payload Format Indicator accepts 0 and 1 and rejects codes 2..=255.
#[test]
fn tc_040_payload_format_indicator_codes_valid_and_rejected() {
    assert_eq!(prop::PAYLOAD_FORMAT, 1);

    for valid in [0u8, 1] {
        let pub_body = [0x00, 0x01, b't', 2, 1, valid, b'a'];
        let decoded_pub = match wire::decode_publish(0x00, &pub_body, 5) {
            Ok(p) => p,
            Err(err) => panic!("PUBLISH payload format {valid} failed: {err}"),
        };
        assert_eq!(decoded_pub.payload_format, valid);
        assert_eq!(decoded_pub.payload, b"a");

        let mut will_tail = vec![2, 1, valid];
        push_prefixed(&mut will_tail, b"w/topic");
        push_prefixed(&mut will_tail, b"w/body");
        let conn_body = build_connect_v5(0x06, 60, &[], "client", &will_tail);
        let decoded_conn = decode_connect_ok(&conn_body, "CONNECT will payload format");
        let will = match decoded_conn.will.as_ref() {
            Some(w) => w,
            None => panic!("CONNECT will payload format {valid}: missing Will"),
        };
        assert_eq!(will.payload_format, valid);
    }

    // Absent property defaults to 0 on PUBLISH decode.
    let absent_pub = match wire::decode_publish(0x00, &[0x00, 0x01, b't', 0, b'a'], 5) {
        Ok(p) => p,
        Err(err) => panic!("PUBLISH absent payload format failed: {err}"),
    };
    assert_eq!(absent_pub.payload_format, 0);

    // All out-of-range codes 2..=255 fail on both PUBLISH and CONNECT Will properties.
    for invalid in 2u8..=255 {
        let pub_body = [0x00, 0x01, b't', 2, 1, invalid, b'a'];
        assert_eq!(
            wire::decode_publish(0x00, &pub_body, 5),
            Err(WireError::Malformed("property is not permitted in PUBLISH"))
        );

        let mut will_tail = vec![2, 1, invalid];
        push_prefixed(&mut will_tail, b"w/topic");
        push_prefixed(&mut will_tail, b"w/body");
        let conn_body = build_connect_v5(0x06, 60, &[], "client", &will_tail);
        assert_eq!(
            wire::decode_connect(&conn_body),
            Err(WireError::Malformed(
                "will payload format indicator is not 0 or 1"
            ))
        );
    }

    // Encoder omits default 0 and writes property [1, 1] for format 1.
    let base = PublishOut {
        dup: false,
        qos: 0,
        retain: false,
        topic: "t",
        packet_id: 0,
        alias: 0,
        subscription_id: 0,
        subscription_ids: &[],
        payload_format: 0,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: &[],
        payload: b"a",
    };
    let mut out_zero = Vec::new();
    if let Err(err) = wire::encode_publish(&base, 5, &mut out_zero) {
        panic!("encode_publish format 0 failed: {err}");
    }
    assert_eq!(out_zero, [0x30, 5, 0x00, 0x01, b't', 0x00, b'a']);

    let mut out_one = Vec::new();
    let utf8_pub = PublishOut {
        payload_format: 1,
        ..base
    };
    if let Err(err) = wire::encode_publish(&utf8_pub, 5, &mut out_one) {
        panic!("encode_publish format 1 failed: {err}");
    }
    assert_eq!(out_one, [0x30, 7, 0x00, 0x01, b't', 2, 1, 1, b'a']);
}

/// MQTT 5.0 SUBSCRIBE accepts Retain Handling 0, 1, and 2 and rejects 3 or reserved bits.
#[test]
fn tc_040_subscribe_retain_handling_codes_valid_and_rejected() {
    let low_combos: [u8; 6] = [0x00, 0x01, 0x02, 0x04, 0x08, 0x0E];

    for rh in 0u8..=2 {
        for &low in &low_combos {
            let options = (rh << 4) | low;
            let body = [0x00, 0x01, 0x00, 0x00, 0x03, b't', b'/', b'#', options];
            let sub = match wire::decode_subscribe(&body, 5) {
                Ok(s) => s,
                Err(err) => panic!("SUBSCRIBE retain handling {rh} options {options:#04X}: {err}"),
            };
            assert_eq!(sub.packet_id, 1);
            assert_eq!(sub.filters, vec![("t/#", options)]);
            assert_eq!((sub.filters[0].1 >> 4) & 0x03, rh);
        }
    }

    for &low in &low_combos {
        let options = 0x30 | low;
        let body = [0x00, 0x01, 0x00, 0x00, 0x03, b't', b'/', b'#', options];
        assert_eq!(
            wire::decode_subscribe(&body, 5),
            Err(WireError::Protocol("SUBSCRIBE retain handling value 3"))
        );
    }

    for bad_high in [0x40u8, 0x80, 0xC0, 0x70, 0xF0] {
        let body = [0x00, 0x01, 0x00, 0x00, 0x03, b't', b'/', b'#', bad_high];
        assert_eq!(
            wire::decode_subscribe(&body, 5),
            Err(WireError::Malformed(
                "SUBSCRIBE reserved option bits must be 0"
            ))
        );
    }
}

/// Encoded MQTT binary data occupies exact wire length 2 + len across 0..=65535 bytes.
#[test]
fn tc_040_binary_data_encoded_length_two_plus_len() {
    assert_eq!(prop::AUTH_DATA, 22);
    assert_eq!(prop::CORRELATION_DATA, 9);
    const LENGTHS: [usize; 7] = [0, 1, 127, 255, 256, 1024, 65_535];

    for len in LENGTHS {
        let data: Vec<u8> = (0..len).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
        let len_u16 = match u16::try_from(len) {
            Ok(n) => n,
            Err(_) => panic!("len exceeds u16"),
        };
        let expected_prefix = len_u16.to_be_bytes();
        let expected_encoded_len = 2 + len;

        // Verify AUTH Authentication Data binary framing and round-trip.
        let mut auth_out = Vec::new();
        wire::encode_auth(0x18, None, Some(&data), &mut auth_out);
        let auth_hdr = fixed_header_ok(&auth_out, "encoded AUTH binary");
        assert_eq!(auth_hdr.kind, 15);
        assert_eq!(auth_hdr.packet_len(), auth_out.len());
        let auth_body = &auth_out[auth_hdr.header_len..];
        assert_eq!(auth_body[0], 0x18);
        let (sec_len, sec_varint_bytes) = match wire::decode_varint(&auth_body[1..]) {
            Ok(Some(pair)) => pair,
            Ok(None) => panic!("AUTH section varint incomplete for len {len}"),
            Err(err) => panic!("AUTH section varint failed for len {len}: {err}"),
        };
        assert_eq!(sec_len as usize, 1 + expected_encoded_len);
        let section = &auth_body[1 + sec_varint_bytes..];
        assert_eq!(section.len(), 1 + expected_encoded_len);
        assert_eq!(section[0], 22);
        assert_eq!(section[1..].len(), expected_encoded_len);
        assert_eq!(&section[1..3], &expected_prefix);
        assert_eq!(&section[3..], data.as_slice());

        let decoded_auth = match wire::decode_auth(auth_body, 5) {
            Ok(a) => a,
            Err(err) => panic!("decode_auth failed for len {len}: {err}"),
        };
        assert_eq!(decoded_auth.reason, 0x18);
        assert_eq!(
            decoded_auth.properties.auth_data.as_deref(),
            Some(data.as_slice())
        );

        // Verify PUBLISH Correlation Data binary framing and round-trip.
        let mut pub_out = Vec::new();
        let packet = PublishOut {
            dup: false,
            qos: 0,
            retain: false,
            topic: "t",
            packet_id: 0,
            alias: 0,
            subscription_id: 0,
            subscription_ids: &[],
            payload_format: 0,
            message_expiry: None,
            content_type: None,
            response_topic: None,
            correlation_data: Some(&data),
            user_properties: &[],
            payload: b"p",
        };
        if let Err(err) = wire::encode_publish(&packet, 5, &mut pub_out) {
            panic!("encode_publish correlation_data len {len} failed: {err}");
        }
        let pub_hdr = fixed_header_ok(&pub_out, "encoded PUBLISH binary");
        assert_eq!(pub_hdr.kind, 3);
        assert_eq!(pub_hdr.packet_len(), pub_out.len());
        let pub_body = &pub_out[pub_hdr.header_len..];
        assert_eq!(&pub_body[..3], &[0x00, 0x01, b't']);
        let (pub_sec_len, pub_sec_used) = match wire::decode_varint(&pub_body[3..]) {
            Ok(Some(pair)) => pair,
            Ok(None) => panic!("PUBLISH section varint incomplete for len {len}"),
            Err(err) => panic!("PUBLISH section varint failed for len {len}: {err}"),
        };
        assert_eq!(pub_sec_len as usize, 1 + expected_encoded_len);
        let pub_section = &pub_body[3 + pub_sec_used..3 + pub_sec_used + pub_sec_len as usize];
        assert_eq!(pub_section[0], 9);
        assert_eq!(pub_section[1..].len(), expected_encoded_len);
        assert_eq!(&pub_section[1..3], &expected_prefix);
        assert_eq!(&pub_section[3..], data.as_slice());

        let decoded_pub = match wire::decode_publish(pub_hdr.flags, pub_body, 5) {
            Ok(p) => p,
            Err(err) => panic!("decode_publish correlation_data len {len} failed: {err}"),
        };
        assert_eq!(decoded_pub.correlation_data, Some(data.as_slice()));
        assert_eq!(decoded_pub.payload, b"p");
    }
}

/// Variable byte integers encode to exact lengths 1, 2, 3, and 4 across all MQTT 5.0 bands.
#[test]
fn tc_040_varint_encoded_length_all_four_byte_bands() {
    assert_eq!(MAX_REMAINING, 268_435_455);
    assert_eq!(MAX_SUB_ID, 268_435_455);
    assert_eq!(prop::SUBSCRIPTION_ID, 11);

    // Exhaustive check across 1-byte (0..=127) and 2-byte (128..=16_383) bands.
    let mut out = Vec::with_capacity(4);
    for value in 0u32..=127 {
        out.clear();
        wire::encode_varint(value, &mut out);
        assert_eq!(out.len(), 1, "expected 1 byte for {value}");
        assert_eq!(out[0], value as u8);
        assert_eq!(wire::decode_varint(&out), Ok(Some((value, 1))));
    }
    for value in 128u32..=16_383 {
        out.clear();
        wire::encode_varint(value, &mut out);
        assert_eq!(out.len(), 2, "expected 2 bytes for {value}");
        assert_eq!(wire::decode_varint(&out), Ok(Some((value, 2))));
    }

    // Exact boundary and interior vectors across all four byte-length bands.
    const VECTORS: [(u32, usize, &[u8]); 10] = [
        (0, 1, &[0x00]),
        (127, 1, &[0x7F]),
        (128, 2, &[0x80, 0x01]),
        (16_383, 2, &[0xFF, 0x7F]),
        (16_384, 3, &[0x80, 0x80, 0x01]),
        (1_000_000, 3, &[0xC0, 0x84, 0x3D]),
        (2_097_151, 3, &[0xFF, 0xFF, 0x7F]),
        (2_097_152, 4, &[0x80, 0x80, 0x80, 0x01]),
        (100_000_000, 4, &[0x80, 0xC2, 0xD7, 0x2F]),
        (268_435_455, 4, &[0xFF, 0xFF, 0xFF, 0x7F]),
    ];
    for (value, expected_len, expected_bytes) in VECTORS {
        out.clear();
        wire::encode_varint(value, &mut out);
        assert_eq!(out.len(), expected_len);
        assert_eq!(out.as_slice(), expected_bytes);
        assert_eq!(wire::decode_varint(&out), Ok(Some((value, expected_len))));
    }

    // Dense samples across the 3-byte and 4-byte bands.
    for value in (16_384u32..=2_097_151).step_by(1021) {
        out.clear();
        wire::encode_varint(value, &mut out);
        assert_eq!(out.len(), 3, "expected 3 bytes for {value}");
        assert_eq!(wire::decode_varint(&out), Ok(Some((value, 3))));
    }
    for value in (2_097_152u32..=268_435_455).step_by(131_071) {
        out.clear();
        wire::encode_varint(value, &mut out);
        assert_eq!(out.len(), 4, "expected 4 bytes for {value}");
        assert_eq!(wire::decode_varint(&out), Ok(Some((value, 4))));
    }

    // Exercise internal varint length sizing via PUBLISH subscription_id across all four bands.
    const SUB_ID_BANDS: [(u32, usize); 8] = [
        (1, 1),
        (127, 1),
        (128, 2),
        (16_383, 2),
        (16_384, 3),
        (2_097_151, 3),
        (2_097_152, 4),
        (MAX_SUB_ID, 4),
    ];
    for (sub_id, expected_varint_len) in SUB_ID_BANDS {
        let mut pkt = Vec::new();
        let publish = PublishOut {
            dup: false,
            qos: 0,
            retain: false,
            topic: "t",
            packet_id: 0,
            alias: 0,
            subscription_id: sub_id,
            subscription_ids: &[],
            payload_format: 0,
            message_expiry: None,
            content_type: None,
            response_topic: None,
            correlation_data: None,
            user_properties: &[],
            payload: b"x",
        };
        if let Err(err) = wire::encode_publish(&publish, 5, &mut pkt) {
            panic!("encode_publish sub_id {sub_id} failed: {err}");
        }
        let expected_section_len = 1 + expected_varint_len;
        let expected_remaining = 3 + 1 + expected_section_len + 1;
        let hdr = fixed_header_ok(&pkt, "publish sub_id varint length");
        assert_eq!(hdr.remaining, expected_remaining);
        assert_eq!(hdr.packet_len(), pkt.len());
        let body = &pkt[hdr.header_len..];
        assert_eq!(body[3] as usize, expected_section_len);
        assert_eq!(body[4], 11);
        assert_eq!(
            wire::decode_varint(&body[5..5 + expected_varint_len]),
            Ok(Some((sub_id, expected_varint_len)))
        );
    }
}
