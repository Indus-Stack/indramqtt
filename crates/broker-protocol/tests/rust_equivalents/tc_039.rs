//! Wire decoding tests for MQTT CONNECT packet fields and properties.

use broker_protocol::wire::{self, prop, Connect, ConnectProperties, WireError};

/// MQTT 5.0 property identifier for Session Expiry Interval (section 3.1.2.11.2).
const SPEC_PROP_SESSION_EXPIRY: u8 = 0x11;
/// MQTT 5.0 property identifier for Authentication Method (section 3.1.2.11.9).
const SPEC_PROP_AUTH_METHOD: u8 = 0x15;
/// MQTT 5.0 property identifier for Authentication Data (section 3.1.2.11.10).
const SPEC_PROP_AUTH_DATA: u8 = 0x16;
/// MQTT 5.0 property identifier for User Property (section 3.1.2.11.8).
const SPEC_PROP_USER_PROPERTY: u8 = 0x26;
/// MQTT 5.0 property identifier for Maximum Packet Size (section 3.1.2.11.4).
const SPEC_PROP_MAXIMUM_PACKET_SIZE: u8 = 0x27;
/// CONNECT clean-start flag bit (MQTT 5.0 section 3.1.2.4).
const FLAG_CLEAN_START: u8 = 0x02;
/// CONNECT reserved flag bit 0 (MQTT 5.0 section 3.1.2.3).
const FLAG_RESERVED_BIT: u8 = 0x01;
/// CONNECT username flag bit (MQTT 5.0 section 3.1.2.8).
const FLAG_USERNAME: u8 = 0x80;
/// Standard test keepalive interval in seconds.
const DEFAULT_KEEPALIVE: u16 = 60;
/// Multi-byte keepalive value that verifies big-endian byte order.
const BIG_ENDIAN_KEEPALIVE: u16 = 0x1234;
/// Multi-byte packet size value that verifies big-endian byte order.
const SAMPLE_MAX_PACKET_SIZE: u32 = 0x0102_0304;
/// Session expiry interval for client identifier offset checks.
const SAMPLE_SESSION_EXPIRY: u32 = 120;
/// Minimum valid MQTT 5.0 Maximum Packet Size value.
const MIN_MAX_PACKET_SIZE: u32 = 1;
/// Client identifier length larger than the remaining wire bytes.
const TRUNCATED_CLIENT_ID_LEN: u16 = 6;
/// Authentication data length larger than the remaining wire bytes.
const TRUNCATED_AUTH_DATA_LEN: u16 = 4;

fn push_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn build_v5_connect(flags: u8, keepalive: u16, props: &[u8], client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    push_prefixed(&mut body, b"MQTT");
    body.push(5);
    body.push(flags);
    body.extend_from_slice(&keepalive.to_be_bytes());
    wire::encode_varint(props.len() as u32, &mut body);
    body.extend_from_slice(props);
    push_prefixed(&mut body, client_id);
    body
}

fn build_legacy_connect(
    proto_name: &[u8],
    level: u8,
    flags: u8,
    keepalive: u16,
    client_id: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    push_prefixed(&mut body, proto_name);
    body.push(level);
    body.push(flags);
    body.extend_from_slice(&keepalive.to_be_bytes());
    push_prefixed(&mut body, client_id);
    body
}

fn decode_connect_ok(body: &[u8], context: &str) -> Connect {
    match wire::decode_connect(body) {
        Ok(connect) => connect,
        Err(err) => panic!("{context}: expected valid CONNECT, got {err:?}"),
    }
}

fn connect_props_ok<'a>(connect: &'a Connect, context: &str) -> &'a ConnectProperties {
    match connect.properties.as_ref() {
        Some(props) => props,
        None => panic!("{context}: expected MQTT 5 CONNECT properties"),
    }
}

/// MQTT 5 CONNECT decodes authentication data when present and returns None when absent.
#[test]
fn tc_039_connect_decodes_auth_data_present_absent_and_errors() {
    assert_eq!(prop::AUTH_DATA, u32::from(SPEC_PROP_AUTH_DATA));

    let mut props = Vec::new();
    props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut props, b"method");
    props.push(SPEC_PROP_AUTH_DATA);
    push_prefixed(&mut props, b"data");

    let body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &props, b"client");
    let connect = decode_connect_ok(&body, "CONNECT with auth method and data");
    let decoded_props = connect_props_ok(&connect, "CONNECT with auth data");
    assert_eq!(decoded_props.auth_method.as_deref(), Some("method"));
    assert_eq!(decoded_props.auth_data.as_deref(), Some(&b"data"[..]));

    // Binary auth data accepts non-UTF-8 bytes and precedes auth method in properties.
    let raw_binary: &[u8] = &[0x00, 0xFF, 0x10, 0x80];
    let mut binary_props = Vec::new();
    binary_props.push(SPEC_PROP_AUTH_DATA);
    push_prefixed(&mut binary_props, raw_binary);
    binary_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut binary_props, b"SCRAM-SHA-256");

    let binary_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &binary_props, b"c2");
    let binary_connect = decode_connect_ok(&binary_body, "CONNECT with binary auth data");
    let binary_decoded = connect_props_ok(&binary_connect, "CONNECT with binary auth data");
    assert_eq!(binary_decoded.auth_data.as_deref(), Some(raw_binary));
    assert_eq!(binary_decoded.auth_method.as_deref(), Some("SCRAM-SHA-256"));

    // Empty binary auth data stays distinct from absent auth data.
    let mut empty_data_props = Vec::new();
    empty_data_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut empty_data_props, b"method");
    empty_data_props.push(SPEC_PROP_AUTH_DATA);
    push_prefixed(&mut empty_data_props, &[]);

    let empty_data_body = build_v5_connect(
        FLAG_CLEAN_START,
        DEFAULT_KEEPALIVE,
        &empty_data_props,
        b"c3",
    );
    let empty_data_connect = decode_connect_ok(&empty_data_body, "CONNECT with empty auth data");
    let empty_data_decoded = connect_props_ok(&empty_data_connect, "CONNECT with empty auth data");
    assert_eq!(empty_data_decoded.auth_data.as_deref(), Some(&[][..]));

    // Minimal MQTT 5 CONNECT omits auth data.
    let minimal_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"client");
    let minimal_connect = decode_connect_ok(&minimal_body, "minimal MQTT 5 CONNECT");
    let minimal_props = connect_props_ok(&minimal_connect, "minimal MQTT 5 CONNECT");
    assert_eq!(minimal_props.auth_data, None);

    // Auth method without auth data leaves auth_data as None.
    let mut method_only_props = Vec::new();
    method_only_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut method_only_props, b"method");
    let method_only_body = build_v5_connect(
        FLAG_CLEAN_START,
        DEFAULT_KEEPALIVE,
        &method_only_props,
        b"c4",
    );
    let method_only_connect = decode_connect_ok(&method_only_body, "CONNECT with auth method only");
    let method_only_decoded =
        connect_props_ok(&method_only_connect, "CONNECT with auth method only");
    assert_eq!(method_only_decoded.auth_data, None);

    // Auth data without auth method fails with a protocol error.
    let mut orphan_props = Vec::new();
    orphan_props.push(SPEC_PROP_AUTH_DATA);
    push_prefixed(&mut orphan_props, b"data");
    let orphan_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &orphan_props, b"c5");
    assert_eq!(
        wire::decode_connect(&orphan_body),
        Err(WireError::Protocol("authentication data without a method"))
    );

    // Duplicate auth data fails with a protocol error.
    let mut dup_props = Vec::new();
    dup_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut dup_props, b"method");
    dup_props.push(SPEC_PROP_AUTH_DATA);
    push_prefixed(&mut dup_props, b"a");
    dup_props.push(SPEC_PROP_AUTH_DATA);
    push_prefixed(&mut dup_props, b"b");
    let dup_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &dup_props, b"c6");
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );

    // Truncated auth data fails as a malformed packet.
    let mut trunc_props = Vec::new();
    trunc_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut trunc_props, b"method");
    trunc_props.push(SPEC_PROP_AUTH_DATA);
    trunc_props.extend_from_slice(&TRUNCATED_AUTH_DATA_LEN.to_be_bytes());
    trunc_props.extend_from_slice(b"ab");
    let trunc_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &trunc_props, b"c7");
    assert_eq!(
        wire::decode_connect(&trunc_body),
        Err(WireError::Malformed("packet is truncated"))
    );
}

/// MQTT 5 CONNECT decodes authentication method when present and returns None when absent.
#[test]
fn tc_039_connect_decodes_auth_method_present_absent_and_errors() {
    assert_eq!(prop::AUTH_METHOD, u32::from(SPEC_PROP_AUTH_METHOD));

    let mut props = Vec::new();
    props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut props, b"method");

    let body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &props, b"client");
    let connect = decode_connect_ok(&body, "CONNECT with auth method");
    let decoded_props = connect_props_ok(&connect, "CONNECT with auth method");
    assert_eq!(decoded_props.auth_method.as_deref(), Some("method"));
    assert_eq!(decoded_props.auth_data, None);

    let minimal_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"client");
    let minimal_connect = decode_connect_ok(&minimal_body, "minimal MQTT 5 CONNECT");
    let minimal_props = connect_props_ok(&minimal_connect, "minimal MQTT 5 CONNECT");
    assert_eq!(minimal_props.auth_method, None);

    // Duplicate auth method fails with a protocol error.
    let mut dup_props = Vec::new();
    dup_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut dup_props, b"m1");
    dup_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut dup_props, b"m2");
    let dup_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &dup_props, b"client");
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );

    // Invalid UTF-8 in auth method fails as a malformed packet.
    let mut bad_utf8_props = Vec::new();
    bad_utf8_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut bad_utf8_props, &[0xFF, 0xFE]);
    let bad_utf8_body = build_v5_connect(
        FLAG_CLEAN_START,
        DEFAULT_KEEPALIVE,
        &bad_utf8_props,
        b"client",
    );
    assert_eq!(
        wire::decode_connect(&bad_utf8_body),
        Err(WireError::Malformed("string is not UTF-8"))
    );

    // Null byte in auth method fails as a malformed packet.
    let mut nul_props = Vec::new();
    nul_props.push(SPEC_PROP_AUTH_METHOD);
    push_prefixed(&mut nul_props, b"m\0x");
    let nul_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &nul_props, b"client");
    assert_eq!(
        wire::decode_connect(&nul_body),
        Err(WireError::Malformed("string contains a null character"))
    );
}

/// CONNECT decodes clean-start bit 1 accurately and rejects reserved bit 0 on levels 4 and 5.
#[test]
fn tc_039_connect_decodes_clean_start_flag_and_rejects_reserved_bit() {
    let clean_v5 = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"client");
    let decoded_clean = decode_connect_ok(&clean_v5, "MQTT 5 clean start true");
    assert!(decoded_clean.clean_start);

    let resume_v5 = build_v5_connect(0x00, DEFAULT_KEEPALIVE, &[], b"client");
    let decoded_resume = decode_connect_ok(&resume_v5, "MQTT 5 clean start false");
    assert!(!decoded_resume.clean_start);

    // High username flag alone keeps clean_start false.
    let mut user_no_clean = build_v5_connect(FLAG_USERNAME, DEFAULT_KEEPALIVE, &[], b"client");
    push_prefixed(&mut user_no_clean, b"user");
    let decoded_user = decode_connect_ok(&user_no_clean, "MQTT 5 username without clean start");
    assert!(!decoded_user.clean_start);
    assert_eq!(decoded_user.username.as_deref(), Some("user"));

    // Level 4 also distinguishes clean_start false from true.
    let v4_false = build_legacy_connect(b"MQTT", 4, 0x00, DEFAULT_KEEPALIVE, b"c4");
    assert!(!decode_connect_ok(&v4_false, "MQTT 3.1.1 clean session false").clean_start);
    let v4_true = build_legacy_connect(b"MQTT", 4, FLAG_CLEAN_START, DEFAULT_KEEPALIVE, b"c4");
    assert!(decode_connect_ok(&v4_true, "MQTT 3.1.1 clean session true").clean_start);

    // Levels 4 and 5 reject reserved flag bit 0.
    for bad_flags in [FLAG_RESERVED_BIT, FLAG_RESERVED_BIT | FLAG_CLEAN_START] {
        let bad_v5 = build_v5_connect(bad_flags, DEFAULT_KEEPALIVE, &[], b"client");
        assert_eq!(
            wire::decode_connect(&bad_v5),
            Err(WireError::Malformed("reserved connect flag is set"))
        );
        let bad_v4 = build_legacy_connect(b"MQTT", 4, bad_flags, DEFAULT_KEEPALIVE, b"c4");
        assert_eq!(
            wire::decode_connect(&bad_v4),
            Err(WireError::Malformed("reserved connect flag is set"))
        );
    }
}

/// MQTT 5 CONNECT decodes client identifiers after properties and rejects invalid UTF-8 strings.
#[test]
fn tc_039_connect_decodes_client_identifier_values_and_rejects_invalid_utf8() {
    let mut props = Vec::new();
    props.push(SPEC_PROP_SESSION_EXPIRY);
    props.extend_from_slice(&SAMPLE_SESSION_EXPIRY.to_be_bytes());
    props.push(SPEC_PROP_USER_PROPERTY);
    push_prefixed(&mut props, b"one");
    push_prefixed(&mut props, b"one");

    let body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &props, b"client");
    let connect = decode_connect_ok(&body, "MQTT 5 CONNECT with non-empty client id");
    assert_eq!(connect.client_id, "client");
    let decoded_props = connect_props_ok(&connect, "MQTT 5 CONNECT with properties");
    assert_eq!(decoded_props.session_expiry, Some(SAMPLE_SESSION_EXPIRY));

    // Empty client identifier decodes cleanly on MQTT 5.
    let empty_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"");
    let empty_connect = decode_connect_ok(&empty_body, "MQTT 5 CONNECT with empty client id");
    assert_eq!(empty_connect.client_id, "");

    // Multi-byte UTF-8 client identifier decodes cleanly.
    let utf8_id = "node-\u{00E9}-01";
    let utf8_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], utf8_id.as_bytes());
    let utf8_connect = decode_connect_ok(&utf8_body, "MQTT 5 CONNECT with UTF-8 client id");
    assert_eq!(utf8_connect.client_id, utf8_id);

    // Invalid UTF-8 bytes in client identifier fail as malformed.
    let bad_utf8 = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], &[0xFF, 0xFE]);
    assert_eq!(
        wire::decode_connect(&bad_utf8),
        Err(WireError::Malformed("string is not UTF-8"))
    );

    // Null byte in client identifier fails as malformed.
    let nul_id = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"id\0x");
    assert_eq!(
        wire::decode_connect(&nul_id),
        Err(WireError::Malformed("string contains a null character"))
    );

    // Truncated client identifier fails as malformed.
    let mut trunc_body = Vec::new();
    push_prefixed(&mut trunc_body, b"MQTT");
    trunc_body.push(5);
    trunc_body.push(FLAG_CLEAN_START);
    trunc_body.extend_from_slice(&DEFAULT_KEEPALIVE.to_be_bytes());
    trunc_body.push(0);
    trunc_body.extend_from_slice(&TRUNCATED_CLIENT_ID_LEN.to_be_bytes());
    trunc_body.extend_from_slice(b"abc");
    assert_eq!(
        wire::decode_connect(&trunc_body),
        Err(WireError::Malformed("packet is truncated"))
    );
}

/// MQTT 5 CONNECT decodes big-endian 16-bit keepalive values across zero and maximum bounds.
#[test]
fn tc_039_connect_decodes_keepalive_boundary_values_big_endian() {
    let cases: &[(u16, [u8; 2])] = &[
        (0, [0x00, 0x00]),
        (DEFAULT_KEEPALIVE, [0x00, 0x3C]),
        (BIG_ENDIAN_KEEPALIVE, [0x12, 0x34]),
        (u16::MAX, [0xFF, 0xFF]),
    ];

    for &(expected, wire_bytes) in cases {
        let body = build_v5_connect(FLAG_CLEAN_START, expected, &[], b"client");
        assert_eq!(&body[8..10], &wire_bytes);
        let connect = decode_connect_ok(&body, "MQTT 5 CONNECT keepalive");
        assert_eq!(connect.keepalive, expected);
    }

    // Truncated keepalive field fails as a malformed packet.
    let mut trunc = Vec::new();
    push_prefixed(&mut trunc, b"MQTT");
    trunc.push(5);
    trunc.push(FLAG_CLEAN_START);
    trunc.push(0x00);
    assert_eq!(
        wire::decode_connect(&trunc),
        Err(WireError::Malformed("packet is truncated"))
    );
}

/// MQTT 5 CONNECT decodes big-endian 32-bit maximum packet size and rejects zero or duplicates.
#[test]
fn tc_039_connect_decodes_maximum_packet_size_present_absent_and_errors() {
    assert_eq!(
        prop::MAXIMUM_PACKET_SIZE,
        u32::from(SPEC_PROP_MAXIMUM_PACKET_SIZE)
    );

    let cases: &[(u32, [u8; 4])] = &[
        (MIN_MAX_PACKET_SIZE, [0x00, 0x00, 0x00, 0x01]),
        (SAMPLE_MAX_PACKET_SIZE, [0x01, 0x02, 0x03, 0x04]),
        (u32::MAX, [0xFF, 0xFF, 0xFF, 0xFF]),
    ];

    for &(expected, wire_bytes) in cases {
        let mut props = Vec::new();
        props.push(SPEC_PROP_MAXIMUM_PACKET_SIZE);
        props.extend_from_slice(&wire_bytes);

        let body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &props, b"client");
        let connect = decode_connect_ok(&body, "MQTT 5 CONNECT with maximum packet size");
        let decoded_props = connect_props_ok(&connect, "MQTT 5 CONNECT maximum packet size");
        assert_eq!(decoded_props.maximum_packet_size, Some(expected));
    }

    // Minimal MQTT 5 CONNECT omits maximum packet size.
    let minimal_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"client");
    let minimal_connect = decode_connect_ok(&minimal_body, "minimal MQTT 5 CONNECT");
    let minimal_props = connect_props_ok(&minimal_connect, "minimal MQTT 5 CONNECT");
    assert_eq!(minimal_props.maximum_packet_size, None);

    // Zero maximum packet size fails with a protocol error.
    let zero_props = [SPEC_PROP_MAXIMUM_PACKET_SIZE, 0x00, 0x00, 0x00, 0x00];
    let zero_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &zero_props, b"client");
    assert_eq!(
        wire::decode_connect(&zero_body),
        Err(WireError::Protocol("maximum packet size is 0"))
    );

    // Duplicate maximum packet size fails with a protocol error.
    let mut dup_props = Vec::new();
    dup_props.push(SPEC_PROP_MAXIMUM_PACKET_SIZE);
    dup_props.extend_from_slice(&MIN_MAX_PACKET_SIZE.to_be_bytes());
    dup_props.push(SPEC_PROP_MAXIMUM_PACKET_SIZE);
    dup_props.extend_from_slice(&SAMPLE_MAX_PACKET_SIZE.to_be_bytes());
    let dup_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &dup_props, b"client");
    assert_eq!(
        wire::decode_connect(&dup_body),
        Err(WireError::Protocol("property is in the section two times"))
    );

    // Truncated 4-byte property value fails as malformed.
    let trunc_props = [SPEC_PROP_MAXIMUM_PACKET_SIZE, 0x00, 0x01];
    let trunc_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &trunc_props, b"client");
    assert_eq!(
        wire::decode_connect(&trunc_body),
        Err(WireError::Malformed("packet is truncated"))
    );
}

/// CONNECT decodes protocol levels 5, 4, and 3 and rejects unsupported name-level pairs.
#[test]
fn tc_039_connect_decodes_protocol_levels_and_rejects_invalid_pairs() {
    let v5_body = build_v5_connect(FLAG_CLEAN_START, DEFAULT_KEEPALIVE, &[], b"client");
    let v5_connect = decode_connect_ok(&v5_body, "MQTT 5 CONNECT version");
    assert_eq!(v5_connect.level, 5);
    assert!(v5_connect.properties.is_some());

    let v4_body = build_legacy_connect(b"MQTT", 4, FLAG_CLEAN_START, DEFAULT_KEEPALIVE, b"client");
    let v4_connect = decode_connect_ok(&v4_body, "MQTT 3.1.1 CONNECT version");
    assert_eq!(v4_connect.level, 4);
    assert!(v4_connect.properties.is_none());

    let v3_body =
        build_legacy_connect(b"MQIsdp", 3, FLAG_CLEAN_START, DEFAULT_KEEPALIVE, b"client");
    let v3_connect = decode_connect_ok(&v3_body, "MQTT 3.1 CONNECT version");
    assert_eq!(v3_connect.level, 3);
    assert!(v3_connect.properties.is_none());

    // Known protocol names with unsupported levels return an unsupported error.
    let unsupported_pairs: &[(&[u8], u8)] = &[
        (b"MQTT", 0),
        (b"MQTT", 3),
        (b"MQTT", 6),
        (b"MQIsdp", 4),
        (b"MQIsdp", 5),
    ];
    for &(name, level) in unsupported_pairs {
        let bad = build_legacy_connect(name, level, FLAG_CLEAN_START, DEFAULT_KEEPALIVE, b"c");
        assert_eq!(
            wire::decode_connect(&bad),
            Err(WireError::Unsupported("protocol level"))
        );
    }

    // Unknown protocol names fail as malformed.
    let bad_names: &[(&[u8], u8)] = &[(b"HTTP", 5), (b"MQTI", 4)];
    for &(name, level) in bad_names {
        let bad = build_legacy_connect(name, level, FLAG_CLEAN_START, DEFAULT_KEEPALIVE, b"c");
        assert_eq!(
            wire::decode_connect(&bad),
            Err(WireError::Malformed("protocol name"))
        );
    }
}
