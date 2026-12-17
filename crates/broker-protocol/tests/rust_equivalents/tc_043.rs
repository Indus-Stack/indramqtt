//! Wire codec tests for MQTT property identifiers, property validation, packet
//! flags, and packet field accessors.

use broker_protocol::wire::{
    self, kind, prop, Auth, AuthProperties, ConnackProperties, ConnectProperties, Disconnect,
    FixedHeader, ProblemInfo, PublishOut, WireError,
};

/// MQTT 3.1 protocol level.
const LEVEL_V31: u8 = 3;
/// MQTT 3.1.1 protocol level.
const LEVEL_V311: u8 = 4;
/// MQTT 5.0 protocol level.
const LEVEL_V5: u8 = 5;

/// CONNECT flag byte with clean start set.
const CONNECT_CLEAN_START: u8 = 0x02;
/// CONNECT flag byte with clean start, QoS 2 retained will, and username only.
const CONNECT_WILL_QOS2_USER_ONLY: u8 = 0xB6;
/// CONNECT flag byte with clean start and QoS 0 will set.
const CONNECT_CLEAN_WITH_WILL: u8 = 0x06;

/// PUBLISH fixed-header flags for QoS 0 with DUP set.
const PUBLISH_FLAGS_QOS0_DUP: u8 = 0x08;
/// PUBLISH fixed-header flags for QoS 1 with DUP clear and retain clear.
const PUBLISH_FLAGS_QOS1: u8 = 0x02;
/// PUBLISH fixed-header flags for QoS 1 with retain set.
const PUBLISH_FLAGS_QOS1_RETAIN: u8 = 0x03;
/// PUBLISH fixed-header flags for QoS 1 with DUP set.
const PUBLISH_FLAGS_QOS1_DUP: u8 = 0x0A;
/// PUBLISH fixed-header flags for reserved QoS 3.
const PUBLISH_FLAGS_QOS3: u8 = 0x06;

/// Unassigned MQTT 5.0 property identifier (0x04) for unknown-ID checks.
const UNKNOWN_PROP_ID_04: u8 = 0x04;
/// Unassigned MQTT 5.0 property identifier (0x2B) for unknown-ID checks.
const UNKNOWN_PROP_ID_2B: u8 = 0x2B;
/// Unassigned MQTT 5.0 property identifier 0xFF encoded as a two-byte varint.
const UNKNOWN_PROP_ID_FF_VARINT: [u8; 2] = [0xFF, 0x01];

/// MQTT 5.0 AUTH reason code for Continue Authentication.
const AUTH_CONTINUE: u8 = 0x18;
/// MQTT 5.0 CONNACK reason code for Bad User Name or Password.
const CONNACK_BAD_USER_OR_PASS: u8 = 0x86;
/// MQTT 5.0 PUBACK reason code for No Matching Subscribers.
const PUBACK_NO_MATCHING_SUBSCRIBERS: u8 = 0x10;

/// Appends one MQTT length-prefixed byte slice.
fn push_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Appends one MQTT UTF-8 string pair for a user property.
fn push_user_prop(key: &str, value: &str, out: &mut Vec<u8>) {
    out.push(prop::USER_PROPERTY as u8);
    push_bytes(key.as_bytes(), out);
    push_bytes(value.as_bytes(), out);
}

/// Builds a raw CONNECT packet body for protocol level 3, 4, or 5.
fn build_connect_body(
    proto_name: &[u8],
    level: u8,
    flags: u8,
    keepalive: u16,
    props: &[u8],
    client_id: &str,
    trailing: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    push_bytes(proto_name, &mut body);
    body.push(level);
    body.push(flags);
    body.extend_from_slice(&keepalive.to_be_bytes());
    if level == LEVEL_V5 {
        wire::encode_varint(props.len() as u32, &mut body);
        body.extend_from_slice(props);
    }
    push_bytes(client_id.as_bytes(), &mut body);
    body.extend_from_slice(trailing);
    body
}

/// Builds a raw MQTT 5.0 PUBLISH packet body with explicit property bytes.
fn build_publish_v5_body(
    topic: &str,
    packet_id: Option<u16>,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    push_bytes(topic.as_bytes(), &mut body);
    if let Some(pid) = packet_id {
        body.extend_from_slice(&pid.to_be_bytes());
    }
    wire::encode_varint(props.len() as u32, &mut body);
    body.extend_from_slice(props);
    body.extend_from_slice(payload);
    body
}

/// Parses one complete fixed header and returns the header and body slice.
fn parse_complete_frame(packet: &[u8]) -> (FixedHeader, &[u8]) {
    match wire::fixed_header(packet) {
        Ok(Some(header)) => {
            assert_eq!(
                header.packet_len(),
                packet.len(),
                "encoded packet length must match fixed header"
            );
            (header, &packet[header.header_len..])
        }
        Ok(None) => panic!("fixed_header reports incomplete frame"),
        Err(err) => panic!("fixed_header fails: {err}"),
    }
}

/// Constructs a baseline outbound PUBLISH with clear flags and no properties.
fn baseline_publish_out<'a>(
    topic: &'a str,
    qos: u8,
    packet_id: u16,
    payload: &'a [u8],
) -> PublishOut<'a> {
    PublishOut {
        dup: false,
        qos,
        retain: false,
        topic,
        packet_id,
        alias: 0,
        subscription_id: 0,
        subscription_ids: &[],
        payload_format: 0,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: &[],
        payload,
    }
}

/// Checks that all 27 MQTT 5.0 property identifiers decode or encode cleanly
/// and unknown identifier 0xFF fails as malformed.
#[test]
fn tc_043_property_ids_recognized_and_unknown_0xff_rejected() {
    // Assert all 27 wire::prop constants match the MQTT 5.0 specification numeric IDs.
    let spec_ids: &[(u32, u32)] = &[
        (prop::PAYLOAD_FORMAT, 0x01),
        (prop::MESSAGE_EXPIRY, 0x02),
        (prop::CONTENT_TYPE, 0x03),
        (prop::RESPONSE_TOPIC, 0x08),
        (prop::CORRELATION_DATA, 0x09),
        (prop::SUBSCRIPTION_ID, 0x0B),
        (prop::SESSION_EXPIRY, 0x11),
        (prop::ASSIGNED_CLIENT_ID, 0x12),
        (prop::SERVER_KEEP_ALIVE, 0x13),
        (prop::AUTH_METHOD, 0x15),
        (prop::AUTH_DATA, 0x16),
        (prop::REQUEST_PROBLEM_INFO, 0x17),
        (prop::WILL_DELAY_INTERVAL, 0x18),
        (prop::REQUEST_RESPONSE_INFO, 0x19),
        (prop::RESPONSE_INFORMATION, 0x1A),
        (prop::SERVER_REFERENCE, 0x1C),
        (prop::REASON_STRING, 0x1F),
        (prop::RECEIVE_MAXIMUM, 0x21),
        (prop::TOPIC_ALIAS_MAXIMUM, 0x22),
        (prop::TOPIC_ALIAS, 0x23),
        (prop::MAXIMUM_QOS, 0x24),
        (prop::RETAIN_AVAILABLE, 0x25),
        (prop::USER_PROPERTY, 0x26),
        (prop::MAXIMUM_PACKET_SIZE, 0x27),
        (prop::WILDCARD_SUBSCRIPTION_AVAILABLE, 0x28),
        (prop::SUBSCRIPTION_IDENTIFIERS_AVAILABLE, 0x29),
        (prop::SHARED_SUBSCRIPTION_AVAILABLE, 0x2A),
    ];
    assert_eq!(spec_ids.len(), 27);
    for &(actual_id, spec_id) in spec_ids {
        assert_eq!(
            actual_id, spec_id,
            "wire::prop constant must match MQTT 5.0 numeric ID 0x{spec_id:02X}"
        );
    }

    // Check CONNECT properties (9 IDs) plus Will properties (7 IDs, 6 new) using literal spec IDs.
    let mut conn_props = Vec::new();
    conn_props.extend_from_slice(&[0x11, 0, 0, 0, 10]);
    conn_props.extend_from_slice(&[0x21, 0, 5]);
    conn_props.extend_from_slice(&[0x27, 0, 0, 4, 0]);
    conn_props.extend_from_slice(&[0x22, 0, 8]);
    conn_props.extend_from_slice(&[0x19, 1]);
    conn_props.extend_from_slice(&[0x17, 0]);
    conn_props.push(0x15);
    push_bytes(b"PLAIN", &mut conn_props);
    conn_props.push(0x16);
    push_bytes(b"secret", &mut conn_props);
    conn_props.push(0x26);
    push_bytes(b"ck", &mut conn_props);
    push_bytes(b"cv", &mut conn_props);

    let mut will_props = Vec::new();
    will_props.extend_from_slice(&[0x18, 0, 0, 0, 7]);
    will_props.extend_from_slice(&[0x01, 1]);
    will_props.extend_from_slice(&[0x02, 0, 0, 0, 30]);
    will_props.push(0x03);
    push_bytes(b"text/plain", &mut will_props);
    will_props.push(0x08);
    push_bytes(b"reply/will", &mut will_props);
    will_props.push(0x09);
    push_bytes(b"cid", &mut will_props);
    will_props.push(0x26);
    push_bytes(b"wk", &mut will_props);
    push_bytes(b"wv", &mut will_props);

    let mut will_tail = Vec::new();
    wire::encode_varint(will_props.len() as u32, &mut will_tail);
    will_tail.extend_from_slice(&will_props);
    push_bytes(b"will/t", &mut will_tail);
    push_bytes(b"bye", &mut will_tail);

    let connect_body = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_CLEAN_WITH_WILL,
        60,
        &conn_props,
        "c-all-props",
        &will_tail,
    );
    let decoded_conn = match wire::decode_connect(&connect_body) {
        Ok(c) => c,
        Err(err) => panic!("CONNECT with all valid properties must decode: {err}"),
    };
    let Some(cprops) = decoded_conn.properties else {
        panic!("MQTT 5 CONNECT must hold properties");
    };
    assert_eq!(cprops.session_expiry, Some(10));
    assert_eq!(cprops.receive_maximum, Some(5));
    assert_eq!(cprops.maximum_packet_size, Some(1024));
    assert_eq!(cprops.topic_alias_maximum, Some(8));
    assert_eq!(cprops.request_response_info, Some(1));
    assert_eq!(cprops.request_problem_info, Some(0));
    assert_eq!(cprops.auth_method.as_deref(), Some("PLAIN"));
    assert_eq!(cprops.auth_data.as_deref(), Some(&b"secret"[..]));
    assert_eq!(
        cprops.user_properties,
        vec![("ck".to_string(), "cv".to_string())]
    );
    let Some(will) = decoded_conn.will else {
        panic!("CONNECT must hold decoded will");
    };
    assert_eq!(will.will_delay_interval, 7);
    assert_eq!(will.payload_format, 1);
    assert_eq!(will.message_expiry, Some(30));
    assert_eq!(will.content_type.as_deref(), Some("text/plain"));
    assert_eq!(will.response_topic.as_deref(), Some("reply/will"));
    assert_eq!(will.correlation_data.as_deref(), Some(&b"cid"[..]));
    assert_eq!(
        will.user_properties,
        vec![("wk".to_string(), "wv".to_string())]
    );

    // Check PUBLISH Topic Alias (ID 35) and SUBSCRIBE Subscription Identifier (ID 11).
    let pub_props = [0x23, 0, 4];
    let pub_body = build_publish_v5_body("t", None, &pub_props, b"p");
    let decoded_pub = match wire::decode_publish(0x00, &pub_body, LEVEL_V5) {
        Ok(p) => p,
        Err(err) => panic!("PUBLISH with Topic Alias must decode: {err}"),
    };
    assert_eq!(decoded_pub.alias, Some(4));

    let sub_body = [0, 1, 2, 0x0B, 9, 0, 1, b't', 0];
    let decoded_sub = match wire::decode_subscribe(&sub_body, LEVEL_V5) {
        Ok(s) => s,
        Err(err) => panic!("SUBSCRIBE with Subscription Identifier must decode: {err}"),
    };
    assert_eq!(decoded_sub.subscription_id, 9);

    // Check AUTH Reason String (ID 31) and DISCONNECT Server Reference (ID 28).
    let mut auth_props = Vec::new();
    auth_props.push(0x1F);
    push_bytes(b"ok", &mut auth_props);
    let mut auth_body = vec![0x00];
    wire::encode_varint(auth_props.len() as u32, &mut auth_body);
    auth_body.extend_from_slice(&auth_props);
    let decoded_auth = match wire::decode_auth(&auth_body, LEVEL_V5) {
        Ok(a) => a,
        Err(err) => panic!("AUTH with Reason String must decode: {err}"),
    };
    assert_eq!(decoded_auth.properties.reason_string.as_deref(), Some("ok"));

    let disc_srv_ref = [0x00, 4, 0x1C, 0, 1, b's'];
    assert_eq!(
        wire::decode_disconnect(&disc_srv_ref, LEVEL_V5),
        Err(WireError::Protocol(
            "server reference is not permitted from a client"
        ))
    );

    // Check remaining server-only CONNACK property IDs (10 IDs) in property walking and encoding.
    let server_only_props: &[(u32, &[u8])] = &[
        (prop::ASSIGNED_CLIENT_ID, &[18, 0, 1, b'a']),
        (prop::SERVER_KEEP_ALIVE, &[19, 0, 30]),
        (prop::RESPONSE_INFORMATION, &[26, 0, 1, b'r']),
        (prop::SERVER_REFERENCE, &[28, 0, 1, b'h']),
        (prop::REASON_STRING, &[31, 0, 1, b'x']),
        (prop::MAXIMUM_QOS, &[36, 1]),
        (prop::RETAIN_AVAILABLE, &[37, 1]),
        (prop::WILDCARD_SUBSCRIPTION_AVAILABLE, &[40, 1]),
        (prop::SUBSCRIPTION_IDENTIFIERS_AVAILABLE, &[41, 1]),
        (prop::SHARED_SUBSCRIPTION_AVAILABLE, &[42, 1]),
    ];
    for &(expected_id, raw_prop) in server_only_props {
        assert_eq!(u32::from(raw_prop[0]), expected_id);
        let body = build_connect_body(
            b"MQTT",
            LEVEL_V5,
            CONNECT_CLEAN_START,
            0,
            raw_prop,
            "c",
            &[],
        );
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Malformed("property is not permitted in CONNECT")),
            "server property ID {expected_id} must fail as disallowed, not unknown"
        );
    }

    let mut connack_out = Vec::new();
    wire::encode_connack_v5(
        false,
        0,
        &ConnackProperties {
            server_keep_alive: Some(30),
            assigned_client_id: Some("a"),
            response_information: Some("r"),
            maximum_qos: Some(1),
            retain_available: Some(true),
            wildcard_subscription_available: Some(true),
            subscription_identifiers_available: Some(true),
            shared_subscription_available: Some(false),
            server_reference: Some("h"),
            reason_string: Some("x"),
            ..ConnackProperties::default()
        },
        &mut connack_out,
    );
    let (hdr, connack_body) = parse_complete_frame(&connack_out);
    assert_eq!(hdr.kind, kind::CONNACK);
    assert_eq!(
        connack_body,
        [
            0x00, 0x00, 29, 19, 0, 30, 18, 0, 1, b'a', 26, 0, 1, b'r', 36, 1, 37, 1, 40, 1, 41, 1,
            42, 0, 28, 0, 1, b'h', 31, 0, 1, b'x',
        ]
    );

    // Check unknown property IDs 0xFF (varint [0xFF, 0x01]), 0x04, and 0x2B across decoders.
    let unknown_sections: &[&[u8]] = &[
        &[
            UNKNOWN_PROP_ID_FF_VARINT[0],
            UNKNOWN_PROP_ID_FF_VARINT[1],
            0x00,
        ],
        &[UNKNOWN_PROP_ID_04, 0x0A],
        &[UNKNOWN_PROP_ID_2B, 0x01],
    ];
    for &section in unknown_sections {
        let conn = build_connect_body(b"MQTT", LEVEL_V5, CONNECT_CLEAN_START, 0, section, "c", &[]);
        assert_eq!(
            wire::decode_connect(&conn),
            Err(WireError::Malformed("unknown property identifier"))
        );
        let pub_b = build_publish_v5_body("t", None, section, b"");
        assert_eq!(
            wire::decode_publish(0x00, &pub_b, LEVEL_V5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        let mut sub_b = vec![0x00, 0x01];
        wire::encode_varint(section.len() as u32, &mut sub_b);
        sub_b.extend_from_slice(section);
        sub_b.extend_from_slice(&[0x00, 0x01, b't', 0x00]);
        assert_eq!(
            wire::decode_subscribe(&sub_b, LEVEL_V5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        let mut disc_b = vec![0x00];
        wire::encode_varint(section.len() as u32, &mut disc_b);
        disc_b.extend_from_slice(section);
        assert_eq!(
            wire::decode_disconnect(&disc_b, LEVEL_V5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        let mut auth_b = vec![0x00];
        wire::encode_varint(section.len() as u32, &mut auth_b);
        auth_b.extend_from_slice(section);
        assert_eq!(
            wire::decode_auth(&auth_b, LEVEL_V5),
            Err(WireError::Malformed("unknown property identifier"))
        );
    }
}

/// Checks that valid CONNECT properties decode and unknown or disallowed
/// identifiers fail validation.
#[test]
fn tc_043_connect_properties_accept_valid_and_reject_unknown_or_disallowed() {
    let valid_props = [
        prop::SESSION_EXPIRY as u8,
        0,
        0,
        0,
        1,
        prop::MAXIMUM_PACKET_SIZE as u8,
        0,
        0,
        0,
        255,
    ];
    let body = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_CLEAN_START,
        0,
        &valid_props,
        "cid",
        &[],
    );
    let connect = match wire::decode_connect(&body) {
        Ok(c) => c,
        Err(err) => {
            panic!("CONNECT with valid session expiry and max packet size must decode: {err}")
        }
    };
    let Some(props) = connect.properties else {
        panic!("MQTT 5 CONNECT must include properties");
    };
    assert_eq!(props.session_expiry, Some(1));
    assert_eq!(props.maximum_packet_size, Some(255));

    // Reject unknown property identifiers in CONNECT.
    let unknown_body = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_CLEAN_START,
        0,
        &[UNKNOWN_PROP_ID_04, 10],
        "cid",
        &[],
    );
    assert_eq!(
        wire::decode_connect(&unknown_body),
        Err(WireError::Malformed("unknown property identifier"))
    );

    let unknown_ff_body = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_CLEAN_START,
        0,
        &[
            UNKNOWN_PROP_ID_FF_VARINT[0],
            UNKNOWN_PROP_ID_FF_VARINT[1],
            10,
        ],
        "cid",
        &[],
    );
    assert_eq!(
        wire::decode_connect(&unknown_ff_body),
        Err(WireError::Malformed("unknown property identifier"))
    );

    // Reject a valid MQTT 5 property that CONNECT forbids.
    let disallowed_body = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_CLEAN_START,
        0,
        &[prop::PAYLOAD_FORMAT as u8, 1],
        "cid",
        &[],
    );
    assert_eq!(
        wire::decode_connect(&disallowed_body),
        Err(WireError::Malformed("property is not permitted in CONNECT"))
    );
}

/// Checks MQTT 5.0 property value decoding for binary, string, and user pairs
/// and rejects out-of-range or truncated values.
#[test]
fn tc_043_property_value_validation_and_bounds() {
    // Decode Correlation Data, single User Property, and repeated User Properties on PUBLISH.
    let mut pub_props = Vec::new();
    pub_props.push(prop::CORRELATION_DATA as u8);
    push_bytes(b"correlation-id", &mut pub_props);
    push_user_prop("Prop", "Val", &mut pub_props);
    push_user_prop("Prop2", "Val2", &mut pub_props);
    let pub_body = build_publish_v5_body("t", None, &pub_props, b"data");
    let decoded_pub = match wire::decode_publish(0x00, &pub_body, LEVEL_V5) {
        Ok(p) => p,
        Err(err) => panic!("PUBLISH with Correlation Data and User Properties must decode: {err}"),
    };
    assert_eq!(decoded_pub.correlation_data, Some(&b"correlation-id"[..]));
    assert_eq!(
        decoded_pub.user_properties,
        vec![("Prop", "Val"), ("Prop2", "Val2")]
    );

    // Decode Reason String and User Property on AUTH, PUBACK, and DISCONNECT.
    let mut reason_props = Vec::new();
    reason_props.push(prop::REASON_STRING as u8);
    push_bytes(b"Unknown Reason", &mut reason_props);
    push_user_prop("Prop", "Val", &mut reason_props);

    let mut auth_body = vec![0x00];
    wire::encode_varint(reason_props.len() as u32, &mut auth_body);
    auth_body.extend_from_slice(&reason_props);
    let decoded_auth = match wire::decode_auth(&auth_body, LEVEL_V5) {
        Ok(a) => a,
        Err(err) => panic!("AUTH with Reason String and User Property must decode: {err}"),
    };
    assert_eq!(
        decoded_auth.properties.reason_string.as_deref(),
        Some("Unknown Reason")
    );
    assert_eq!(
        decoded_auth.properties.user_properties,
        vec![("Prop".to_string(), "Val".to_string())]
    );

    let mut ack_body = vec![0x00, 0x05, 0x00];
    wire::encode_varint(reason_props.len() as u32, &mut ack_body);
    ack_body.extend_from_slice(&reason_props);
    assert_eq!(
        wire::decode_ack(kind::PUBACK, &ack_body, LEVEL_V5),
        Ok((5, 0))
    );

    let mut disc_body = vec![0x00];
    wire::encode_varint(reason_props.len() as u32, &mut disc_body);
    disc_body.extend_from_slice(&reason_props);
    assert_eq!(
        wire::decode_disconnect(&disc_body, LEVEL_V5),
        Ok(Disconnect {
            reason: 0,
            session_expiry: None,
        })
    );

    // Reject Payload Format Indicator values above 1 in PUBLISH and Will Properties.
    for invalid_fmt in [2u8, 0xFF] {
        let bad_pub =
            build_publish_v5_body("t", None, &[prop::PAYLOAD_FORMAT as u8, invalid_fmt], b"");
        assert_eq!(
            wire::decode_publish(0x00, &bad_pub, LEVEL_V5),
            Err(WireError::Malformed("property is not permitted in PUBLISH"))
        );

        let mut bad_will = vec![2, prop::PAYLOAD_FORMAT as u8, invalid_fmt];
        push_bytes(b"w", &mut bad_will);
        push_bytes(b"p", &mut bad_will);
        let bad_conn = build_connect_body(
            b"MQTT",
            LEVEL_V5,
            CONNECT_CLEAN_WITH_WILL,
            0,
            &[],
            "cid",
            &bad_will,
        );
        assert_eq!(
            wire::decode_connect(&bad_conn),
            Err(WireError::Malformed(
                "will payload format indicator is not 0 or 1"
            ))
        );
    }

    // Encode Server Keep Alive at 16-bit unsigned bounds 0 and 0xFFFF in CONNACK.
    for keep_alive in [0u16, u16::MAX] {
        let mut out = Vec::new();
        wire::encode_connack_v5(
            false,
            0,
            &ConnackProperties {
                server_keep_alive: Some(keep_alive),
                ..ConnackProperties::default()
            },
            &mut out,
        );
        let [hi, lo] = keep_alive.to_be_bytes();
        assert_eq!(
            out,
            [
                0x20,
                0x06,
                0x00,
                0x00,
                0x03,
                prop::SERVER_KEEP_ALIVE as u8,
                hi,
                lo
            ]
        );
    }

    // Decode Will Delay Interval at 32-bit unsigned bounds and reject truncation.
    for delay in [0u32, u32::MAX] {
        let [b0, b1, b2, b3] = delay.to_be_bytes();
        let mut will_tail = vec![5, prop::WILL_DELAY_INTERVAL as u8, b0, b1, b2, b3];
        push_bytes(b"w", &mut will_tail);
        push_bytes(b"p", &mut will_tail);
        let conn = build_connect_body(
            b"MQTT",
            LEVEL_V5,
            CONNECT_CLEAN_WITH_WILL,
            0,
            &[],
            "cid",
            &will_tail,
        );
        let decoded = match wire::decode_connect(&conn) {
            Ok(c) => c,
            Err(err) => panic!("Will Delay Interval {delay} must decode: {err}"),
        };
        let Some(will) = decoded.will else {
            panic!("CONNECT must include decoded will");
        };
        assert_eq!(will.will_delay_interval, delay);
    }

    let mut trunc_will = vec![3, prop::WILL_DELAY_INTERVAL as u8, 0x00, 0xFF];
    push_bytes(b"w", &mut trunc_will);
    push_bytes(b"p", &mut trunc_will);
    let trunc_conn = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_CLEAN_WITH_WILL,
        0,
        &[],
        "cid",
        &trunc_will,
    );
    assert_eq!(
        wire::decode_connect(&trunc_conn),
        Err(WireError::Malformed("truncated will delay interval"))
    );

    // Reject out-of-range CONNECT numeric property values as protocol errors.
    let invalid_connect_props: &[(&[u8], WireError)] = &[
        (
            &[prop::RECEIVE_MAXIMUM as u8, 0, 0],
            WireError::Protocol("receive maximum is 0"),
        ),
        (
            &[prop::MAXIMUM_PACKET_SIZE as u8, 0, 0, 0, 0],
            WireError::Protocol("maximum packet size is 0"),
        ),
        (
            &[prop::REQUEST_RESPONSE_INFO as u8, 2],
            WireError::Protocol("request response information is not 0 or 1"),
        ),
        (
            &[prop::REQUEST_PROBLEM_INFO as u8, 2],
            WireError::Protocol("request problem information is not 0 or 1"),
        ),
    ];
    for &(props, expected_err) in invalid_connect_props {
        let body = build_connect_body(b"MQTT", LEVEL_V5, CONNECT_CLEAN_START, 0, props, "cid", &[]);
        assert_eq!(wire::decode_connect(&body), Err(expected_err));
    }
}

/// Checks that AUTH encoding and decoding preserve reason code 0 with empty
/// properties and populate all AUTH property fields.
#[test]
fn tc_043_auth_packet_reason_and_properties() {
    let mut compact = Vec::new();
    wire::encode_auth(0, None, None, &mut compact);
    assert_eq!(compact, [0xF0, 0x00]);
    let (hdr, body) = parse_complete_frame(&compact);
    assert_eq!(hdr.kind, kind::AUTH);
    assert_eq!(hdr.flags, 0x00);
    assert_eq!(
        wire::decode_auth(body, LEVEL_V5),
        Ok(Auth {
            reason: 0,
            properties: AuthProperties::default(),
        })
    );

    // Encode non-zero AUTH with method and data and round-trip through decode_auth.
    let mut encoded_continue = Vec::new();
    wire::encode_auth(
        AUTH_CONTINUE,
        Some("SCRAM"),
        Some(b"tok"),
        &mut encoded_continue,
    );
    let expected_continue = [
        0xF0,
        0x10,
        AUTH_CONTINUE,
        0x0E,
        0x15,
        0x00,
        0x05,
        b'S',
        b'C',
        b'R',
        b'A',
        b'M',
        0x16,
        0x00,
        0x03,
        b't',
        b'o',
        b'k',
    ];
    assert_eq!(encoded_continue, expected_continue);
    let (hdr_cont, body_cont) = parse_complete_frame(&encoded_continue);
    assert_eq!(hdr_cont.kind, kind::AUTH);
    assert_eq!(hdr_cont.flags, 0x00);
    assert_eq!(
        wire::decode_auth(body_cont, LEVEL_V5),
        Ok(Auth {
            reason: AUTH_CONTINUE,
            properties: AuthProperties {
                auth_method: Some("SCRAM".to_string()),
                auth_data: Some(b"tok".to_vec()),
                reason_string: None,
                user_properties: Vec::new(),
            },
        })
    );

    // Decode explicit reason 0 with a zero-length property section.
    assert_eq!(
        wire::decode_auth(&[0x00, 0x00], LEVEL_V5),
        Ok(Auth {
            reason: 0,
            properties: AuthProperties::default(),
        })
    );

    // Decode AUTH with method, data, reason string, and user property.
    let mut props = Vec::new();
    props.push(prop::AUTH_METHOD as u8);
    push_bytes(b"SCRAM-SHA-256", &mut props);
    props.push(prop::AUTH_DATA as u8);
    push_bytes(b"nonce-1", &mut props);
    props.push(prop::REASON_STRING as u8);
    push_bytes(b"continue", &mut props);
    push_user_prop("step", "1", &mut props);

    let mut full_body = vec![AUTH_CONTINUE];
    wire::encode_varint(props.len() as u32, &mut full_body);
    full_body.extend_from_slice(&props);
    assert_eq!(
        wire::decode_auth(&full_body, LEVEL_V5),
        Ok(Auth {
            reason: AUTH_CONTINUE,
            properties: AuthProperties {
                auth_method: Some("SCRAM-SHA-256".to_string()),
                auth_data: Some(b"nonce-1".to_vec()),
                reason_string: Some("continue".to_string()),
                user_properties: vec![("step".to_string(), "1".to_string())],
            },
        })
    );
}

/// Checks that CONNACK encoding writes exact acknowledgement flags, reason
/// code, and empty property length across MQTT 3.1.1 and 5.0.
#[test]
fn tc_043_connack_flags_reason_and_empty_properties() {
    let mut v5_zero = Vec::new();
    wire::encode_connack_v5(false, 0, &ConnackProperties::default(), &mut v5_zero);
    assert_eq!(v5_zero, [0x20, 0x03, 0x00, 0x00, 0x00]);
    let (hdr, body) = parse_complete_frame(&v5_zero);
    assert_eq!(hdr.kind, kind::CONNACK);
    assert_eq!(hdr.flags, 0x00);
    assert_eq!(body, [0x00, 0x00, 0x00]);

    let mut v5_present = Vec::new();
    wire::encode_connack_v5(true, 0, &ConnackProperties::default(), &mut v5_present);
    assert_eq!(v5_present, [0x20, 0x03, 0x01, 0x00, 0x00]);

    let mut v5_denied = Vec::new();
    wire::encode_connack_v5(
        false,
        CONNACK_BAD_USER_OR_PASS,
        &ConnackProperties::default(),
        &mut v5_denied,
    );
    assert_eq!(
        v5_denied,
        [0x20, 0x03, 0x00, CONNACK_BAD_USER_OR_PASS, 0x00]
    );

    let mut v4_zero = Vec::new();
    wire::encode_connack(false, 0, LEVEL_V311, &mut v4_zero);
    assert_eq!(v4_zero, [0x20, 0x02, 0x00, 0x00]);
    let (hdr4, body4) = parse_complete_frame(&v4_zero);
    assert_eq!(hdr4.kind, kind::CONNACK);
    assert_eq!(body4, [0x00, 0x00]);
}

/// Checks that CONNECT decoding extracts level, clean start, keepalive, client
/// identifier, QoS 2 retained will fields, username, and absent password.
#[test]
fn tc_043_connect_decode_all_fields_and_will_qos2() {
    // Decode MQTT 3.1.1 CONNECT with QoS 2 retained will, username, and no password.
    let mut v4_tail = Vec::new();
    push_bytes(b"topic", &mut v4_tail);
    push_bytes(b"payload", &mut v4_tail);
    push_bytes(b"username", &mut v4_tail);

    let v4_body = build_connect_body(
        b"MQTT",
        LEVEL_V311,
        CONNECT_WILL_QOS2_USER_ONLY,
        0,
        &[],
        "clientid",
        &v4_tail,
    );
    let conn4 = match wire::decode_connect(&v4_body) {
        Ok(c) => c,
        Err(err) => panic!("v3.1.1 CONNECT with QoS 2 will must decode: {err}"),
    };
    assert_eq!(conn4.level, LEVEL_V311);
    assert!(conn4.clean_start);
    assert_eq!(conn4.keepalive, 0);
    assert_eq!(conn4.client_id, "clientid");
    assert_eq!(conn4.username.as_deref(), Some("username"));
    assert_eq!(conn4.password, None);
    assert_eq!(conn4.properties, None);
    let Some(will4) = conn4.will else {
        panic!("v3.1.1 CONNECT must hold will");
    };
    assert_eq!(will4.qos, 2);
    assert!(will4.retain);
    assert_eq!(will4.topic, "topic");
    assert_eq!(will4.payload, b"payload");
    assert_eq!(will4.will_delay_interval, 0);
    assert_eq!(will4.payload_format, 0);
    assert_eq!(will4.message_expiry, None);
    assert_eq!(will4.content_type, None);
    assert_eq!(will4.response_topic, None);
    assert_eq!(will4.correlation_data, None);
    assert!(will4.user_properties.is_empty());

    // Decode MQTT 5.0 CONNECT with empty connect properties and empty will properties.
    let mut v5_tail = vec![0x00];
    push_bytes(b"topic", &mut v5_tail);
    push_bytes(b"payload", &mut v5_tail);
    push_bytes(b"username", &mut v5_tail);

    let v5_body = build_connect_body(
        b"MQTT",
        LEVEL_V5,
        CONNECT_WILL_QOS2_USER_ONLY,
        0,
        &[],
        "clientid",
        &v5_tail,
    );
    let conn5 = match wire::decode_connect(&v5_body) {
        Ok(c) => c,
        Err(err) => panic!("v5 CONNECT with QoS 2 will must decode: {err}"),
    };
    assert_eq!(conn5.level, LEVEL_V5);
    assert!(conn5.clean_start);
    assert_eq!(conn5.keepalive, 0);
    assert_eq!(conn5.client_id, "clientid");
    assert_eq!(conn5.username.as_deref(), Some("username"));
    assert_eq!(conn5.password, None);
    assert_eq!(conn5.properties, Some(ConnectProperties::default()));
    let Some(will5) = conn5.will else {
        panic!("v5 CONNECT must hold will");
    };
    assert_eq!(will5.qos, 2);
    assert!(will5.retain);
    assert_eq!(will5.topic, "topic");
    assert_eq!(will5.payload, b"payload");
    assert!(will5.user_properties.is_empty());
}

/// Checks that DISCONNECT encoding and decoding preserve zero and non-zero
/// reason codes and parse MQTT 5.0 properties.
#[test]
fn tc_043_disconnect_reason_and_properties() {
    let mut out = Vec::new();
    wire::encode_disconnect_v5(0, &mut out);
    assert_eq!(out, [0xE0, 0x00]);
    let (hdr, body) = parse_complete_frame(&out);
    assert_eq!(hdr.kind, kind::DISCONNECT);
    assert_eq!(hdr.flags, 0x00);
    assert_eq!(
        wire::decode_disconnect(body, LEVEL_V5),
        Ok(Disconnect {
            reason: 0,
            session_expiry: None,
        })
    );

    // Encode and decode non-zero DISCONNECT reason (Disconnect with Will Message, 0x04).
    let mut with_will = Vec::new();
    wire::encode_disconnect_v5(wire::DISCONNECT_WITH_WILL, &mut with_will);
    assert_eq!(with_will, [0xE0, 0x01, 0x04]);
    let (hdr_will, body_will) = parse_complete_frame(&with_will);
    assert_eq!(hdr_will.kind, kind::DISCONNECT);
    assert_eq!(hdr_will.flags, 0x00);
    assert_eq!(
        wire::decode_disconnect(body_will, LEVEL_V5),
        Ok(Disconnect {
            reason: wire::DISCONNECT_WITH_WILL,
            session_expiry: None,
        })
    );

    // Decode explicit reason 0 with omitted or zero-length property section.
    assert_eq!(
        wire::decode_disconnect(&[0x00], LEVEL_V5),
        Ok(Disconnect {
            reason: 0,
            session_expiry: None,
        })
    );
    assert_eq!(
        wire::decode_disconnect(&[0x00, 0x00], LEVEL_V5),
        Ok(Disconnect {
            reason: 0,
            session_expiry: None,
        })
    );

    // Decode non-zero DISCONNECT with Session Expiry Interval, Reason String, and User Property.
    let mut props = Vec::new();
    props.extend_from_slice(&[prop::SESSION_EXPIRY as u8, 0, 0, 0, 90]);
    props.push(prop::REASON_STRING as u8);
    push_bytes(b"will", &mut props);
    push_user_prop("k", "v", &mut props);
    let mut body_with_props = vec![wire::DISCONNECT_WITH_WILL];
    wire::encode_varint(props.len() as u32, &mut body_with_props);
    body_with_props.extend_from_slice(&props);
    assert_eq!(
        wire::decode_disconnect(&body_with_props, LEVEL_V5),
        Ok(Disconnect {
            reason: wire::DISCONNECT_WITH_WILL,
            session_expiry: Some(90),
        })
    );
}

/// Checks PUBLISH DUP flag encoding and decoding on QoS 1 and rejects DUP=1 on
/// QoS 0 for MQTT 3.1.1 and 5.0.
#[test]
fn tc_043_publish_dup_flag_encode_and_decode() {
    for level in [LEVEL_V311, LEVEL_V5] {
        let mut clear_out = Vec::new();
        let clear_pkt = baseline_publish_out("t", 1, 1, b"msg");
        if let Err(err) = wire::encode_publish(&clear_pkt, level, &mut clear_out) {
            panic!("encode_publish DUP=false level {level} fails: {err}");
        }
        let (clear_hdr, clear_body) = parse_complete_frame(&clear_out);
        assert_eq!(clear_hdr.flags, PUBLISH_FLAGS_QOS1);
        let decoded_clear = match wire::decode_publish(clear_hdr.flags, clear_body, level) {
            Ok(p) => p,
            Err(err) => panic!("decode_publish DUP=false level {level} fails: {err}"),
        };
        assert!(!decoded_clear.dup);

        let mut dup_out = Vec::new();
        let mut dup_pkt = baseline_publish_out("t", 1, 1, b"msg");
        dup_pkt.dup = true;
        if let Err(err) = wire::encode_publish(&dup_pkt, level, &mut dup_out) {
            panic!("encode_publish DUP=true level {level} fails: {err}");
        }
        let (dup_hdr, dup_body) = parse_complete_frame(&dup_out);
        assert_eq!(dup_hdr.flags, PUBLISH_FLAGS_QOS1_DUP);
        let decoded_dup = match wire::decode_publish(dup_hdr.flags, dup_body, level) {
            Ok(p) => p,
            Err(err) => panic!("decode_publish DUP=true level {level} fails: {err}"),
        };
        assert!(decoded_dup.dup);

        // Reject QoS 0 with DUP=1 on MQTT 3.1.1 and 5.0.
        let qos0_body: &[u8] = if level == LEVEL_V5 {
            &[0, 1, b't', 0]
        } else {
            &[0, 1, b't']
        };
        assert_eq!(
            wire::decode_publish(PUBLISH_FLAGS_QOS0_DUP, qos0_body, level),
            Err(WireError::Protocol("DUP with QoS 0"))
        );
    }
}

/// Checks that CONNECT accepts valid protocol-name pairs and rejects mismatched
/// pairs or unknown protocol names.
#[test]
fn tc_043_connect_protocol_name_pairs_validated() {
    let valid_pairs: &[(&[u8], u8)] = &[
        (b"MQIsdp", LEVEL_V31),
        (b"MQTT", LEVEL_V311),
        (b"MQTT", LEVEL_V5),
    ];
    for &(proto_name, level) in valid_pairs {
        let body = build_connect_body(proto_name, level, CONNECT_CLEAN_START, 0, &[], "cid", &[]);
        let decoded = match wire::decode_connect(&body) {
            Ok(c) => c,
            Err(err) => panic!("valid pair ({proto_name:?}, {level}) must decode: {err}"),
        };
        assert_eq!(decoded.level, level);
    }

    let mismatched_pairs: &[(&[u8], u8)] = &[
        (b"MQIsdp", LEVEL_V311),
        (b"MQIsdp", LEVEL_V5),
        (b"MQTT", LEVEL_V31),
    ];
    for &(proto_name, level) in mismatched_pairs {
        let body = build_connect_body(proto_name, level, CONNECT_CLEAN_START, 0, &[], "cid", &[]);
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Unsupported("protocol level"))
        );
    }

    for &(bad_name, level) in &[(&b"MQTT-SN"[..], 1u8), (&b"BADP"[..], LEVEL_V311)] {
        let body = build_connect_body(bad_name, level, CONNECT_CLEAN_START, 0, &[], "cid", &[]);
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Malformed("protocol name"))
        );
    }
}

/// Checks that CONNECT decodes protocol levels 3, 4, and 5 with version-matched
/// properties presence and rejects unsupported levels.
#[test]
fn tc_043_connect_protocol_version_levels_3_4_5() {
    let cases: &[(&[u8], u8, bool)] = &[
        (b"MQIsdp", LEVEL_V31, false),
        (b"MQTT", LEVEL_V311, false),
        (b"MQTT", LEVEL_V5, true),
    ];
    for &(name, level, expect_props) in cases {
        let body = build_connect_body(name, level, CONNECT_CLEAN_START, 30, &[], "cid", &[]);
        let decoded = match wire::decode_connect(&body) {
            Ok(c) => c,
            Err(err) => panic!("CONNECT level {level} must decode: {err}"),
        };
        assert_eq!(decoded.level, level);
        if expect_props {
            assert_eq!(decoded.properties, Some(ConnectProperties::default()));
        } else {
            assert_eq!(decoded.properties, None);
        }
    }

    for unsupported_level in [0u8, 2, 6] {
        let body = build_connect_body(
            b"MQTT",
            unsupported_level,
            CONNECT_CLEAN_START,
            0,
            &[],
            "cid",
            &[],
        );
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Unsupported("protocol level"))
        );
    }
}

/// Checks that PUBACK encoding and decoding preserve packet ID 1, zero and
/// non-zero reason codes, and MQTT 5.0 problem properties.
#[test]
fn tc_043_puback_packet_id_reason_and_properties() {
    let mut compact = Vec::new();
    wire::encode_ack(kind::PUBACK, 1, 0, LEVEL_V5, &mut compact);
    assert_eq!(compact, [0x40, 0x02, 0x00, 0x01]);
    let (hdr, body) = parse_complete_frame(&compact);
    assert_eq!(hdr.kind, kind::PUBACK);
    assert_eq!(hdr.flags, 0x00);
    assert_eq!(wire::decode_ack(kind::PUBACK, body, LEVEL_V5), Ok((1, 0)));
    assert_eq!(wire::decode_ack(kind::PUBACK, body, LEVEL_V311), Ok((1, 0)));

    let mut v5_default = Vec::new();
    wire::encode_ack_v5(
        kind::PUBACK,
        1,
        0,
        &ProblemInfo::default(),
        true,
        &mut v5_default,
    );
    assert_eq!(v5_default, [0x40, 0x02, 0x00, 0x01]);

    // Decode explicit reason 0 and explicit empty property section to (1, 0).
    assert_eq!(
        wire::decode_ack(kind::PUBACK, &[0x00, 0x01, 0x00], LEVEL_V5),
        Ok((1, 0))
    );
    assert_eq!(
        wire::decode_ack(kind::PUBACK, &[0x00, 0x01, 0x00, 0x00], LEVEL_V5),
        Ok((1, 0))
    );

    // Encode and decode non-zero PUBACK reason without properties (compact 3-byte body).
    let mut non_zero = Vec::new();
    wire::encode_ack_v5(
        kind::PUBACK,
        1,
        PUBACK_NO_MATCHING_SUBSCRIBERS,
        &ProblemInfo::default(),
        true,
        &mut non_zero,
    );
    assert_eq!(
        non_zero,
        [0x40, 0x03, 0x00, 0x01, PUBACK_NO_MATCHING_SUBSCRIBERS]
    );
    let (hdr_nz, body_nz) = parse_complete_frame(&non_zero);
    assert_eq!(hdr_nz.kind, kind::PUBACK);
    assert_eq!(hdr_nz.flags, 0x00);
    assert_eq!(
        wire::decode_ack(kind::PUBACK, body_nz, LEVEL_V5),
        Ok((1, PUBACK_NO_MATCHING_SUBSCRIBERS))
    );

    // Encode and decode MQTT 5.0 PUBACK with non-zero reason, reason string, and user property.
    let users = vec![("k".to_string(), "v".to_string())];
    let problem = ProblemInfo {
        reason_string: Some("ok"),
        user_properties: &users,
    };
    let mut with_props = Vec::new();
    wire::encode_ack_v5(
        kind::PUBACK,
        1,
        PUBACK_NO_MATCHING_SUBSCRIBERS,
        &problem,
        true,
        &mut with_props,
    );
    let (hdr_props, body_props) = parse_complete_frame(&with_props);
    assert_eq!(hdr_props.kind, kind::PUBACK);
    assert_eq!(hdr_props.flags, 0x00);
    let expected_body_props = [
        0x00,
        0x01,
        PUBACK_NO_MATCHING_SUBSCRIBERS,
        0x0C,
        0x1F,
        0x00,
        0x02,
        b'o',
        b'k',
        0x26,
        0x00,
        0x01,
        b'k',
        0x00,
        0x01,
        b'v',
    ];
    assert_eq!(body_props, expected_body_props);
    assert_eq!(
        wire::decode_ack(kind::PUBACK, body_props, LEVEL_V5),
        Ok((1, PUBACK_NO_MATCHING_SUBSCRIBERS))
    );

    // Suppress problem properties when allow_problem_info is false.
    let mut suppressed = Vec::new();
    wire::encode_ack_v5(
        kind::PUBACK,
        1,
        PUBACK_NO_MATCHING_SUBSCRIBERS,
        &problem,
        false,
        &mut suppressed,
    );
    assert_eq!(
        suppressed,
        [0x40, 0x03, 0x00, 0x01, PUBACK_NO_MATCHING_SUBSCRIBERS]
    );

    // Reject a disallowed property in the PUBACK property section.
    let disallowed = [
        0x00,
        0x01,
        PUBACK_NO_MATCHING_SUBSCRIBERS,
        0x05,
        0x11,
        0,
        0,
        0,
        10,
    ];
    assert_eq!(
        wire::decode_ack(kind::PUBACK, &disallowed, LEVEL_V5),
        Err(WireError::Malformed(
            "property is not permitted in an acknowledgement"
        ))
    );
}

/// Checks that PUBLISH encoding and decoding preserve topic name, packet
/// identifier 1, and empty property defaults on MQTT 3.1.1 and 5.0.
#[test]
fn tc_043_publish_topic_packet_id_and_empty_properties() {
    for level in [LEVEL_V311, LEVEL_V5] {
        let mut out = Vec::new();
        let pkt = baseline_publish_out("t", 1, 1, b"");
        if let Err(err) = wire::encode_publish(&pkt, level, &mut out) {
            panic!("encode_publish level {level} fails: {err}");
        }
        let (hdr, body) = parse_complete_frame(&out);
        assert_eq!(hdr.kind, kind::PUBLISH);
        assert_eq!(hdr.flags, PUBLISH_FLAGS_QOS1);
        let decoded = match wire::decode_publish(hdr.flags, body, level) {
            Ok(p) => p,
            Err(err) => panic!("decode_publish level {level} fails: {err}"),
        };
        assert_eq!(decoded.topic, "t");
        assert_eq!(decoded.packet_id, 1);
        assert_eq!(decoded.qos, 1);
        assert_eq!(decoded.alias, None);
        assert_eq!(decoded.payload_format, 0);
        assert_eq!(decoded.message_expiry, 0);
        assert!(!decoded.message_expiry_present);
        assert_eq!(decoded.content_type, None);
        assert_eq!(decoded.response_topic, None);
        assert_eq!(decoded.correlation_data, None);
        assert!(decoded.user_properties.is_empty());
        assert!(decoded.payload.is_empty());
    }
}

/// Checks that PUBLISH encoding and decoding preserve QoS 0, 1, and 2 across
/// MQTT 3.1.1 and 5.0 and reject reserved QoS 3.
#[test]
fn tc_043_publish_qos_levels_0_1_2_round_trip() {
    let qos_cases: &[(u8, u16)] = &[(0, 0), (1, 11), (2, 22)];
    for level in [LEVEL_V311, LEVEL_V5] {
        for &(qos, pid) in qos_cases {
            let mut out = Vec::new();
            let pkt = baseline_publish_out("topic/qos", qos, pid, b"p");
            if let Err(err) = wire::encode_publish(&pkt, level, &mut out) {
                panic!("encode_publish QoS {qos} level {level} fails: {err}");
            }
            let (hdr, body) = parse_complete_frame(&out);
            assert_eq!(hdr.kind, kind::PUBLISH);
            assert_eq!((hdr.flags >> 1) & 0x03, qos);
            let decoded = match wire::decode_publish(hdr.flags, body, level) {
                Ok(p) => p,
                Err(err) => panic!("decode_publish QoS {qos} level {level} fails: {err}"),
            };
            assert_eq!(decoded.qos, qos);
            assert_eq!(decoded.packet_id, pid);
            assert_eq!(decoded.payload, b"p");
        }

        // Reject reserved QoS 3 as malformed.
        assert_eq!(
            wire::decode_publish(PUBLISH_FLAGS_QOS3, &[0, 1, b't', 0, 1], level),
            Err(WireError::Malformed("QoS 3"))
        );
    }
}

/// Checks that PUBLISH retain flag encoding and decoding preserve false and
/// true values on QoS 1 across MQTT 3.1.1 and 5.0.
#[test]
fn tc_043_publish_retain_flag_encode_and_decode() {
    for level in [LEVEL_V311, LEVEL_V5] {
        let mut clear_out = Vec::new();
        let clear_pkt = baseline_publish_out("t", 1, 1, b"msg");
        if let Err(err) = wire::encode_publish(&clear_pkt, level, &mut clear_out) {
            panic!("encode_publish retain=false level {level} fails: {err}");
        }
        let (clear_hdr, clear_body) = parse_complete_frame(&clear_out);
        assert_eq!(clear_hdr.flags, PUBLISH_FLAGS_QOS1);
        let decoded_clear = match wire::decode_publish(clear_hdr.flags, clear_body, level) {
            Ok(p) => p,
            Err(err) => panic!("decode_publish retain=false level {level} fails: {err}"),
        };
        assert!(!decoded_clear.retain);

        let mut set_out = Vec::new();
        let mut set_pkt = baseline_publish_out("t", 1, 1, b"msg");
        set_pkt.retain = true;
        if let Err(err) = wire::encode_publish(&set_pkt, level, &mut set_out) {
            panic!("encode_publish retain=true level {level} fails: {err}");
        }
        let (set_hdr, set_body) = parse_complete_frame(&set_out);
        assert_eq!(set_hdr.flags, PUBLISH_FLAGS_QOS1_RETAIN);
        let decoded_set = match wire::decode_publish(set_hdr.flags, set_body, level) {
            Ok(p) => p,
            Err(err) => panic!("decode_publish retain=true level {level} fails: {err}"),
        };
        assert!(decoded_set.retain);
    }
}

/// Checks that SUBACK encoding writes exact packet identifier, empty or
/// populated MQTT 5.0 properties, and reason code payload bytes.
#[test]
fn tc_043_suback_packet_id_reason_codes_and_properties() {
    let mut v5_out = Vec::new();
    wire::encode_suback(1, &[0], LEVEL_V5, &mut v5_out);
    assert_eq!(v5_out, [0x90, 0x04, 0x00, 0x01, 0x00, 0x00]);
    let (hdr5, body5) = parse_complete_frame(&v5_out);
    assert_eq!(hdr5.kind, kind::SUBACK);
    assert_eq!(hdr5.flags, 0x00);
    assert_eq!(body5, [0x00, 0x01, 0x00, 0x00]);

    let mut v4_out = Vec::new();
    wire::encode_suback(1, &[0], LEVEL_V311, &mut v4_out);
    assert_eq!(v4_out, [0x90, 0x03, 0x00, 0x01, 0x00]);
    let (hdr4, body4) = parse_complete_frame(&v4_out);
    assert_eq!(hdr4.kind, kind::SUBACK);
    assert_eq!(body4, [0x00, 0x01, 0x00]);

    // Encode MQTT 5.0 SUBACK carrying reason string, user property, and reason codes.
    let users = vec![("k".to_string(), "v".to_string())];
    let mut with_props = Vec::new();
    wire::encode_suback_v5(
        1,
        &[0, 1, 2],
        &ProblemInfo {
            reason_string: Some("ok"),
            user_properties: &users,
        },
        true,
        &mut with_props,
    );
    let (hdr_p, body_p) = parse_complete_frame(&with_props);
    assert_eq!(hdr_p.kind, kind::SUBACK);
    assert_eq!(
        body_p,
        [
            0x00,
            0x01,
            12,
            prop::REASON_STRING as u8,
            0,
            2,
            b'o',
            b'k',
            prop::USER_PROPERTY as u8,
            0,
            1,
            b'k',
            0,
            1,
            b'v',
            0,
            1,
            2,
        ]
    );
}

/// Checks that SUBSCRIBE decoding extracts packet identifier, topic filters,
/// and MQTT 5.0 properties and rejects disallowed identifiers.
#[test]
fn tc_043_subscribe_packet_id_filters_and_properties() {
    let v5_body = [0x00, 0x01, 0x00, 0x00, 0x03, b't', b'/', b'#', 0x00];
    let sub5 = match wire::decode_subscribe(&v5_body, LEVEL_V5) {
        Ok(s) => s,
        Err(err) => panic!("v5 SUBSCRIBE with empty properties must decode: {err}"),
    };
    assert_eq!(sub5.packet_id, 1);
    assert_eq!(sub5.subscription_id, 0);
    assert_eq!(sub5.filters, vec![("t/#", 0x00)]);

    let v4_body = [0x00, 0x01, 0x00, 0x03, b't', b'/', b'#', 0x00];
    let sub4 = match wire::decode_subscribe(&v4_body, LEVEL_V311) {
        Ok(s) => s,
        Err(err) => panic!("v3.1.1 SUBSCRIBE must decode: {err}"),
    };
    assert_eq!(sub4.packet_id, 1);
    assert_eq!(sub4.subscription_id, 0);
    assert_eq!(sub4.filters, vec![("t/#", 0x00)]);

    // Accept MQTT 5.0 SUBSCRIBE carrying a User Property.
    let mut user_props = Vec::new();
    push_user_prop("k", "v", &mut user_props);
    let mut sub_with_user = vec![0x00, 0x01];
    wire::encode_varint(user_props.len() as u32, &mut sub_with_user);
    sub_with_user.extend_from_slice(&user_props);
    sub_with_user.extend_from_slice(&[0x00, 0x03, b't', b'/', b'#', 0x00]);
    let sub_u = match wire::decode_subscribe(&sub_with_user, LEVEL_V5) {
        Ok(s) => s,
        Err(err) => panic!("v5 SUBSCRIBE with User Property must decode: {err}"),
    };
    assert_eq!(sub_u.packet_id, 1);
    assert_eq!(sub_u.subscription_id, 0);
    assert_eq!(sub_u.filters, vec![("t/#", 0x00)]);

    // Reject a disallowed property in SUBSCRIBE as malformed.
    let bad_sub = [
        0x00,
        0x01,
        0x02,
        prop::PAYLOAD_FORMAT as u8,
        0x01,
        0x00,
        0x03,
        b't',
        b'/',
        b'#',
        0x00,
    ];
    assert_eq!(
        wire::decode_subscribe(&bad_sub, LEVEL_V5),
        Err(WireError::Malformed(
            "property is not permitted in SUBSCRIBE"
        ))
    );
}
