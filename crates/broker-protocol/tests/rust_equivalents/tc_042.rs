//! MQTT 5.0 property identifier and per-packet filtering tests.
//!
//! These tests verify all 27 property constants, wire encodings, packet allowlists,
//! and unknown identifier rejections in `broker_protocol::wire` and `broker_protocol::v5`.

use broker_protocol::v5;
use broker_protocol::wire::{
    self, Auth, AuthProperties, ConnackProperties, ConnectProperties, Disconnect, ProblemInfo,
    PublishOut, WireError,
};

fn push_len_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn push_section(props: &[u8], out: &mut Vec<u8>) {
    wire::encode_varint(props.len() as u32, out);
    out.extend_from_slice(props);
}

fn build_connect_v5_body(connect_props: &[u8], will_props: Option<&[u8]>) -> Vec<u8> {
    let mut body = Vec::new();
    push_len_bytes(b"MQTT", &mut body);
    body.push(5);
    let flags = if will_props.is_some() { 0x0E } else { 0x02 };
    body.push(flags);
    body.extend_from_slice(&60u16.to_be_bytes());
    push_section(connect_props, &mut body);
    push_len_bytes(b"c1", &mut body);
    if let Some(wp) = will_props {
        push_section(wp, &mut body);
        push_len_bytes(b"will/t", &mut body);
        push_len_bytes(b"bye", &mut body);
    }
    body
}

fn build_publish_v5_body(
    topic: &str,
    packet_id: Option<u16>,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    push_len_bytes(topic.as_bytes(), &mut body);
    if let Some(pid) = packet_id {
        body.extend_from_slice(&pid.to_be_bytes());
    }
    push_section(props, &mut body);
    body.extend_from_slice(payload);
    body
}

fn build_subscribe_v5_body(packet_id: u16, props: &[u8], filter: &str, opts: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    push_section(props, &mut body);
    push_len_bytes(filter.as_bytes(), &mut body);
    body.push(opts);
    body
}

fn build_unsubscribe_v5_body(packet_id: u16, props: &[u8], filter: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    push_section(props, &mut body);
    push_len_bytes(filter.as_bytes(), &mut body);
    body
}

fn build_ack_v5_body(packet_id: u16, reason: u8, props: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(reason);
    push_section(props, &mut body);
    body
}

fn build_disconnect_v5_body(reason: u8, props: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(reason);
    push_section(props, &mut body);
    body
}

fn build_auth_v5_body(reason: u8, props: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(reason);
    push_section(props, &mut body);
    body
}

/// Every MQTT 5.0 packet decoder enforces its own allowed property set.
///
/// Allowed properties decode into exact typed fields.
/// Disallowed properties return exact `WireError` variants instead of passing silently.
#[test]
fn tc_042_packet_property_filtering_accepts_allowed_and_rejects_disallowed() {
    // CONNECT accepts Session-Expiry-Interval (0x11 = 1) and Maximum-Packet-Size (0x27 = 255)
    // plus all other MQTT 5.0 CONNECT properties.
    let mut conn_props = Vec::new();
    conn_props.push(0x11);
    conn_props.extend_from_slice(&1u32.to_be_bytes());
    conn_props.push(0x27);
    conn_props.extend_from_slice(&255u32.to_be_bytes());
    conn_props.push(0x21);
    conn_props.extend_from_slice(&10u16.to_be_bytes());
    conn_props.push(0x22);
    conn_props.extend_from_slice(&4u16.to_be_bytes());
    conn_props.push(0x19);
    conn_props.push(1);
    conn_props.push(0x17);
    conn_props.push(0);
    conn_props.push(0x15);
    push_len_bytes(b"SCRAM", &mut conn_props);
    conn_props.push(0x16);
    push_len_bytes(&[0xAA, 0xBB], &mut conn_props);
    conn_props.push(0x26);
    push_len_bytes(b"env", &mut conn_props);
    push_len_bytes(b"prod", &mut conn_props);

    let conn_body = build_connect_v5_body(&conn_props, None);
    let conn = match wire::decode_connect(&conn_body) {
        Ok(c) => c,
        Err(err) => panic!("CONNECT with allowed properties must decode: {err}"),
    };
    assert_eq!(
        conn.properties,
        Some(ConnectProperties {
            session_expiry: Some(1),
            receive_maximum: Some(10),
            maximum_packet_size: Some(255),
            topic_alias_maximum: Some(4),
            request_response_info: Some(1),
            request_problem_info: Some(0),
            auth_method: Some("SCRAM".to_string()),
            auth_data: Some(vec![0xAA, 0xBB]),
            user_properties: vec![("env".to_string(), "prod".to_string())],
        })
    );

    // CONNECT rejects properties that belong only to other packets.
    let connect_disallowed: &[&[u8]] = &[
        &[0x01, 1],             // Payload-Format-Indicator
        &[0x02, 0, 0, 1, 0x2C], // Message-Expiry-Interval
        &[0x0B, 1],             // Subscription-Identifier
        &[0x13, 0, 30],         // Server-Keep-Alive
        &[0x18, 0, 0, 0, 5],    // Will-Delay-Interval
        &[0x1F, 0, 1, b'x'],    // Reason-String
        &[0x23, 0, 1],          // Topic-Alias
    ];
    for props in connect_disallowed {
        let body = build_connect_v5_body(props, None);
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Malformed("property is not permitted in CONNECT")),
            "CONNECT must reject disallowed property {:02X}",
            props[0]
        );
    }

    // Will Properties accept all 7 MQTT 5.0 will properties and reject non-will ones.
    let mut will_props = Vec::new();
    will_props.push(0x18);
    will_props.extend_from_slice(&15u32.to_be_bytes());
    will_props.push(0x01);
    will_props.push(1);
    will_props.push(0x02);
    will_props.extend_from_slice(&300u32.to_be_bytes());
    will_props.push(0x03);
    push_len_bytes(b"text/plain", &mut will_props);
    will_props.push(0x08);
    push_len_bytes(b"reply/w", &mut will_props);
    will_props.push(0x09);
    push_len_bytes(&[0x01, 0x02], &mut will_props);
    will_props.push(0x26);
    push_len_bytes(b"w", &mut will_props);
    push_len_bytes(b"1", &mut will_props);

    let will_conn_body = build_connect_v5_body(&[], Some(&will_props));
    let will_conn = match wire::decode_connect(&will_conn_body) {
        Ok(c) => c,
        Err(err) => panic!("CONNECT with allowed will properties must decode: {err}"),
    };
    let Some(will) = will_conn.will else {
        panic!("CONNECT will must be present");
    };
    assert_eq!(will.will_delay_interval, 15);
    assert_eq!(will.payload_format, 1);
    assert_eq!(will.message_expiry, Some(300));
    assert_eq!(will.content_type.as_deref(), Some("text/plain"));
    assert_eq!(will.response_topic.as_deref(), Some("reply/w"));
    assert_eq!(will.correlation_data.as_deref(), Some(&[0x01, 0x02][..]));
    assert_eq!(
        will.user_properties,
        vec![("w".to_string(), "1".to_string())]
    );

    let will_disallowed: &[&[u8]] = &[
        &[0x11, 0, 0, 1, 0x2C], // Session-Expiry-Interval
        &[0x23, 0, 2],          // Topic-Alias
        &[0x27, 0, 0, 0, 0xFF], // Maximum-Packet-Size
    ];
    for props in will_disallowed {
        let body = build_connect_v5_body(&[], Some(props));
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Malformed(
                "property is not permitted in Will Properties"
            )),
            "Will Properties must reject disallowed property {:02X}",
            props[0]
        );
    }

    // PUBLISH accepts Payload-Format-Indicator (0x01 = 1), Message-Expiry-Interval (0x02 = 300),
    // and all other MQTT 5.0 client PUBLISH properties.
    let mut pub_props = Vec::new();
    pub_props.push(0x01);
    pub_props.push(1);
    pub_props.push(0x02);
    pub_props.extend_from_slice(&300u32.to_be_bytes());
    pub_props.push(0x23);
    pub_props.extend_from_slice(&7u16.to_be_bytes());
    pub_props.push(0x03);
    push_len_bytes(b"application/json", &mut pub_props);
    pub_props.push(0x08);
    push_len_bytes(b"reply/p", &mut pub_props);
    pub_props.push(0x09);
    push_len_bytes(b"corr", &mut pub_props);
    pub_props.push(0x26);
    push_len_bytes(b"k", &mut pub_props);
    push_len_bytes(b"v", &mut pub_props);

    let pub_body = build_publish_v5_body("sensors/t", Some(42), &pub_props, b"hello");
    let pub_pkt = match wire::decode_publish(0x02, &pub_body, 5) {
        Ok(p) => p,
        Err(err) => panic!("PUBLISH with allowed properties must decode: {err}"),
    };
    assert_eq!(pub_pkt.topic, "sensors/t");
    assert_eq!(pub_pkt.packet_id, 42);
    assert_eq!(pub_pkt.payload_format, 1);
    assert_eq!(pub_pkt.message_expiry, 300);
    assert!(pub_pkt.message_expiry_present);
    assert_eq!(pub_pkt.alias, Some(7));
    assert_eq!(pub_pkt.content_type, Some("application/json"));
    assert_eq!(pub_pkt.response_topic, Some("reply/p"));
    assert_eq!(pub_pkt.correlation_data, Some(&b"corr"[..]));
    assert_eq!(pub_pkt.user_properties, vec![("k", "v")]);
    assert_eq!(pub_pkt.payload, b"hello");

    // PUBLISH rejects Session-Expiry-Interval (0x11 = 300) alongside valid PUBLISH properties.
    let mut pub_with_session_expiry = Vec::new();
    pub_with_session_expiry.push(0x01);
    pub_with_session_expiry.push(1);
    pub_with_session_expiry.push(0x02);
    pub_with_session_expiry.extend_from_slice(&300u32.to_be_bytes());
    pub_with_session_expiry.push(0x11);
    pub_with_session_expiry.extend_from_slice(&300u32.to_be_bytes());
    let bad_pub_body = build_publish_v5_body("sensors/t", None, &pub_with_session_expiry, b"hello");
    assert_eq!(
        wire::decode_publish(0x00, &bad_pub_body, 5),
        Err(WireError::Malformed("property is not permitted in PUBLISH"))
    );

    // PUBLISH rejects out-of-range Payload-Format-Indicator (6) and other non-PUBLISH properties.
    let publish_disallowed: &[&[u8]] = &[
        &[0x01, 6],                      // Payload-Format-Indicator out of 0..=1
        &[0x1F, 0, 3, b'b', b'a', b'd'], // Reason-String
        &[0x27, 0, 0, 0, 0xFF],          // Maximum-Packet-Size
    ];
    for props in publish_disallowed {
        let body = build_publish_v5_body("sensors/t", None, props, b"x");
        assert_eq!(
            wire::decode_publish(0x00, &body, 5),
            Err(WireError::Malformed("property is not permitted in PUBLISH")),
            "PUBLISH must reject property {:02X}",
            props[0]
        );
    }

    // Client PUBLISH rejects Subscription-Identifier (0x0B) as a Protocol Error.
    let pub_sub_id = build_publish_v5_body("sensors/t", None, &[0x0B, 5], b"x");
    assert_eq!(
        wire::decode_publish(0x00, &pub_sub_id, 5),
        Err(WireError::Protocol("subscription identifier from a client"))
    );

    // SUBSCRIBE allows Subscription-Identifier (0x0B) and User-Property (0x26) only.
    let mut sub_props = vec![0x0B, 0x80, 0x01, 0x26];
    push_len_bytes(b"s", &mut sub_props);
    push_len_bytes(b"1", &mut sub_props);
    let sub_body = build_subscribe_v5_body(9, &sub_props, "a/b", 1);
    let sub = match wire::decode_subscribe(&sub_body, 5) {
        Ok(s) => s,
        Err(err) => panic!("SUBSCRIBE with allowed properties must decode: {err}"),
    };
    assert_eq!(sub.packet_id, 9);
    assert_eq!(sub.subscription_id, 128);
    assert_eq!(sub.filters, vec![("a/b", 1)]);

    for props in [&[0x11u8, 0, 0, 0, 10][..], &[0x02u8, 0, 0, 1, 0x2C][..]] {
        let body = build_subscribe_v5_body(9, props, "a/b", 1);
        assert_eq!(
            wire::decode_subscribe(&body, 5),
            Err(WireError::Malformed(
                "property is not permitted in SUBSCRIBE"
            ))
        );
    }

    // UNSUBSCRIBE allows User-Property (0x26) only.
    let mut unsub_props = vec![0x26];
    push_len_bytes(b"u", &mut unsub_props);
    push_len_bytes(b"1", &mut unsub_props);
    let unsub_body = build_unsubscribe_v5_body(11, &unsub_props, "a/b");
    let unsub = match wire::decode_unsubscribe(&unsub_body, 5) {
        Ok(u) => u,
        Err(err) => panic!("UNSUBSCRIBE with User-Property must decode: {err}"),
    };
    assert_eq!(unsub.packet_id, 11);
    assert_eq!(unsub.filters, vec!["a/b"]);

    for props in [&[0x0Bu8, 1][..], &[0x11u8, 0, 0, 0, 10][..]] {
        let body = build_unsubscribe_v5_body(11, props, "a/b");
        assert_eq!(
            wire::decode_unsubscribe(&body, 5),
            Err(WireError::Malformed(
                "property is not permitted in UNSUBSCRIBE"
            ))
        );
    }

    // PUBACK, PUBREC, PUBREL, and PUBCOMP allow Reason-String (0x1F) and User-Property (0x26) only.
    let mut ack_props = vec![0x1F];
    push_len_bytes(b"quota", &mut ack_props);
    ack_props.push(0x26);
    push_len_bytes(b"a", &mut ack_props);
    push_len_bytes(b"1", &mut ack_props);
    for (packet_kind, reason) in [
        (wire::kind::PUBACK, 0x10u8),
        (wire::kind::PUBREC, 0x10u8),
        (wire::kind::PUBREL, 0x92u8),
        (wire::kind::PUBCOMP, 0x92u8),
    ] {
        let ok_body = build_ack_v5_body(12, reason, &ack_props);
        assert_eq!(wire::decode_ack(packet_kind, &ok_body, 5), Ok((12, reason)));
        for props in [&[0x11u8, 0, 0, 0, 10][..], &[0x02u8, 0, 0, 1, 0x2C][..]] {
            let bad_body = build_ack_v5_body(12, reason, props);
            assert_eq!(
                wire::decode_ack(packet_kind, &bad_body, 5),
                Err(WireError::Malformed(
                    "property is not permitted in an acknowledgement"
                ))
            );
        }
    }

    // Client DISCONNECT allows Session-Expiry-Interval (0x11), Reason-String (0x1F), and User-Property (0x26).
    // Client DISCONNECT rejects Server-Reference (0x1C) as Protocol Error and other properties as Malformed.
    let mut disc_props = vec![0x11];
    disc_props.extend_from_slice(&90u32.to_be_bytes());
    disc_props.push(0x1F);
    push_len_bytes(b"bye", &mut disc_props);
    disc_props.push(0x26);
    push_len_bytes(b"d", &mut disc_props);
    push_len_bytes(b"1", &mut disc_props);
    let disc_body = build_disconnect_v5_body(wire::DISCONNECT_WITH_WILL, &disc_props);
    assert_eq!(
        wire::decode_disconnect(&disc_body, 5),
        Ok(Disconnect {
            reason: 0x04,
            session_expiry: Some(90),
        })
    );

    let mut disc_srv_ref = vec![0x1C];
    push_len_bytes(b"other", &mut disc_srv_ref);
    let disc_srv_body = build_disconnect_v5_body(0x00, &disc_srv_ref);
    assert_eq!(
        wire::decode_disconnect(&disc_srv_body, 5),
        Err(WireError::Protocol(
            "server reference is not permitted from a client"
        ))
    );

    for props in [&[0x02u8, 0, 0, 1, 0x2C][..], &[0x23u8, 0, 1][..]] {
        let body = build_disconnect_v5_body(0x04, props);
        assert_eq!(
            wire::decode_disconnect(&body, 5),
            Err(WireError::Malformed(
                "property is not permitted in DISCONNECT"
            ))
        );
    }

    // AUTH allows Authentication-Method (0x15), Authentication-Data (0x16),
    // Reason-String (0x1F), and User-Property (0x26) only.
    let mut auth_props = vec![0x15];
    push_len_bytes(b"PLAIN", &mut auth_props);
    auth_props.push(0x16);
    push_len_bytes(b"tok", &mut auth_props);
    auth_props.push(0x1F);
    push_len_bytes(b"next", &mut auth_props);
    auth_props.push(0x26);
    push_len_bytes(b"k", &mut auth_props);
    push_len_bytes(b"v", &mut auth_props);
    let auth_body = build_auth_v5_body(0x18, &auth_props);
    assert_eq!(
        wire::decode_auth(&auth_body, 5),
        Ok(Auth {
            reason: 0x18,
            properties: AuthProperties {
                auth_method: Some("PLAIN".to_string()),
                auth_data: Some(b"tok".to_vec()),
                reason_string: Some("next".to_string()),
                user_properties: vec![("k".to_string(), "v".to_string())],
            },
        })
    );

    for props in [&[0x11u8, 0, 0, 0, 10][..], &[0x02u8, 0, 0, 1, 0x2C][..]] {
        let body = build_auth_v5_body(0x18, props);
        assert_eq!(
            wire::decode_auth(&body, 5),
            Err(WireError::Malformed("property is not permitted in AUTH"))
        );
    }
}

/// All 27 MQTT 5.0 property constants match their literal specification identifiers.
///
/// Encoders emit the exact specification bytes, and decoders reject unknown identifiers.
#[test]
fn tc_042_all_property_identifiers_match_mqtt5_spec_and_reject_unknown() {
    // Check all 27 `wire::prop` constants against literal MQTT 5.0 Table 2-4 hex IDs.
    let spec_table: &[(u32, u32, &str)] = &[
        (wire::prop::PAYLOAD_FORMAT, 0x01, "PAYLOAD_FORMAT"),
        (wire::prop::MESSAGE_EXPIRY, 0x02, "MESSAGE_EXPIRY"),
        (wire::prop::CONTENT_TYPE, 0x03, "CONTENT_TYPE"),
        (wire::prop::RESPONSE_TOPIC, 0x08, "RESPONSE_TOPIC"),
        (wire::prop::CORRELATION_DATA, 0x09, "CORRELATION_DATA"),
        (wire::prop::SUBSCRIPTION_ID, 0x0B, "SUBSCRIPTION_ID"),
        (wire::prop::SESSION_EXPIRY, 0x11, "SESSION_EXPIRY"),
        (wire::prop::ASSIGNED_CLIENT_ID, 0x12, "ASSIGNED_CLIENT_ID"),
        (wire::prop::SERVER_KEEP_ALIVE, 0x13, "SERVER_KEEP_ALIVE"),
        (wire::prop::AUTH_METHOD, 0x15, "AUTH_METHOD"),
        (wire::prop::AUTH_DATA, 0x16, "AUTH_DATA"),
        (
            wire::prop::REQUEST_PROBLEM_INFO,
            0x17,
            "REQUEST_PROBLEM_INFO",
        ),
        (wire::prop::WILL_DELAY_INTERVAL, 0x18, "WILL_DELAY_INTERVAL"),
        (
            wire::prop::REQUEST_RESPONSE_INFO,
            0x19,
            "REQUEST_RESPONSE_INFO",
        ),
        (
            wire::prop::RESPONSE_INFORMATION,
            0x1A,
            "RESPONSE_INFORMATION",
        ),
        (wire::prop::SERVER_REFERENCE, 0x1C, "SERVER_REFERENCE"),
        (wire::prop::REASON_STRING, 0x1F, "REASON_STRING"),
        (wire::prop::RECEIVE_MAXIMUM, 0x21, "RECEIVE_MAXIMUM"),
        (wire::prop::TOPIC_ALIAS_MAXIMUM, 0x22, "TOPIC_ALIAS_MAXIMUM"),
        (wire::prop::TOPIC_ALIAS, 0x23, "TOPIC_ALIAS"),
        (wire::prop::MAXIMUM_QOS, 0x24, "MAXIMUM_QOS"),
        (wire::prop::RETAIN_AVAILABLE, 0x25, "RETAIN_AVAILABLE"),
        (wire::prop::USER_PROPERTY, 0x26, "USER_PROPERTY"),
        (wire::prop::MAXIMUM_PACKET_SIZE, 0x27, "MAXIMUM_PACKET_SIZE"),
        (
            wire::prop::WILDCARD_SUBSCRIPTION_AVAILABLE,
            0x28,
            "WILDCARD_SUBSCRIPTION_AVAILABLE",
        ),
        (
            wire::prop::SUBSCRIPTION_IDENTIFIERS_AVAILABLE,
            0x29,
            "SUBSCRIPTION_IDENTIFIERS_AVAILABLE",
        ),
        (
            wire::prop::SHARED_SUBSCRIPTION_AVAILABLE,
            0x2A,
            "SHARED_SUBSCRIPTION_AVAILABLE",
        ),
    ];
    assert_eq!(spec_table.len(), 27);
    for &(actual, expected, label) in spec_table {
        assert_eq!(actual, expected, "property constant mismatch for {label}");
    }
    assert_eq!(v5::TOPIC_ALIAS_MAXIMUM_PROPERTY_ID, 0x22);
    assert_eq!(v5::TOPIC_ALIAS_PROPERTY_ID, 0x23);

    // Check `encode_connack_v5` emits exact literal hex IDs for all 17 CONNACK properties.
    let connack_users = vec![("k".to_string(), "v".to_string())];
    let connack_props = ConnackProperties {
        session_expiry: Some(300),
        receive_maximum: Some(20),
        maximum_packet_size: Some(4096),
        topic_alias_maximum: Some(8),
        server_keep_alive: Some(45),
        assigned_client_id: Some("cid"),
        response_information: Some("ri"),
        maximum_qos: Some(1),
        retain_available: Some(false),
        wildcard_subscription_available: Some(true),
        subscription_identifiers_available: Some(false),
        shared_subscription_available: Some(true),
        server_reference: Some("sr"),
        reason_string: Some("ok"),
        auth_method: Some("M"),
        auth_data: Some(b"D"),
        user_properties: &connack_users,
    };
    let mut connack_wire = Vec::new();
    wire::encode_connack_v5(true, 0x00, &connack_props, &mut connack_wire);
    let expected_connack_section: &[u8] = &[
        0x11, 0x00, 0x00, 0x01, 0x2C, // Session-Expiry-Interval = 300
        0x21, 0x00, 0x14, // Receive-Maximum = 20
        0x27, 0x00, 0x00, 0x10, 0x00, // Maximum-Packet-Size = 4096
        0x22, 0x00, 0x08, // Topic-Alias-Maximum = 8
        0x13, 0x00, 0x2D, // Server-Keep-Alive = 45
        0x12, 0x00, 0x03, b'c', b'i', b'd', // Assigned-Client-Identifier
        0x1A, 0x00, 0x02, b'r', b'i', // Response-Information
        0x24, 0x01, // Maximum-QoS = 1
        0x25, 0x00, // Retain-Available = false
        0x28, 0x01, // Wildcard-Subscription-Available = true
        0x29, 0x00, // Subscription-Identifiers-Available = false
        0x2A, 0x01, // Shared-Subscription-Available = true
        0x1C, 0x00, 0x02, b's', b'r', // Server-Reference
        0x1F, 0x00, 0x02, b'o', b'k', // Reason-String
        0x15, 0x00, 0x01, b'M', // Authentication-Method
        0x16, 0x00, 0x01, b'D', // Authentication-Data
        0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v', // User-Property
    ];
    let mut expected_connack = vec![
        0x20,
        (2 + 1 + expected_connack_section.len()) as u8,
        0x01,
        0x00,
    ];
    expected_connack.push(expected_connack_section.len() as u8);
    expected_connack.extend_from_slice(expected_connack_section);
    assert_eq!(connack_wire, expected_connack);

    // Non-zero CONNACK reason code (0x87) carries Reason-String (0x1F).
    let mut connack_err = Vec::new();
    let err_props = ConnackProperties {
        reason_string: Some("denied"),
        ..ConnackProperties::default()
    };
    wire::encode_connack_v5(false, 0x87, &err_props, &mut connack_err);
    assert_eq!(
        connack_err,
        vec![0x20, 12, 0x00, 0x87, 9, 0x1F, 0x00, 0x06, b'd', b'e', b'n', b'i', b'e', b'd']
    );

    // Check `encode_publish` emits exact literal hex IDs for all 8 PUBLISH properties.
    let pub_users = vec![(b"u".to_vec(), b"v".to_vec())];
    let pub_out = PublishOut {
        dup: false,
        qos: 1,
        retain: false,
        topic: "t",
        packet_id: 7,
        alias: 3,
        subscription_id: 9,
        subscription_ids: &[],
        payload_format: 1,
        message_expiry: Some(60),
        content_type: Some("ct"),
        response_topic: Some("rt"),
        correlation_data: Some(b"cd"),
        user_properties: &pub_users,
        payload: b"hi",
    };
    let mut pub_wire = Vec::new();
    if let Err(err) = wire::encode_publish(&pub_out, 5, &mut pub_wire) {
        panic!("encode_publish with all properties must succeed: {err}");
    }
    let expected_pub_section: &[u8] = &[
        0x23, 0x00, 0x03, // Topic-Alias = 3
        0x0B, 0x09, // Subscription-Identifier = 9
        0x01, 0x01, // Payload-Format-Indicator = 1
        0x02, 0x00, 0x00, 0x00, 0x3C, // Message-Expiry-Interval = 60
        0x03, 0x00, 0x02, b'c', b't', // Content-Type
        0x08, 0x00, 0x02, b'r', b't', // Response-Topic
        0x09, 0x00, 0x02, b'c', b'd', // Correlation-Data
        0x26, 0x00, 0x01, b'u', 0x00, 0x01, b'v', // User-Property
    ];
    let mut expected_pub = vec![
        0x32,
        (2 + 1 + 2 + 1 + expected_pub_section.len() + 2) as u8,
        0x00,
        0x01,
        b't',
        0x00,
        0x07,
        expected_pub_section.len() as u8,
    ];
    expected_pub.extend_from_slice(expected_pub_section);
    expected_pub.extend_from_slice(b"hi");
    assert_eq!(pub_wire, expected_pub);

    // Check `encode_auth` emits exact literal hex IDs 0x15 and 0x16 with non-zero reason 0x18.
    let mut auth_wire = Vec::new();
    wire::encode_auth(0x18, Some("SCRAM"), Some(b"chal"), &mut auth_wire);
    assert_eq!(
        auth_wire,
        vec![
            0xF0, 17, 0x18, 15, // fixed header, reason 0x18, property length 15
            0x15, 0x00, 0x05, b'S', b'C', b'R', b'A', b'M', // Authentication-Method
            0x16, 0x00, 0x04, b'c', b'h', b'a', b'l', // Authentication-Data
        ]
    );

    // Check `encode_ack_v5`, `encode_suback_v5`, and `encode_unsuback_v5` emit literal 0x1F and 0x26.
    let problem_users = vec![("p".to_string(), "q".to_string())];
    let problem = ProblemInfo {
        reason_string: Some("msg"),
        user_properties: &problem_users,
    };
    let expected_problem_section: &[u8] = &[
        0x1F, 0x00, 0x03, b'm', b's', b'g', // Reason-String
        0x26, 0x00, 0x01, b'p', 0x00, 0x01, b'q', // User-Property
    ];

    let mut ack_wire = Vec::new();
    wire::encode_ack_v5(wire::kind::PUBACK, 5, 0x10, &problem, true, &mut ack_wire);
    let mut expected_ack = vec![
        0x40,
        (3 + 1 + expected_problem_section.len()) as u8,
        0x00,
        0x05,
        0x10,
    ];
    expected_ack.push(expected_problem_section.len() as u8);
    expected_ack.extend_from_slice(expected_problem_section);
    assert_eq!(ack_wire, expected_ack);

    let mut suback_wire = Vec::new();
    wire::encode_suback_v5(6, &[0x01], &problem, true, &mut suback_wire);
    let mut expected_suback = vec![
        0x90,
        (2 + 1 + expected_problem_section.len() + 1) as u8,
        0x00,
        0x06,
    ];
    expected_suback.push(expected_problem_section.len() as u8);
    expected_suback.extend_from_slice(expected_problem_section);
    expected_suback.push(0x01);
    assert_eq!(suback_wire, expected_suback);

    let mut unsuback_wire = Vec::new();
    wire::encode_unsuback_v5(7, &[0x11], &problem, true, &mut unsuback_wire);
    let mut expected_unsuback = vec![
        0xB0,
        (2 + 1 + expected_problem_section.len() + 1) as u8,
        0x00,
        0x07,
    ];
    expected_unsuback.push(expected_problem_section.len() as u8);
    expected_unsuback.extend_from_slice(expected_problem_section);
    expected_unsuback.push(0x11);
    assert_eq!(unsuback_wire, expected_unsuback);

    // Check the 3 client-only IDs (0x17, 0x18, 0x19) decode cleanly in CONNECT and Will.
    let client_only_connect =
        build_connect_v5_body(&[0x17, 0x00, 0x19, 0x01], Some(&[0x18, 0, 0, 0, 25]));
    let decoded_client_only = match wire::decode_connect(&client_only_connect) {
        Ok(c) => c,
        Err(err) => panic!("CONNECT with client-only IDs 0x17/0x18/0x19 must decode: {err}"),
    };
    let Some(client_props) = decoded_client_only.properties else {
        panic!("CONNECT properties must be present for level 5");
    };
    assert_eq!(client_props.request_problem_info, Some(0));
    assert_eq!(client_props.request_response_info, Some(1));
    let Some(client_will) = decoded_client_only.will else {
        panic!("CONNECT will must be present");
    };
    assert_eq!(client_will.will_delay_interval, 25);

    // Check `walk_properties_inner` parses all 9 server-only IDs as known wire types.
    // CONNECT rejects them as disallowed, not as unknown identifiers.
    let server_only_wire_samples: &[&[u8]] = &[
        &[0x12, 0x00, 0x01, b'c'], // Assigned-Client-Identifier (Text)
        &[0x13, 0x00, 0x1E],       // Server-Keep-Alive (U16)
        &[0x1A, 0x00, 0x01, b'r'], // Response-Information (Text)
        &[0x1C, 0x00, 0x01, b's'], // Server-Reference (Text)
        &[0x24, 0x01],             // Maximum-QoS (Byte)
        &[0x25, 0x01],             // Retain-Available (Byte)
        &[0x28, 0x01],             // Wildcard-Subscription-Available (Byte)
        &[0x29, 0x01],             // Subscription-Identifiers-Available (Byte)
        &[0x2A, 0x01],             // Shared-Subscription-Available (Byte)
    ];
    for sample in server_only_wire_samples {
        let body = build_connect_v5_body(sample, None);
        assert_eq!(
            wire::decode_connect(&body),
            Err(WireError::Malformed("property is not permitted in CONNECT")),
            "server-only property {:02X} must parse as known ID before CONNECT rejects it",
            sample[0]
        );
    }

    // Undefined MQTT 5.0 property identifiers return "unknown property identifier".
    let unknown_id_frames: &[&[u8]] = &[
        &[0x00, 0x00],       // 0x00 (reserved)
        &[0x04, 0x00],       // 0x04 (unassigned)
        &[0x05, 0x00],       // 0x05 (unassigned)
        &[0x06, 0x00],       // 0x06 (unassigned)
        &[0x07, 0x00],       // 0x07 (unassigned)
        &[0x0A, 0x00],       // 0x0A (unassigned)
        &[0x0C, 0x00],       // 0x0C (unassigned)
        &[0x10, 0x00],       // 0x10 (unassigned)
        &[0x14, 0x00],       // 0x14 (unassigned)
        &[0x1B, 0x00],       // 0x1B (unassigned)
        &[0x1D, 0x00],       // 0x1D (unassigned)
        &[0x1E, 0x00],       // 0x1E (unassigned)
        &[0x20, 0x00],       // 0x20 (unassigned)
        &[0x2B, 0x00],       // 0x2B (past highest defined ID 0x2A)
        &[0x7F, 0x00],       // 0x7F (1-byte max varint)
        &[0x80, 0x01, 0x00], // 128 (2-byte varint)
        &[0xFF, 0x01, 0x00], // 255 (0xFF as varint)
    ];
    for frame in unknown_id_frames {
        let conn_body = build_connect_v5_body(frame, None);
        assert_eq!(
            wire::decode_connect(&conn_body),
            Err(WireError::Malformed("unknown property identifier")),
            "CONNECT must reject unknown property bytes {:02X?}",
            frame
        );
        let pub_body = build_publish_v5_body("t", None, frame, b"p");
        assert_eq!(
            wire::decode_publish(0x00, &pub_body, 5),
            Err(WireError::Malformed("unknown property identifier")),
            "PUBLISH must reject unknown property bytes {:02X?}",
            frame
        );
    }

    // Confirm unknown identifier rejection across SUBSCRIBE, UNSUBSCRIBE, PUBACK, DISCONNECT, and AUTH.
    for frame in [
        &[0x00u8, 0x00][..],
        &[0x2Bu8, 0x00][..],
        &[0xFFu8, 0x01, 0x00][..],
    ] {
        assert_eq!(
            wire::decode_subscribe(&build_subscribe_v5_body(1, frame, "t", 0), 5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        assert_eq!(
            wire::decode_unsubscribe(&build_unsubscribe_v5_body(1, frame, "t"), 5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        assert_eq!(
            wire::decode_ack(wire::kind::PUBACK, &build_ack_v5_body(1, 0x10, frame), 5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        assert_eq!(
            wire::decode_disconnect(&build_disconnect_v5_body(0x04, frame), 5),
            Err(WireError::Malformed("unknown property identifier"))
        );
        assert_eq!(
            wire::decode_auth(&build_auth_v5_body(0x18, frame), 5),
            Err(WireError::Malformed("unknown property identifier"))
        );
    }
}
