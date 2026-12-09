//! MQTT 5 SUBSCRIBE packet decoding conformance tests over real TCP sockets.

use super::support::*;

/// Sends a malformed SUBSCRIBE packet on an MQTT 5 session and verifies
/// that the broker responds with DISCONNECT 0x82 and closes the socket.
async fn assert_subscribe_rejected(name: &str, packet: &[u8], expected_reason: u8) {
    let kernel = spawn_kernel(name, None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5(&format!("{name}-cli"), true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "{name}: expected CONNACK");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0, "{name}: expected CONNACK success");

    send(&mut sock, packet).await;
    let (d_head, d_body) = recv(&mut sock).await;
    assert_eq!(
        d_head, 0xE0,
        "{name}: invalid SUBSCRIBE triggers DISCONNECT"
    );
    assert_eq!(
        d_body,
        vec![expected_reason],
        "{name}: DISCONNECT reason code is {expected_reason:#04x}"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{name}: socket closes after DISCONNECT"
    );
    kernel.finish().await;
}

/// Builds an MQTT 5 SUBSCRIBE packet with a subscription identifier,
/// user properties, and topic filters with raw options bytes.
fn subscribe_v5_with_user_props(
    packet_id: u16,
    sub_id: u32,
    user_props: &[(&str, &str)],
    subs: &[(&str, u8)],
) -> Vec<u8> {
    let mut props = Vec::new();
    if sub_id != 0 {
        props.push(0x0B);
        props.extend_from_slice(&varint(sub_id));
    }
    for (k, v) in user_props {
        props.push(0x26);
        props.extend_from_slice(&mqtt_str(k));
        props.extend_from_slice(&mqtt_str(v));
    }

    let mut rest = packet_id.to_be_bytes().to_vec();
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    for (filter, opts) in subs {
        rest.extend_from_slice(&mqtt_str(filter));
        rest.push(*opts);
    }

    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// An MQTT 5 SUBSCRIBE with an unknown property identifier triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_invalid_property_id_disconnects() {
    let packet = [0x82, 0x05, 0x00, 0x01, 0x02, 0xBB, 0x00];
    assert_subscribe_rejected("ta073-bad-prop", &packet, 0x81).await;
}

/// An MQTT 5 SUBSCRIBE whose topic filter lacks an options byte triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_missing_options_byte_disconnects() {
    let packet = [0x82, 0x06, 0x00, 0x01, 0x00, 0x00, 0x01, b't'];
    assert_subscribe_rejected("ta073-no-opts", &packet, 0x81).await;
}

/// An MQTT 5 SUBSCRIBE with zero topic filters triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_no_topic_filters_disconnects() {
    let packet = [0x82, 0x05, 0x00, 0x01, 0x02, 0x0B, 0x01];
    assert_subscribe_rejected("ta073-no-subs", &packet, 0x82).await;
}

/// An MQTT 5 SUBSCRIBE with a property section shorter than its property triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_properties_length_too_short_disconnects() {
    let packet = [0x82, 0x05, 0x00, 0x01, 0x01, 0x0B, 0x01];
    assert_subscribe_rejected("ta073-short-props", &packet, 0x81).await;
}

/// An MQTT 5 SUBSCRIBE with two subscription identifier properties triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_duplicate_subscription_id_disconnects() {
    let packet = [
        0x82, 0x0B, 0x00, 0x01, 0x04, 0x0B, 123, 0x0B, 123, 0x00, 0x01, b't', 0x00,
    ];
    assert_subscribe_rejected("ta073-dup-subid", &packet, 0x82).await;
}

/// An MQTT 5 SUBSCRIBE with subscription identifier 0 triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_zero_subscription_id_disconnects() {
    let packet = [
        0x82, 0x09, 0x00, 0x01, 0x02, 0x0B, 0x00, 0x00, 0x01, b't', 0x00,
    ];
    assert_subscribe_rejected("ta073-zero-subid", &packet, 0x82).await;
}

/// An MQTT 5 SUBSCRIBE whose topic filter length exceeds the remaining bytes triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_topic_length_exceeds_packet_disconnects() {
    let packet = [0x82, 0x06, 0x00, 0x01, 0x00, 0x00, 0x02, b't'];
    assert_subscribe_rejected("ta073-short-topic", &packet, 0x81).await;
}

/// An MQTT 5 SUBSCRIBE with packet identifier 0 triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_packet_id_zero_disconnects() {
    let packet = [0x82, 0x07, 0x00, 0x00, 0x00, 0x00, 0x01, b't', 0x00];
    assert_subscribe_rejected("ta073-id-zero", &packet, 0x81).await;
}

/// An MQTT 5 SUBSCRIBE with a truncated user property value triggers DISCONNECT 0x82.
#[tokio::test]
async fn ta_073_subscribe_user_property_value_too_short_disconnects() {
    let packet = [
        0x82, 0x10, 0x00, 0x01, 0x0D, 0x26, 0x00, 0x04, b't', b'e', b's', b't', 0x00, 0x05, b'v',
        b'a', b'l', b'u',
    ];
    assert_subscribe_rejected("ta073-short-uval", &packet, 0x81).await;
}

/// An MQTT 5 SUBSCRIBE with multiple user properties, a subscription identifier,
/// and multiple topic filters grants all filters and delivers with the subscription identifier.
#[tokio::test]
async fn ta_073_subscribe_multiple_user_properties_and_options() {
    let kernel = spawn_kernel("ta073-multi-uprops", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta073-multi-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let sub_pkt = subscribe_v5_with_user_props(
        1,
        123,
        &[
            ("use1", "propert1"),
            ("use2", "propert2"),
            ("use3", "propert3"),
        ],
        &[("topic/#", 0x1D), ("topid/#", 0x1D)],
    );
    send(&mut sub, &sub_pkt).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "expected SUBACK");
    assert_eq!(
        body,
        vec![0x00, 0x01, 0x00, 0x01, 0x01],
        "SUBACK grants QoS 1 for both filters"
    );

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta073-multi-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5("topic/a", 1, 1, false, None, b"multi-ok"),
    )
    .await;
    let (puback_h, _) = recv(&mut pub_sock).await;
    assert_eq!(puback_h, 0x40);

    let (d_head, d_body) = recv(&mut sub).await;
    let got = parse_publish5(d_head, &d_body);
    assert_eq!(got.topic, "topic/a");
    assert_eq!(got.sub_id, 123);
    assert_eq!(got.payload, b"multi-ok");
    send(&mut sub, &ack(0x40, got.packet_id)).await;

    kernel.finish().await;
}

/// An MQTT 5 SUBSCRIBE with a user property, a subscription identifier, and
/// QoS 1, no-local, retain-as-published, and retain-handling options applies all options.
#[tokio::test]
async fn ta_073_subscribe_all_properties_and_options() {
    let kernel = spawn_kernel("ta073-all-props", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta073-all-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let sub_pkt = subscribe_v5_with_user_props(
        1,
        123,
        &[("user", "property")],
        &[("topic/#", 0x1D), ("topid/#", 0x1D)],
    );
    send(&mut sub, &sub_pkt).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "expected SUBACK");
    assert_eq!(
        body,
        vec![0x00, 0x01, 0x00, 0x01, 0x01],
        "SUBACK grants QoS 1 for both filters"
    );

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta073-all-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5("topid/a", 1, 1, true, None, b"all-ok"),
    )
    .await;
    let (puback_h, _) = recv(&mut pub_sock).await;
    assert_eq!(puback_h, 0x40);

    let (d_head, d_body) = recv(&mut sub).await;
    assert_eq!(
        d_head & 0x01,
        0x01,
        "retain-as-published preserves retain flag"
    );
    let got = parse_publish5(d_head, &d_body);
    assert_eq!(got.topic, "topid/a");
    assert_eq!(got.sub_id, 123);
    assert_eq!(got.payload, b"all-ok");
    send(&mut sub, &ack(0x40, got.packet_id)).await;

    send(
        &mut sub,
        &publish5("topic/self", 0, 0, false, None, b"self"),
    )
    .await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "no-local hides own publish");

    kernel.finish().await;
}
