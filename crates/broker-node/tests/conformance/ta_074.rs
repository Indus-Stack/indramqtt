use super::support::*;

const KEEP_ALIVE_SECS: u16 = 60;

async fn assert_v5_packet_rejected(
    kernel_tag: &str,
    client_id: &str,
    packets: &[&[u8]],
    expected_reason: u8,
    label: &str,
) {
    let kernel = spawn_kernel(kernel_tag, None).await;
    for (idx, packet) in packets.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("{client_id}-{idx}");
        send(&mut sock, &connect5(&cid, true, KEEP_ALIVE_SECS, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x20, "{label}: expected CONNACK");
        assert_eq!(parse_connack5(&body).1, 0, "{label}: expected CONNACK 0x00");

        send(&mut sock, packet).await;

        let (d_head, d_body) = recv(&mut sock).await;
        assert_eq!(
            d_head, 0xE0,
            "{label}: malformed packet must trigger DISCONNECT"
        );
        assert_eq!(
            d_body,
            vec![expected_reason],
            "{label}: DISCONNECT reason code must be {expected_reason:#04x}"
        );

        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            closed.is_err() || matches!(&closed, Ok(Err(_))),
            "{label}: socket must close after DISCONNECT"
        );
    }
    kernel.finish().await;
}

/// MQTT 5 SUBSCRIBE packets with non-0x02 fixed header flags are rejected with DISCONNECT 0x82.
/// When the broker accepts SUBSCRIBE with invalid fixed header flags,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_subscribe_invalid_fixed_header_flags() {
    let p0: &[u8] = &[
        0x80, 13, 0, 1, 0, 0, 7, b't', b'o', b'p', b'i', b'd', b'/', b'#', 0x1D,
    ];
    let p1: &[u8] = &[
        0x81, 13, 0, 1, 0, 0, 7, b't', b'o', b'p', b'i', b'd', b'/', b'#', 0x1D,
    ];
    let p2: &[u8] = &[
        0x84, 13, 0, 1, 0, 0, 7, b't', b'o', b'p', b'i', b'd', b'/', b'#', 0x1D,
    ];
    let p3: &[u8] = &[
        0x88, 13, 0, 1, 0, 0, 7, b't', b'o', b'p', b'i', b'd', b'/', b'#', 0x1D,
    ];
    assert_v5_packet_rejected(
        "ta074-sub-flags",
        "ta074-sub-flags-c",
        &[p0, p1, p2, p3],
        0x82,
        "subscribe-invalid-fixed-header-flags",
    )
    .await;
}

/// An MQTT 5 SUBSCRIBE packet missing the property length byte is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a SUBSCRIBE without property length,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_subscribe_missing_property_length() {
    let packet: &[u8] = &[0x82, 2, 0, 1];
    assert_v5_packet_rejected(
        "ta074-sub-prop-miss",
        "ta074-sub-prop-miss-c",
        &[packet],
        0x81,
        "subscribe-missing-property-length",
    )
    .await;
}

/// An MQTT 5 SUBSCRIBE packet with an incomplete/negative property length varint (`0xFF`) is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a SUBSCRIBE with an invalid property length varint,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_subscribe_negative_property_length() {
    let packet: &[u8] = &[0x82, 3, 0, 1, 0xFF];
    assert_v5_packet_rejected(
        "ta074-sub-prop-neg",
        "ta074-sub-prop-neg-c",
        &[packet],
        0x81,
        "subscribe-negative-property-length",
    )
    .await;
}

/// An MQTT 5 SUBSCRIBE packet whose property length exceeds remaining bytes is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a SUBSCRIBE with truncated properties,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_subscribe_property_length_exceeds_remaining() {
    let packet: &[u8] = &[0x82, 3, 0, 1, 5];
    assert_v5_packet_rejected(
        "ta074-sub-prop-short",
        "ta074-sub-prop-short-c",
        &[packet],
        0x81,
        "subscribe-property-length-exceeds-remaining",
    )
    .await;
}

/// An MQTT 5 SUBSCRIBE packet whose remaining length is too short for the packet identifier is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a truncated SUBSCRIBE packet identifier,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_subscribe_remaining_length_too_short() {
    let packet: &[u8] = &[0x82, 1, 0];
    assert_v5_packet_rejected(
        "ta074-sub-rem-short",
        "ta074-sub-rem-short-c",
        &[packet],
        0x81,
        "subscribe-remaining-length-too-short",
    )
    .await;
}

/// An MQTT 5 UNSUBSCRIBE packet with invalid UTF-8 (`0xFF`) in a user property key is rejected with DISCONNECT 0x82.
/// When the broker fails to reject invalid UTF-8 in an UNSUBSCRIBE user property key,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_unsubscribe_user_property_key_invalid_utf8() {
    let packet: &[u8] = &[
        0xA2, 17, 0, 1, 14, 0x26, 0, 4, b't', b'e', b's', 0xFF, 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    assert_v5_packet_rejected(
        "ta074-unsub-k-utf8",
        "ta074-unsub-k-utf8-c",
        &[packet],
        0x81,
        "unsubscribe-user-property-key-invalid-utf8",
    )
    .await;
}

/// An MQTT 5 UNSUBSCRIBE packet with a user property key shorter than declared is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a truncated UNSUBSCRIBE user property key,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_unsubscribe_user_property_key_too_short() {
    let packet: &[u8] = &[
        0xA2, 16, 0, 1, 13, 0x26, 0, 4, b't', b'e', b's', 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    assert_v5_packet_rejected(
        "ta074-unsub-k-short",
        "ta074-unsub-k-short-c",
        &[packet],
        0x81,
        "unsubscribe-user-property-key-too-short",
    )
    .await;
}

/// An MQTT 5 UNSUBSCRIBE packet with a truncated user property header is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a truncated UNSUBSCRIBE user property header,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_unsubscribe_user_property_truncated_header() {
    let packet: &[u8] = &[0xA2, 5, 0, 1, 2, 0x26, 0];
    assert_v5_packet_rejected(
        "ta074-unsub-prop-short",
        "ta074-unsub-prop-short-c",
        &[packet],
        0x81,
        "unsubscribe-user-property-truncated-header",
    )
    .await;
}

/// An MQTT 5 UNSUBSCRIBE packet with invalid UTF-8 (`0xFF`) in a user property value is rejected with DISCONNECT 0x82.
/// When the broker fails to reject invalid UTF-8 in an UNSUBSCRIBE user property value,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_unsubscribe_user_property_value_invalid_utf8() {
    let packet: &[u8] = &[
        0xA2, 17, 0, 1, 14, 0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u', 0xFF,
    ];
    assert_v5_packet_rejected(
        "ta074-unsub-v-utf8",
        "ta074-unsub-v-utf8-c",
        &[packet],
        0x81,
        "unsubscribe-user-property-value-invalid-utf8",
    )
    .await;
}

/// An MQTT 5 UNSUBSCRIBE packet with a user property value shorter than declared is rejected with DISCONNECT 0x82.
/// When the broker fails to reject a truncated UNSUBSCRIBE user property value,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed packet must trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_074_unsubscribe_user_property_value_too_short() {
    let packet: &[u8] = &[
        0xA2, 16, 0, 1, 13, 0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u',
    ];
    assert_v5_packet_rejected(
        "ta074-unsub-v-short",
        "ta074-unsub-v-short-c",
        &[packet],
        0x81,
        "unsubscribe-user-property-value-too-short",
    )
    .await;
}
