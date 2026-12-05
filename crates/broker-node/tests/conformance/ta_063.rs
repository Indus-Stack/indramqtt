use super::support::*;

/// An MQTT 5 PUBCOMP with packet identifier 0 is rejected with DISCONNECT 0x82.
/// When packet identifier 0 is accepted, `assert_eq!(head, 0xE0, "zero packet identifier PUBCOMP triggers DISCONNECT")` fails.
#[tokio::test]
async fn ta_063_pubcomp_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta063-pubcomp-zero-pid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-pubcomp-zero-pid", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &[0x70, 0x04, 0x00, 0x00, 0x00, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "zero packet identifier PUBCOMP triggers DISCONNECT"
    );
    assert_eq!(body.first().copied(), Some(0x82));
    kernel.finish().await;
}

/// An MQTT 5 PUBCOMP with a truncated 1-byte packet identifier is rejected with DISCONNECT 0x82.
/// When a truncated packet identifier is accepted, `assert_eq!(head, 0xE0, "1-byte packet identifier PUBCOMP triggers DISCONNECT")` fails.
#[tokio::test]
async fn ta_063_pubcomp_one_byte_packet_id_rejected() {
    let kernel = spawn_kernel("ta063-pubcomp-1byte-pid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-pubcomp-1byte-pid", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &[0x70, 0x01, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "1-byte packet identifier PUBCOMP triggers DISCONNECT"
    );
    assert_eq!(body.first().copied(), Some(0x82));
    kernel.finish().await;
}

/// An MQTT 5 PUBCOMP containing a disallowed property (0x15) is rejected with DISCONNECT 0x82.
/// When disallowed properties are accepted on PUBCOMP, `assert_eq!(head, 0xE0, "disallowed property on PUBCOMP triggers DISCONNECT")` fails.
#[tokio::test]
async fn ta_063_pubcomp_disallowed_property_rejected() {
    let kernel = spawn_kernel("ta063-pubcomp-bad-prop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-pubcomp-bad-prop", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &[0x70, 0x08, 0x00, 0x05, 0x00, 0x04, 0x15, 0x00, 0x01, b'x'],
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "disallowed property on PUBCOMP triggers DISCONNECT"
    );
    assert_eq!(body.first().copied(), Some(0x82));
    kernel.finish().await;
}

/// An MQTT 5 PUBACK whose property section ends before the declared user-property bytes is rejected with DISCONNECT 0x82.
/// When a truncated user property is accepted, `assert_eq!(head, 0xE0, "truncated user property on PUBACK triggers DISCONNECT")` fails.
#[tokio::test]
async fn ta_063_puback_truncated_user_property_rejected() {
    let kernel = spawn_kernel("ta063-puback-trunc-user", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-puback-trunc-user", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &[
            0x40, 17, 0x00, 0x05, 0x00, 13, 0x26, 0x00, 0x04, b't', b'e', b's', 0x00, 0x05, b'v',
            b'a', b'l', b'u', b'e',
        ],
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "truncated user property on PUBACK triggers DISCONNECT"
    );
    assert_eq!(body.first().copied(), Some(0x82));
    kernel.finish().await;
}

/// An MQTT 5 PUBACK with non-zero fixed-header flags (0x41, 0x42, 0x44, 0x48) is rejected with DISCONNECT 0x82.
/// When invalid PUBACK fixed-header flags are accepted, `assert_eq!(head, 0xE0, "invalid PUBACK fixed-header flags trigger DISCONNECT")` fails.
#[tokio::test]
async fn ta_063_puback_invalid_fixed_header_flags_rejected() {
    let kernel = spawn_kernel("ta063-puback-flags", None).await;
    for (idx, &flag) in [0x01u8, 0x02, 0x04, 0x08].iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        send(
            &mut sock,
            &connect5(&format!("ta063-puback-flags-{idx}"), true, 60, 0),
        )
        .await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0x20);
        assert_eq!(parse_connack5(&body).1, 0);

        send(&mut sock, &[0x40 | flag, 2, 0x00, 0x05]).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(
            head, 0xE0,
            "invalid PUBACK fixed-header flags trigger DISCONNECT"
        );
        assert_eq!(body.first().copied(), Some(0x82));
    }
    kernel.finish().await;
}

/// An outbound MQTT 5 PUBACK with a non-success reason code does not omit the reason code byte.
/// When a non-success PUBACK omits its reason code, `assert_eq!(body, vec![0x00, 0x07, 0x94], "non-success PUBACK includes reason code")` fails.
#[tokio::test]
async fn ta_063_puback_non_success_reason_code_not_omitted() {
    let kernel = spawn_kernel("ta063-puback-nonsucc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-puback-nonsucc", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &publish5("", 7, 1, false, Some(99), b"bad-alias"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body,
        vec![0x00, 0x07, 0x94],
        "non-success PUBACK includes reason code"
    );
    kernel.finish().await;
}

/// An outbound MQTT 5 PUBACK on success with no properties omits both the reason code and property length.
/// When success PUBACK includes a reason code or property length, `assert_eq!(body, vec![0x00, 0x0B], "success PUBACK omits reason code and property length")` fails.
#[tokio::test]
async fn ta_063_puback_success_omits_reason_code_and_property_length() {
    let kernel = spawn_kernel("ta063-puback-omit-all", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-puback-omit-all", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &publish5("ta063/omit/all", 11, 1, false, None, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body,
        vec![0x00, 0x0B],
        "success PUBACK omits reason code and property length"
    );
    kernel.finish().await;
}

/// An outbound MQTT 5 PUBACK on success omits the reason code byte.
/// When success PUBACK includes a reason code byte, `assert_eq!(body.len(), 2, "success PUBACK omits reason code")` fails.
#[tokio::test]
async fn ta_063_puback_success_omits_reason_code() {
    let kernel = spawn_kernel("ta063-puback-omit-rc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta063-puback-omit-rc", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &publish5("ta063/omit/rc", 12, 1, false, None, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body.len(), 2, "success PUBACK omits reason code");
    assert_eq!(body, vec![0x00, 0x0C]);
    kernel.finish().await;
}
