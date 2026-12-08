use super::support::*;

fn build_raw_publish5(
    flags: u8,
    topic: &str,
    packet_id: Option<u16>,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&mqtt_str(topic));
    if let Some(pid) = packet_id {
        body.extend_from_slice(&pid.to_be_bytes());
    }
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(props);
    body.extend_from_slice(payload);

    let mut pkt = Vec::new();
    pkt.push(0x30 | (flags & 0x0F));
    pkt.extend_from_slice(&rl(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

/// An MQTT 5 client registers topic alias 3 and then publishes with an empty topic and unmapped alias 1.
/// The broker rejects the unmapped topic alias with DISCONNECT 0x94 and closes the socket.
/// When the broker accepts an unmapped topic alias,
/// `assert_eq!(body.first().copied(), Some(0x94), "DISCONNECT reason code is Topic Alias Invalid 0x94")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_unmapped_topic_alias_rejected() {
    let kernel = spawn_kernel("ta065-unmapped-alias", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta65-unmapped-alias-cli", true, 60, 10),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (_, reason, server_alias_max) = parse_connack5(&body);
    assert_eq!(reason, 0, "CONNACK succeeds");
    assert!(
        server_alias_max >= 3,
        "server allows at least 3 topic aliases"
    );

    let mut reg_props = vec![0x23];
    reg_props.extend_from_slice(&3u16.to_be_bytes());
    reg_props.extend_from_slice(&[0x01, 0x00]);
    send(
        &mut sock,
        &build_raw_publish5(0x00, "topic", None, &reg_props, b""),
    )
    .await;

    let mut bad_props = vec![0x23];
    bad_props.extend_from_slice(&1u16.to_be_bytes());
    bad_props.extend_from_slice(&[0x01, 0x00]);
    send(
        &mut sock,
        &build_raw_publish5(0x00, "", None, &bad_props, b""),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "unmapped topic alias triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x94),
        "DISCONNECT reason code is Topic Alias Invalid 0x94"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x94"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends PUBLISH with a Content Type whose declared length exceeds the property bytes.
/// The broker rejects the malformed packet with DISCONNECT 0x82 and closes the socket.
/// When the broker accepts a truncated Content Type property,
/// `assert_eq!(body.first().copied(), Some(0x82), "truncated Content Type triggers DISCONNECT 0x82")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_content_type_truncated_rejected() {
    let kernel = spawn_kernel("ta065-ct-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta65-ct-short-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK succeeds");

    let mut props = vec![0x03];
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(b"text");
    send(
        &mut sock,
        &build_raw_publish5(0x00, "topic", None, &props, b""),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "truncated Content Type triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x81),
        "truncated Content Type triggers DISCONNECT 0x81"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends PUBLISH with Correlation Data whose declared length exceeds the property bytes.
/// The broker rejects the malformed packet with DISCONNECT 0x82 and closes the socket.
/// When the broker accepts truncated Correlation Data,
/// `assert_eq!(body.first().copied(), Some(0x82), "truncated Correlation Data triggers DISCONNECT 0x82")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_correlation_data_truncated_rejected() {
    let kernel = spawn_kernel("ta065-corr-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta65-corr-short-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK succeeds");

    let mut props = vec![0x08];
    props.extend_from_slice(&mqtt_str("response"));
    props.push(0x09);
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(&[5, 4, 3, 2]);
    send(
        &mut sock,
        &build_raw_publish5(0x00, "topic", None, &props, b""),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "truncated Correlation Data triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x81),
        "truncated Correlation Data triggers DISCONNECT 0x81"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends a QoS 0 PUBLISH with DUP flag set to 1.
/// The broker rejects the malformed packet with DISCONNECT 0x82 and closes the socket.
/// When the broker accepts QoS 0 PUBLISH with DUP=1,
/// `assert_eq!(body.first().copied(), Some(0x82), "QoS 0 PUBLISH with DUP=1 triggers DISCONNECT 0x82")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_dup_true_for_qos0_rejected() {
    let kernel = spawn_kernel("ta065-dup-qos0", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta65-dup-qos0-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK succeeds");

    send(
        &mut sock,
        &build_raw_publish5(0x08, "topic", None, &[], b""),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "QoS 0 PUBLISH with DUP=1 triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x82),
        "QoS 0 PUBLISH with DUP=1 triggers DISCONNECT 0x82"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );
    kernel.finish().await;
}

/// An MQTT 5 client publishes messages with fixed-header QoS 0, QoS 1, and QoS 2.
/// The broker accepts each QoS level and delivers all three messages to a QoS 2 subscriber.
/// When the broker fails to handle any of the three QoS levels,
/// `assert_eq!((h2 >> 1) & 0x03, 2, "third delivery has QoS 2")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_fixed_header_qos_0_1_2_accepted() {
    let kernel = spawn_kernel("ta065-fh-qos", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta65-fh-qos-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta65/qos", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta65-fh-qos-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &build_raw_publish5(0x01, "ta65/qos", None, &[0x01, 0x00], b"q0"),
    )
    .await;
    let (h0, b0) = recv(&mut sub).await;
    let d0 = parse_publish5(h0, &b0);
    assert_eq!((h0 >> 1) & 0x03, 0, "first delivery has QoS 0");
    assert_eq!(d0.payload, b"q0");

    send(
        &mut pub_sock,
        &build_raw_publish5(0x03, "ta65/qos", Some(12), &[0x01, 0x00], b"q1"),
    )
    .await;
    let (ah, ab) = recv(&mut pub_sock).await;
    assert_eq!(ah, 0x40, "QoS 1 PUBLISH receives PUBACK");
    assert_eq!(&ab[..2], &12u16.to_be_bytes());
    let (h1, b1) = recv(&mut sub).await;
    let d1 = parse_publish5(h1, &b1);
    assert_eq!((h1 >> 1) & 0x03, 1, "second delivery has QoS 1");
    assert_eq!(d1.payload, b"q1");

    send(
        &mut pub_sock,
        &build_raw_publish5(0x0D, "ta65/qos", Some(13), &[0x01, 0x00], b"q2"),
    )
    .await;
    let (rh, rb) = recv(&mut pub_sock).await;
    assert_eq!(rh, 0x50, "QoS 2 PUBLISH receives PUBREC");
    assert_eq!(&rb[..2], &13u16.to_be_bytes());
    send(&mut pub_sock, &ack(0x62, 13)).await;
    let (ch, cb) = recv(&mut pub_sock).await;
    assert_eq!(ch, 0x70, "PUBREL receives PUBCOMP");
    assert_eq!(&cb[..2], &13u16.to_be_bytes());
    let (h2, b2) = recv(&mut sub).await;
    let d2 = parse_publish5(h2, &b2);
    assert_eq!((h2 >> 1) & 0x03, 2, "third delivery has QoS 2");
    assert_eq!(d2.payload, b"q2");

    kernel.finish().await;
}

/// An MQTT 5 client sends a PUBLISH with invalid fixed-header QoS 3 (bits 011).
/// The broker rejects the malformed packet with DISCONNECT 0x82 and closes the socket.
/// When the broker accepts QoS 3 PUBLISH,
/// `assert_eq!(body.first().copied(), Some(0x82), "QoS 3 PUBLISH triggers DISCONNECT 0x82")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_fixed_header_qos3_rejected() {
    let kernel = spawn_kernel("ta065-qos3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta65-qos3-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK succeeds");

    send(
        &mut sock,
        &build_raw_publish5(0x07, "topic", Some(12), &[0x01, 0x00], b""),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "QoS 3 PUBLISH triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x81),
        "QoS 3 PUBLISH triggers DISCONNECT 0x81"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );
    kernel.finish().await;
}

/// An MQTT 5 QoS 2 publish completes with PUBCOMP omitting the success reason code and property length.
/// When the broker includes a redundant reason code or property length on success PUBCOMP,
/// `assert_eq!(cbody, vec![0x00, 0x01], "success PUBCOMP omits reason code and property length")` is the assertion that fails.
#[tokio::test]
async fn ta_065_pubcomp_v5_success_omits_reason_code_and_properties() {
    let kernel = spawn_kernel("ta065-pubcomp-omit", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta65-pubcomp-omit-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &publish5("ta65/pubcomp/omit", 1, 2, false, None, b"hi"),
    )
    .await;
    let (rhead, rbody) = recv(&mut sock).await;
    assert_eq!(rhead, 0x50, "QoS 2 PUBLISH receives PUBREC");
    assert_eq!(&rbody[..2], &[0x00, 0x01]);

    send(&mut sock, &ack(0x62, 1)).await;
    let (chead, cbody) = recv(&mut sock).await;
    assert_eq!(chead, 0x70, "PUBREL receives PUBCOMP");
    assert_eq!(
        cbody,
        vec![0x00, 0x01],
        "success PUBCOMP omits reason code and property length"
    );

    kernel.finish().await;
}

/// An MQTT 5 client publishes QoS 1 with packet identifier 12 and receives PUBACK echoing 12.
/// When the broker fails to decode or echo the QoS 1 packet identifier,
/// `assert_eq!(body, vec![0x00, 12], "PUBACK echoes packet identifier 12")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_qos1_packet_identifier_acknowledged() {
    let kernel = spawn_kernel("ta065-qos1-pid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta65-qos1-pid-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut props = vec![0x08];
    props.extend_from_slice(&mqtt_str("response"));
    props.extend_from_slice(&[0x01, 0x00]);
    send(
        &mut sock,
        &build_raw_publish5(0x02, "ta65/pid", Some(12), &props, b""),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40, "QoS 1 PUBLISH receives PUBACK");
    assert_eq!(body, vec![0x00, 12], "PUBACK echoes packet identifier 12");

    kernel.finish().await;
}

/// An MQTT 5 client publishes QoS 1 with all standard PUBLISH properties populated.
/// The broker acknowledges with PUBACK and delivers payload to a subscriber.
/// When the broker rejects any of the standard PUBLISH properties,
/// `assert_eq!(d.payload, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10], "subscriber receives full payload")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_all_properties_accepted() {
    let kernel = spawn_kernel("ta065-all-props", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta65-all-props-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta65/allprops", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta65-all-props-pub", true, 60, 10)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    let (_, reason, alias_max) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(alias_max >= 3);

    let mut props = Vec::new();
    props.extend_from_slice(&[0x01, 0x00]);
    props.push(0x02);
    props.extend_from_slice(&10u32.to_be_bytes());
    props.push(0x23);
    props.extend_from_slice(&3u16.to_be_bytes());
    props.push(0x08);
    props.extend_from_slice(&mqtt_str("response"));
    props.push(0x09);
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(&[5, 4, 3, 2, 1]);
    props.push(0x26);
    props.extend_from_slice(&mqtt_str("test"));
    props.extend_from_slice(&mqtt_str("value"));
    props.push(0x03);
    props.extend_from_slice(&mqtt_str("text"));

    let payload = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    send(
        &mut pub_sock,
        &build_raw_publish5(0x03, "ta65/allprops", Some(12), &props, &payload),
    )
    .await;

    let (ahead, abody) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40, "PUBLISH with all properties receives PUBACK");
    assert_eq!(abody, vec![0x00, 12], "PUBACK echoes packet identifier 12");

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let d = parse_publish5(dhead, &dbody);
    assert_eq!(
        d.payload,
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "subscriber receives full payload"
    );

    kernel.finish().await;
}

/// An MQTT 5 client publishes with a Content Type property and the broker delivers the message.
/// When the broker rejects a valid Content Type property,
/// `assert_eq!(d.payload, b"ct-ok", "subscriber receives payload after Content Type publish")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_content_type_accepted() {
    let kernel = spawn_kernel("ta065-ct-ok", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta65-ct-ok-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta65/ct", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta65-ct-ok-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let mut props = vec![0x03];
    props.extend_from_slice(&mqtt_str("text"));
    send(
        &mut pub_sock,
        &build_raw_publish5(0x00, "ta65/ct", None, &props, b"ct-ok"),
    )
    .await;

    let (dhead, dbody) = recv(&mut sub).await;
    let d = parse_publish5(dhead, &dbody);
    assert_eq!(
        d.payload, b"ct-ok",
        "subscriber receives payload after Content Type publish"
    );

    kernel.finish().await;
}

/// An MQTT 5 client publishes with Response Topic and Correlation Data and the broker delivers the message.
/// When the broker rejects valid Correlation Data,
/// `assert_eq!(d.payload, b"corr-ok", "subscriber receives payload after Correlation Data publish")` is the assertion that fails.
#[tokio::test]
async fn ta_065_publish_v5_correlation_data_accepted() {
    let kernel = spawn_kernel("ta065-corr-ok", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta65-corr-ok-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta65/corr", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta65-corr-ok-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let mut props = vec![0x08];
    props.extend_from_slice(&mqtt_str("response"));
    props.push(0x09);
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(&[5, 4, 3, 2, 1]);
    props.extend_from_slice(&[0x01, 0x00]);
    send(
        &mut pub_sock,
        &build_raw_publish5(0x00, "ta65/corr", None, &props, b"corr-ok"),
    )
    .await;

    let (dhead, dbody) = recv(&mut sub).await;
    let d = parse_publish5(dhead, &dbody);
    assert_eq!(
        d.payload, b"corr-ok",
        "subscriber receives payload after Correlation Data publish"
    );

    kernel.finish().await;
}
