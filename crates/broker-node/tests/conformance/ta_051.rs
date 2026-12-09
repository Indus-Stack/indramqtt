use super::support::*;

/// A client sends a QoS 1 PUBLISH packet with the DUP flag set.
/// The broker accepts the message and returns a PUBACK packet.
/// When the broker fails to send PUBACK for QoS 1 publish with DUP set,
/// `assert_eq!(head, 0x40, "broker responds with PUBACK on QoS 1 publish with DUP set")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_qos1_dup_receives_puback() {
    let kernel = spawn_kernel("ta051-q1-dup", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta51-q1-dup-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let topic = "ta51/qos1/dup";
    let mut rest = Vec::new();
    rest.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    rest.extend_from_slice(topic.as_bytes());
    rest.extend_from_slice(&1u16.to_be_bytes());
    rest.extend_from_slice(b"dup-payload");
    let mut packet = vec![0x3A];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x40,
        "broker responds with PUBACK on QoS 1 publish with DUP set"
    );
    assert_eq!(body, vec![0x00, 0x01], "PUBACK packet identifier matches 1");
    kernel.finish().await;
}

/// A client sends a QoS 2 PUBLISH packet.
/// The broker receives the message and returns a PUBREC packet.
/// When the broker fails to send PUBREC for QoS 2 publish,
/// `assert_eq!(head, 0x50, "broker responds with PUBREC on QoS 2 publish")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_qos2_receives_pubrec() {
    let kernel = spawn_kernel("ta051-q2-pub", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta51-q2-pub-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let pub_pkt = publish311("ta51/qos2/basic", 1, 2, false, b"qos2-payload");
    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "broker responds with PUBREC on QoS 2 publish");
    assert_eq!(body, vec![0x00, 0x01], "PUBREC packet identifier matches 1");
    kernel.finish().await;
}

/// A publisher sends a QoS 0 message without retain.
/// The broker delivers a QoS 0 PUBLISH packet with header byte 0x30 to a subscriber.
/// When the broker fails to deliver QoS 0 with header byte 0x30,
/// `assert_eq!(head, 0x30, "subscriber receives QoS 0 PUBLISH with header byte 0x30")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos0_delivery() {
    let kernel = spawn_kernel("ta051-enc-q0", None).await;
    let topic = "ta51/enc/qos0";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-q0-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-q0-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, false, b"q0-payload"),
    )
    .await;

    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0x30,
        "subscriber receives QoS 0 PUBLISH with header byte 0x30"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.qos, 0, "delivered QoS is 0");
    assert!(!msg.dup, "delivered DUP is false");
    assert!(!msg.retain, "delivered retain is false");
    assert_eq!(msg.packet_id, 0, "QoS 0 packet identifier is 0");
    assert_eq!(msg.payload, b"q0-payload", "payload matches");

    kernel.finish().await;
}

/// A publisher sends a retained QoS 0 message.
/// The broker delivers a retained QoS 0 PUBLISH packet with header byte 0x31 to a new subscriber.
/// When the broker fails to deliver retained QoS 0 with header byte 0x31,
/// `assert_eq!(head, 0x31, "subscriber receives retained QoS 0 PUBLISH with header byte 0x31")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos0_retain_delivery() {
    let kernel = spawn_kernel("ta051-enc-q0r", None).await;
    let topic = "ta51/enc/qos0ret";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-q0r-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, true, b"q0-retained"),
    )
    .await;
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    let (ping_head, _) = recv(&mut pub_sock).await;
    assert_eq!(ping_head, 0xD0, "PINGRESP confirms retained QoS 0 stored");

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-q0r-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0x31,
        "subscriber receives retained QoS 0 PUBLISH with header byte 0x31"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.qos, 0, "delivered QoS is 0");
    assert!(!msg.dup, "delivered DUP is false");
    assert!(msg.retain, "delivered retain is true");
    assert_eq!(msg.packet_id, 0, "QoS 0 packet identifier is 0");
    assert_eq!(msg.payload, b"q0-retained", "payload matches");

    kernel.finish().await;
}

/// A publisher sends a QoS 0 message on a UTF-8 topic.
/// The broker delivers the PUBLISH packet with the UTF-8 topic intact.
/// When the broker fails to preserve the UTF-8 topic string,
/// `assert_eq!(msg.topic, "ta51/utf8/topi\u{e9}", "delivered PUBLISH preserves UTF-8 topic string")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos0_utf8_topic_delivery() {
    let kernel = spawn_kernel("ta051-enc-utf8", None).await;
    let topic = "ta51/utf8/topi\u{e9}";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-utf8-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-utf8-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, false, b"utf8-payload"),
    )
    .await;

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x30, "subscriber receives QoS 0 PUBLISH");
    let msg = parse_publish(head, &body);
    assert_eq!(
        msg.topic, "ta51/utf8/topi\u{e9}",
        "delivered PUBLISH preserves UTF-8 topic string"
    );
    assert_eq!(msg.payload, b"utf8-payload", "payload matches");

    kernel.finish().await;
}

/// A publisher sends a QoS 1 message without retain.
/// The broker delivers a QoS 1 PUBLISH packet with header byte 0x32 to a subscriber.
/// When the broker fails to deliver QoS 1 with header byte 0x32,
/// `assert_eq!(head, 0x32, "subscriber receives QoS 1 PUBLISH with header byte 0x32")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos1_delivery() {
    let kernel = spawn_kernel("ta051-enc-q1", None).await;
    let topic = "ta51/enc/qos1";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-q1-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-q1-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 55, 1, false, b"q1-payload"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "PUBACK received by publisher");
    assert_eq!(body, vec![0x00, 55]);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0x32,
        "subscriber receives QoS 1 PUBLISH with header byte 0x32"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.qos, 1, "delivered QoS is 1");
    assert!(!msg.dup, "delivered DUP is false");
    assert!(!msg.retain, "delivered retain is false");
    assert!(msg.packet_id > 0, "QoS 1 packet identifier is non-zero");
    assert_eq!(msg.payload, b"q1-payload", "payload matches");

    send(&mut sub, &ack(0x40, msg.packet_id)).await;
    kernel.finish().await;
}

/// A durable subscriber reconnects after dropping an unacknowledged QoS 1 message.
/// The broker replays the message with header byte 0x3A and the DUP flag set.
/// When the broker fails to set DUP on replayed QoS 1 publish,
/// `assert_eq!(head, 0x3A, "replayed unacknowledged QoS 1 PUBLISH carries header byte 0x3A with DUP flag set")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos1_dup_replay() {
    let kernel = spawn_kernel("ta051-enc-q1-dup", None).await;
    let topic = "ta51/enc/qos1dup";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-q1-dup-sub", false, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-q1-dup-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 77, 1, false, b"q1-dup-payload"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x32, "live delivery has header 0x32");
    let live = parse_publish(head, &body);
    assert!(!live.dup, "live delivery has DUP false");
    drop(sub);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("ta51-q1-dup-sub", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));

    let (head, body) = recv(&mut resume).await;
    assert_eq!(
        head, 0x3A,
        "replayed unacknowledged QoS 1 PUBLISH carries header byte 0x3A with DUP flag set"
    );
    let replay = parse_publish(head, &body);
    assert!(replay.dup, "replayed message has DUP true");
    assert_eq!(replay.qos, 1, "replayed message QoS is 1");
    assert!(!replay.retain, "replayed message retain is false");
    assert_eq!(replay.packet_id, live.packet_id, "packet ID matches live");
    assert_eq!(replay.payload, b"q1-dup-payload", "payload matches");

    send(&mut resume, &ack(0x40, replay.packet_id)).await;
    kernel.finish().await;
}

/// A durable subscriber reconnects after dropping an unacknowledged retained QoS 1 message.
/// The broker replays the message with header byte 0x3B with DUP and retain flags set.
/// When the broker fails to set DUP and retain on replayed QoS 1 publish,
/// `assert_eq!(head, 0x3B, "replayed retained QoS 1 PUBLISH carries header byte 0x3B with DUP and retain flags set")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos1_dup_retain_replay() {
    let kernel = spawn_kernel("ta051-enc-q1-dupret", None).await;
    let topic = "ta51/enc/q1dupretain";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-q1-dupret-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 88, 1, true, b"q1-dup-ret-payload"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    drop(pub_sock);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-q1-dupret-sub", false, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x33, "initial retained delivery has header 0x33");
    let live = parse_publish(head, &body);
    assert!(!live.dup, "initial delivery has DUP false");
    assert!(live.retain, "initial delivery has retain true");
    drop(sub);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("ta51-q1-dupret-sub", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));

    let (head, body) = recv(&mut resume).await;
    assert_eq!(
        head, 0x3B,
        "replayed retained QoS 1 PUBLISH carries header byte 0x3B with DUP and retain flags set"
    );
    let replay = parse_publish(head, &body);
    assert!(replay.dup, "replayed message has DUP true");
    assert!(replay.retain, "replayed message has retain true");
    assert_eq!(replay.qos, 1, "replayed message QoS is 1");
    assert_eq!(replay.packet_id, live.packet_id, "packet ID matches");
    assert_eq!(replay.payload, b"q1-dup-ret-payload", "payload matches");

    send(&mut resume, &ack(0x40, replay.packet_id)).await;
    kernel.finish().await;
}

/// A publisher sends a retained QoS 1 message.
/// The broker delivers a retained QoS 1 PUBLISH packet with header byte 0x33 to a new subscriber.
/// When the broker fails to deliver retained QoS 1 with header byte 0x33,
/// `assert_eq!(head, 0x33, "subscriber receives retained QoS 1 PUBLISH with header byte 0x33")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos1_retain_delivery() {
    let kernel = spawn_kernel("ta051-enc-q1r", None).await;
    let topic = "ta51/enc/q1ret";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-q1r-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 11, 1, true, b"q1-ret-payload"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 11]);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-q1r-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0x33,
        "subscriber receives retained QoS 1 PUBLISH with header byte 0x33"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.qos, 1, "delivered QoS is 1");
    assert!(!msg.dup, "delivered DUP is false");
    assert!(msg.retain, "delivered retain is true");
    assert!(msg.packet_id > 0, "QoS 1 packet identifier is non-zero");
    assert_eq!(msg.payload, b"q1-ret-payload", "payload matches");

    send(&mut sub, &ack(0x40, msg.packet_id)).await;
    kernel.finish().await;
}

/// A publisher sends a QoS 2 message without retain.
/// The broker delivers a QoS 2 PUBLISH packet with header byte 0x34 to a subscriber.
/// When the broker fails to deliver QoS 2 with header byte 0x34,
/// `assert_eq!(head, 0x34, "subscriber receives QoS 2 PUBLISH with header byte 0x34")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos2_delivery() {
    let kernel = spawn_kernel("ta051-enc-q2", None).await;
    let topic = "ta51/enc/qos2";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-q2-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-q2-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 22, 2, false, b"q2-payload"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50, "PUBREC received by publisher");
    assert_eq!(body, vec![0x00, 22]);
    send(&mut pub_sock, &ack(0x62, 22)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70, "PUBCOMP received by publisher");
    assert_eq!(body, vec![0x00, 22]);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0x34,
        "subscriber receives QoS 2 PUBLISH with header byte 0x34"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.qos, 2, "delivered QoS is 2");
    assert!(!msg.dup, "delivered DUP is false");
    assert!(!msg.retain, "delivered retain is false");
    assert!(msg.packet_id > 0, "QoS 2 packet identifier is non-zero");
    assert_eq!(msg.payload, b"q2-payload", "payload matches");

    send(&mut sub, &ack(0x50, msg.packet_id)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x62, "PUBREL received by subscriber");
    let rel_id = u16::from_be_bytes([body[0], body[1]]);
    send(&mut sub, &ack(0x70, rel_id)).await;

    kernel.finish().await;
}

/// A durable subscriber reconnects after dropping an unacknowledged QoS 2 message.
/// The broker replays the message with header byte 0x3C and the DUP flag set.
/// When the broker fails to set DUP on replayed QoS 2 publish,
/// `assert_eq!(head, 0x3C, "replayed unacknowledged QoS 2 PUBLISH carries header byte 0x3C with DUP flag set")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos2_dup_replay() {
    let kernel = spawn_kernel("ta051-enc-q2-dup", None).await;
    let topic = "ta51/enc/qos2dup";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-q2-dup-sub", false, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-q2-dup-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 33, 2, false, b"q2-dup-payload"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    send(&mut pub_sock, &ack(0x62, 33)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x34, "live delivery has header 0x34");
    let live = parse_publish(head, &body);
    assert!(!live.dup, "live delivery has DUP false");
    drop(sub);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("ta51-q2-dup-sub", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));

    let (head, body) = recv(&mut resume).await;
    assert_eq!(
        head, 0x3C,
        "replayed unacknowledged QoS 2 PUBLISH carries header byte 0x3C with DUP flag set"
    );
    let replay = parse_publish(head, &body);
    assert!(replay.dup, "replayed message has DUP true");
    assert_eq!(replay.qos, 2, "replayed message QoS is 2");
    assert!(!replay.retain, "replayed message retain is false");
    assert_eq!(replay.packet_id, live.packet_id, "packet ID matches live");
    assert_eq!(replay.payload, b"q2-dup-payload", "payload matches");

    send(&mut resume, &ack(0x50, replay.packet_id)).await;
    let (head, _) = recv(&mut resume).await;
    assert_eq!(head, 0x62);
    send(&mut resume, &ack(0x70, replay.packet_id)).await;
    kernel.finish().await;
}

/// A durable subscriber reconnects after dropping an unacknowledged retained QoS 2 message.
/// The broker replays the message with header byte 0x3D with DUP and retain flags set.
/// When the broker fails to set DUP and retain on replayed QoS 2 publish,
/// `assert_eq!(head, 0x3D, "replayed retained QoS 2 PUBLISH carries header byte 0x3D with DUP and retain flags set")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos2_dup_retain_replay() {
    let kernel = spawn_kernel("ta051-enc-q2-dupret", None).await;
    let topic = "ta51/enc/q2dupret";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-q2-dupret-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 44, 2, true, b"q2-dup-ret-payload"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    send(&mut pub_sock, &ack(0x62, 44)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);
    drop(pub_sock);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-q2-dupret-sub", false, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x35, "initial retained delivery has header 0x35");
    let live = parse_publish(head, &body);
    assert!(!live.dup, "initial delivery has DUP false");
    assert!(live.retain, "initial delivery has retain true");
    drop(sub);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("ta51-q2-dupret-sub", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));

    let (head, body) = recv(&mut resume).await;
    assert_eq!(
        head, 0x3D,
        "replayed retained QoS 2 PUBLISH carries header byte 0x3D with DUP and retain flags set"
    );
    let replay = parse_publish(head, &body);
    assert!(replay.dup, "replayed message has DUP true");
    assert!(replay.retain, "replayed message has retain true");
    assert_eq!(replay.qos, 2, "replayed message QoS is 2");
    assert_eq!(replay.packet_id, live.packet_id, "packet ID matches");
    assert_eq!(replay.payload, b"q2-dup-ret-payload", "payload matches");

    send(&mut resume, &ack(0x50, replay.packet_id)).await;
    let (head, _) = recv(&mut resume).await;
    assert_eq!(head, 0x62);
    send(&mut resume, &ack(0x70, replay.packet_id)).await;
    kernel.finish().await;
}

/// A publisher sends a retained QoS 2 message.
/// The broker delivers a retained QoS 2 PUBLISH packet with header byte 0x35 to a new subscriber.
/// When the broker fails to deliver retained QoS 2 with header byte 0x35,
/// `assert_eq!(head, 0x35, "subscriber receives retained QoS 2 PUBLISH with header byte 0x35")` is the assertion that fails.
#[tokio::test]
async fn ta_051_publish_encoder_qos2_retain_delivery() {
    let kernel = spawn_kernel("ta051-enc-q2r", None).await;
    let topic = "ta51/enc/q2ret";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta51-enc-q2r-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311(topic, 55, 2, true, b"q2-ret-payload"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    send(&mut pub_sock, &ack(0x62, 55)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta51-enc-q2r-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "SUBACK received");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0x35,
        "subscriber receives retained QoS 2 PUBLISH with header byte 0x35"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.qos, 2, "delivered QoS is 2");
    assert!(!msg.dup, "delivered DUP is false");
    assert!(msg.retain, "delivered retain is true");
    assert!(msg.packet_id > 0, "QoS 2 packet identifier is non-zero");
    assert_eq!(msg.payload, b"q2-ret-payload", "payload matches");

    send(&mut sub, &ack(0x50, msg.packet_id)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x62);
    send(&mut sub, &ack(0x70, msg.packet_id)).await;

    kernel.finish().await;
}

/// An MQTT 3.1.1 PUBREC packet provides non-zero reserved fixed header flags.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid PUBREC flags,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBREC with invalid fixed header flags closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_051_pubrec_invalid_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta051-pubrec-flags", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta51-pubrec-flags-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut packet = vec![0x52, 0x02];
    packet.extend_from_slice(&55555u16.to_be_bytes());
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBREC with invalid fixed header flags closes socket"
    );
    kernel.finish().await;
}

/// An incoming PUBREC packet from a client is accepted.
/// The broker processes the packet and keeps the connection active.
/// When the broker fails to keep the connection active after PUBREC,
/// `assert_eq!(head, 0xD0, "broker responds with PINGRESP confirming connection remains active after PUBREC")` is the assertion that fails.
#[tokio::test]
async fn ta_051_pubrec_received_accepted() {
    let kernel = spawn_kernel("ta051-pubrec-recv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta51-pubrec-recv-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut pubrec = vec![0x50, 0x02];
    pubrec.extend_from_slice(&55555u16.to_be_bytes());
    send(&mut sock, &pubrec).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "broker responds with PINGRESP confirming connection remains active after PUBREC"
    );
    kernel.finish().await;
}

/// A client publishes QoS 2 to the broker.
/// The broker responds with an outbound PUBREC packet matching the packet identifier.
/// When the broker fails to send PUBREC in response to QoS 2 publish,
/// `assert_eq!(head, 0x50, "broker responds with PUBREC on QoS 2 publish")` is the assertion that fails.
#[tokio::test]
async fn ta_051_pubrec_sent_on_qos2_publish() {
    let kernel = spawn_kernel("ta051-pubrec-sent", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta51-pubrec-sent-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let pub_pkt = publish311("ta51/pubrec/flow", 10, 2, false, b"pubrec-payload");
    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "broker responds with PUBREC on QoS 2 publish");
    assert_eq!(body.len(), 2, "PUBREC body has 2 bytes");
    let packet_id = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(
        packet_id, 10,
        "PUBREC packet identifier matches published packet identifier 10"
    );
    kernel.finish().await;
}
