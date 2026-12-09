use super::support::*;

/// Builds a SUBSCRIBE packet with raw topic filter bytes.
fn subscribe_raw(packet_id: u16, is_v5: bool, filter: &[u8], opts: u8) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    if is_v5 {
        rest.push(0x00);
    }
    rest.extend_from_slice(&(filter.len() as u16).to_be_bytes());
    rest.extend_from_slice(filter);
    rest.push(opts);
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 SUBSCRIBE packet with one user property.
fn subscribe5_with_user_prop(packet_id: u16, filter: &str, name: &[u8], value: &[u8]) -> Vec<u8> {
    let mut props = vec![38u8];
    props.extend_from_slice(&(name.len() as u16).to_be_bytes());
    props.extend_from_slice(name);
    props.extend_from_slice(&(value.len() as u16).to_be_bytes());
    props.extend_from_slice(value);
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(&mqtt_str(filter));
    rest.push(0x00);
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds a QoS 0 MQTT 5 PUBLISH packet with one user property.
fn publish5_with_user_prop(topic: &str, name: &[u8], value: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut props = vec![38u8];
    props.extend_from_slice(&(name.len() as u16).to_be_bytes());
    props.extend_from_slice(name);
    props.extend_from_slice(&(value.len() as u16).to_be_bytes());
    props.extend_from_slice(value);
    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Checks that a sibling client still receives PINGRESP.
async fn assert_sibling_open(sibling: &mut tokio::net::TcpStream) {
    send(sibling, &[0xC0, 0x00]).await;
    let (head, body) = recv(sibling).await;
    assert_eq!(head, 0xD0, "sibling stays open");
    assert!(body.is_empty());
}

/// SUBSCRIBE with an empty topic filter closes the connection.
/// MQTT 5 sends DISCONNECT 0x82 before closing.
/// When the broker accepts an empty filter,
/// `assert_eq!(body, vec![0x82], "v5 SUBSCRIBE with empty filter gets DISCONNECT 0x82")` fails.
#[tokio::test]
async fn ta_100_subscribe_empty_topic_filter_rejected() {
    let kernel = spawn_kernel("ta100-sub-empty", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-empty-sib", true, 60).await);

    let mut v3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut v3, "ta100-empty-v3", true, 60).await);
    send(&mut v3, &subscribe_raw(1, false, b"", 0)).await;
    let closed_v3 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v3)).await;
    assert!(
        matches!(closed_v3, Ok(Err(_))),
        "v3.1.1 SUBSCRIBE with empty filter closes socket"
    );

    let mut v5 = dial(kernel.mqtt_port).await;
    send(&mut v5, &connect5("ta100-empty-v5", true, 60, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

    send(&mut v5, &subscribe_raw(2, true, b"", 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head, 0xE0, "broker sends DISCONNECT");
    assert_eq!(
        body,
        vec![0x82],
        "v5 SUBSCRIBE with empty filter gets DISCONNECT 0x82"
    );
    let closed_v5 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v5)).await;
    assert!(
        matches!(closed_v5, Ok(Err(_))),
        "v5 socket closes after DISCONNECT 0x82"
    );

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}

/// SUBSCRIBE with malformed UTF-8 in the topic filter closes the connection.
/// MQTT 5 sends DISCONNECT 0x82 before closing.
/// When the broker accepts malformed UTF-8,
/// `assert_eq!(body, vec![0x82], "v5 SUBSCRIBE with malformed UTF-8 filter gets DISCONNECT 0x82")` fails.
#[tokio::test]
async fn ta_100_subscribe_malformed_utf8_topic_filter_rejected() {
    let kernel = spawn_kernel("ta100-sub-utf8", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-utf8-sib", true, 60).await);

    let bad_filter = b"topic/\xED\xB0\x80";

    let mut v3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut v3, "ta100-utf8-v3", true, 60).await);
    send(&mut v3, &subscribe_raw(1, false, bad_filter, 0)).await;
    let closed_v3 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v3)).await;
    assert!(
        matches!(closed_v3, Ok(Err(_))),
        "v3.1.1 SUBSCRIBE with malformed UTF-8 filter closes socket"
    );

    let mut v5 = dial(kernel.mqtt_port).await;
    send(&mut v5, &connect5("ta100-utf8-v5", true, 60, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

    send(&mut v5, &subscribe_raw(2, true, bad_filter, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head, 0xE0, "broker sends DISCONNECT");
    assert_eq!(
        body,
        vec![0x81],
        "v5 SUBSCRIBE with malformed UTF-8 filter gets DISCONNECT 0x81"
    );
    let closed_v5 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v5)).await;
    assert!(
        matches!(closed_v5, Ok(Err(_))),
        "v5 socket closes after DISCONNECT 0x82"
    );

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}

/// An MQTT 5 SUBSCRIBE with a user property name over 1024 bytes is rejected.
/// The broker sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts an oversized user property name,
/// `assert_eq!(body, vec![0x82], "oversized user property name gets DISCONNECT 0x82")` fails.
#[tokio::test]
async fn ta_100_user_property_name_too_long_rejected() {
    let kernel = spawn_kernel("ta100-up-name", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-upn-sib", true, 60).await);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta100-upn-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

    let long_name = vec![b'k'; 1025];
    let pkt = subscribe5_with_user_prop(1, "ta100/up/name", &long_name, b"value");
    send(&mut sock, &pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "broker sends DISCONNECT");
    assert_eq!(
        body,
        vec![0x82],
        "oversized user property name gets DISCONNECT 0x82"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}

/// An MQTT 5 SUBSCRIBE with a user property value over 1024 bytes is rejected.
/// The broker sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts an oversized user property value,
/// `assert_eq!(body, vec![0x82], "oversized user property value gets DISCONNECT 0x82")` fails.
#[tokio::test]
async fn ta_100_user_property_value_too_long_rejected() {
    let kernel = spawn_kernel("ta100-up-val", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-upv-sib", true, 60).await);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta100-upv-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

    let long_value = vec![b'v'; 1025];
    let pkt = subscribe5_with_user_prop(1, "ta100/up/val", b"name", &long_value);
    send(&mut sock, &pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "broker sends DISCONNECT");
    assert_eq!(
        body,
        vec![0x82],
        "oversized user property value gets DISCONNECT 0x82"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}

/// Builds a QoS 0 MQTT 5 PUBLISH packet with raw topic bytes.
fn publish5_raw_topic(topic: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    rest.extend_from_slice(topic);
    rest.push(0x00); // zero properties
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// An MQTT 5 PUBLISH whose topic contains C0/C1 control characters or Unicode
/// non-characters is rejected with DISCONNECT 0x81 and closes the socket.
#[tokio::test]
async fn ta_100_publish_topic_forbidden_utf8_rejected() {
    let kernel = spawn_kernel("ta100-pub-utf8", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-pt-sib", true, 60).await);

    let bad_topics: [&[u8]; 6] = [
        b"ta100/\x01",             // C0 U+0001
        b"ta100/\x1F",             // C0 U+001F
        b"ta100/\x7F",             // C1 U+007F
        b"ta100/\xC2\x80",         // C1 U+0080
        b"ta100/\xEF\xB7\x90",     // non-character U+FDD0
        b"ta100/\xF4\x8F\xBF\xBE", // non-character U+10FFFE
    ];
    for (idx, topic) in bad_topics.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("ta100-pt-{idx}");
        send(&mut sock, &connect5(&cid, true, 60, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
        assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

        send(&mut sock, &publish5_raw_topic(topic, b"payload")).await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0xE0, "broker sends DISCONNECT");
        assert_eq!(
            body,
            vec![0x81],
            "PUBLISH with forbidden UTF-8 topic gets DISCONNECT 0x81"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "socket closes after DISCONNECT 0x81"
        );
    }

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH with a user property name containing C0/C1 control
/// characters, Unicode non-characters, or ill-formed UTF-8 is rejected with
/// DISCONNECT 0x81 and closes the socket.
#[tokio::test]
async fn ta_100_user_property_name_malformed_utf8_rejected() {
    let kernel = spawn_kernel("ta100-upn-utf8", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-upnu-sib", true, 60).await);

    let bad_names: [&[u8]; 5] = [
        b"key\x01",         // C0 U+0001
        b"key\x7F",         // C1 U+007F
        b"key\xEF\xB7\x90", // non-character U+FDD0
        b"key\xEF\xBF\xBF", // non-character U+FFFF
        b"key\xED\xA0\x80", // ill-formed UTF-8 surrogate
    ];
    for (idx, name) in bad_names.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("ta100-upnu-{idx}");
        send(&mut sock, &connect5(&cid, true, 60, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
        assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

        let pkt = publish5_with_user_prop("ta100/up/name-utf8", name, b"value", b"payload");
        send(&mut sock, &pkt).await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0xE0, "broker sends DISCONNECT");
        assert_eq!(
            body,
            vec![0x81],
            "malformed user property name gets DISCONNECT 0x81"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "socket closes after DISCONNECT 0x81"
        );
    }

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH with a user property value containing C0/C1 control
/// characters, Unicode non-characters, or ill-formed UTF-8 is rejected with
/// DISCONNECT 0x81 and closes the socket.
#[tokio::test]
async fn ta_100_user_property_value_malformed_utf8_rejected() {
    let kernel = spawn_kernel("ta100-upv-utf8", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta100-upvu-sib", true, 60).await);

    let bad_values: [&[u8]; 5] = [
        b"val\x1F",         // C0 U+001F
        b"val\xC2\x9F",     // C1 U+009F
        b"val\xEF\xB7\xAF", // non-character U+FDEF
        b"val\xEF\xBF\xBE", // non-character U+FFFE
        b"val\xED\xB0\x80", // ill-formed UTF-8 surrogate
    ];
    for (idx, value) in bad_values.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("ta100-upvu-{idx}");
        send(&mut sock, &connect5(&cid, true, 60, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
        assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

        let pkt = publish5_with_user_prop("ta100/up/val-utf8", b"name", value, b"payload");
        send(&mut sock, &pkt).await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0xE0, "broker sends DISCONNECT");
        assert_eq!(
            body,
            vec![0x81],
            "malformed user property value gets DISCONNECT 0x81"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "socket closes after DISCONNECT 0x81"
        );
    }

    assert_sibling_open(&mut sibling).await;
    kernel.finish().await;
}
