use super::support::*;

/// Builds an MQTT 3.1.1 CONNECT packet with raw client id bytes.
fn connect311_raw_client_id(client_id: &[u8]) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3C];
    rest.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    rest.extend_from_slice(client_id);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT packet with raw client id bytes.
fn connect5_raw_client_id(client_id: &[u8]) -> Vec<u8> {
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    rest.extend_from_slice(client_id);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds a QoS 0 MQTT 5 PUBLISH packet with one string property.
fn publish5_with_text_prop(topic: &str, prop_id: u8, prop_val: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut props = vec![prop_id];
    props.extend_from_slice(&(prop_val.len() as u16).to_be_bytes());
    props.extend_from_slice(prop_val);
    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// A CONNECT packet whose client id contains a null character is rejected.
/// Both MQTT 3.1.1 and MQTT 5 connections close without CONNACK.
/// When the broker accepts a client id with a null character,
/// `assert!(matches!(closed_v3, Ok(Err(_))), "v3.1.1 CONNECT with null character in client id closes socket")` fails.
#[tokio::test]
async fn ta_099_connect_client_id_null_char_rejected() {
    let kernel = spawn_kernel("ta099-cid-null", None).await;

    let mut v3 = dial(kernel.mqtt_port).await;
    send(&mut v3, &connect311_raw_client_id(b"ta99\0bad")).await;
    let closed_v3 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v3)).await;
    assert!(
        matches!(closed_v3, Ok(Err(_))),
        "v3.1.1 CONNECT with null character in client id closes socket"
    );

    let mut v5 = dial(kernel.mqtt_port).await;
    send(&mut v5, &connect5_raw_client_id(b"ta99\0bad")).await;
    let closed_v5 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v5)).await;
    assert!(
        matches!(closed_v5, Ok(Err(_))),
        "v5 CONNECT with null character in client id closes socket"
    );

    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta099-cid-ok", true, 60).await);
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH whose Content Type contains a null character is rejected.
/// The broker sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts a Content Type with a null character,
/// `assert_eq!(body, vec![0x82], "PUBLISH with null character in content type gets DISCONNECT 0x82")` fails.
#[tokio::test]
async fn ta_099_publish_content_type_null_char_rejected() {
    let kernel = spawn_kernel("ta099-ct-null", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta099-ct-sib", true, 60).await);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta099-ct-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

    let pkt = publish5_with_text_prop("ta099/ct", 3, b"text/plain\0bad", b"payload");
    send(&mut sock, &pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "broker sends DISCONNECT");
    assert_eq!(
        body,
        vec![0x81],
        "PUBLISH with null character in content type gets DISCONNECT 0x81"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );

    send(&mut sibling, &subscribe(1, &[("ta099/ct/alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH whose Response Topic contains a null character is rejected.
/// The broker sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts a Response Topic with a null character,
/// `assert_eq!(body, vec![0x82], "PUBLISH with null character in response topic gets DISCONNECT 0x82")` fails.
#[tokio::test]
async fn ta_099_publish_response_topic_null_char_rejected() {
    let kernel = spawn_kernel("ta099-rt-null", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta099-rt-sib", true, 60).await);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta099-rt-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

    let pkt = publish5_with_text_prop("ta099/rt", 8, b"reply/topic\0bad", b"payload");
    send(&mut sock, &pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "broker sends DISCONNECT");
    assert_eq!(
        body,
        vec![0x81],
        "PUBLISH with null character in response topic gets DISCONNECT 0x81"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );

    send(&mut sibling, &subscribe(1, &[("ta099/rt/alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH whose Content Type contains C0/C1 control characters or
/// Unicode non-characters is rejected with DISCONNECT 0x81 and closes the socket.
#[tokio::test]
async fn ta_099_publish_content_type_forbidden_utf8_rejected() {
    let kernel = spawn_kernel("ta099-ct-utf8", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta099-ct-u-sib", true, 60).await);

    let bad_values: [&[u8]; 6] = [
        b"text/plain\x01",         // C0 U+0001
        b"text/plain\x1F",         // C0 U+001F
        b"text/plain\x7F",         // C1 U+007F
        b"text/plain\xC2\x9F",     // C1 U+009F
        b"text/plain\xEF\xB7\x90", // non-character U+FDD0
        b"text/plain\xEF\xBF\xBF", // non-character U+FFFF
    ];
    for (idx, val) in bad_values.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("ta099-ct-u-{idx}");
        send(&mut sock, &connect5(&cid, true, 60, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
        assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

        let pkt = publish5_with_text_prop("ta099/ct/utf8", 3, val, b"payload");
        send(&mut sock, &pkt).await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0xE0, "broker sends DISCONNECT");
        assert_eq!(
            body,
            vec![0x81],
            "PUBLISH with forbidden UTF-8 in content type gets DISCONNECT 0x81"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "socket closes after DISCONNECT 0x81"
        );
    }

    send(&mut sibling, &subscribe(1, &[("ta099/ct/u/alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH whose Response Topic contains C0/C1 control characters or
/// Unicode non-characters is rejected with DISCONNECT 0x81 and closes the socket.
#[tokio::test]
async fn ta_099_publish_response_topic_forbidden_utf8_rejected() {
    let kernel = spawn_kernel("ta099-rt-utf8", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta099-rt-u-sib", true, 60).await);

    let bad_values: [&[u8]; 6] = [
        b"reply/\x01",             // C0 U+0001
        b"reply/\x1F",             // C0 U+001F
        b"reply/\x7F",             // C1 U+007F
        b"reply/\xC2\x9F",         // C1 U+009F
        b"reply/\xEF\xB7\xAF",     // non-character U+FDEF
        b"reply/\xF4\x8F\xBF\xBF", // non-character U+10FFFF
    ];
    for (idx, val) in bad_values.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("ta099-rt-u-{idx}");
        send(&mut sock, &connect5(&cid, true, 60, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
        assert_eq!(parse_connack5(&body).1, 0, "CONNACK accepted");

        let pkt = publish5_with_text_prop("ta099/rt/utf8", 8, val, b"payload");
        send(&mut sock, &pkt).await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0xE0, "broker sends DISCONNECT");
        assert_eq!(
            body,
            vec![0x81],
            "PUBLISH with forbidden UTF-8 in response topic gets DISCONNECT 0x81"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "socket closes after DISCONNECT 0x81"
        );
    }

    send(&mut sibling, &subscribe(1, &[("ta099/rt/u/alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}
