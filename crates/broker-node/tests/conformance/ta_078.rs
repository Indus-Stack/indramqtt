use super::support::*;
use tokio::io::AsyncReadExt;

/// Reads one MQTT packet and returns `(first_byte, remaining_len_varint_bytes, body)`.
async fn read_packet_with_varint_len(sock: &mut tokio::net::TcpStream) -> (u8, usize, Vec<u8>) {
    tokio::time::timeout(STEP, async {
        let mut head = [0u8; 1];
        sock.read_exact(&mut head).await.expect("read fixed header");
        let mut multiplier = 1usize;
        let mut remaining = 0usize;
        let mut varint_bytes = 0usize;
        loop {
            let mut byte = [0u8; 1];
            sock.read_exact(&mut byte).await.expect("read varint byte");
            varint_bytes += 1;
            remaining += ((byte[0] & 0x7F) as usize) * multiplier;
            if byte[0] & 0x80 == 0 {
                break;
            }
            multiplier *= 128;
            assert!(multiplier <= 128 * 128 * 128, "remaining length overflow");
        }
        let mut body = vec![0u8; remaining];
        sock.read_exact(&mut body).await.expect("read packet body");
        (head[0], varint_bytes, body)
    })
    .await
    .expect("packet in time")
}

/// Sends and receives a QoS 0 PUBLISH whose remaining length uses `expected_varint_bytes`.
async fn roundtrip_varint_publish(
    name: &str,
    payload_len: usize,
    expected_varint_bytes: usize,
    extra_toml: &str,
) {
    let kernel = boot_kernel(name, None, extra_toml).await;
    let topic = "ta78/varint";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta78-varint-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "subscriber receives CONNACK");
    assert_eq!(body, vec![0x00, 0x00], "subscriber CONNACK accepted");

    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta78-varint-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20, "publisher receives CONNACK");
    assert_eq!(body, vec![0x00, 0x00], "publisher CONNACK accepted");

    let payload = vec![b'x'; payload_len];
    let expected_remaining = 2 + topic.len() + payload_len;
    assert_eq!(
        rl(expected_remaining).len(),
        expected_varint_bytes,
        "encoded remaining length byte count matches"
    );
    let packet = publish311(topic, 0, 0, false, &payload);
    send(&mut pub_sock, &packet).await;

    let (rx_head, rx_varint_bytes, rx_body) = read_packet_with_varint_len(&mut sub).await;
    assert_eq!(rx_head, 0x30, "subscriber receives PUBLISH");
    assert_eq!(
        rx_varint_bytes, expected_varint_bytes,
        "outbound PUBLISH remaining length uses expected varint byte count"
    );
    assert_eq!(
        rx_body.len(),
        expected_remaining,
        "outbound PUBLISH body length matches"
    );
    assert_eq!(
        &rx_body[2 + topic.len()..],
        payload.as_slice(),
        "outbound PUBLISH payload matches"
    );

    kernel.finish().await;
}

/// An incomplete variable byte integer in the fixed header waits for the remaining bytes
/// instead of failing immediately, and delivers the packet once completed.
#[tokio::test]
async fn ta_078_varint_incomplete_waits_for_remaining_bytes() {
    let kernel = spawn_kernel("ta78-varint-split", None).await;
    let topic = "ta78/split";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta78-split-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "subscriber receives CONNACK");
    assert_eq!(parse_connack5(&body).1, 0x00, "subscriber CONNACK accepted");

    send(&mut sub, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta78-split-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20, "publisher receives CONNACK");
    assert_eq!(parse_connack5(&body).1, 0x00, "publisher CONNACK accepted");

    let payload = vec![b'a'; 121];
    let packet = publish5(topic, 0, 0, false, None, &payload);
    assert_eq!(
        packet[1], 0x86,
        "two-byte remaining length starts with continuation bit"
    );

    send(&mut pub_sock, &packet[..2]).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    send(&mut pub_sock, &packet[2..]).await;

    let (rx_head, rx_body) = recv(&mut sub).await;
    assert_eq!(rx_head, 0x30, "subscriber receives split PUBLISH");
    let offset = 2 + topic.len() + 1;
    assert_eq!(
        &rx_body[offset..],
        payload.as_slice(),
        "split PUBLISH payload delivered intact"
    );

    kernel.finish().await;
}

/// A variable byte integer with four continuation bytes is rejected as malformed
/// with an MQTT 5 DISCONNECT and socket close.
#[tokio::test]
async fn ta_078_varint_too_large_disconnects() {
    let kernel = spawn_kernel("ta78-varint-toolarge", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta78-varint-tl", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(parse_connack5(&body).1, 0x00, "CONNACK accepted");

    send(&mut sock, &[0x30, 0xFF, 0xFF, 0xFF, 0xFF]).await;
    let (d_head, d_body) = recv(&mut sock).await;
    assert_eq!(d_head, 0xE0, "oversize varint triggers DISCONNECT");
    assert_eq!(
        d_body,
        vec![0x81],
        "DISCONNECT reason code is Malformed Packet"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT"
    );

    kernel.finish().await;
}

/// On MQTT 3.1, a server-initiated disconnect on protocol error closes the socket
/// without sending an MQTT 5 DISCONNECT packet.
#[tokio::test]
async fn ta_078_mqtt31_server_disconnect_closes_without_disconnect_packet() {
    let kernel = spawn_kernel("ta78-v31-disc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect31("ta78-v31-cli", 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "MQTT 3.1 client receives CONNACK");
    assert_eq!(body, vec![0x00, 0x00], "MQTT 3.1 CONNACK accepted");

    // Reserved packet type 0 triggers a server-side protocol disconnect.
    send(&mut sock, &[0x00, 0x00]).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "MQTT 3.1 server disconnect closes socket without sending DISCONNECT"
    );

    kernel.finish().await;
}

/// An MQTT 5 CONNECT with a user property whose declared name length exceeds
/// the actual name bytes is rejected as malformed and closes the socket.
#[tokio::test]
async fn ta_078_user_property_malformed_name_closes_socket() {
    let kernel = spawn_kernel("ta78-prop-name", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let props = vec![
        38, 0, 4, b'n', b'a', b'm', 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    let packet = connect5_with_props("ta78-prop-name-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed user property name closes socket"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn ta_078_varint_decode_1_byte() {
    roundtrip_varint_publish("ta78-v-d1", 10, 1, "").await;
}

#[tokio::test]
async fn ta_078_varint_decode_2_bytes() {
    roundtrip_varint_publish("ta78-v-d2", 200, 2, "").await;
}

#[tokio::test]
async fn ta_078_varint_decode_3_bytes() {
    roundtrip_varint_publish("ta78-v-d3", 20_000, 3, "").await;
}

#[tokio::test]
async fn ta_078_varint_decode_4_bytes() {
    roundtrip_varint_publish(
        "ta78-v-d4",
        2_100_000,
        4,
        "[session]\nmax_packet_size = 4194304\n",
    )
    .await;
}

#[tokio::test]
async fn ta_078_varint_encode_1_byte() {
    roundtrip_varint_publish("ta78-v-e1", 10, 1, "").await;
}

#[tokio::test]
async fn ta_078_varint_encode_2_bytes() {
    roundtrip_varint_publish("ta78-v-e2", 200, 2, "").await;
}

#[tokio::test]
async fn ta_078_varint_encode_3_bytes() {
    roundtrip_varint_publish("ta78-v-e3", 20_000, 3, "").await;
}

#[tokio::test]
async fn ta_078_varint_encode_4_bytes() {
    roundtrip_varint_publish(
        "ta78-v-e4",
        2_100_000,
        4,
        "[session]\nmax_packet_size = 4194304\n",
    )
    .await;
}
