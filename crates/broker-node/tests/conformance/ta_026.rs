//! Conformance tests for core MQTT topic matching and WebSocket connections (part 26).
//!
//! Proves that the kernel MQTT listener correctly evaluates hierarchical topic filters
//! with leading slashes, single-level wildcards, and wildcard rejection in publish topics,
//! and verifies MQTT over WebSocket transport handling.

use super::support::*;
use futures::{SinkExt, StreamExt};
use std::time::Duration;
use tokio_tungstenite::tungstenite::protocol::Message;

/// Connects a WebSocket client with the mqtt subprotocol to the kernel.
async fn ws_dial(
    ws_port: u16,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    use tokio_tungstenite::tungstenite::client::ClientRequestBuilder;
    let uri: http::Uri = format!("ws://127.0.0.1:{ws_port}/mqtt")
        .parse()
        .expect("uri parses");
    let builder = ClientRequestBuilder::new(uri).with_sub_protocol("mqtt");
    let (stream, response) = tokio_tungstenite::connect_async(builder)
        .await
        .expect("websocket connects");
    let selected = response
        .headers()
        .get("Sec-WebSocket-Protocol")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    assert_eq!(selected, "mqtt", "server selects mqtt subprotocol");
    stream
}

/// Reads one binary frame from a WebSocket connection, skipping control frames.
async fn ws_recv_binary(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> Vec<u8> {
    for _ in 0..8 {
        let msg = tokio::time::timeout(STEP, ws.next())
            .await
            .expect("ws frame in time")
            .expect("ws stream open")
            .expect("valid frame");
        match msg {
            Message::Binary(data) => return data,
            Message::Pong(_) => continue,
            other => panic!("expected binary frame, got: {other:?}"),
        }
    }
    panic!("no binary frame received");
}

/// Parses an MQTT packet header and body from WebSocket binary payload bytes.
fn ws_unpack_packet(data: &[u8]) -> (u8, Vec<u8>) {
    let head = data[0];
    let (rem, used) = decode_varint(&data[1..]).expect("varint");
    (head, data[1 + used..1 + used + rem].to_vec())
}

/// Topic matching evaluates deep hierarchical filters with leading slash and wildcards.
/// When the broker fails to match a filter with a leading slash and wildcards,
/// `assert_eq!(msg.payload, b"deep-hierarchy-payload", "multi-level wildcard matches deep topic with leading slash")` is the assertion that fails.
#[tokio::test]
async fn ta_026_topic_matching_deep_hierarchy_leading_slash_and_wildcards() {
    let kernel = spawn_kernel("ta-026-deep-hierarchy", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta26-deep-sub", true, 60, 0)).await;
    let (h_sub, _) = recv(&mut sub_sock).await;
    assert_eq!(h_sub & 0xF0, 0x20);

    let filter = "/abkc/19383/+/akakdkkdkak/#";
    send(&mut sub_sock, &subscribe_v5(1, &[(filter, 0)], 0)).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta26-deep-pub", true, 60, 0)).await;
    let (h_pub, _) = recv(&mut pub_sock).await;
    assert_eq!(h_pub & 0xF0, 0x20);

    let topic = "/abkc/19383/192939/akakdkkdkak/xxxyyuya/akakak";
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"deep-hierarchy-payload"),
    )
    .await;

    let (dhead, dbody) = recv(&mut sub_sock).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let msg = parse_publish5(dhead, &dbody);
    assert_eq!(msg.topic, topic);
    assert_eq!(
        msg.payload, b"deep-hierarchy-payload",
        "multi-level wildcard matches deep topic with leading slash"
    );

    kernel.finish().await;
}

/// Topic matching evaluates single-level wildcard against path segments.
/// When the broker fails to match single-level wildcards,
/// `assert_eq!(msg1.payload, b"single-level-payload", "single level wildcard matches path segment")` is the assertion that fails.
#[tokio::test]
async fn ta_026_topic_matching_single_level_wildcard() {
    let kernel = spawn_kernel("ta-026-single-wildcard", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta26-single-sub", true, 60, 0)).await;
    let (h_sub, _) = recv(&mut sub_sock).await;
    assert_eq!(h_sub & 0xF0, 0x20);

    send(
        &mut sub_sock,
        &subscribe_v5(
            1,
            &[
                ("ta26/sport/tennis/+", 0),
                ("ta26/sport/+", 0),
                ("/devices/+", 0),
            ],
            0,
        ),
    )
    .await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta26-single-pub", true, 60, 0)).await;
    let (h_pub, _) = recv(&mut pub_sock).await;
    assert_eq!(h_pub & 0xF0, 0x20);

    // Vector 1: ta26/sport/tennis/+ matches ta26/sport/tennis/player1
    send(
        &mut pub_sock,
        &publish5(
            "ta26/sport/tennis/player1",
            0,
            0,
            false,
            None,
            b"single-level-payload",
        ),
    )
    .await;
    let (dhead1, dbody1) = recv(&mut sub_sock).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    let msg1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(
        msg1.payload, b"single-level-payload",
        "single level wildcard matches path segment"
    );

    // Vector 2: ta26/sport/+ matches ta26/sport/
    send(
        &mut pub_sock,
        &publish5("ta26/sport/", 0, 0, false, None, b"empty-level-payload"),
    )
    .await;
    let (dhead2, dbody2) = recv(&mut sub_sock).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    let msg2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(msg2.payload, b"empty-level-payload");

    // Vector 3: /devices/+ matches /devices/$dev1
    send(
        &mut pub_sock,
        &publish5(
            "/devices/$dev1",
            0,
            0,
            false,
            None,
            b"device-dollar-payload",
        ),
    )
    .await;
    let (dhead3, dbody3) = recv(&mut sub_sock).await;
    assert_eq!(dhead3 & 0xF0, 0x30);
    let msg3 = parse_publish5(dhead3, &dbody3);
    assert_eq!(msg3.payload, b"device-dollar-payload");

    kernel.finish().await;
}

/// A client publishing to a concrete topic with wildcard characters is closed.
/// When the broker fails to close the connection on a wildcard publish topic,
/// `assert!(closed, "publishing to topic with wildcard closes connection")` is the assertion that fails.
#[tokio::test]
async fn ta_026_publish_wildcard_topic_closes_connection() {
    let kernel = spawn_kernel("ta-026-wildcard-pub", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta26-wildcard-sub", true, 60, 0)).await;
    let (h_sub, _) = recv(&mut sub_sock).await;
    assert_eq!(h_sub & 0xF0, 0x20);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta26/wildcard/#", 0)], 0),
    )
    .await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta26-wildcard-pub", true, 60, 0)).await;
    let (h_pub, _) = recv(&mut pub_sock).await;
    assert_eq!(h_pub & 0xF0, 0x20);

    // Send malformed publish to topic with single-level wildcard '+'.
    let bad_publish = publish5(
        "ta26/wildcard/+/test",
        0,
        0,
        false,
        None,
        b"wildcard-pub-payload",
    );
    send(&mut pub_sock, &bad_publish).await;

    let res = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    let closed = match res {
        Ok(Ok((head, body))) => {
            assert_eq!(
                head, 0xE0,
                "publishing to topic with wildcard receives DISCONNECT"
            );
            assert_eq!(
                body.first(),
                Some(&0x82),
                "publishing to topic with wildcard receives DISCONNECT 0x82 Protocol Error"
            );
            let next_res = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
            matches!(next_res, Ok(Err(_)) | Err(_))
        }
        Ok(Err(_)) | Err(_) => true,
    };
    assert!(
        closed,
        "publishing to topic with wildcard closes connection"
    );

    let quiet = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "subscriber receives no message from malformed publish"
    );

    kernel.finish().await;
}

/// A WebSocket Ping control frame receives a Pong frame echoing the identical payload.
/// When the broker fails to echo the Ping payload in the Pong reply,
/// `assert_eq!(pong_data, b"ta26-ws-pong-echo-data", "pong echoes ping payload")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_ping_pong_payload_echo() {
    let kernel = spawn_kernel("ta-026-ws-ping-pong", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;
    let ping_payload = b"ta26-ws-pong-echo-data".to_vec();
    ws.send(Message::Ping(ping_payload.clone()))
        .await
        .expect("ping sends");

    let mut echoed = false;
    for _ in 0..8 {
        let msg = tokio::time::timeout(STEP, ws.next())
            .await
            .expect("reply in time")
            .expect("stream open")
            .expect("valid frame");
        if let Message::Pong(pong_data) = msg {
            assert_eq!(
                pong_data, b"ta26-ws-pong-echo-data",
                "pong echoes ping payload"
            );
            echoed = true;
            break;
        }
    }
    assert!(echoed, "pong frame was received with payload");

    ws.send(Message::Binary(connect5("ta26-ws-ping-cli", true, 60, 0)))
        .await
        .expect("connect sends");
    let connack_bytes = ws_recv_binary(&mut ws).await;
    assert_eq!(connack_bytes[0], 0x20, "WS CONNACK arrives after ping-pong");

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// An MQTT protocol error on a WebSocket connection causes the broker to close the stream.
/// When the broker fails to close the stream on a protocol error,
/// `assert!(closed, "protocol error closes websocket stream")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_protocol_error_closes_stream() {
    let kernel = spawn_kernel("ta-026-ws-proto-err", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;

    // Send PINGREQ (0xC0, 0x00) before CONNECT: invalid first packet.
    ws.send(Message::Binary(vec![0xC0, 0x00]))
        .await
        .expect("invalid first packet sends");

    let reply = tokio::time::timeout(STEP, ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected stream closure, got: {other:?}"),
    };
    assert!(closed, "protocol error closes websocket stream");

    kernel.finish().await;
}

/// An MQTT CONNECT packet over WebSocket receives a CONNACK packet in a binary frame.
/// When the broker fails to answer CONNECT with CONNACK over WebSocket,
/// `assert_eq!(connack[0], 0x20, "WebSocket client receives CONNACK")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_connect_replies_connack() {
    let kernel = spawn_kernel("ta-026-ws-connack", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5(
        "ta26-ws-connack-user",
        true,
        60,
        0,
    )))
    .await
    .expect("connect sends");

    let connack = ws_recv_binary(&mut ws).await;
    assert_eq!(connack[0], 0x20, "WebSocket client receives CONNACK");
    assert_eq!(connack[3], 0x00, "CONNACK reason code is Success");

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// Messages published to a subscribed topic deliver as binary frames over WebSocket.
/// When the broker fails to deliver published messages to a WebSocket subscriber,
/// `assert_eq!(msg.payload, b"ws-out-payload-qos1", "websocket client receives published message")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_outgoing_publish_delivery() {
    let kernel = spawn_kernel("ta-026-ws-outgoing", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta26-ws-out-sub", true, 60, 0)))
        .await
        .expect("ws connect sends");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let sub_packet = subscribe_v5(1, &[("ta26/ws/out/#", 1)], 0);
    ws.send(Message::Binary(sub_packet))
        .await
        .expect("ws subscribe sends");
    let sack = ws_recv_binary(&mut ws).await;
    assert_eq!(sack[0], 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta26-ws-out-pub", true, 60, 0)).await;
    let (h_pub, _) = recv(&mut pub_sock).await;
    assert_eq!(h_pub & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5(
            "ta26/ws/out/msg1",
            10,
            1,
            false,
            None,
            b"ws-out-payload-qos1",
        ),
    )
    .await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead, 0x40);

    let raw = ws_recv_binary(&mut ws).await;
    let (dhead, dbody) = ws_unpack_packet(&raw);
    assert_eq!(dhead & 0xF0, 0x30);
    let msg = parse_publish5(dhead, &dbody);
    assert_eq!(msg.topic, "ta26/ws/out/msg1");
    assert_eq!(
        msg.payload, b"ws-out-payload-qos1",
        "websocket client receives published message"
    );

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// An idle WebSocket connection that sends no CONNECT packet is closed after connect timeout.
/// When the broker fails to close an idle WebSocket connection after connect timeout,
/// `assert!(closed, "idle connection without CONNECT closes after timeout")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_idle_connect_timeout_closes_connection() {
    let kernel = spawn_kernel("ta-026-ws-idle-timeout", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;

    // Send no packets. Wait past the 10-second connect timeout.
    let reply = tokio::time::timeout(Duration::from_secs(15), ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected connection closure after timeout, got: {other:?}"),
    };
    assert!(
        closed,
        "idle connection without CONNECT closes after timeout"
    );

    kernel.finish().await;
}

/// A WebSocket connection exceeding keepalive interval without packets or pings is closed.
/// When the broker fails to close an idle connection exceeding keepalive,
/// `assert!(closed, "idle connection past keepalive closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_keepalive_timeout_closes_idle_connection() {
    let kernel = spawn_kernel("ta-026-ws-keepalive", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;
    // Connect with keepalive = 1 second.
    ws.send(Message::Binary(connect5(
        "ta26-ws-keepalive-cli",
        true,
        1,
        0,
    )))
    .await
    .expect("ws connect sends");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    // Send nothing. Wait past 1.5 * keepalive (1.5 seconds).
    let reply = tokio::time::timeout(Duration::from_secs(5), ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected keepalive timeout closure, got: {other:?}"),
    };
    assert!(closed, "idle connection past keepalive closes socket");

    kernel.finish().await;
}

/// An MQTT packet split across multiple WebSocket binary frames is reassembled and delivered.
/// When the broker fails to reassemble split MQTT packets over WebSocket,
/// `assert_eq!(msg.payload, b"split-packet-payload", "split packet reassembled and delivered")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_split_packet_reassembly_and_delivery() {
    let kernel = spawn_kernel("ta-026-ws-split-packet", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta26-ws-split-sub", true, 60, 0)).await;
    let (h_sub, _) = recv(&mut sub_sock).await;
    assert_eq!(h_sub & 0xF0, 0x20);

    let topic = "ta26/ws/split/target";
    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta26-ws-split-pub", true, 60, 0)))
        .await
        .expect("ws connect sends");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let full_packet = publish5(topic, 0, 0, false, None, b"split-packet-payload");
    let split_point = 2.min(full_packet.len());
    let part1 = full_packet[..split_point].to_vec();
    let part2 = full_packet[split_point..].to_vec();

    ws.send(Message::Binary(part1)).await.expect("part1 sends");
    ws.send(Message::Binary(part2)).await.expect("part2 sends");

    let (dhead, dbody) = recv(&mut sub_sock).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let msg = parse_publish5(dhead, &dbody);
    assert_eq!(msg.topic, topic);
    assert_eq!(
        msg.payload, b"split-packet-payload",
        "split packet reassembled and delivered"
    );

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// A non-CONNECT packet with an oversize remaining length sent as first packet is rejected before buffering.
/// When the broker fails to close the connection on a non-CONNECT first packet,
/// `assert!(closed, "non-CONNECT first packet with oversize length closes connection")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_non_connect_first_packet_rejected() {
    let kernel = spawn_kernel("ta-026-ws-first-bad", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;

    // PUBLISH fixed header announcing 268435455 bytes: 0x30, 0xFF, 0xFF, 0xFF, 0x7F.
    ws.send(Message::Binary(vec![0x30, 0xFF, 0xFF, 0xFF, 0x7F]))
        .await
        .expect("oversize publish header sends");

    let reply = tokio::time::timeout(STEP, ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected connection closure on non-CONNECT first packet, got: {other:?}"),
    };
    assert!(
        closed,
        "non-CONNECT first packet with oversize length closes connection"
    );

    kernel.finish().await;
}

/// An invalid packet fixed header with reserved packet type 0 terminates the WebSocket connection.
/// When the broker fails to close the connection on a reserved packet type 0,
/// `assert!(closed, "reserved packet type 0 closes websocket connection")` is the assertion that fails.
#[tokio::test]
async fn ta_026_websocket_reserved_packet_type_zero_closes_connection() {
    let kernel = spawn_kernel("ta-026-ws-bad-header", None).await;

    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5(
        "ta26-ws-bad-hdr-cli",
        true,
        60,
        0,
    )))
    .await
    .expect("ws connect sends");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    // Reserved packet type 0 (first byte 0x03: kind = 0, flags = 3).
    ws.send(Message::Binary(vec![0x03, 0x02, 0x01, 0x00]))
        .await
        .expect("bad header sends");

    let reply = tokio::time::timeout(STEP, ws.next()).await;
    let next_reply = match reply {
        Ok(Some(Ok(Message::Binary(bin)))) => {
            assert_eq!(bin[0], 0xE0, "reserved packet type 0 receives DISCONNECT");
            assert_eq!(
                bin[2], 0x81,
                "reserved packet type 0 receives Malformed Packet"
            );
            tokio::time::timeout(STEP, ws.next()).await
        }
        other => other,
    };
    let closed = match next_reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected connection closure, got: {other:?}"),
    };
    assert!(closed, "reserved packet type 0 closes websocket connection");

    kernel.finish().await;
}

/// Extracts MQTT 5.0 SUBACK reason codes.
fn parse_suback5_codes(body: &[u8]) -> Vec<u8> {
    let (prop_len, used) = decode_varint(&body[2..]).expect("suback prop len");
    body[2 + used + prop_len..].to_vec()
}

/// Shared subscription parsing rejects share group names containing '+' or '#' with SUBACK 0x8F per MQTT-4.8.2-2.
/// When the broker accepts '$share/+/t',
/// `assert_eq!(codes, vec![0x8F, 0x8F], "shared group with wildcard returns 0x8F")` is the assertion that fails.
#[tokio::test]
async fn ta_026_parse_shared_wildcard_group() {
    let kernel = spawn_kernel("ta-026-parse-share", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta26-parse-cli", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0 & 0xF0, 0x20);

    send(
        &mut sock,
        &subscribe_v5(1, &[("$share/+/t", 0), ("$share/#/t", 0)], 0),
    )
    .await;
    let (sh, sb) = recv(&mut sock).await;
    assert_eq!(sh, 0x90);
    let codes = parse_suback5_codes(&sb);
    assert_eq!(
        codes,
        vec![0x8F, 0x8F],
        "shared group with wildcard returns 0x8F"
    );

    kernel.finish().await;
}

/// Topic filter validation rejects '+' not occupying an entire level with SUBACK 0x8F per MQTT-4.7.1-2.
/// When the broker accepts 'sport+',
/// `assert_eq!(codes, vec![0x8F, 0x8F, 0x8F], "partial-level '+' returns 0x8F")` is the assertion that fails.
#[tokio::test]
async fn ta_026_single_level_validate() {
    let kernel = spawn_kernel("ta-026-single-val", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta26-sval-cli", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0 & 0xF0, 0x20);

    send(
        &mut sock,
        &subscribe_v5(1, &[("sport+", 0), ("+sport", 0), ("a/b+c/d", 0)], 0),
    )
    .await;
    let (sh, sb) = recv(&mut sock).await;
    assert_eq!(sh, 0x90);
    let codes = parse_suback5_codes(&sb);
    assert_eq!(
        codes,
        vec![0x8F, 0x8F, 0x8F],
        "partial-level '+' returns 0x8F"
    );

    kernel.finish().await;
}

/// Leading wildcards ('#', '+/+') do not match '$SYS' topics while explicit '$SYS/#' and '$SYS/+' do per MQTT-4.7.2-1.
/// When the broker delivers '$SYS/version' to '#' or '+/+',
/// `assert!(quiet.is_err(), "leading wildcards must not receive $SYS topics")` is the assertion that fails.
#[tokio::test]
async fn ta_026_sys_match() {
    let kernel = spawn_kernel("ta-026-sys-match", None).await;

    let mut wild_sock = dial(kernel.mqtt_port).await;
    send(&mut wild_sock, &connect5("ta26-sys-wild", true, 60, 0)).await;
    assert_eq!(recv(&mut wild_sock).await.0 & 0xF0, 0x20);
    send(&mut wild_sock, &subscribe_v5(1, &[("#", 0), ("+/+", 0)], 0)).await;
    assert_eq!(recv(&mut wild_sock).await.0, 0x90);

    let mut sys_sock = dial(kernel.mqtt_port).await;
    send(&mut sys_sock, &connect5("ta26-sys-explicit", true, 60, 0)).await;
    assert_eq!(recv(&mut sys_sock).await.0 & 0xF0, 0x20);
    send(
        &mut sys_sock,
        &subscribe_v5(1, &[("$SYS/#", 0), ("$SYS/+", 0)], 0),
    )
    .await;
    assert_eq!(recv(&mut sys_sock).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta26-sys-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("$SYS/version", 0, 0, false, None, b"v1"),
    )
    .await;
    send(
        &mut pub_sock,
        &publish5("$SYS/brokers/status", 0, 0, false, None, b"up"),
    )
    .await;

    let (h1, b1) = recv(&mut sys_sock).await;
    assert_eq!(h1 & 0xF0, 0x30);
    assert_eq!(parse_publish5(h1, &b1).payload, b"v1");

    let (h2, b2) = recv(&mut sys_sock).await;
    assert_eq!(h2 & 0xF0, 0x30);
    assert_eq!(parse_publish5(h2, &b2).payload, b"up");

    let quiet = tokio::time::timeout(QUIET, recv(&mut wild_sock)).await;
    assert!(
        quiet.is_err(),
        "leading wildcards must not receive $SYS topics"
    );

    kernel.finish().await;
}

/// Shared subscription validation rejects share group names containing '+' or '#' with SUBACK 0x8F.
/// When the broker accepts '$share/p+q/1' or '$share/x#y/1',
/// `assert_eq!(codes, vec![0x8F, 0x8F], "invalid shared group names return 0x8F")` is the assertion that fails.
#[tokio::test]
async fn ta_026_validate_shared_group_wildcards() {
    let kernel = spawn_kernel("ta-026-val-share", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta26-val-cli", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0 & 0xF0, 0x20);

    send(
        &mut sock,
        &subscribe_v5(1, &[("$share/p+q/1", 0), ("$share/x#y/1", 0)], 0),
    )
    .await;
    let (sh, sb) = recv(&mut sock).await;
    assert_eq!(sh, 0x90);
    let codes = parse_suback5_codes(&sb);
    assert_eq!(
        codes,
        vec![0x8F, 0x8F],
        "invalid shared group names return 0x8F"
    );

    kernel.finish().await;
}

/// Topic filter validation rejects '+' in a non-empty level ('abcdefg/+h') and '#' not preceded by '/' ('abcdefgh#') with 0x8F.
/// When the broker accepts 'abcdefg/+h',
/// `assert_eq!(codes, vec![0x8F, 0x8F, 0x00], "invalid '+' and '#' filters return 0x8F")` is the assertion that fails.
#[tokio::test]
async fn ta_026_validate_fast_path() {
    let kernel = spawn_kernel("ta-026-val-fast", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta26-vfast-cli", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0 & 0xF0, 0x20);

    send(
        &mut sock,
        &subscribe_v5(
            1,
            &[("abcdefg/+h", 0), ("abcdefgh#", 0), ("abcdefg/+/h", 0)],
            0,
        ),
    )
    .await;
    let (sh, sb) = recv(&mut sock).await;
    assert_eq!(sh, 0x90);
    let codes = parse_suback5_codes(&sb);
    assert_eq!(
        codes,
        vec![0x8F, 0x8F, 0x00],
        "invalid '+' and '#' filters return 0x8F"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn t_handle_incomming_frame_error() {
    let kernel = spawn_kernel("ta-026-frame-err", None).await;

    // Malformed SUBSCRIBE (packet_id 0) over WebSocket -> DISCONNECT 0x81.
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta26-ws-malformed", true, 60, 0)))
        .await
        .expect("ws connect");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0] & 0xF0, 0x20);

    ws.send(Message::Binary(subscribe_v5(0, &[("ta26/bad", 0)], 0)))
        .await
        .expect("ws bad sub");
    let disc = ws_recv_binary(&mut ws).await;
    let (dh, dbody) = ws_unpack_packet(&disc);
    assert_eq!(dh, 0xE0, "malformed frame sends DISCONNECT");
    assert_eq!(dbody[0], 0x81, "malformed frame reason code is 0x81");

    // Protocol error (DISCONNECT expiry 0 -> 5) over WebSocket -> DISCONNECT 0x82.
    let mut ws2 = ws_dial(kernel.ws_port).await;
    ws2.send(Message::Binary(connect5("ta26-ws-proto", true, 60, 0)))
        .await
        .expect("ws2 connect");
    let cack2 = ws_recv_binary(&mut ws2).await;
    assert_eq!(cack2[0] & 0xF0, 0x20);

    let mut disc_upgrade = vec![0xE0, 0x07, 0x00, 0x05, 17];
    disc_upgrade.extend_from_slice(&5u32.to_be_bytes());
    ws2.send(Message::Binary(disc_upgrade))
        .await
        .expect("ws2 bad disconnect");
    let disc2 = ws_recv_binary(&mut ws2).await;
    let (dh2, dbody2) = ws_unpack_packet(&disc2);
    assert_eq!(dh2, 0xE0, "protocol error sends DISCONNECT");
    assert_eq!(dbody2[0], 0x82, "protocol error reason code is 0x82");

    kernel.finish().await;
}

#[tokio::test]
async fn t_parse_incoming_fragment_then_bad_subqos_idle() {
    let kernel = spawn_kernel("ta-026-frag-badsub", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta26-frag-sub", true, 60, 0)).await;
    let (h, _) = recv(&mut sub_sock).await;
    assert_eq!(h & 0xF0, 0x20);
    send(&mut sub_sock, &subscribe_v5(1, &[("ta26/frag/ok", 0)], 0)).await;
    let (sh, _) = recv(&mut sub_sock).await;
    assert_eq!(sh, 0x90);

    // Connect over WebSocket and send a single binary frame containing:
    // 1) valid PUBLISH QoS 0 to "ta26/frag/ok"
    // 2) invalid SUBSCRIBE with QoS 3 (options = 0x03)
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta26-frag-pub", true, 60, 0)))
        .await
        .expect("ws connect");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0] & 0xF0, 0x20);

    let mut combined = publish5("ta26/frag/ok", 0, 0, false, None, b"before-bad-sub");
    combined.extend_from_slice(&subscribe_v5(2, &[("ta26/frag/bad", 3)], 0));
    ws.send(Message::Binary(combined))
        .await
        .expect("send combined frame");

    // Valid PUBLISH before the bad SUBSCRIBE is delivered in order.
    let (dhead, dbody) = recv(&mut sub_sock).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let msg = parse_publish5(dhead, &dbody);
    assert_eq!(msg.payload, b"before-bad-sub");

    // Bad SUBSCRIBE QoS 3 returns DISCONNECT 0x81 (not SUBACK 0x90).
    let disc = ws_recv_binary(&mut ws).await;
    let (dh, dbody) = ws_unpack_packet(&disc);
    assert_eq!(dh, 0xE0, "bad SUBSCRIBE QoS 3 sends DISCONNECT, not SUBACK");
    assert_eq!(dbody[0], 0x81, "bad SUBSCRIBE QoS 3 reason code is 0x81");

    kernel.finish().await;
}
