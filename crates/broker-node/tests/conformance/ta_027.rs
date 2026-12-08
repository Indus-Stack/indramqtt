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
        .expect("uri");
    let builder = ClientRequestBuilder::new(uri).with_sub_protocol("mqtt");
    let (stream, resp) = tokio_tungstenite::connect_async(builder).await.expect("ws");
    let proto = resp
        .headers()
        .get("Sec-WebSocket-Protocol")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert_eq!(proto, "mqtt", "server selects mqtt subprotocol");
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
            .expect("ws timeout")
            .expect("ws open")
            .expect("ws frame");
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

/// Reads one MQTT packet from a WebSocket connection. Buffers frame bytes.
async fn ws_recv_packet(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    buf: &mut Vec<u8>,
) -> Vec<u8> {
    for _ in 0..8 {
        if !buf.is_empty() {
            if let Some((rem, used)) = decode_varint(&buf[1..]) {
                let total = 1 + used + rem;
                if buf.len() >= total {
                    return buf.drain(..total).collect();
                }
            }
        }
        let msg = tokio::time::timeout(STEP, ws.next())
            .await
            .expect("ws timeout")
            .expect("ws open")
            .expect("ws frame");
        match msg {
            Message::Binary(data) => buf.extend_from_slice(&data),
            Message::Pong(_) => continue,
            other => panic!("expected binary frame, got: {other:?}"),
        }
    }
    if !buf.is_empty() {
        if let Some((rem, used)) = decode_varint(&buf[1..]) {
            let total = 1 + used + rem;
            if buf.len() >= total {
                return buf.drain(..total).collect();
            }
        }
    }
    panic!("no complete packet received");
}

/// Completes a raw WebSocket handshake over TCP. Returns the response head.
async fn ws_handshake_raw(
    sock: &mut tokio::net::TcpStream,
    port: u16,
    path: &str,
    subprotocol: Option<&str>,
) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
    );
    if let Some(proto) = subprotocol {
        req.push_str(&format!("Sec-WebSocket-Protocol: {proto}\r\n"));
    }
    req.push_str("\r\n");
    tokio::time::timeout(STEP, sock.write_all(req.as_bytes()))
        .await
        .expect("write time")
        .expect("write");
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        tokio::time::timeout(STEP, sock.read_exact(&mut byte))
            .await
            .expect("read time")
            .expect("read");
        head.push(byte[0]);
        if head.len() >= 4 && head[head.len() - 4..] == *b"\r\n\r\n" {
            break;
        }
        assert!(head.len() <= 8192, "handshake stays bounded");
    }
    String::from_utf8_lossy(&head).to_string()
}

/// A WebSocket Ping control frame without payload receives a Pong reply.
/// When the broker fails to keep the connection active after a Ping frame,
/// `assert_eq!(connack[0], 0x20, "WebSocket connection remains active after ping")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_handle_empty_ping_keeps_connection_active() {
    let kernel = spawn_kernel("ta-027-ws-empty-ping", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Ping(Vec::new())).await.expect("ping send");

    let mut echoed = false;
    for _ in 0..8 {
        let msg = tokio::time::timeout(STEP, ws.next())
            .await
            .expect("timeout")
            .expect("open")
            .expect("frame");
        if let Message::Pong(_) = msg {
            echoed = true;
            break;
        }
    }
    assert!(echoed, "pong frame was received for empty ping");

    ws.send(Message::Binary(connect5("ta27-ws-ping-cli", true, 60, 0)))
        .await
        .expect("connect send");
    let connack = ws_recv_binary(&mut ws).await;
    assert_eq!(
        connack[0], 0x20,
        "WebSocket connection remains active after ping"
    );
    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// An incoming WebSocket Pong frame is handled cleanly without disconnecting.
/// When the broker fails to handle a Pong frame,
/// `assert_eq!(connack[0], 0x20, "WebSocket connection handles Pong frame and remains active")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_handle_pong_keeps_connection_active() {
    let kernel = spawn_kernel("ta-027-ws-pong", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Pong(b"unsolicited-pong".to_vec()))
        .await
        .expect("pong send");
    ws.send(Message::Binary(connect5("ta27-ws-pong-cli", true, 60, 0)))
        .await
        .expect("connect send");
    let connack = ws_recv_binary(&mut ws).await;
    assert_eq!(
        connack[0], 0x20,
        "WebSocket connection handles Pong frame and remains active"
    );
    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// An MQTT PINGREQ packet sent before CONNECT closes the stream without PINGRESP.
/// When the broker fails to reject PINGREQ before CONNECT,
/// `assert!(closed, "PINGREQ before CONNECT closes stream without PINGRESP")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_pingreq_before_connected_closes_without_pingresp() {
    let kernel = spawn_kernel("ta-027-ws-pingreq-unconn", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(vec![0xC0, 0x00]))
        .await
        .expect("pingreq send");

    let mut got_pingresp = false;
    let mut closed = false;
    for _ in 0..8 {
        match tokio::time::timeout(STEP, ws.next()).await {
            Ok(Some(Ok(Message::Binary(bin)))) => {
                if !bin.is_empty() && bin[0] == 0xD0 {
                    got_pingresp = true;
                }
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) => {
                closed = true;
                break;
            }
            Ok(Some(Ok(_))) => continue,
            Err(_) => break,
        }
    }
    assert!(
        !got_pingresp,
        "PINGREQ before CONNECT must not receive PINGRESP"
    );
    assert!(
        closed,
        "PINGREQ before CONNECT closes stream without PINGRESP"
    );
    kernel.finish().await;
}

/// Multiple MQTT PUBLISH packets in one WebSocket binary frame process in order.
/// When the broker fails to deliver batched packets in sequence,
/// `assert_eq!(msg1.payload, b"batch-order-first", "first batched publish delivers in order")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_batched_packets_processed_in_order() {
    let kernel = spawn_kernel("ta-027-ws-batched-order", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta27-batch-sub", true, 60, 0)).await;
    let (h_sub, _) = recv(&mut sub_sock).await;
    assert_eq!(h_sub & 0xF0, 0x20);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta27/batch/+", 0)], 0)).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta27-batch-pub", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let mut batch = publish5("ta27/batch/1", 0, 0, false, None, b"batch-order-first");
    batch.extend_from_slice(&publish5(
        "ta27/batch/2",
        0,
        0,
        false,
        None,
        b"batch-order-second",
    ));
    ws.send(Message::Binary(batch)).await.expect("batch send");

    let (dhead1, dbody1) = recv(&mut sub_sock).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    let msg1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(msg1.topic, "ta27/batch/1");
    assert_eq!(
        msg1.payload, b"batch-order-first",
        "first batched publish delivers in order"
    );

    let (dhead2, dbody2) = recv(&mut sub_sock).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    let msg2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(msg2.topic, "ta27/batch/2");
    assert_eq!(
        msg2.payload, b"batch-order-second",
        "second batched publish delivers in order"
    );

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// A client WebSocket Close frame shuts down only that client connection.
/// When the broker fails to keep sibling connections active after a close,
/// `assert_eq!(shead, 0x90, "sibling client remains active after websocket client close")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_client_close_terminates_gracefully() {
    let kernel = spawn_kernel("ta-027-ws-close-grace", None).await;

    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5("ta27-sib-close", true, 60, 0)).await;
    let (h_sib, _) = recv(&mut sibling).await;
    assert_eq!(h_sib & 0xF0, 0x20);

    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta27-ws-closing", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let _ = ws.close(None).await;

    send(&mut sibling, &subscribe_v5(1, &[("ta27/close/chk", 0)], 0)).await;
    let (shead, _) = recv(&mut sibling).await;
    assert_eq!(
        shead, 0x90,
        "sibling client remains active after websocket client close"
    );
    kernel.finish().await;
}

/// An unexpected text frame causes the broker to close the WebSocket stream.
/// When the broker fails to close the stream on a text frame,
/// `assert!(closed, "unexpected text frame closes websocket connection")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_bad_frame_type_closes_connection() {
    let kernel = spawn_kernel("ta-027-ws-bad-frame", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-bad-frm", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    ws.send(Message::Text("invalid text frame".to_string()))
        .await
        .expect("text send");

    let reply = tokio::time::timeout(STEP, ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected closure on text frame, got: {other:?}"),
    };
    assert!(closed, "unexpected text frame closes websocket connection");
    kernel.finish().await;
}

/// An empty binary frame is ignored and PINGREQ returns PINGRESP.
/// When the broker fails to answer PINGREQ after an empty frame,
/// `assert_eq!(pingresp, vec![0xD0, 0x00], "binary PINGREQ receives PINGRESP after empty frame")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_handle_binary_empty_frame_and_pingreq() {
    let kernel = spawn_kernel("ta-027-ws-empty-bin", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-bin-cli", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    ws.send(Message::Binary(Vec::new()))
        .await
        .expect("empty send");
    ws.send(Message::Binary(vec![0xC0, 0x00]))
        .await
        .expect("pingreq send");

    let pingresp = ws_recv_binary(&mut ws).await;
    assert_eq!(
        pingresp,
        vec![0xD0, 0x00],
        "binary PINGREQ receives PINGRESP after empty frame"
    );
    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// Split PUBLISH packets across WebSocket binary frames are reassembled in order.
/// When the broker fails to reassemble split frames,
/// `assert_eq!(ack1[0], 0x40, "first split publish receives PUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_handle_packet_order_split_frames() {
    let kernel = spawn_kernel("ta-027-ws-split-order", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-split-ord", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let p1 = publish5("ta27/split/q1", 1, 1, false, None, b"split-p1");
    let p2 = publish5("ta27/split/q2", 2, 1, false, None, b"split-p2");
    let mut combined = p1;
    combined.extend_from_slice(&p2);

    let split_idx = 2.min(combined.len());
    ws.send(Message::Binary(combined[..split_idx].to_vec()))
        .await
        .expect("frag1 send");
    ws.send(Message::Binary(combined[split_idx..].to_vec()))
        .await
        .expect("frag2 send");

    let mut inbuf = Vec::new();
    let ack1 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack1[0], 0x40, "first split publish receives PUBACK");
    assert_eq!(u16::from_be_bytes([ack1[2], ack1[3]]), 1);

    let ack2 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack2[0], 0x40, "second split publish receives PUBACK");
    assert_eq!(u16::from_be_bytes([ack2[2], ack2[3]]), 2);

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// Complete packets in a frame are handled before trailing partial packets.
/// When the broker stalls complete packets on a trailing fragment,
/// `assert_eq!(ack1[0], 0x40, "complete packet 1 receives immediate PUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_partial_packet_order_immediate_handling() {
    let kernel = spawn_kernel("ta-027-ws-partial-order", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-part-cli", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let p1 = publish5("ta27/part/q1", 1, 1, false, None, b"p1");
    let p2 = publish5("ta27/part/q2", 2, 1, false, None, b"p2");
    let payload128 = vec![b'x'; 128];
    let p3 = publish5("ta27/part/q3", 3, 1, false, None, &payload128);

    let mut frame1_data = p1;
    frame1_data.extend_from_slice(&p2);
    frame1_data.extend_from_slice(&p3[..2]);

    ws.send(Message::Binary(frame1_data))
        .await
        .expect("frame1 send");

    let mut inbuf = Vec::new();
    let ack1 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack1[0], 0x40, "complete packet 1 receives immediate PUBACK");
    assert_eq!(u16::from_be_bytes([ack1[2], ack1[3]]), 1);

    let ack2 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack2[0], 0x40, "complete packet 2 receives immediate PUBACK");
    assert_eq!(u16::from_be_bytes([ack2[2], ack2[3]]), 2);

    ws.send(Message::Binary(p3[2..].to_vec()))
        .await
        .expect("remainder send");

    let ack3 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack3[0], 0x40, "resumed packet 3 receives PUBACK");
    assert_eq!(u16::from_be_bytes([ack3[2], ack3[3]]), 3);

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// Preceding valid packets receive PUBACK before an oversized header is rejected.
/// When the broker fails to deliver PUBACK before size rejection,
/// `assert_eq!(disc[2], 0x95, "DISCONNECT reason code is 0x95 Packet Too Large")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_packets_then_oversize_header_handling() {
    let kernel = spawn_kernel("ta-027-ws-oversize-seq", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-over-cli", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let p1 = publish5("ta27/over/1", 1, 1, false, None, b"p1");
    let p2 = publish5("ta27/over/2", 2, 1, false, None, b"p2");
    let oversize_hdr = vec![0x30, 0xFF, 0xFF, 0xFF, 0x7F];

    let mut data = p1;
    data.extend_from_slice(&p2);
    data.extend_from_slice(&oversize_hdr);

    ws.send(Message::Binary(data)).await.expect("data send");

    let mut inbuf = Vec::new();
    let ack1 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(
        ack1[0], 0x40,
        "first publish receives PUBACK before refusal"
    );
    assert_eq!(u16::from_be_bytes([ack1[2], ack1[3]]), 1);

    let ack2 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(
        ack2[0], 0x40,
        "second publish receives PUBACK before refusal"
    );
    assert_eq!(u16::from_be_bytes([ack2[2], ack2[3]]), 2);

    let disc = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(disc[0], 0xE0, "oversized packet receives DISCONNECT");
    assert_eq!(
        disc[2], 0x95,
        "DISCONNECT reason code is 0x95 Packet Too Large"
    );

    let reply = tokio::time::timeout(STEP, ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected connection closure, got: {other:?}"),
    };
    assert!(closed, "connection closes after oversized packet");
    kernel.finish().await;
}

/// A second CONNECT packet on an established connection receives DISCONNECT 0x82.
/// When the broker fails to reject a second CONNECT packet,
/// `assert_eq!(disc[2], 0x82, "DISCONNECT reason code is 0x82 Protocol Error")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_second_connect_receives_protocol_error() {
    let kernel = spawn_kernel("ta-027-ws-2nd-conn", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-2nd-cli", true, 60, 0)))
        .await
        .expect("first connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    ws.send(Message::Binary(connect5("ta27-ws-2nd-again", true, 60, 0)))
        .await
        .expect("second connect send");

    let disc = ws_recv_binary(&mut ws).await;
    assert_eq!(disc[0], 0xE0, "second CONNECT receives DISCONNECT");
    assert_eq!(
        disc[2], 0x82,
        "DISCONNECT reason code is 0x82 Protocol Error"
    );

    let reply = tokio::time::timeout(STEP, ws.next()).await;
    let closed = match reply {
        Ok(None) => true,
        Ok(Some(Ok(Message::Close(_)))) => true,
        Ok(Some(Err(_))) => true,
        other => panic!("expected connection closure, got: {other:?}"),
    };
    assert!(closed, "connection closes after second CONNECT");
    kernel.finish().await;
}

/// Published messages of multiple QoS levels deliver to WebSocket subscribers.
/// When the broker fails to deliver publishes over WebSocket,
/// `assert_eq!(msg1.payload, b"deliv-payload-1", "QoS 1 publish delivers over WebSocket")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_info_deliver_multiple_qos_messages() {
    let kernel = spawn_kernel("ta-027-ws-deliv-multi", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-deliv-sub", true, 60, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    send_sub(&mut ws, "ta27/deliv/#", 1).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta27-deliv-pub", true, 60, 0)).await;
    let (h_pub, _) = recv(&mut pub_sock).await;
    assert_eq!(h_pub & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta27/deliv/q0", 0, 0, false, None, b"deliv-payload-0"),
    )
    .await;

    send(
        &mut pub_sock,
        &publish5("ta27/deliv/q1", 10, 1, false, None, b"deliv-payload-1"),
    )
    .await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead, 0x40);

    let raw0 = ws_recv_binary(&mut ws).await;
    let (dhead0, dbody0) = ws_unpack_packet(&raw0);
    assert_eq!(dhead0 & 0xF0, 0x30);
    let msg0 = parse_publish5(dhead0, &dbody0);
    assert_eq!(
        msg0.payload, b"deliv-payload-0",
        "QoS 0 publish delivers over WebSocket"
    );

    let raw1 = ws_recv_binary(&mut ws).await;
    let (dhead1, dbody1) = ws_unpack_packet(&raw1);
    assert_eq!(dhead1 & 0xF0, 0x30);
    let msg1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(
        msg1.payload, b"deliv-payload-1",
        "QoS 1 publish delivers over WebSocket"
    );

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// Helper that subscribes over WebSocket and checks SUBACK.
async fn send_sub(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    filter: &str,
    qos: u8,
) {
    let sub_pkt = subscribe_v5(1, &[(filter, qos)], 0);
    ws.send(Message::Binary(sub_pkt)).await.expect("sub send");
    let sack = ws_recv_binary(ws).await;
    assert_eq!(sack[0], 0x90);
}

/// Periodic PINGREQ packets keep a WebSocket connection active past keepalive interval.
/// When the broker fails to reset the keepalive timer on PINGREQ,
/// `assert_eq!(resp1, vec![0xD0, 0x00], "periodic PINGREQ keeps websocket connection alive past keepalive interval")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_periodic_pingreq_keeps_connection_alive() {
    let kernel = spawn_kernel("ta-027-ws-periodic-ping", None).await;
    let mut ws = ws_dial(kernel.ws_port).await;

    ws.send(Message::Binary(connect5("ta27-ws-ping-alive", true, 1, 0)))
        .await
        .expect("ws connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    tokio::time::sleep(Duration::from_millis(800)).await;
    ws.send(Message::Binary(vec![0xC0, 0x00]))
        .await
        .expect("pingreq 1");
    let resp1 = ws_recv_binary(&mut ws).await;
    assert_eq!(
        resp1,
        vec![0xD0, 0x00],
        "periodic PINGREQ keeps websocket connection alive past keepalive interval"
    );

    tokio::time::sleep(Duration::from_millis(800)).await;
    ws.send(Message::Binary(vec![0xC0, 0x00]))
        .await
        .expect("pingreq 2");
    let resp2 = ws_recv_binary(&mut ws).await;
    assert_eq!(resp2, vec![0xD0, 0x00]);

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// A malformed Sec-WebSocket-Protocol header receives HTTP 400 Bad Request.
/// When the broker fails to reject malformed subprotocol headers,
/// `assert!(status.starts_with("HTTP/1.1 400"), "malformed subprotocol header receives 400 Bad Request")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_malformed_subprotocol_header_refused() {
    let kernel = spawn_kernel("ta-027-ws-bad-proto", None).await;
    let mut sock = dial(kernel.ws_port).await;

    let head = ws_handshake_raw(&mut sock, kernel.ws_port, "/mqtt", Some("@@@")).await;
    let status = head.lines().next().unwrap_or_default();
    assert!(
        status.starts_with("HTTP/1.1 400"),
        "malformed subprotocol header receives 400 Bad Request, got: {status}"
    );
    kernel.finish().await;
}

/// A valid Sec-WebSocket-Protocol mqtt header is accepted with HTTP 101 Switching Protocols.
/// When the broker fails to accept the mqtt subprotocol,
/// `assert!(status.starts_with("HTTP/1.1 101"), "valid mqtt subprotocol upgrade accepted with 101 Switching Protocols")` is the assertion that fails.
#[tokio::test]
async fn ta_027_websocket_subprotocol_mqtt_accepted() {
    let kernel = spawn_kernel("ta-027-ws-good-proto", None).await;
    let mut sock = dial(kernel.ws_port).await;

    let head = ws_handshake_raw(&mut sock, kernel.ws_port, "/mqtt", Some("mqtt")).await;
    let status = head.lines().next().unwrap_or_default();
    assert!(
        status.starts_with("HTTP/1.1 101"),
        "valid mqtt subprotocol upgrade accepted with 101 Switching Protocols, got: {status}"
    );
    assert!(
        head.to_lowercase().contains("sec-websocket-protocol: mqtt"),
        "response echoes selected mqtt subprotocol"
    );
    kernel.finish().await;
}

/// Sends a masked client-to-server WebSocket frame over a raw TCP stream.
async fn ws_send_masked_frame(
    sock: &mut tokio::net::TcpStream,
    fin: bool,
    opcode: u8,
    payload: &[u8],
) {
    use tokio::io::AsyncWriteExt as _;
    let mut frame = Vec::with_capacity(14 + payload.len());
    let b0 = if fin { 0x80 } else { 0x00 } | (opcode & 0x0F);
    frame.push(b0);
    if payload.len() < 126 {
        frame.push(0x80 | (payload.len() as u8));
    } else if payload.len() <= u16::MAX as usize {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    frame.extend_from_slice(&mask);
    for (idx, byte) in payload.iter().enumerate() {
        frame.push(byte ^ mask[idx & 3]);
    }
    tokio::time::timeout(STEP, sock.write_all(&frame))
        .await
        .expect("ws frame write time")
        .expect("ws frame write");
}

/// Reads one unmasked server-to-client WebSocket frame `(opcode, payload)` from a raw TCP stream.
async fn ws_recv_raw_frame(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    use tokio::io::AsyncReadExt as _;
    let mut hdr = [0u8; 2];
    tokio::time::timeout(STEP, sock.read_exact(&mut hdr))
        .await
        .expect("ws frame hdr time")
        .expect("ws frame hdr");
    let opcode = hdr[0] & 0x0F;
    let len_tag = hdr[1] & 0x7F;
    let len = if len_tag < 126 {
        len_tag as usize
    } else if len_tag == 126 {
        let mut ext = [0u8; 2];
        tokio::time::timeout(STEP, sock.read_exact(&mut ext))
            .await
            .expect("ws frame len16 time")
            .expect("ws frame len16");
        u16::from_be_bytes(ext) as usize
    } else {
        let mut ext = [0u8; 8];
        tokio::time::timeout(STEP, sock.read_exact(&mut ext))
            .await
            .expect("ws frame len64 time")
            .expect("ws frame len64");
        u64::from_be_bytes(ext) as usize
    };
    let mut payload = vec![0u8; len];
    tokio::time::timeout(STEP, sock.read_exact(&mut payload))
        .await
        .expect("ws frame payload time")
        .expect("ws frame payload");
    (opcode, payload)
}

/// Boots a kernel with explicit `session.max_packet_size` and `listeners.ws.max_frame_size`.
async fn boot_ws_kernel_explicit(
    name: &str,
    max_packet_size: u32,
    ws_max_frame_size: usize,
) -> Kernel {
    let run_tag = format!("ta027-{name}-{}", std::process::id());
    let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
    std::fs::create_dir_all(&config_dir).expect("create temp config dir");
    let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n             id = \"{run_tag}\"\n             data_dir = \"{}\"\n             brokerlink_bind = \"127.0.0.1:{bl_port}\"\n             [session]\n             max_packet_size = {max_packet_size}\n             [listeners.tcp]\n             bind = \"127.0.0.1:{mqtt_port}\"\n             [listeners.ws]\n             bind = \"127.0.0.1:{ws_port}\"\n             max_frame_size = {ws_max_frame_size}\n             [listeners.api]\n             bind = \"127.0.0.1:{api_port}\"\n             [logging]\n             level = \"warn\"\n",
            scratch.display(),
        ),
    )
    .expect("write indra.toml");
    let child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn kernel");
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let deadline = std::time::Instant::now() + BOOT;
    loop {
        if let Ok(Ok(res)) = tokio::time::timeout(
            Duration::from_secs(2),
            http.get(format!("{base}/healthz")).send(),
        )
        .await
        {
            if let Ok(text) = res.text().await {
                if text.trim() == "OK" {
                    break;
                }
            }
        }
        assert!(std::time::Instant::now() < deadline, "kernel boot timeout");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Kernel {
        child,
        mqtt_port,
        ws_port,
        api_port,
        scratch,
        config_dir,
    }
}

/// A WebSocket frame exceeding `session.max_packet_size` (within the derived `2 * (max_packet_size + 5)` bound)
/// carrying MQTT PUBLISH packets within `session.max_packet_size` is accepted over WebSocket.
/// When the WebSocket frame bound equals `session.max_packet_size` instead of `2 * (max_packet_size + 5)`,
/// the broker closes the connection with WebSocket code 1009 instead of returning PUBACK (`0x40`).
#[tokio::test]
async fn t_ws_max_frame_size_boundary() {
    let kernel = boot_kernel(
        "ta-027-ws-frame-boundary",
        None,
        "\n[session]\nmax_packet_size = 1024\n",
    )
    .await;
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta27-ws-bnd", true, 60, 0)))
        .await
        .expect("connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let pkt1 = publish5("t/b", 1, 1, false, None, &vec![b'x'; 590]);
    let pkt2 = publish5("t/b", 2, 1, false, None, &vec![b'y'; 590]);
    assert!(
        pkt1.len() <= 1024 && pkt2.len() <= 1024,
        "each MQTT packet fits session.max_packet_size"
    );
    let mut frame = Vec::with_capacity(pkt1.len() + pkt2.len());
    frame.extend_from_slice(&pkt1);
    frame.extend_from_slice(&pkt2);
    assert!(
        frame.len() > 1024 && frame.len() <= 2 * (1024 + 5),
        "WebSocket frame exceeds session.max_packet_size but fits derived bound"
    );

    ws.send(Message::Binary(frame)).await.expect("publish send");
    let mut inbuf = Vec::new();
    let ack1 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack1[0], 0x40, "PUBACK received for first boundary PUBLISH");
    let ack2 = ws_recv_packet(&mut ws, &mut inbuf).await;
    assert_eq!(ack2[0], 0x40, "PUBACK received for second boundary PUBLISH");

    let _ = ws.close(None).await;
    kernel.finish().await;
}

/// When `listeners.ws.max_frame_size` is unset/0, frames exceeding `2 * (max_packet_size + 5)` close with 1009.
/// When the broker fails to close oversized frames with code 1009,
/// `assert_eq!(code, 1009, "oversized frame closes with WebSocket code 1009")` is the assertion that fails.
#[tokio::test]
async fn t_ws_max_frame_size_derived() {
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    let kernel = boot_kernel(
        "ta-027-ws-frame-derived",
        None,
        "\n[session]\nmax_packet_size = 1024\n",
    )
    .await;
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta27-ws-drv", true, 60, 0)))
        .await
        .expect("connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    let oversized = 2 * (1024 + 5) + 1;
    ws.send(Message::Binary(vec![0x30; oversized]))
        .await
        .expect("oversized send");

    let msg = tokio::time::timeout(STEP, ws.next())
        .await
        .expect("close timeout")
        .expect("close item")
        .expect("close frame");
    let code = match msg {
        Message::Close(Some(frame)) => u16::from(frame.code),
        other => panic!("expected Close(1009), got: {other:?}"),
    };
    assert_eq!(
        code,
        u16::from(CloseCode::Size),
        "oversized frame closes with WebSocket code 1009"
    );
    kernel.finish().await;
}

/// An explicit `listeners.ws.max_frame_size` enforces the configured limit and closes with 1009.
/// When `listeners.ws.max_frame_size` is ignored,
/// `assert_eq!(code, 1009, "explicit max_frame_size closes with WebSocket code 1009")` is the assertion that fails.
#[tokio::test]
async fn t_ws_max_frame_size_explicit() {
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    let kernel = boot_ws_kernel_explicit("ws-frame-explicit", 65535, 512).await;
    let mut ws = ws_dial(kernel.ws_port).await;
    ws.send(Message::Binary(connect5("ta27-ws-exp", true, 60, 0)))
        .await
        .expect("connect send");
    let cack = ws_recv_binary(&mut ws).await;
    assert_eq!(cack[0], 0x20);

    ws.send(Message::Binary(vec![0x30; 513]))
        .await
        .expect("explicit oversized send");

    let msg = tokio::time::timeout(STEP, ws.next())
        .await
        .expect("close timeout")
        .expect("close item")
        .expect("close frame");
    let code = match msg {
        Message::Close(Some(frame)) => u16::from(frame.code),
        other => panic!("expected Close(1009), got: {other:?}"),
    };
    assert_eq!(
        code,
        u16::from(CloseCode::Size),
        "explicit max_frame_size closes with WebSocket code 1009"
    );
    kernel.finish().await;
}

/// Fragmented WebSocket messages whose reassembled payload exceeds `max_message_size` close with 1009.
/// When the broker fails to enforce `max_message_size` across fragments with close code 1009,
/// `assert_eq!(code, 1009, "fragmented oversized message closes with WebSocket code 1009")` is the assertion that fails.
#[tokio::test]
async fn t_ws_max_frame_size_fragmented() {
    let kernel = boot_kernel(
        "ta-027-ws-frame-frag",
        None,
        "\n[session]\nmax_packet_size = 1024\n",
    )
    .await;
    let mut sock = dial(kernel.ws_port).await;
    let head = ws_handshake_raw(&mut sock, kernel.ws_port, "/mqtt", Some("mqtt")).await;
    let status = head.lines().next().unwrap_or_default();
    assert!(status.starts_with("HTTP/1.1 101"), "got: {status}");

    ws_send_masked_frame(&mut sock, true, 0x2, &connect5("ta27-ws-frag", true, 60, 0)).await;
    let (op, cack) = ws_recv_raw_frame(&mut sock).await;
    assert_eq!(op, 0x2);
    assert_eq!(cack[0], 0x20);

    // Derived bound is 2 * (1024 + 5) = 2058. Send 800 + 800 + 459 = 2059 bytes.
    ws_send_masked_frame(&mut sock, false, 0x2, &vec![0x30; 800]).await;
    ws_send_masked_frame(&mut sock, false, 0x0, &vec![0x00; 800]).await;
    ws_send_masked_frame(&mut sock, true, 0x0, &vec![0x00; 459]).await;

    let (close_op, close_payload) = ws_recv_raw_frame(&mut sock).await;
    assert_eq!(close_op, 0x8, "expected WebSocket Close frame");
    assert!(close_payload.len() >= 2, "close frame carries status code");
    let code = u16::from_be_bytes([close_payload[0], close_payload[1]]);
    assert_eq!(
        code, 1009,
        "fragmented oversized message closes with WebSocket code 1009"
    );
    kernel.finish().await;
}
