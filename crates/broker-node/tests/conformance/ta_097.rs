use super::support::*;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// Completes a raw WebSocket upgrade request and returns the response head.
async fn ws_handshake_raw(
    sock: &mut tokio::net::TcpStream,
    port: u16,
    path: &str,
    subprotocol: Option<&str>,
) -> String {
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
    );
    if let Some(proto) = subprotocol {
        req.push_str(&format!("Sec-WebSocket-Protocol: {proto}\r\n"));
    }
    req.push_str("\r\n");
    tokio::time::timeout(STEP, sock.write_all(req.as_bytes()))
        .await
        .expect("handshake write in time")
        .expect("handshake write");
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        tokio::time::timeout(STEP, sock.read_exact(&mut byte))
            .await
            .expect("handshake read in time")
            .expect("handshake read");
        head.push(byte[0]);
        if head.len() >= 4 && head[head.len() - 4..] == *b"\r\n\r\n" {
            break;
        }
        assert!(head.len() <= 8192, "handshake head stays bounded");
    }
    String::from_utf8_lossy(&head).to_string()
}

/// Sends one masked client WebSocket frame.
async fn ws_send(sock: &mut tokio::net::TcpStream, opcode: u8, payload: &[u8]) {
    const MASK: [u8; 4] = [0x12, 0x34, 0x56, 0x78];
    let mut frame = vec![0x80 | opcode];
    if payload.len() < 126 {
        frame.push(0x80 | payload.len() as u8);
    } else {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    frame.extend_from_slice(&MASK);
    for (i, byte) in payload.iter().enumerate() {
        frame.push(byte ^ MASK[i % 4]);
    }
    send(sock, &frame).await;
}

/// Reads one server WebSocket frame as opcode and payload.
async fn ws_recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 2];
    tokio::time::timeout(STEP, sock.read_exact(&mut head))
        .await
        .expect("frame head in time")
        .expect("frame head");
    let opcode = head[0] & 0x0F;
    let mut length = (head[1] & 0x7F) as usize;
    if length == 126 {
        let mut ext = [0u8; 2];
        tokio::time::timeout(STEP, sock.read_exact(&mut ext))
            .await
            .expect("frame length in time")
            .expect("frame length");
        length = u16::from_be_bytes(ext) as usize;
    }
    assert!(length <= 16_777_216, "frame length stays bounded");
    let mut payload = vec![0u8; length];
    tokio::time::timeout(STEP, sock.read_exact(&mut payload))
        .await
        .expect("frame payload in time")
        .expect("frame payload");
    (opcode, payload)
}

/// A WebSocket upgrade offering multiple subprotocols selects mqtt and accepts MQTT traffic.
#[tokio::test]
async fn ta_097_websocket_multiple_subprotocols_negotiates_mqtt() {
    let kernel = spawn_kernel("ta-097-ws-multi-proto", None).await;
    let mut sock = dial(kernel.ws_port).await;

    let head = ws_handshake_raw(&mut sock, kernel.ws_port, "/mqtt", Some("mqttv3.1, mqtt")).await;
    let status = head.lines().next().unwrap_or_default();
    assert!(
        status.starts_with("HTTP/1.1 101"),
        "multiple subprotocols upgrade returns 101, got: {status}"
    );
    let selected = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case("Sec-WebSocket-Protocol") {
                Some(value.trim().to_string())
            } else {
                None
            }
        })
        .unwrap_or_default();
    assert_eq!(selected, "mqtt", "server selects mqtt subprotocol");

    ws_send(&mut sock, 0x2, &connect311("ta097-ws-multi", true, 60)).await;
    let (opcode, payload) = ws_recv(&mut sock).await;
    assert_eq!(opcode, 0x2, "server replies with a binary frame");
    assert_eq!(payload[0], 0x20, "server replies with CONNACK");
    assert_eq!(
        parse_connack311(&payload[2..]),
        (false, 0),
        "CONNACK accepts the session"
    );

    kernel.finish().await;
}

/// A WebSocket text frame after MQTT CONNECT closes the connection.
#[tokio::test]
async fn ta_097_websocket_text_frame_closes_connection() {
    let kernel = spawn_kernel("ta-097-ws-text-close", None).await;
    let mut sock = dial(kernel.ws_port).await;

    let head = ws_handshake_raw(&mut sock, kernel.ws_port, "/mqtt", Some("mqtt")).await;
    let status = head.lines().next().unwrap_or_default();
    assert!(
        status.starts_with("HTTP/1.1 101"),
        "mqtt subprotocol upgrade returns 101, got: {status}"
    );

    ws_send(&mut sock, 0x2, &connect311("ta097-ws-text", true, 60)).await;
    let (opcode, payload) = ws_recv(&mut sock).await;
    assert_eq!(opcode, 0x2, "server replies with a binary frame");
    assert_eq!(payload[0], 0x20, "server replies with CONNACK");
    assert_eq!(
        parse_connack311(&payload[2..]),
        (false, 0),
        "CONNACK accepts the session"
    );

    ws_send(&mut sock, 0x1, b"hello").await;
    let mut buf = [0u8; 64];
    let end = tokio::time::timeout(STEP, sock.read(&mut buf))
        .await
        .expect("close read in time");
    let closed = match end {
        Ok(0) | Err(_) => true,
        Ok(n) if n > 0 => (buf[0] & 0x0F) == 0x8,
        Ok(_) => false,
    };
    assert!(closed, "server closes connection on WebSocket text frame");

    kernel.finish().await;
}
