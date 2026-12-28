//! Rust-equivalent tests for TC-037 row 9.
//! Row 9: t_extract_batch_client_result_branches — bulk kick result
//! extraction. A live id is closed, an unknown id is skipped, and the
//! endpoint always returns 204 NO_CONTENT regardless of whether ids exist.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const BOOT: Duration = Duration::from_secs(60);
const API_KEY: &str = "tc-037-test-key-0001";

#[path = "../common/mod.rs"]
mod common;

struct Kernel {
    broker: common::TestBroker,
    mqtt_port: u16,
    api_port: u16,
}

impl Kernel {
    async fn finish(mut self) {
        self.broker.stop();
    }
}

async fn boot_kernel(name: &str) -> Kernel {
    let broker = common::BrokerBuilder::new()
        .config_toml(format!(
            "[node]\n\
             id = \"tc-037-{name}\"\n\
             data_dir = \"{{DATA_DIR}}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
             native = true\n\
             \n\
             [listeners.tls]\n\
             enabled = false\n\
             \n\
             [listeners.ws]\n\
             bind = \"127.0.0.1:0\"\n\
             native = true\n\
             \n\
             [listeners.wss]\n\
             enabled = false\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:0\"\n"
        ))
        .allow_anonymous()
        .api_key(API_KEY)
        .expect_listeners(2)
        .boot_timeout(BOOT)
        .start();

    let mqtt_port = broker.mqtt_port();
    let api_port = broker.api_port();
    Kernel {
        broker,
        mqtt_port,
        api_port,
    }
}

async fn dial(port: u16) -> tokio::net::TcpStream {
    tokio::time::timeout(STEP, tokio::net::TcpStream::connect(("127.0.0.1", port)))
        .await
        .expect("dial in time")
        .expect("dial")
}

fn rl(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
    out
}

fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

fn connect311(client_id: &str, clean: bool, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    rest.push(if clean { 0x02 } else { 0x00 });
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

async fn send(sock: &mut tokio::net::TcpStream, bytes: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(bytes))
        .await
        .expect("send in time")
        .expect("send");
}

async fn recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, read_mqtt_packet(sock))
        .await
        .expect("packet in time")
        .expect("packet")
}

async fn read_mqtt_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await?;
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
        if multiplier > 128 * 128 * 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "remaining length overflow",
            ));
        }
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}

async fn connect_client(sock: &mut tokio::net::TcpStream, client_id: &str) {
    send(sock, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x20, "CONNACK header for {client_id}");
    assert_eq!(body, vec![0x00, 0x00], "CONNECT of {client_id} is accepted");
}

async fn api_post_json(api_port: u16, path: &str, body: &serde_json::Value) -> (u16, String) {
    let res = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{api_port}{path}"))
        .header("Authorization", format!("Bearer {API_KEY}"))
        .json(body)
        .timeout(STEP)
        .send()
        .await
        .expect("API request in time");
    let status = res.status().as_u16();
    let text = res.text().await.expect("API response text in time");
    (status, text)
}

/// Row 9 — t_extract_batch_client_result_branches: bulk kick of a mixed
/// list closes the live client and skips the unknown id (204). Bulk kick
/// of only unknown ids also returns 204 (no error branch).
#[tokio::test]
async fn tc_037_bulk_kick_extracts_result_branches() {
    let kernel = boot_kernel("bulk-kick").await;
    let live_id = "tc-037-live";
    let unknown_id = "tc-037-unknown";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, live_id).await;

    let (status, _) = api_post_json(
        kernel.api_port,
        "/api/v1/clients/kickout/bulk",
        &serde_json::json!([live_id, unknown_id]),
    )
    .await;
    assert_eq!(status, 204, "bulk kick of live+unknown returns 204");

    let mut buf = [0u8; 16];
    let read_res = tokio::time::timeout(STEP, sock.read(&mut buf))
        .await
        .expect("socket read bound");
    assert_eq!(
        read_res.unwrap(),
        0,
        "kicked live client socket returns EOF"
    );

    let (status, _) = api_post_json(
        kernel.api_port,
        "/api/v1/clients/kickout/bulk",
        &serde_json::json!([unknown_id]),
    )
    .await;
    assert_eq!(status, 204, "bulk kick of only-unknown returns 204");

    drop(sock);
    kernel.finish().await;
}
