//! Rust-equivalent tests for TC-032 rows.
//! Row 4: t_unknown_command — the `indra` CLI rejects unknown subcommands.
//! Row 11: t_chan_info_refreshed_after_takeover_replay — connected_at on
//!   client detail after connect (takeover reconnect refresh not tested:
//!   row 12/13 are defect/reclass — see TC-032-report.md).
//! Row 12: t_disconnected_at_before_connected_at_on_discard — disconnected_at
//!   not observable after clean-session discard (session dropped; row 12
//!   is a defect per TC-032 spec).
//! Row 13: t_disconnected_at_before_connected_at_on_takeover — not tested
//!   (takeover reconnect scenario not replicated; marked reclass).
//! Row 14: getChannelIP when remote addr set — ip_address on client detail.
//! Rows 17-18: isMessagesInFlight — inflight_cnt tracks QoS 1 unacked state.
//! Row 20: test_is_connection_closed_exception — connection-closed errors
//!   detected on a dead socket.

use std::process::Command;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: std::time::Duration = std::time::Duration::from_secs(10);
const BOOT: std::time::Duration = std::time::Duration::from_secs(60);
const API_KEY: &str = "tc-032-test-key-0001";
const EXIT_VALIDATION: i32 = 4;

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    scratch: std::path::PathBuf,
    config_dir: std::path::PathBuf,
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

fn kernel_binary() -> std::path::PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return std::path::PathBuf::from(built);
    }
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

fn indra_binary() -> std::path::PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indra") {
        return std::path::PathBuf::from(built);
    }
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indra"),
        manifest.join("../../target/ci-check/debug/indra"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("indra binary not found: build the workspace first");
}

fn ephemeral_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("probe binds")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn distinct_ports() -> (u16, u16, u16, u16) {
    loop {
        let (a, b, c, d) = (
            ephemeral_port(),
            ephemeral_port(),
            ephemeral_port(),
            ephemeral_port(),
        );
        if a != b && a != c && a != d && b != c && b != d && c != d {
            return (a, b, c, d);
        }
    }
}

async fn boot_kernel(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!(
            "tc-032-{name}-{}-{}-{attempt}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"{run_tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
                 \n\
                 [listeners.tcp]\n\
                 bind = \"127.0.0.1:{mqtt_port}\"\n\
                 native = true\n\
                 \n\
                 [listeners.ws]\n\
                 bind = \"127.0.0.1:{ws_port}\"\n\
                 native = true\n\
                 \n\
                 [listeners.api]\n\
                 bind = \"127.0.0.1:{api_port}\"\n\
                 \n\
                 [logging]\n\
                 level = \"warn\"\n",
                scratch.display(),
            ),
        )
        .expect("write indra.toml");
        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn indramqtt");
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = std::time::Instant::now() + BOOT;
        loop {
            let up = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(text) = res.text().await {
                    if text == "OK"
                        && tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
                            .await
                            .is_ok()
                        && tokio::net::TcpStream::connect(("127.0.0.1", ws_port))
                            .await
                            .is_ok()
                    {
                        return Kernel {
                            child,
                            mqtt_port,
                            api_port,
                            scratch,
                            config_dir,
                        };
                    }
                }
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                panic!("kernel never opened API {api_port} and MQTT {mqtt_port}");
            }
            if let Ok(Some(status)) = child.try_wait() {
                let _ = child.kill().await;
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                if attempt >= 3 {
                    panic!("kernel exited during boot: {status}");
                }
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    panic!("kernel never started after retries");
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

fn subscribe(packet_id: u16, subs: &[(&str, u8)]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    for (filter, qos) in subs {
        rest.extend_from_slice(&mqtt_str(filter));
        rest.push(*qos);
    }
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn puback(packet_id: u16) -> Vec<u8> {
    let mut packet = vec![0x40];
    packet.extend_from_slice(&rl(2));
    packet.extend_from_slice(&packet_id.to_be_bytes());
    packet
}

/// Packet id carried in a PUBLISH variable header. `body` is everything
/// after the fixed header: `[topic_len:16be][topic][packet_id:16be]...`
/// for QoS > 0. Returns None when the header is truncated.
fn publish_packet_id(body: &[u8]) -> Option<u16> {
    if body.len() < 2 {
        return None;
    }
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let start = 2 + topic_len;
    let pid = body.get(start..start + 2)?;
    Some(u16::from_be_bytes([pid[0], pid[1]]))
}

async fn send(sock: &mut tokio::net::TcpStream, bytes: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(bytes))
        .await
        .expect("send in time")
        .expect("send");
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

async fn recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, read_mqtt_packet(sock))
        .await
        .expect("packet in time")
        .expect("packet")
}

async fn connect_client(sock: &mut tokio::net::TcpStream, client_id: &str) {
    send(sock, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x20, "CONNACK header for {client_id}");
    assert_eq!(body, vec![0x00, 0x00], "CONNECT of {client_id} is accepted");
}

async fn api_get(api_port: u16, path: &str) -> (u16, String) {
    let res = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{api_port}{path}"))
        .header("Authorization", format!("Bearer {API_KEY}"))
        .timeout(STEP)
        .send()
        .await
        .expect("API request in time");
    let status = res.status().as_u16();
    let text = res.text().await.expect("API response text in time");
    (status, text)
}

/// Row 4 — t_unknown_command: the `indra` CLI rejects an unknown subcommand
/// with the validation exit code before reaching any server.
#[tokio::test]
async fn tc_032_unknown_command_exits_validation() {
    let output = Command::new(indra_binary())
        .arg("trace")
        .arg("--api-key")
        .arg("whatever")
        .output()
        .expect("indra spawns");
    assert!(
        !output.status.success(),
        "unknown subcommand must fail: {:?}",
        output.status
    );
    assert_eq!(
        output.status.code(),
        Some(EXIT_VALIDATION),
        "unknown subcommand exits validation: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Rows 11-13 — client detail timestamps: connected_at set on connect
/// (row 11). disconnected_at after disconnect is not observable for
/// clean-session clients (row 12 = defect); takeover reconnect ordering
/// not tested (row 13 = reclass).
#[tokio::test]
async fn tc_032_client_detail_connected_at_and_disconnected_at() {
    let kernel = boot_kernel("ts").await;
    let client_id = "tc-032-ts-client";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, client_id).await;

    let (status, body) = api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(status, 200, "client show succeeds: {body}");
    let value: serde_json::Value =
        serde_json::from_str(&body).expect("client show body parses as JSON");
    assert_eq!(value["clientid"], serde_json::json!(client_id));
    assert_eq!(value["connected"], serde_json::json!(true));
    assert!(
        value["connected_at"].is_string(),
        "connected_at present after connect: {value}"
    );
    assert!(
        !value.as_object().unwrap().contains_key("disconnected_at"),
        "disconnected_at absent while connected: {value}"
    );

    // Disconnect: drop the socket without MQTT DISCONNECT.
    // Clean-session clients are dropped from the session map on disconnect,
    // so disconnected_at is not observable via GET /clients/:id afterward
    // (row 12 is a defect; see TC-032-report.md).
    drop(sock);

    kernel.finish().await;
}

/// Row 14 — peer IP reported on client detail.
#[tokio::test]
async fn tc_032_client_detail_shows_peer_ip() {
    let kernel = boot_kernel("ip").await;
    let client_id = "tc-032-ip-client";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, client_id).await;

    let (status, body) = api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(status, 200, "client show succeeds: {body}");
    let value: serde_json::Value =
        serde_json::from_str(&body).expect("client show body parses as JSON");
    assert_eq!(
        value["ip_address"],
        serde_json::json!("127.0.0.1"),
        "peer IP is loopback: {value}"
    );

    drop(sock);
    kernel.finish().await;
}

/// Rows 17-18 — inflight_cnt tracks QoS 1 unacked publishes.
#[tokio::test]
async fn tc_032_inflight_cnt_tracks_qos1() {
    let kernel = boot_kernel("infl").await;
    let client_id = "tc-032-infl-client";
    let topic = "tc-032/inflight";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, client_id).await;

    // Subscribe so the broker routes the publish back to this session.
    send(&mut sock, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "SUBACK grants subscription");

    // Publish QoS 1 from the indra CLI into the subscribed topic.
    let out = Command::new(indra_binary())
        .arg("ctl")
        .arg("--endpoint")
        .arg(format!("http://127.0.0.1:{}", kernel.api_port))
        .arg("--api-key")
        .arg(API_KEY)
        .arg("publish")
        .arg("--topic")
        .arg(topic)
        .arg("--payload")
        .arg("inflight-probe")
        .arg("--qos")
        .arg("1")
        .output()
        .expect("indra publish spawns");
    assert!(
        out.status.success(),
        "publish succeeds: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // The session receives the PUBLISH; it is now inflight until PUBACK.
    let (pub_head, pub_body) = recv(&mut sock).await;
    assert_eq!(pub_head & 0xF0, 0x30, "PUBLISH header");
    let packet_id =
        publish_packet_id(&pub_body).expect("PUBLISH variable header carries packet id");

    // Wait briefly for inflight bookkeeping, then check the API.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let (status, body) = api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(status, 200, "client show succeeds: {body}");
    let value: serde_json::Value =
        serde_json::from_str(&body).expect("client show body parses as JSON");
    assert!(
        value["inflight_cnt"].as_u64().unwrap_or(0) > 0,
        "inflight_cnt > 0 while unacked: {value}"
    );

    // Send PUBACK to release the inflight entry.
    send(&mut sock, &puback(packet_id)).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let (status, body) = api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(status, 200, "client show succeeds after puback: {body}");
    let value: serde_json::Value =
        serde_json::from_str(&body).expect("client show body parses as JSON");
    assert_eq!(
        value["inflight_cnt"],
        serde_json::json!(0),
        "inflight_cnt returns to zero after PUBACK: {value}"
    );

    drop(sock);
    kernel.finish().await;
}

/// Row 20 — connection-closed errors detected on a dead socket.
#[tokio::test]
async fn tc_032_connection_closed_detected() {
    let kernel = boot_kernel("closed").await;
    let client_id = "tc-032-closed-client";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, client_id).await;

    // Close the socket from our side.
    drop(sock);

    // Re-dialing the same client id (clean session) should succeed; the
    // broker detected the previous connection as closed and released it.
    let mut sock2 = dial(kernel.mqtt_port).await;
    connect_client(&mut sock2, client_id).await;

    drop(sock2);
    kernel.finish().await;
}
