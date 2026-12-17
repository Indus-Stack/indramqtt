//! Rust-equivalent tests for TC-031 rows 4 and 14.
//! Row 4: an idle connected client shows zero counts on the client show API.
//! Row 14: the global subscription list keeps shared subscriptions.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Upper bound for one MQTT packet exchange on localhost. A missing
/// packet fails the test instead of hanging it.
const STEP: Duration = Duration::from_secs(10);
/// Upper bound for one kernel boot on localhost.
const BOOT: Duration = Duration::from_secs(60);
/// Management API key. Matches the `INDRA_API_KEYS` of the booted kernel.
const API_KEY: &str = "tc-031-test-key-0001";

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
            "tc-031-{name}-{}-{}-{attempt}",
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
                Duration::from_secs(2),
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
            tokio::time::sleep(Duration::from_millis(200)).await;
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

#[tokio::test]
async fn tc_031_idle_client_shows_zero_counts() {
    // Row 4: clients show <ClientId> for an idle client reports zero for
    // subscriptions, inflight, awaiting_rel and queued messages. The API
    // renders inflight_cnt, awaiting_rel_cnt, subscriptions_cnt and
    // mqueue_len from the live session.
    let kernel = boot_kernel("idle").await;
    let client_id = "tc-031-idle-client";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, client_id).await;

    let (status, body) = api_get(kernel.api_port, &format!("/api/v5/clients/{client_id}")).await;
    assert_eq!(status, 200, "client show succeeds: {body}");
    let value: serde_json::Value =
        serde_json::from_str(&body).expect("client show body parses as JSON");
    assert_eq!(value["clientid"], serde_json::json!(client_id));
    assert_eq!(
        value["inflight_cnt"],
        serde_json::json!(0),
        "idle client has no inflight messages"
    );
    assert_eq!(
        value["awaiting_rel_cnt"],
        serde_json::json!(0),
        "idle client awaits no release"
    );
    assert_eq!(
        value["subscriptions_cnt"],
        serde_json::json!(0),
        "idle client holds no subscriptions"
    );
    assert_eq!(
        value["mqueue_len"],
        serde_json::json!(0),
        "idle client has no queued messages"
    );

    drop(sock);
    kernel.finish().await;
}

#[tokio::test]
async fn tc_031_subscription_list_keeps_shared_subscription() {
    // Row 14: subscriptions list keeps shared subscriptions, e.g.
    // $share/group/topic. The session mirror stores a shared subscription
    // under its full filter, so the global list renders it.
    let kernel = boot_kernel("shared").await;
    let client_id = "tc-031-shared-client";
    let filter = "$share/group/tc-031-topic";

    let mut sock = dial(kernel.mqtt_port).await;
    connect_client(&mut sock, client_id).await;

    send(&mut sock, &subscribe(1, &[(filter, 0)])).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "SUBACK grants the shared subscription");

    let (status, body) = api_get(kernel.api_port, "/api/v5/subscriptions").await;
    assert_eq!(status, 200, "subscription list succeeds: {body}");
    let rows: serde_json::Value =
        serde_json::from_str(&body).expect("subscription list parses as JSON");
    let rows = rows.as_array().expect("subscription list is an array");
    assert!(
        rows.iter()
            .any(|row| row["topic"].as_str().unwrap_or("") == filter),
        "shared subscription {filter} appears in the list: {rows:?}"
    );

    drop(sock);
    kernel.finish().await;
}
