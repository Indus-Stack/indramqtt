//! Integration test for authorization `deny_action = "disconnect"` over an MQTT 5 socket.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(5);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "lf06-authz-socket-test-key-0001";

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

fn kernel_binary() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return PathBuf::from(built);
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR") {
        let p = PathBuf::from(target).join("debug/indramqtt");
        if p.is_file() {
            return p;
        }
    }
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
        manifest.join("../../../target/debug/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

fn ephemeral_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("tcp probe binds")
        .local_addr()
        .expect("tcp addr")
        .port()
}

fn unique_tag(name: &str) -> String {
    format!(
        "lf06-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

async fn boot_kernel(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let tag = format!("{}-{attempt}", unique_tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");

        let bl_port = ephemeral_tcp_port();
        let mqtt_port = ephemeral_tcp_port();
        let api_port = ephemeral_tcp_port();

        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"lf06-{tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
                 \n\
                 [listeners.tcp]\n\
                 bind = \"127.0.0.1:{mqtt_port}\"\n\
                 native = true\n\
                 max_connections = 100\n\
                 \n\
                 [listeners.tls]\n\
                 enabled = false\n\
                 \n\
                 [listeners.ws]\n\
                 enabled = false\n\
                 \n\
                 [listeners.wss]\n\
                 enabled = false\n\
                 \n\
                 [listeners.api]\n\
                 bind = \"127.0.0.1:{api_port}\"\n\
                 \n\
                 [logging]\n\
                 level = \"warn\"\n\
                 \n\
                 [auth]\n\
                 allow_anonymous = true\n",
                scratch.display()
            ),
        )
        .expect("write indra.toml");

        let mut cmd = tokio::process::Command::new(kernel_binary());
        cmd.arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());

        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&config_dir);
                let _ = std::fs::remove_dir_all(&scratch);
                panic!("failed to spawn kernel: {e}");
            }
        };

        let mut kernel = Kernel {
            child,
            mqtt_port,
            api_port,
            scratch,
            config_dir,
        };

        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = tokio::time::Instant::now() + BOOT_TIMEOUT;
        let mut ready = false;
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(status)) = kernel.child.try_wait() {
                tracing::warn!(
                    ?status,
                    attempt,
                    "kernel exited early during boot, retrying"
                );
                break;
            }
            let up = tokio::time::timeout(
                Duration::from_millis(500),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(text) = res.text().await {
                    if text.trim() == "OK"
                        && tokio::net::TcpStream::connect(SocketAddr::from((
                            [127, 0, 0, 1],
                            mqtt_port,
                        )))
                        .await
                        .is_ok()
                    {
                        ready = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        if ready {
            return kernel;
        }
    }
    panic!("kernel failed to boot within timeout after 3 attempts");
}

fn encode_remaining_len(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            return out;
        }
    }
}

fn encode_connect_v5(client_id: &str) -> Vec<u8> {
    let mut body = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, // MQTT 5.0
        0x02, // Clean Start
        0x00, 0x3C, // Keep Alive = 60s
        0x00, // Properties length = 0
    ];
    body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());
    let mut packet = vec![0x10];
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

fn encode_publish_qos1_v5(topic: &str, packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = (topic.len() as u16).to_be_bytes().to_vec();
    body.extend_from_slice(topic.as_bytes());
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0x00); // Properties length = 0
    body.extend_from_slice(payload);
    let mut packet = vec![0x32]; // PUBLISH, QoS 1
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head)
        .await
        .expect("read packet header");
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte)
            .await
            .expect("read remaining len");
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await.expect("read packet body");
    (head[0], body)
}

#[tokio::test]
async fn authz_deny_action_disconnect_over_socket() {
    let kernel = boot_kernel("authz-deny-disconnect").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Apply `no_match = "deny"` and `deny_action = "disconnect"` via the API.
    let settings_resp = tokio::time::timeout(
        STEP_TIMEOUT,
        http.put(format!("{base}/api/v5/authorization/settings"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "no_match": "deny",
                "deny_action": "disconnect"
            }))
            .send(),
    )
    .await
    .expect("put authz settings in time")
    .expect("put authz settings sends");
    assert_eq!(settings_resp.status(), reqwest::StatusCode::OK);

    // Add one allow rule on `other/#`, leaving `authz/data` unmatched.
    let rule_resp = tokio::time::timeout(
        STEP_TIMEOUT,
        http.post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "clientid": "*",
            "action": "publish",
            "topic": "other/#",
            "permission": "allow"
        }))
        .send(),
    )
    .await
    .expect("post authz rule in time")
    .expect("post authz rule sends");
    assert_eq!(rule_resp.status(), reqwest::StatusCode::CREATED);

    // 1. Denied publish: receives PUBACK 0x87, then DISCONNECT 0x87, then EOF.
    let mut denied_sock = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("denied client connects");
    denied_sock
        .write_all(&encode_connect_v5("authz-denied-pub"))
        .await
        .expect("denied client sends CONNECT");
    let (head, _body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut denied_sock))
        .await
        .expect("CONNACK in time");
    assert_eq!(head, 0x20, "expected CONNACK");

    let denied_pid: u16 = 0x0001;
    denied_sock
        .write_all(&encode_publish_qos1_v5("authz/data", denied_pid, b"shh"))
        .await
        .expect("denied client sends PUBLISH");

    let (puback_head, puback_body) =
        tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut denied_sock))
            .await
            .expect("PUBACK in time");
    assert_eq!(puback_head, 0x40, "expected PUBACK");
    assert_eq!(
        puback_body,
        vec![0x00, 0x01, 0x87],
        "denied QoS 1 publish must return PUBACK with reason code 0x87"
    );

    let (disc_head, disc_body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut denied_sock))
        .await
        .expect("DISCONNECT in time");
    assert_eq!(disc_head, 0xE0, "expected DISCONNECT after denied publish");
    assert_eq!(
        disc_body,
        vec![0x87],
        "DISCONNECT must carry reason code 0x87"
    );

    let mut eof_buf = [0u8; 1];
    let n = tokio::time::timeout(STEP_TIMEOUT, denied_sock.read(&mut eof_buf))
        .await
        .expect("socket close in time")
        .expect("read after DISCONNECT");
    assert_eq!(n, 0, "socket must close after DISCONNECT 0x87");

    // 2. Allowed publish: receives PUBACK 0x00 and stays connected.
    let mut allowed_sock = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("allowed client connects");
    allowed_sock
        .write_all(&encode_connect_v5("authz-allowed-pub"))
        .await
        .expect("allowed client sends CONNECT");
    let (head, _body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut allowed_sock))
        .await
        .expect("allowed CONNACK in time");
    assert_eq!(head, 0x20, "expected CONNACK for allowed client");

    let allowed_pid: u16 = 0x0002;
    allowed_sock
        .write_all(&encode_publish_qos1_v5("other/data", allowed_pid, b"hello"))
        .await
        .expect("allowed client sends PUBLISH");

    let (puback_head, puback_body) =
        tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut allowed_sock))
            .await
            .expect("allowed PUBACK in time");
    assert_eq!(puback_head, 0x40, "expected PUBACK for allowed publish");
    assert_eq!(&puback_body[..2], &allowed_pid.to_be_bytes());
    let reason = puback_body.get(2).copied().unwrap_or(0x00);
    assert_eq!(
        reason, 0x00,
        "allowed QoS 1 publish must return PUBACK reason code 0x00"
    );

    // Verify the allowed client stays connected with PINGREQ/PINGRESP.
    allowed_sock
        .write_all(&[0xC0, 0x00])
        .await
        .expect("allowed client sends PINGREQ");
    let (ping_head, ping_body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut allowed_sock))
        .await
        .expect("PINGRESP in time");
    assert_eq!(ping_head, 0xD0, "allowed client must stay connected");
    assert!(ping_body.is_empty());
}
