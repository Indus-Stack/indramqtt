//! Integration tests for ACL wildcard topic matching over MQTT 5.0 TCP sockets.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Bound per-packet waits so hung brokers fail fast.
const STEP_TIMEOUT: Duration = Duration::from_secs(5);
// Bound CLI subprocess waits while tolerating parallel test load.
const CLI_TIMEOUT: Duration = Duration::from_secs(20);
// Bound kernel startup so failed boots do not stall the suite.
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
// Loopback operator API key for `indra ctl` requests.
const API_KEY: &str = "tr050-acl-wildcards-key-0001";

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

fn find_binary(built_env: Option<&'static str>, name: &str) -> PathBuf {
    if let Some(built) = built_env {
        return PathBuf::from(built);
    }
    let exe = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_string()
    };
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target).join("debug").join(&exe);
        if candidate.is_file() {
            return candidate;
        }
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join(format!("../../target/debug/{exe}")),
        manifest.join(format!("../../target/ci-check/debug/{exe}")),
        manifest.join(format!("../../../target/debug/{exe}")),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("binary {name} not found: build the workspace first");
}

fn kernel_binary() -> PathBuf {
    find_binary(option_env!("CARGO_BIN_EXE_indramqtt"), "indramqtt")
}

fn ctl_binary() -> PathBuf {
    find_binary(option_env!("CARGO_BIN_EXE_indra"), "indra")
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
        "tr050-{name}-{}-{}",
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
                 id = \"{tag}\"\n\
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
            if let Ok(Some(_)) = kernel.child.try_wait() {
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

async fn create_acl_rule(
    api_port: u16,
    client_pattern: &str,
    action: &str,
    topic_pattern: &str,
    allow: bool,
) {
    let mut cmd = tokio::process::Command::new(ctl_binary());
    cmd.arg("ctl")
        .arg("--endpoint")
        .arg(format!("http://127.0.0.1:{api_port}"))
        .arg("--api-key")
        .arg(API_KEY)
        .arg("--timeout")
        .arg(CLI_TIMEOUT.as_secs().to_string())
        .arg("acls")
        .arg("create")
        .arg("--client-pattern")
        .arg(client_pattern)
        .arg("--action")
        .arg(action)
        .arg("--topic-pattern")
        .arg(topic_pattern);
    if allow {
        cmd.arg("--allow");
    }

    let output = tokio::time::timeout(CLI_TIMEOUT, cmd.output())
        .await
        .expect("indra ctl acls create finishes within timeout")
        .expect("indra ctl acls create executes");
    assert!(
        output.status.success(),
        "indra ctl acls create failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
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

fn encode_subscribe_v5(packet_id: u16, filter: &str, max_qos: u8) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    body.push(0x00); // Properties length = 0
    body.extend_from_slice(&(filter.len() as u16).to_be_bytes());
    body.extend_from_slice(filter.as_bytes());
    body.push(max_qos);
    let mut packet = vec![0x82]; // SUBSCRIBE
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

fn decode_vbi(bytes: &[u8]) -> (usize, usize) {
    let mut multiplier = 1usize;
    let mut value = 0usize;
    for (idx, &byte) in bytes.iter().enumerate() {
        value += ((byte & 0x7F) as usize) * multiplier;
        if byte & 0x80 == 0 {
            return (value, idx + 1);
        }
        multiplier *= 128;
    }
    panic!("unterminated variable byte integer");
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

async fn connect_v5_client(mqtt_port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("mqtt client connects");
    sock.write_all(&encode_connect_v5(client_id))
        .await
        .expect("mqtt client sends CONNECT");
    let (head, body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut sock))
        .await
        .expect("CONNACK arrives within timeout");
    assert_eq!(head, 0x20, "expected CONNACK");
    assert!(body.len() >= 2, "CONNACK body must carry reason code");
    assert_eq!(body[1], 0x00, "CONNACK must succeed with reason code 0x00");
    sock
}

async fn assert_publish_puback(
    sock: &mut tokio::net::TcpStream,
    packet_id: u16,
    topic: &str,
    expected_reason: u8,
) {
    sock.write_all(&encode_publish_qos1_v5(topic, packet_id, b"payload"))
        .await
        .expect("mqtt client sends PUBLISH");
    let (puback_head, puback_body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(sock))
        .await
        .expect("PUBACK arrives within timeout");
    assert_eq!(puback_head, 0x40, "expected PUBACK for topic {topic}");
    assert!(
        puback_body.len() >= 2,
        "PUBACK must include packet id for topic {topic}"
    );
    assert_eq!(
        &puback_body[..2],
        &packet_id.to_be_bytes(),
        "PUBACK packet id mismatch for topic {topic}"
    );
    let reason = puback_body.get(2).copied().unwrap_or(0x00);
    assert_eq!(
        reason, expected_reason,
        "PUBACK reason code mismatch for topic {topic}"
    );
}

async fn assert_subscribe_suback(
    sock: &mut tokio::net::TcpStream,
    packet_id: u16,
    filter: &str,
    max_qos: u8,
    expected_reason: u8,
) {
    sock.write_all(&encode_subscribe_v5(packet_id, filter, max_qos))
        .await
        .expect("mqtt client sends SUBSCRIBE");
    let (suback_head, suback_body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(sock))
        .await
        .expect("SUBACK arrives within timeout");
    assert_eq!(suback_head, 0x90, "expected SUBACK for filter {filter}");
    assert!(
        suback_body.len() >= 4,
        "SUBACK must include packet id, properties length, and reason code for filter {filter}"
    );
    assert_eq!(
        &suback_body[..2],
        &packet_id.to_be_bytes(),
        "SUBACK packet id mismatch for filter {filter}"
    );
    let (props_len, props_len_bytes) = decode_vbi(&suback_body[2..]);
    let reason_idx = 2 + props_len_bytes + props_len;
    assert!(
        reason_idx < suback_body.len(),
        "SUBACK missing reason code for filter {filter}"
    );
    assert_eq!(
        suback_body[reason_idx], expected_reason,
        "SUBACK reason code mismatch for filter {filter}"
    );
}

#[tokio::test]
async fn tr_050_publish_plus_wildcard() {
    let kernel = boot_kernel("pub-plus").await;
    create_acl_rule(
        kernel.api_port,
        "*",
        "publish",
        "sensors/+/temperature",
        true,
    )
    .await;
    create_acl_rule(kernel.api_port, "*", "all", "#", false).await;

    let mut sock = connect_v5_client(kernel.mqtt_port, "tr050-plus-pub").await;
    let cases = [
        ("sensors/room1/temperature", 0x00u8),
        ("sensors/kitchen/temperature", 0x00u8),
        ("sensors/room1/humidity", 0x87u8),
        ("sensors/temperature", 0x87u8),
        ("sensors/room1/floor2/temperature", 0x87u8),
        ("other/room1/temperature", 0x87u8),
    ];
    for (idx, (topic, expected)) in cases.iter().enumerate() {
        assert_publish_puback(&mut sock, (idx + 1) as u16, topic, *expected).await;
    }
}

#[tokio::test]
async fn tr_050_publish_leading_plus_wildcard() {
    let kernel = boot_kernel("pub-lead-plus").await;
    create_acl_rule(kernel.api_port, "*", "publish", "+/+/status", true).await;
    create_acl_rule(kernel.api_port, "*", "all", "#", false).await;

    let mut sock = connect_v5_client(kernel.mqtt_port, "tr050-lead-plus-pub").await;
    let cases = [
        ("site1/dev1/status", 0x00u8),
        ("site2/gateway/status", 0x00u8),
        ("site1/status", 0x87u8),
        ("site1/dev1/sub/status", 0x87u8),
        ("site1/dev1/metrics", 0x87u8),
        ("$SYS/broker/status", 0x87u8),
    ];
    for (idx, (topic, expected)) in cases.iter().enumerate() {
        assert_publish_puback(&mut sock, (idx + 1) as u16, topic, *expected).await;
    }
}

#[tokio::test]
async fn tr_050_subscribe_plus_wildcard() {
    let kernel = boot_kernel("sub-plus").await;
    create_acl_rule(kernel.api_port, "*", "subscribe", "sensors/+/temp", true).await;
    create_acl_rule(kernel.api_port, "*", "all", "#", false).await;

    let mut sock = connect_v5_client(kernel.mqtt_port, "tr050-plus-sub").await;
    let cases = [
        ("sensors/room1/temp", 0x01u8, 0x01u8),
        ("sensors/+/temp", 0x00u8, 0x00u8),
        ("sensors/room1/humidity", 0x00u8, 0x87u8),
        ("sensors/temp", 0x00u8, 0x87u8),
        ("sensors/#", 0x00u8, 0x87u8),
    ];
    for (idx, (filter, max_qos, expected)) in cases.iter().enumerate() {
        assert_subscribe_suback(&mut sock, (idx + 1) as u16, filter, *max_qos, *expected).await;
    }
}

#[tokio::test]
async fn tr_050_subscribe_leading_plus_wildcard() {
    let kernel = boot_kernel("sub-lead-plus").await;
    create_acl_rule(kernel.api_port, "*", "subscribe", "+/+/events", true).await;
    create_acl_rule(kernel.api_port, "*", "all", "#", false).await;

    let mut sock = connect_v5_client(kernel.mqtt_port, "tr050-lead-plus-sub").await;
    let cases = [
        ("site1/dev1/events", 0x00u8, 0x00u8),
        ("+/+/events", 0x01u8, 0x01u8),
        ("site1/+/events", 0x00u8, 0x00u8),
        ("site1/events", 0x00u8, 0x87u8),
        ("site1/dev1/alerts", 0x00u8, 0x87u8),
        ("$SYS/broker/events", 0x00u8, 0x87u8),
    ];
    for (idx, (filter, max_qos, expected)) in cases.iter().enumerate() {
        assert_subscribe_suback(&mut sock, (idx + 1) as u16, filter, *max_qos, *expected).await;
    }
}
