//! Live broker-node integration tests for `$events/client_connected`
//! `connected_at` timestamps and `$delayed/` rule republish routing.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Maximum wait for an expected MQTT packet or HTTP step.
const STEP_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum wait for the kernel process to finish startup.
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
/// Early window during which a 1-second delayed message must not arrive.
const EARLY_SILENCE_WINDOW: Duration = Duration::from_millis(400);
/// Minimum elapsed time before a 1-second delayed republish may arrive.
const MIN_ONE_SECOND_DELAY: Duration = Duration::from_millis(850);
/// Clock tolerance around recorded connect timestamps in milliseconds.
const TIMESTAMP_SLACK_MS: i64 = 1_000;
/// Short wait to confirm no unexpected message arrives.
const NO_MESSAGE_WINDOW: Duration = Duration::from_millis(300);
/// Polling interval while waiting for kernel health readiness.
const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Per-attempt timeout for the kernel `/healthz` probe.
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
/// MQTT keepalive interval (seconds) sent on test CONNECT packets.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// Maximum connections configured on the test TCP listener.
const TEST_MAX_CONNECTIONS: u32 = 100;
/// Static API key configured for the test kernel process.
const API_KEY: &str = "df27-live-test-api-key-0001";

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
    panic!("kernel binary not found: build broker-node first");
}

fn ephemeral_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("tcp probe binds")
        .local_addr()
        .expect("tcp addr")
        .port()
}

fn now_epoch_ms() -> i64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_millis();
    i64::try_from(millis).expect("epoch millis fits in i64")
}

fn unique_tag(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("df27-{name}-{}-{nanos}", std::process::id())
}

async fn boot_kernel(name: &str, extra_toml: &str) -> Kernel {
    let tag = unique_tag(name);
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
             id = \"df27-{name}\"\n\
             data_dir = \"{}\"\n\
             brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
             native = true\n\
             max_connections = {TEST_MAX_CONNECTIONS}\n\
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
             allow_anonymous = true\n\
             {extra_toml}",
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

    let child = cmd.spawn().expect("spawn kernel");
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
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(status)) = kernel.child.try_wait() {
            panic!("kernel exited early during boot: {status:?}");
        }
        let probe = tokio::time::timeout(
            HEALTH_PROBE_TIMEOUT,
            http.get(format!("{base}/healthz")).send(),
        )
        .await;
        if let Ok(Ok(res)) = probe {
            if let Ok(text) = res.text().await {
                if text.trim() == "OK"
                    && tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], mqtt_port)))
                        .await
                        .is_ok()
                {
                    return kernel;
                }
            }
        }
        tokio::time::sleep(HEALTH_POLL_INTERVAL).await;
    }
    panic!("kernel failed to boot within timeout");
}

fn push_utf8(buf: &mut Vec<u8>, text: &str) {
    let bytes = text.as_bytes();
    buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    buf.extend_from_slice(bytes);
}

fn encode_remaining_len(mut len: usize, out: &mut Vec<u8>) {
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
}

async fn mqtt_connect(port: u16, client_id: &str, username: Option<&str>) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("mqtt connect");
    let mut body = Vec::new();
    push_utf8(&mut body, "MQTT");
    body.push(0x04);
    let flags = if username.is_some() { 0x82 } else { 0x02 };
    body.push(flags);
    body.extend_from_slice(&TEST_KEEPALIVE_SECS.to_be_bytes());
    push_utf8(&mut body, client_id);
    if let Some(user) = username {
        push_utf8(&mut body, user);
    }

    let mut pkt = vec![0x10];
    encode_remaining_len(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    sock.write_all(&pkt).await.expect("write connect");

    let mut connack = [0u8; 4];
    tokio::time::timeout(STEP_TIMEOUT, sock.read_exact(&mut connack))
        .await
        .expect("connack timeout")
        .expect("read connack");
    assert_eq!(connack[0], 0x20);
    assert_eq!(connack[3], 0x00, "CONNACK must succeed for {client_id}");
    sock
}

async fn mqtt_subscribe(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    push_utf8(&mut body, filter);
    body.push(0x00);
    let mut pkt = vec![0x82];
    encode_remaining_len(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    sock.write_all(&pkt).await.expect("write subscribe");

    let mut suback = [0u8; 5];
    tokio::time::timeout(STEP_TIMEOUT, sock.read_exact(&mut suback))
        .await
        .expect("suback timeout")
        .expect("read suback");
    assert_eq!(suback[0], 0x90);
    assert_eq!(suback[4], 0x00, "SUBACK must grant QoS 0 for {filter}");
}

async fn mqtt_publish(sock: &mut tokio::net::TcpStream, topic: &str, payload: &[u8]) {
    let mut body = Vec::new();
    push_utf8(&mut body, topic);
    body.extend_from_slice(payload);
    let mut pkt = vec![0x30];
    encode_remaining_len(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    sock.write_all(&pkt).await.expect("write publish");
}

async fn read_publish_timeout(
    sock: &mut tokio::net::TcpStream,
    timeout: Duration,
) -> Option<(String, Vec<u8>)> {
    let mut head = [0u8; 1];
    tokio::time::timeout(timeout, sock.read_exact(&mut head))
        .await
        .ok()?
        .ok()?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await.ok()?;
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await.ok()?;
    if (head[0] & 0xF0) != 0x30 {
        return None;
    }
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = String::from_utf8_lossy(&body[2..2 + topic_len]).to_string();
    let payload = body[2 + topic_len..].to_vec();
    Some((topic, payload))
}

#[tokio::test]
async fn client_connected_event_exposes_connected_at_timestamp() {
    let kernel = boot_kernel("connected-at", "").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Event source schema must advertise `connected_at` on `$events/client_connected`.
    let sources: serde_json::Value = http
        .get(format!("{base}/api/v1/rules/sources"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("list rule sources")
        .error_for_status()
        .expect("sources 200")
        .json()
        .await
        .expect("sources json");
    let client_connected_fields = sources
        .as_array()
        .expect("sources array")
        .iter()
        .find(|entry| entry["name"] == "$events/client_connected")
        .expect("client_connected source present")["fields"]
        .as_array()
        .expect("fields array");
    assert!(
        client_connected_fields
            .iter()
            .any(|field| field == "connected_at"),
        "client_connected fields must include connected_at: {client_connected_fields:?}"
    );

    // Install rule matching username = 'user2' and republishing `user:${ts}`.
    let create = http
        .post(format!("{base}/api/v5/rules"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "rule-connected-at",
            "sql": "SELECT connected_at AS ts, * FROM \"$events/client_connected\" WHERE username = 'user2'",
            "actions": [{
                "function": "republish",
                "args": {
                    "topic": "out/connected",
                    "payload": "user:${ts}",
                    "qos": 0,
                    "retain": false
                }
            }],
            "enable": true
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(create.status(), reqwest::StatusCode::CREATED);

    let mut watcher = mqtt_connect(kernel.mqtt_port, "watcher-conn", Some("watcher")).await;
    mqtt_subscribe(&mut watcher, 1, "out/connected").await;

    let before_ms = now_epoch_ms();
    let mut user2 = mqtt_connect(kernel.mqtt_port, "client-user2", Some("user2")).await;
    let after_ms = now_epoch_ms();

    // Publish on an unrelated topic to drain the queued connect event.
    mqtt_publish(&mut user2, "probe/drain", b"{}").await;

    let (topic, payload) = read_publish_timeout(&mut watcher, STEP_TIMEOUT)
        .await
        .expect("watcher receives connected_at republish");
    assert_eq!(topic, "out/connected");
    let text = String::from_utf8(payload).expect("utf8 payload");
    assert_ne!(text, "user:null", "connected_at must not be null");
    let raw_ts = text
        .strip_prefix("user:")
        .unwrap_or_else(|| panic!("expected `user:<timestamp>`, got `{text}`"));
    let ts: i64 = raw_ts
        .parse()
        .unwrap_or_else(|_| panic!("expected integer epoch ms, got `{raw_ts}`"));
    assert!(
        ts >= before_ms - TIMESTAMP_SLACK_MS && ts <= after_ms + TIMESTAMP_SLACK_MS,
        "connected_at {ts} outside [{before_ms}, {after_ms}]"
    );

    // Non-matching username must not trigger the rule.
    let mut user1 = mqtt_connect(kernel.mqtt_port, "client-user1", Some("user1")).await;
    mqtt_publish(&mut user1, "probe/drain", b"{}").await;
    assert!(
        read_publish_timeout(&mut watcher, NO_MESSAGE_WINDOW)
            .await
            .is_none(),
        "user1 must not match WHERE username = 'user2'"
    );
}

#[tokio::test]
async fn rule_republish_delayed_topic_defers_delivery() {
    let kernel = boot_kernel("delayed-repub", "").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Rule republishing plain payload "delayed" to a 1-second delayed target.
    let create_delayed = http
        .post(format!("{base}/api/v5/rules"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "rule-repub-delayed",
            "sql": "SELECT payload FROM \"trigger/delayed\"",
            "actions": [{
                "function": "republish",
                "args": {
                    "topic": "$delayed/1/republish/delayed/target",
                    "payload": "delayed",
                    "qos": 0,
                    "retain": false
                }
            }],
            "enable": true
        }))
        .send()
        .await
        .expect("create delayed rule");
    assert_eq!(create_delayed.status(), reqwest::StatusCode::CREATED);

    // Rule republishing to `$delayed/0/...` delivers immediately to the inner topic.
    let create_zero = http
        .post(format!("{base}/api/v5/rules"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "rule-repub-zero",
            "sql": "SELECT payload FROM \"trigger/zero\"",
            "actions": [{
                "function": "republish",
                "args": {
                    "topic": "$delayed/0/republish/delayed/zero",
                    "payload": "immediate",
                    "qos": 0,
                    "retain": false
                }
            }],
            "enable": true
        }))
        .send()
        .await
        .expect("create zero-delay rule");
    assert_eq!(create_zero.status(), reqwest::StatusCode::CREATED);

    let mut sub = mqtt_connect(kernel.mqtt_port, "delayed-sub", None).await;
    mqtt_subscribe(&mut sub, 1, "republish/delayed/target").await;
    mqtt_subscribe(&mut sub, 2, "republish/delayed/zero").await;
    let mut pub_client = mqtt_connect(kernel.mqtt_port, "delayed-pub", None).await;

    let started = Instant::now();
    mqtt_publish(&mut pub_client, "trigger/delayed", b"go").await;

    // Must not arrive immediately.
    assert!(
        read_publish_timeout(&mut sub, EARLY_SILENCE_WINDOW)
            .await
            .is_none(),
        "delayed rule republish must not arrive before 1s interval"
    );

    // Must arrive on the inner topic after ~1 second.
    let (topic, payload) = read_publish_timeout(&mut sub, STEP_TIMEOUT)
        .await
        .expect("delayed rule republish arrives after timer");
    assert!(
        started.elapsed() >= MIN_ONE_SECOND_DELAY,
        "delayed rule republish arrived too early: {:?}",
        started.elapsed()
    );
    assert_eq!(topic, "republish/delayed/target");
    assert_eq!(payload, b"delayed");

    // Zero-second delayed republish delivers immediately on the inner topic.
    mqtt_publish(&mut pub_client, "trigger/zero", b"go").await;
    let (zero_topic, zero_payload) = read_publish_timeout(&mut sub, STEP_TIMEOUT)
        .await
        .expect("zero-delay republish arrives immediately");
    assert_eq!(zero_topic, "republish/delayed/zero");
    assert_eq!(zero_payload, b"immediate");

    // Disabling delayed publish via API routes `$delayed/` literally without deferral.
    let disable = http
        .put(format!("{base}/api/v5/mqtt/delayed"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "enable": false }))
        .send()
        .await
        .expect("disable delayed config");
    assert_eq!(disable.status(), reqwest::StatusCode::OK);

    mqtt_subscribe(&mut sub, 3, "$delayed/#").await;
    mqtt_publish(&mut pub_client, "trigger/delayed", b"go-disabled").await;
    let (lit_topic, lit_payload) = read_publish_timeout(&mut sub, STEP_TIMEOUT)
        .await
        .expect("literal topic delivered when delayed publish is disabled");
    assert_eq!(lit_topic, "$delayed/1/republish/delayed/target");
    assert_eq!(lit_payload, b"delayed");
}

#[tokio::test]
async fn rule_republish_delayed_preserves_tenant_isolation() {
    let extra_toml = "\n[[tenants.rules]]\nattribute = \"tenant\"\nexpression = \"${username}\"\n";
    let kernel = boot_kernel("delayed-tenant", extra_toml).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    for ns in ["tenant-alpha", "tenant-beta"] {
        let res = http
            .post(format!("{base}/api/v5/mt/ns/{ns}"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("create ns");
        assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);
    }

    let create = http
        .post(format!("{base}/api/v5/rules?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "rule-alpha-delayed",
            "sql": "SELECT payload FROM \"trigger/delayed\"",
            "actions": [{
                "function": "republish",
                "args": {
                    "topic": "$delayed/1/republish/delayed/target",
                    "payload": "delayed",
                    "qos": 0,
                    "retain": false
                }
            }],
            "enable": true
        }))
        .send()
        .await
        .expect("create alpha rule");
    assert_eq!(create.status(), reqwest::StatusCode::CREATED);

    let mut sub_alpha = mqtt_connect(kernel.mqtt_port, "sub-alpha", Some("tenant-alpha")).await;
    let mut sub_beta = mqtt_connect(kernel.mqtt_port, "sub-beta", Some("tenant-beta")).await;
    mqtt_subscribe(&mut sub_alpha, 1, "republish/delayed/target").await;
    mqtt_subscribe(&mut sub_beta, 1, "republish/delayed/target").await;

    let mut pub_alpha = mqtt_connect(kernel.mqtt_port, "pub-alpha", Some("tenant-alpha")).await;
    let started = Instant::now();
    mqtt_publish(&mut pub_alpha, "trigger/delayed", b"go").await;

    let (topic, payload) = read_publish_timeout(&mut sub_alpha, STEP_TIMEOUT)
        .await
        .expect("tenant-alpha receives delayed republish");
    assert!(started.elapsed() >= MIN_ONE_SECOND_DELAY);
    assert_eq!(topic, "republish/delayed/target");
    assert_eq!(payload, b"delayed");

    assert!(
        read_publish_timeout(&mut sub_beta, NO_MESSAGE_WINDOW)
            .await
            .is_none(),
        "tenant-beta must not receive tenant-alpha delayed republish"
    );
}
