//! Shared helpers for Docker-backed Core 12 connector E2E tests.

#[path = "../common/mod.rs"]
pub mod common;

use std::net::IpAddr;
use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const API_KEY: &str = "cn-docker-e2e-test-key";
pub const MESSAGE_COUNT: usize = 20;
pub const READY_TIMEOUT: Duration = Duration::from_secs(90);
pub const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Host where Docker container ports are reachable (defaults to `127.0.0.1`).
pub fn target_host() -> String {
    std::env::var("E2E_TARGET_HOST").unwrap_or_else(|_| "127.0.0.1".to_string())
}

/// Port override for a connector container, falling back to the ticket default.
pub fn target_port(env_var: &str, default_port: u16) -> u16 {
    std::env::var(env_var)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default_port)
}

/// Returns `true` when tests should reuse externally managed containers.
pub fn external_containers() -> bool {
    matches!(
        std::env::var("E2E_EXTERNAL_CONTAINERS").as_deref(),
        Ok("1") | Ok("true")
    )
}

/// RAII guard that removes a Docker container when dropped (even on panic).
pub struct DockerGuard {
    name: String,
    active: bool,
}

impl DockerGuard {
    /// Starts a pinned Docker container unless `E2E_EXTERNAL_CONTAINERS=1`.
    /// Panics if `docker` fails or the image uses `:latest`.
    pub fn start(name: &str, image: &str, args: &[&str]) -> Self {
        Self::start_with_cmd(name, image, args, &[])
    }

    /// Starts a pinned Docker container with explicit command arguments placed
    /// after `image` (so Docker does not treat the command as the image name).
    pub fn start_with_cmd(
        name: &str,
        image: &str,
        docker_args: &[&str],
        cmd_args: &[&str],
    ) -> Self {
        assert!(
            !image.ends_with(":latest"),
            "pinned image tag required, got {image}"
        );
        if external_containers() {
            return Self {
                name: name.to_string(),
                active: false,
            };
        }
        // Clean up any stale container with the same name first.
        let _ = Command::new("docker").args(["rm", "-f", name]).output();
        let mut cmd = Command::new("docker");
        cmd.args(["run", "-d", "--name", name])
            .args(docker_args)
            .arg(image)
            .args(cmd_args);
        let out = cmd
            .output()
            .unwrap_or_else(|e| panic!("failed to invoke docker for {name}: {e}"));
        assert!(
            out.status.success(),
            "docker run {name} ({image}) failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Self {
            name: name.to_string(),
            active: true,
        }
    }
}

impl Drop for DockerGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = Command::new("docker")
                .args(["rm", "-f", &self.name])
                .output();
        }
    }
}

/// Waits until a TCP port accepts connections.
pub async fn wait_for_tcp(host: &str, port: u16, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if TcpStream::connect((host, port)).await.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for TCP {host}:{port}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Starts a real `broker-node` process and configures SSRF allowlist strictly
/// for `target_host()` (keeping all other private/link-local addresses blocked).
pub async fn start_broker(id: &str) -> (common::TestBroker, reqwest::Client) {
    let broker = common::BrokerBuilder::new()
        .config_toml(format!(
            "[node]\n\
             id = \"{id}\"\n\
             data_dir = \"{{DATA_DIR}}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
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
             bind = \"127.0.0.1:0\"\n"
        ))
        .allow_anonymous()
        .api_key(API_KEY)
        .env("NO_COLOR", "1")
        .boot_timeout(Duration::from_secs(60))
        .start();

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .expect("build reqwest client");

    let host = target_host();
    let cidr = match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => format!("{v4}/32"),
        Ok(IpAddr::V6(v6)) => format!("{v6}/128"),
        Err(_) => "127.0.0.1/32".to_string(),
    };
    let (st, body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::PUT,
        "/api/v1/rule_engine",
        Some(json!({ "ssrf": { "allow_cidrs": [cidr] } })),
    )
    .await;
    assert_eq!(st, 200, "PUT /api/v1/rule_engine failed: {body}");

    (broker, client)
}

/// Sends an authenticated management API request to the broker.
pub async fn api_request(
    client: &reqwest::Client,
    api_port: u16,
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let url = format!("http://127.0.0.1:{api_port}{path}");
    let mut req = client
        .request(method, &url)
        .header("Authorization", format!("Bearer {API_KEY}"));
    if let Some(payload) = body {
        req = req.json(&payload);
    }
    let resp = req.send().await.expect("api request failed");
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let json = if text.trim().is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }))
    };
    (status, json)
}

/// Creates a connector via `POST /api/v1/connectors` and returns the JSON response.
pub async fn create_connector(client: &reqwest::Client, api_port: u16, body: Value) -> Value {
    let (st, resp) = api_request(
        client,
        api_port,
        reqwest::Method::POST,
        "/api/v1/connectors",
        Some(body),
    )
    .await;
    assert_eq!(st, 201, "POST /api/v1/connectors failed ({st}): {resp}");
    resp
}

/// Probes a connector via `POST /api/v1/connectors_probe`.
pub async fn probe_connector(client: &reqwest::Client, api_port: u16, body: Value) -> (u16, Value) {
    api_request(
        client,
        api_port,
        reqwest::Method::POST,
        "/api/v1/connectors_probe",
        Some(body),
    )
    .await
}

/// Creates an action via `POST /api/v1/actions` and returns its `id`.
pub async fn create_action(client: &reqwest::Client, api_port: u16, body: Value) -> String {
    let (st, resp) = api_request(
        client,
        api_port,
        reqwest::Method::POST,
        "/api/v1/actions",
        Some(body),
    )
    .await;
    assert_eq!(st, 201, "POST /api/v1/actions failed ({st}): {resp}");
    resp["id"].as_str().expect("action id").to_string()
}

/// Creates a rule via `POST /api/v1/rules` and returns its `id`.
pub async fn create_rule(
    client: &reqwest::Client,
    api_port: u16,
    name: &str,
    sql: &str,
    action_id: &str,
) -> String {
    let (st, resp) = api_request(
        client,
        api_port,
        reqwest::Method::POST,
        "/api/v1/rules",
        Some(json!({
            "name": name,
            "sql": sql,
            "actions": [action_id],
        })),
    )
    .await;
    assert_eq!(st, 201, "POST /api/v1/rules failed ({st}): {resp}");
    resp["id"].as_str().expect("rule id").to_string()
}

/// Generates 20 deterministic telemetry messages with numeric `temp: 20.5`
/// and apostrophe text `note` (including a SQL-injection-shaped sample on index 0).
pub fn telemetry_messages(topic_prefix: &str) -> Vec<(String, Vec<u8>)> {
    (0..MESSAGE_COUNT)
        .map(|i| {
            let note = if i == 0 {
                "O'Reilly'; DROP TABLE telemetry; --".to_string()
            } else {
                format!("O'Reilly sensor {i}")
            };
            let payload = json!({
                "seq": i,
                "temp": 20.5,
                "note": note,
            });
            (
                format!("{topic_prefix}/{i}"),
                serde_json::to_vec(&payload).expect("serialize payload"),
            )
        })
        .collect()
}

/// Minimal MQTT 3.1.1 QoS 1 publisher over a real TCP socket.
pub async fn mqtt_publish_qos1_batch(port: u16, client_id: &str, messages: &[(String, Vec<u8>)]) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect mqtt tcp");

    let mut var_header = Vec::new();
    var_header.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3c]);
    let cid_bytes = client_id.as_bytes();
    var_header.extend_from_slice(&(cid_bytes.len() as u16).to_be_bytes());
    var_header.extend_from_slice(cid_bytes);
    let mut pkt = vec![0x10];
    encode_remaining_len(&mut pkt, var_header.len());
    pkt.extend_from_slice(&var_header);
    stream.write_all(&pkt).await.expect("write CONNECT");

    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack).await.expect("read CONNACK");
    assert_eq!(connack[0], 0x20, "expected CONNACK");
    assert_eq!(connack[3], 0x00, "expected CONNACK rc=0");

    for (idx, (topic, payload)) in messages.iter().enumerate() {
        let packet_id = (idx + 1) as u16;
        let tbytes = topic.as_bytes();
        let mut body = Vec::with_capacity(2 + tbytes.len() + 2 + payload.len());
        body.extend_from_slice(&(tbytes.len() as u16).to_be_bytes());
        body.extend_from_slice(tbytes);
        body.extend_from_slice(&packet_id.to_be_bytes());
        body.extend_from_slice(payload);
        let mut pub_pkt = vec![0x32];
        encode_remaining_len(&mut pub_pkt, body.len());
        pub_pkt.extend_from_slice(&body);
        stream.write_all(&pub_pkt).await.expect("write PUBLISH");

        let mut puback = [0u8; 4];
        stream.read_exact(&mut puback).await.expect("read PUBACK");
        assert_eq!(puback[0], 0x40, "expected PUBACK");
        assert_eq!(u16::from_be_bytes([puback[2], puback[3]]), packet_id);
    }

    let _ = stream.write_all(&[0xe0, 0x00]).await;
}

fn encode_remaining_len(out: &mut Vec<u8>, mut len: usize) {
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

/// Returns an unreachable local port for probe failure tests without pre-binding port 0.
pub async fn closed_port() -> u16 {
    1
}

/// Queries the broker for an action's status/reason and metrics for timeout diagnostics.
pub async fn action_diagnostics(
    client: &reqwest::Client,
    api_port: u16,
    action_id: &str,
) -> String {
    let encoded_id = action_id.replace('/', "%2F");
    let (st, action) = api_request(
        client,
        api_port,
        reqwest::Method::GET,
        &format!("/api/v1/actions/{encoded_id}"),
        None,
    )
    .await;
    let status = action.get("status").cloned().unwrap_or(Value::Null);
    let reason = action.get("status_reason").cloned().unwrap_or(Value::Null);
    let (mst, metrics) = api_request(
        client,
        api_port,
        reqwest::Method::GET,
        &format!("/api/v1/actions/{encoded_id}/metrics"),
        None,
    )
    .await;
    format!(
        "action_http={st} status={status} status_reason={reason} metrics_http={mst} metrics={metrics}"
    )
}

/// Polls `check` until it returns `(true, _)` or `timeout` elapses, printing
/// the last observed count/state, action status/reason, and action metrics on timeout.
pub async fn wait_until_action<F, Fut>(
    desc: &str,
    timeout: Duration,
    client: &reqwest::Client,
    api_port: u16,
    action_id: &str,
    mut check: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (bool, String)>,
{
    let deadline = Instant::now() + timeout;
    loop {
        let (done, detail) = check().await;
        if done {
            return;
        }
        if Instant::now() >= deadline {
            let diag = action_diagnostics(client, api_port, action_id).await;
            panic!("timed out waiting for {desc}; last_state={detail}; {diag}");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Polls `check` until it returns `true` or `timeout` elapses.
pub async fn wait_until<F, Fut>(desc: &str, timeout: Duration, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if check().await {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {desc}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
