//! Real-broker MQTT 5 socket + HTTP API regression tests for authz cache
//! reconcile (Behaviour 3, DF-37).
//!
//! Proves that flipping authorization policy from allow to deny via
//! POST /api/v1/config/reload, POST /api/v1/config/history/{id}/restore, or
//! POST /api/v5/data/import clears cached grants and makes the next QoS 1
//! publish on the same live connection receive PUBACK 0x87, while failed or
//! non-authorization reloads, restores, and imports preserve the cache.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(5);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "df37-authz-cache-socket-key-0001";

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

async fn boot_kernel(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let tag = format!("{name}-{attempt}");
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
                 id = \"df37-acz-{tag}\"\n\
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
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(_status)) = kernel.child.try_wait() {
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
                        return kernel;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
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

async fn read_exact_packet(
    sock: &mut tokio::net::TcpStream,
    expected_head: u8,
    timeout: Duration,
) -> Vec<u8> {
    let (head, body) = tokio::time::timeout(timeout, read_packet(sock))
        .await
        .expect("packet in time");
    assert_eq!(
        head, expected_head,
        "expected packet head 0x{:02x}",
        expected_head
    );
    body
}

async fn fetch_current_snapshot(http: &reqwest::Client, base: &str) -> serde_json::Value {
    let history_resp = http
        .get(format!("{base}/api/v1/config/history"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get config history sends")
        .error_for_status()
        .expect("get config history succeeds");
    let history: serde_json::Value = history_resp.json().await.expect("history json");
    let latest_id = history["versions"][0]["id"]
        .as_u64()
        .expect("at least one config history version exists");
    let version_resp = http
        .get(format!(
            "{base}/api/v1/config/history/{latest_id}?secrets=raw"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get config history version sends")
        .error_for_status()
        .expect("get config history version succeeds");
    let mut version: serde_json::Value = version_resp.json().await.expect("version json");
    version["snapshot"].take()
}

async fn fetch_authz_cache_len(http: &reqwest::Client, base: &str, client_id: &str) -> usize {
    let resp = http
        .get(format!(
            "{base}/api/v5/clients/{client_id}/authorization/cache"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get authz cache sends")
        .error_for_status()
        .expect("get authz cache succeeds");
    let body: serde_json::Value = resp.json().await.expect("cache json");
    body.as_array().expect("cache is a list").len()
}

async fn post_config_reload(
    http: &reqwest::Client,
    base: &str,
    snapshot: serde_json::Value,
) -> u64 {
    let resp = http
        .post(format!("{base}/api/v1/config/reload"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"snapshot": snapshot}))
        .send()
        .await
        .expect("post config reload sends")
        .error_for_status()
        .expect("post config reload succeeds");
    let body: serde_json::Value = resp.json().await.expect("reload json");
    body["version"].as_u64().expect("reload returns version id")
}

#[tokio::test]
async fn cached_allow_flips_to_puback_0x87_after_config_reload() {
    let kernel = boot_kernel("authz-cache-reload").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let mqtt_port = kernel.mqtt_port;

    // Set no_match=allow via config reload so ConfigRegistry and runtime agree,
    // and add an allow rule on authz/data.
    let mut allow_snapshot = fetch_current_snapshot(&http, &base).await;
    allow_snapshot["authz_settings"]["no_match"] = serde_json::json!("allow");
    allow_snapshot["authz_settings"]["deny_action"] = serde_json::json!("ignore");
    let status = http
        .post(format!("{base}/api/v1/config/reload"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"snapshot": allow_snapshot}))
        .send()
        .await
        .expect("post initial allow config reload sends")
        .error_for_status()
        .expect("post initial allow config reload is accepted")
        .status();
    assert_eq!(status.as_u16(), 200);

    let status = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "clientid": "*",
            "action": "publish",
            "topic": "authz/data",
            "permission": "allow"
        }))
        .send()
        .await
        .expect("post authz rule sends")
        .error_for_status()
        .expect("post authz rule is accepted")
        .status();
    assert_eq!(status.as_u16(), 201);

    // Client connects and publishes: allow -> PUBACK 0x00.
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client connects");
    sock.write_all(&encode_connect_v5("authz-cache-client"))
        .await
        .expect("client sends CONNECT");
    read_exact_packet(&mut sock, 0x20, STEP_TIMEOUT).await; // CONNACK

    sock.write_all(&encode_publish_qos1_v5("authz/data", 1, b"allowed"))
        .await
        .expect("client publishes allowed");
    let puback = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await; // PUBACK
    assert!(
        puback == vec![0x00, 0x01] || puback == vec![0x00, 0x01, 0x00],
        "allowed publish returns PUBACK 0x00, cache populated: {puback:?}"
    );

    // Cache is non-empty: GET returns entries.
    let cache_resp = http
        .get(format!(
            "{base}/api/v5/clients/authz-cache-client/authorization/cache"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get authz cache sends");
    assert_eq!(cache_resp.status().as_u16(), 200);
    let before = cache_resp
        .json::<serde_json::Value>()
        .await
        .expect("cache json");
    let before_entries = before.as_array().expect("cache is a list");
    assert!(!before_entries.is_empty(), "cache must be populated");

    // Flip policy to deny via config reload: change authz_settings no_match to deny.
    let mut snapshot = fetch_current_snapshot(&http, &base).await;
    snapshot["authz_settings"]["no_match"] = serde_json::json!("deny");
    if let Some(sources) = snapshot["authz_sources"]["sources"].as_array_mut() {
        for source in sources {
            if source["type"] == "built_in_database" {
                source["enable"] = serde_json::json!(false);
            }
        }
    }

    let status = http
        .post(format!("{base}/api/v1/config/reload"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"snapshot": snapshot}))
        .send()
        .await
        .expect("post config reload sends")
        .error_for_status()
        .expect("post config reload is accepted")
        .status();
    assert_eq!(status.as_u16(), 200, "config reload accepts deny policy");

    // Cache is empty right after reload.
    let cache_resp = http
        .get(format!(
            "{base}/api/v5/clients/authz-cache-client/authorization/cache"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get authz cache after reload sends");
    assert_eq!(cache_resp.status().as_u16(), 200);
    let after = cache_resp
        .json::<serde_json::Value>()
        .await
        .expect("cache json");
    let after_entries = after.as_array().expect("cache is a list");
    assert!(
        after_entries.is_empty(),
        "cache must be empty after reload clears it"
    );

    // Next QoS 1 publish on the same connection: PUBACK 0x87 (cache cleared, now denied).
    sock.write_all(&encode_publish_qos1_v5(
        "authz/data",
        2,
        b"denied-after-reload",
    ))
    .await
    .expect("client publishes after reload");
    let puback2 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await; // PUBACK
    assert_eq!(
        puback2,
        vec![0x00, 0x02, 0x87],
        "denied publish after reload returns PUBACK 0x87"
    );
}

#[tokio::test]
async fn non_authorization_reload_leaves_cache_intact() {
    let kernel = boot_kernel("authz-cache-unrelated").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let mqtt_port = kernel.mqtt_port;

    // Set no_match=allow via config reload so ConfigRegistry and runtime agree,
    // and add an allow rule.
    let mut allow_snapshot = fetch_current_snapshot(&http, &base).await;
    allow_snapshot["authz_settings"]["no_match"] = serde_json::json!("allow");
    allow_snapshot["authz_settings"]["deny_action"] = serde_json::json!("ignore");
    let status = http
        .post(format!("{base}/api/v1/config/reload"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"snapshot": allow_snapshot}))
        .send()
        .await
        .expect("post initial allow config reload sends")
        .error_for_status()
        .expect("post initial allow config reload is accepted")
        .status();
    assert_eq!(status.as_u16(), 200);

    let status = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "clientid": "*",
            "action": "publish",
            "topic": "authz/data",
            "permission": "allow"
        }))
        .send()
        .await
        .expect("post authz rule sends")
        .error_for_status()
        .expect("post authz rule is accepted")
        .status();
    assert_eq!(status.as_u16(), 201);

    // Client connects and publishes: allow -> PUBACK 0x00.
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client connects");
    sock.write_all(&encode_connect_v5("authz-cache-client-2"))
        .await
        .expect("client sends CONNECT");
    read_exact_packet(&mut sock, 0x20, STEP_TIMEOUT).await; // CONNACK

    sock.write_all(&encode_publish_qos1_v5("authz/data", 1, b"allowed"))
        .await
        .expect("client publishes allowed");
    let puback = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await; // PUBACK
    assert!(
        puback == vec![0x00, 0x01] || puback == vec![0x00, 0x01, 0x00],
        "allowed publish returns PUBACK 0x00: {puback:?}"
    );

    let before_cache_len = fetch_authz_cache_len(&http, &base, "authz-cache-client-2").await;
    assert!(
        before_cache_len > 0,
        "cache must be populated before unrelated reload"
    );

    // Reload with only an unrelated change (global_zone).
    let mut snapshot = fetch_current_snapshot(&http, &base).await;
    snapshot["global_zone"]["max_awaiting_rel"] = serde_json::json!(200);
    post_config_reload(&http, &base, snapshot).await;

    // Query GET /api/v5/clients/authz-cache-client-2/authorization/cache after reload.
    let after_cache_len = fetch_authz_cache_len(&http, &base, "authz-cache-client-2").await;
    assert_eq!(
        after_cache_len, before_cache_len,
        "cache entries must remain intact after unrelated reload"
    );

    // Next publish on same connection still allowed: PUBACK 0x00 (cache intact).
    sock.write_all(&encode_publish_qos1_v5("authz/data", 2, b"still-allowed"))
        .await
        .expect("client publishes after unrelated reload");
    let puback2 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await; // PUBACK
    assert!(
        puback2 == vec![0x00, 0x02] || puback2 == vec![0x00, 0x02, 0x00],
        "publish after unrelated reload still returns PUBACK 0x00, cache intact: {puback2:?}"
    );
}

#[tokio::test]
async fn cached_allow_flips_to_puback_0x87_after_history_restore() {
    let kernel = boot_kernel("authz-cache-history-restore").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let mqtt_port = kernel.mqtt_port;

    // Record a deny version in config history (no_match=deny, built_in_database disabled).
    let mut deny_snapshot = fetch_current_snapshot(&http, &base).await;
    deny_snapshot["authz_settings"]["no_match"] = serde_json::json!("deny");
    deny_snapshot["authz_settings"]["deny_action"] = serde_json::json!("ignore");
    if let Some(sources) = deny_snapshot["authz_sources"]["sources"].as_array_mut() {
        for source in sources {
            if source["type"] == "built_in_database" {
                source["enable"] = serde_json::json!(false);
            }
        }
    }
    let deny_version = post_config_reload(&http, &base, deny_snapshot).await;

    // Add an allow rule first, then record an allow version in config history
    // so restoring allow_version later changes only unrelated global_zone fields.
    let status = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "clientid": "*",
            "action": "publish",
            "topic": "authz/data",
            "permission": "allow"
        }))
        .send()
        .await
        .expect("post authz rule sends")
        .error_for_status()
        .expect("post authz rule is accepted")
        .status();
    assert_eq!(status.as_u16(), 201);

    let mut allow_snapshot = fetch_current_snapshot(&http, &base).await;
    allow_snapshot["authz_settings"]["no_match"] = serde_json::json!("allow");
    allow_snapshot["authz_settings"]["deny_action"] = serde_json::json!("ignore");
    if let Some(sources) = allow_snapshot["authz_sources"]["sources"].as_array_mut() {
        for source in sources {
            if source["type"] == "built_in_database" {
                source["enable"] = serde_json::json!(true);
            }
        }
    }
    let allow_version = post_config_reload(&http, &base, allow_snapshot).await;

    // Connect MQTT 5 client and populate allow cache entry.
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client connects");
    sock.write_all(&encode_connect_v5("authz-cache-restore-1"))
        .await
        .expect("client sends CONNECT");
    read_exact_packet(&mut sock, 0x20, STEP_TIMEOUT).await;

    sock.write_all(&encode_publish_qos1_v5("authz/data", 1, b"allowed"))
        .await
        .expect("client publishes allowed");
    let puback1 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await;
    assert!(
        puback1 == vec![0x00, 0x01] || puback1 == vec![0x00, 0x01, 0x00],
        "initial allow publish returns PUBACK 0x00: {puback1:?}"
    );
    let before_len = fetch_authz_cache_len(&http, &base, "authz-cache-restore-1").await;
    assert!(before_len > 0, "cache must be populated before restore");

    // Failed history restore (unknown version) preserves cache.
    let failed_resp = http
        .post(format!("{base}/api/v1/config/history/999999/restore"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"actor": "df37-test"}))
        .send()
        .await
        .expect("post failed history restore sends");
    assert_eq!(failed_resp.status().as_u16(), 404);
    assert_eq!(
        fetch_authz_cache_len(&http, &base, "authz-cache-restore-1").await,
        before_len,
        "failed history restore preserves cache"
    );

    // Unrelated history restore (global_zone only) preserves cache.
    let mut unrelated = fetch_current_snapshot(&http, &base).await;
    unrelated["global_zone"]["max_awaiting_rel"] = serde_json::json!(200);
    post_config_reload(&http, &base, unrelated).await;
    let status = http
        .post(format!(
            "{base}/api/v1/config/history/{allow_version}/restore"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"actor": "df37-test"}))
        .send()
        .await
        .expect("post unrelated history restore sends")
        .error_for_status()
        .expect("post unrelated history restore succeeds")
        .status();
    assert_eq!(status.as_u16(), 200);
    assert_eq!(
        fetch_authz_cache_len(&http, &base, "authz-cache-restore-1").await,
        before_len,
        "unrelated history restore preserves cache"
    );
    sock.write_all(&encode_publish_qos1_v5("authz/data", 2, b"still-allowed"))
        .await
        .expect("client publishes after unrelated restore");
    let puback2 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await;
    assert!(
        puback2 == vec![0x00, 0x02] || puback2 == vec![0x00, 0x02, 0x00],
        "publish after unrelated restore returns PUBACK 0x00: {puback2:?}"
    );

    // Authz-changing history restore (deny version) clears cache and flips publish to 0x87.
    let status = http
        .post(format!(
            "{base}/api/v1/config/history/{deny_version}/restore"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"actor": "df37-test"}))
        .send()
        .await
        .expect("post deny history restore sends")
        .error_for_status()
        .expect("post deny history restore succeeds")
        .status();
    assert_eq!(status.as_u16(), 200);
    assert_eq!(
        fetch_authz_cache_len(&http, &base, "authz-cache-restore-1").await,
        0,
        "deny history restore clears cache"
    );

    sock.write_all(&encode_publish_qos1_v5("authz/data", 3, b"denied"))
        .await
        .expect("client publishes after deny restore");
    let puback3 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await;
    assert_eq!(
        puback3,
        vec![0x00, 0x03, 0x87],
        "publish after deny history restore returns PUBACK 0x87"
    );
}

#[tokio::test]
async fn cached_allow_flips_to_puback_0x87_after_backup_import() {
    let kernel = boot_kernel("authz-cache-backup-import").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let mqtt_port = kernel.mqtt_port;

    // Export a deny backup archive (no_match=deny + explicit deny rule on authz/data).
    let mut deny_snapshot = fetch_current_snapshot(&http, &base).await;
    deny_snapshot["authz_settings"]["no_match"] = serde_json::json!("deny");
    deny_snapshot["authz_settings"]["deny_action"] = serde_json::json!("ignore");
    post_config_reload(&http, &base, deny_snapshot).await;
    let status = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "clientid": "*",
            "action": "publish",
            "topic": "authz/data",
            "permission": "deny"
        }))
        .send()
        .await
        .expect("post deny authz rule sends")
        .error_for_status()
        .expect("post deny authz rule succeeds")
        .status();
    assert_eq!(status.as_u16(), 201);
    let deny_export: serde_json::Value = http
        .post(format!("{base}/api/v5/data/export"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({}))
        .send()
        .await
        .expect("export deny backup sends")
        .error_for_status()
        .expect("export deny backup succeeds")
        .json()
        .await
        .expect("export deny json");
    let deny_filename = deny_export["filename"]
        .as_str()
        .expect("deny export filename")
        .to_string();

    // Switch to allow (clear deny rule, add allow rule, no_match=allow) and export allow backup.
    let status = http
        .delete(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("clear authz rules sends")
        .error_for_status()
        .expect("clear authz rules succeeds")
        .status();
    assert_eq!(status.as_u16(), 204);
    let status = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "clientid": "*",
            "action": "publish",
            "topic": "authz/data",
            "permission": "allow"
        }))
        .send()
        .await
        .expect("post allow authz rule sends")
        .error_for_status()
        .expect("post allow authz rule succeeds")
        .status();
    assert_eq!(status.as_u16(), 201);
    let mut allow_snapshot = fetch_current_snapshot(&http, &base).await;
    allow_snapshot["authz_settings"]["no_match"] = serde_json::json!("allow");
    allow_snapshot["authz_settings"]["deny_action"] = serde_json::json!("ignore");
    post_config_reload(&http, &base, allow_snapshot).await;
    let allow_export: serde_json::Value = http
        .post(format!("{base}/api/v5/data/export"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({}))
        .send()
        .await
        .expect("export allow backup sends")
        .error_for_status()
        .expect("export allow backup succeeds")
        .json()
        .await
        .expect("export allow json");
    let allow_filename = allow_export["filename"]
        .as_str()
        .expect("allow export filename")
        .to_string();

    // Connect MQTT 5 client and populate allow cache entry.
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client connects");
    sock.write_all(&encode_connect_v5("authz-cache-import-1"))
        .await
        .expect("client sends CONNECT");
    read_exact_packet(&mut sock, 0x20, STEP_TIMEOUT).await;

    sock.write_all(&encode_publish_qos1_v5("authz/data", 1, b"allowed"))
        .await
        .expect("client publishes allowed");
    let puback1 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await;
    assert!(
        puback1 == vec![0x00, 0x01] || puback1 == vec![0x00, 0x01, 0x00],
        "initial allow publish returns PUBACK 0x00: {puback1:?}"
    );
    let before_len = fetch_authz_cache_len(&http, &base, "authz-cache-import-1").await;
    assert!(before_len > 0, "cache must be populated before import");

    // Failed backup import (missing file) preserves cache.
    let failed_resp = http
        .post(format!("{base}/api/v5/data/import"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"filename": "df37-missing-backup.tar.gz"}))
        .send()
        .await
        .expect("post failed backup import sends");
    assert_eq!(failed_resp.status().as_u16(), 404);
    assert_eq!(
        fetch_authz_cache_len(&http, &base, "authz-cache-import-1").await,
        before_len,
        "failed backup import preserves cache"
    );

    // Unrelated backup import (global_zone differs, authz unchanged) preserves cache.
    let mut unrelated = fetch_current_snapshot(&http, &base).await;
    unrelated["global_zone"]["max_awaiting_rel"] = serde_json::json!(200);
    post_config_reload(&http, &base, unrelated).await;
    let status = http
        .post(format!("{base}/api/v5/data/import"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"filename": allow_filename}))
        .send()
        .await
        .expect("post unrelated backup import sends")
        .error_for_status()
        .expect("post unrelated backup import succeeds")
        .status();
    assert_eq!(status.as_u16(), 204);
    assert_eq!(
        fetch_authz_cache_len(&http, &base, "authz-cache-import-1").await,
        before_len,
        "unrelated backup import preserves cache"
    );
    sock.write_all(&encode_publish_qos1_v5("authz/data", 2, b"still-allowed"))
        .await
        .expect("client publishes after unrelated import");
    let puback2 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await;
    assert!(
        puback2 == vec![0x00, 0x02] || puback2 == vec![0x00, 0x02, 0x00],
        "publish after unrelated import returns PUBACK 0x00: {puback2:?}"
    );

    // Authz-changing backup import (deny backup) clears cache and flips publish to 0x87.
    let status = http
        .post(format!("{base}/api/v5/data/import"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"filename": deny_filename}))
        .send()
        .await
        .expect("post deny backup import sends")
        .error_for_status()
        .expect("post deny backup import succeeds")
        .status();
    assert_eq!(status.as_u16(), 204);
    assert_eq!(
        fetch_authz_cache_len(&http, &base, "authz-cache-import-1").await,
        0,
        "deny backup import clears cache"
    );

    sock.write_all(&encode_publish_qos1_v5("authz/data", 3, b"denied"))
        .await
        .expect("client publishes after deny import");
    let puback3 = read_exact_packet(&mut sock, 0x40, STEP_TIMEOUT).await;
    assert_eq!(
        puback3,
        vec![0x00, 0x03, 0x87],
        "publish after deny backup import returns PUBACK 0x87"
    );
}
