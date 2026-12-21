//! DF-41: refuse a boot with no MQTT listener, and keep reserved tenant
//! namespaces out of CONNECT and the managed-namespace API.
//!
//! Three independent surfaces: the boot refusal runs the real binary and
//! checks it stops before the control planes bind, the namespace API runs
//! the management router in-process, and the CONNECT refusals run a live
//! kernel over real MQTT sockets.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_rules::{BackpressurePolicy, RuleEngine};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const BOOT: Duration = Duration::from_secs(60);
const API_KEY: &str = "df41-empty-listeners-test-key";

/// The four reserved tenant namespaces, each refused in both ASCII casings.
const RESERVED: [&str; 8] = [
    "global",
    "undefined",
    "null",
    "none",
    "GLOBAL",
    "UNDEFINED",
    "NULL",
    "NONE",
];

fn kernel_binary() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return PathBuf::from(built);
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target).join("debug/indramqtt");
        if candidate.is_file() {
            return candidate;
        }
    }
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
        manifest.join("../target/debug/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("probe binds")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn unique_tag(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("df41-{name}-{}-{nanos}", std::process::id())
}

fn encode_rl(mut len: usize) -> Vec<u8> {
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

fn mqtt_str(value: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + value.len());
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    out
}

fn frame_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    out.extend_from_slice(&encode_rl(body.len()));
    out.extend_from_slice(body);
    out
}

/// One CONNECT packet for protocol level 3, 4 or 5 with an optional
/// username. Level 5 carries the mandatory empty property length.
fn connect_packet(level: u8, client_id: &str, username: Option<&str>) -> Vec<u8> {
    let mut body = Vec::new();
    if level == 3 {
        body.extend_from_slice(&[0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p']);
    } else {
        body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T']);
    }
    body.push(level);
    body.push(if username.is_some() { 0x82 } else { 0x02 });
    body.extend_from_slice(&60u16.to_be_bytes());
    if level == 5 {
        body.push(0x00);
    }
    body.extend_from_slice(&mqtt_str(client_id));
    if let Some(user) = username {
        body.extend_from_slice(&mqtt_str(user));
    }
    frame_packet(0x10, &body)
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut mult = 1usize;
    let mut rem = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await?;
        rem += ((byte[0] & 0x7F) as usize) * mult;
        if byte[0] & 0x80 == 0 {
            break;
        }
        mult *= 128;
    }
    let mut body = vec![0u8; rem];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}

async fn dial_mqtt(port: u16) -> tokio::net::TcpStream {
    let deadline = Instant::now() + BOOT;
    loop {
        match tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
            Ok(stream) => return stream,
            Err(error) if Instant::now() < deadline => {
                let _ = error;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => panic!("MQTT listener never opened on {port}: {error}"),
        }
    }
}

/// Sends one CONNECT and returns the CONNACK return code (level 3/4) or
/// reason code (level 5). Byte 1 of the CONNACK body is both.
async fn connack_code(port: u16, client_id: &str, username: Option<&str>, level: u8) -> u8 {
    let mut sock = dial_mqtt(port).await;
    sock.write_all(&connect_packet(level, client_id, username))
        .await
        .expect("write CONNECT");
    let (head, body) = tokio::time::timeout(STEP, read_packet(&mut sock))
        .await
        .expect("CONNACK in time")
        .expect("CONNACK reads cleanly");
    assert_eq!(head, 0x20, "first byte of CONNACK");
    assert!(!body.is_empty(), "CONNACK body is not empty");
    drop(sock);
    body[1]
}

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

async fn boot(name: &str, extra_toml: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", unique_tag(name));
        let scratch = std::env::temp_dir().join(format!("{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("{run_tag}-cfg"));
        std::fs::create_dir_all(&scratch).expect("create scratch");
        std::fs::create_dir_all(&config_dir).expect("create config dir");

        let mqtt_port = free_port();
        let api_port = free_port();
        let bl_port = free_port();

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
                 {extra_toml}\n",
                scratch.display()
            ),
        )
        .expect("write indra.toml");

        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn kernel");

        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = Instant::now() + BOOT;
        while Instant::now() < deadline {
            if child.try_wait().expect("poll child").is_some() {
                break;
            }
            let probe = tokio::time::timeout(
                Duration::from_secs(2),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(response)) = probe {
                if response.status().is_success() {
                    return Kernel {
                        child,
                        mqtt_port,
                        api_port,
                        scratch,
                        config_dir,
                    };
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = child.kill().await;
        let _ = child.wait().await;
        let _ = std::fs::remove_dir_all(&scratch);
        let _ = std::fs::remove_dir_all(&config_dir);
    }
    panic!("kernel failed to boot");
}

/// One flat metrics read behind the API key.
async fn metrics(base: &str, path: &str) -> serde_json::Value {
    let client = reqwest::Client::new();
    let response = client
        .get(format!("{base}{path}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("metrics request");
    assert!(
        response.status().is_success(),
        "GET {path} must succeed, got {}",
        response.status()
    );
    response.json().await.expect("metrics JSON")
}

/// Polls until both connection gauges read zero, so a refused socket that
/// is still tearing down cannot turn a correct refusal into a flake.
async fn wait_for_no_connections(base: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stats = metrics(base, "/api/v1/stats").await;
        let gauges = metrics(base, "/api/v1/metrics").await;
        if stats[0]["connections.count"] == serde_json::json!(0)
            && gauges["client.connected"] == serde_json::json!(0)
        {
            return;
        }
        if Instant::now() >= deadline {
            panic!("connection gauges never returned to zero: {stats:?} {gauges:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// DF-41 boot refusal: a configuration that disables every MQTT listener
/// stops the process before the Management API and the CoAP gateway bind.
#[test]
fn df41_zero_listeners_refuses_boot_before_the_control_planes() {
    // Parsing stays permissive: a partial file that disables only the
    // plaintext listener is still a valid document, so the refusal can
    // never live in `BrokerConfig::validate()`.
    let parsed =
        broker_config::schema::BrokerConfig::parse_toml("[listeners.tcp]\nenabled = false\n")
            .expect("a partial listener file must still parse");
    assert!(!parsed.listeners.tcp.enabled);

    let run_tag = unique_tag("zero-listeners");
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
    let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
    std::fs::create_dir_all(&config_dir).expect("create config dir");
    std::fs::create_dir_all(&scratch).expect("create data dir");

    let mqtt_port = free_port();
    let api_port = free_port();
    let coap_port = free_port();
    let bl_port = free_port();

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
             enabled = false\n\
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
             level = \"warn\"\n",
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let output = Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--data-dir")
        .arg(&scratch)
        .arg("--api-bind")
        .arg(format!("127.0.0.1:{api_port}"))
        .arg("--coap-bind")
        .arg(format!("127.0.0.1:{coap_port}"))
        .env("INDRA_API_KEYS", API_KEY)
        .output()
        .expect("execute broker binary");

    let _ = std::fs::remove_dir_all(&config_dir);
    let _ = std::fs::remove_dir_all(&scratch);

    assert_eq!(
        output.status.code(),
        Some(1),
        "a kernel with no MQTT listener must exit with code 1"
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = format!("{}\n{}", String::from_utf8_lossy(&output.stdout), stderr);
    assert!(
        stderr.contains("no MQTT listener is enabled"),
        "stderr must name the refusal, got: {stderr}"
    );
    assert!(
        stderr.contains("listeners.tcp.enabled"),
        "stderr must name an actionable listener key, got: {stderr}"
    );
    assert!(
        !combined.contains("panic") && !combined.contains("panicked"),
        "the refusal must not panic, got: {combined}"
    );
    assert!(
        !combined.contains("Management API listening on"),
        "the Management API must not bind, got: {combined}"
    );
    assert!(
        !combined.contains("CoAP gateway listening on"),
        "the CoAP gateway must not bind, got: {combined}"
    );
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", api_port)).is_err(),
        "the API port must refuse connections"
    );
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", mqtt_port)).is_err(),
        "the MQTT port must refuse connections"
    );
}

/// DF-41 namespace API: `POST` and `DELETE /api/v1/mt/ns/{ns}` answer 400
/// for every reserved name in any ASCII casing, while the default tenant
/// and a hierarchical id stay valid.
#[tokio::test]
async fn df41_namespace_api_refuses_reserved_names_in_both_casings() {
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let state = broker_api::ApiState::standalone(engine);
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let base = format!("http://127.0.0.1:{port}");

    state
        .admin_users
        .create(
            "df41_admin",
            "Adm1n-test-pass!",
            broker_api::admin_users::AdminRole::Administrator,
            "",
        )
        .expect("create admin");
    let token = state.tokens.issue(
        "df41_admin",
        broker_api::admin_users::AdminRole::Administrator,
    );

    let client = reqwest::Client::new();
    for name in RESERVED {
        let created = client
            .post(format!("{base}/api/v1/mt/ns/{name}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("POST namespace");
        assert_eq!(
            created.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "POST /api/v1/mt/ns/{name} must answer 400"
        );
        let deleted = client
            .delete(format!("{base}/api/v1/mt/ns/{name}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("DELETE namespace");
        assert_eq!(
            deleted.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "DELETE /api/v1/mt/ns/{name} must answer 400"
        );
        assert!(
            !broker_auth::is_valid_tenant_id(name),
            "{name} must fail is_valid_tenant_id"
        );
        assert!(
            broker_config::is_reserved_tenant_namespace(&name.to_uppercase()),
            "{name} must stay reserved in upper case"
        );
    }

    assert!(broker_auth::is_valid_tenant_id("default"));
    assert!(broker_auth::is_valid_tenant_id("dev-1/alice"));

    let ok = client
        .post(format!("{base}/api/v1/mt/ns/tenant-ok"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("POST a valid namespace");
    assert_eq!(ok.status(), reqwest::StatusCode::NO_CONTENT);
    let removed = client
        .delete(format!("{base}/api/v1/mt/ns/tenant-ok"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("DELETE a valid namespace");
    assert_eq!(removed.status(), reqwest::StatusCode::NO_CONTENT);
}

/// DF-41 CONNECT refusal: a live kernel whose single tenant rule renders
/// `${username}` refuses every reserved namespace with `0x87` on MQTT 5
/// and `0x05` on 3.1.1 and 3.1, leaves no session behind, and still
/// serves a normal anonymous CONNECT.
#[tokio::test]
async fn df41_reserved_usernames_refuse_connect_across_protocol_levels() {
    let extra_toml = "\n[[tenants.rules]]\nattribute = \"tenant\"\nexpression = \"${username}\"\n";
    let kernel = boot("reserved-user", extra_toml).await;
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let before = metrics(&base, "/api/v1/metrics").await;
    let baseline = before["packets.connack.auth_error"]
        .as_u64()
        .expect("auth_error is numeric");

    let mut refused = Vec::new();
    for name in ["global", "undefined", "null", "none", "GLOBAL", "NULL"] {
        refused.push((
            name,
            connack_code(kernel.mqtt_port, &format!("df41-{name}"), Some(name), 5).await,
        ));
    }
    for (index, level) in [4u8, 3].into_iter().enumerate() {
        refused.push((
            "legacy",
            connack_code(
                kernel.mqtt_port,
                &format!("df41-l{index}"),
                Some("global"),
                level,
            )
            .await,
        ));
    }

    for (name, code) in &refused {
        let expected = if *name == "legacy" { 0x05 } else { 0x87 };
        assert_eq!(
            *code, expected,
            "CONNECT with username {name} must be refused with {expected:#04x}"
        );
    }

    wait_for_no_connections(&base).await;

    let after = metrics(&base, "/api/v1/metrics").await;
    let auth_errors = after["packets.connack.auth_error"]
        .as_u64()
        .expect("auth_error is numeric");
    assert_eq!(
        auth_errors - baseline,
        8,
        "every refused CONNECT counts exactly one auth failure"
    );
    assert_eq!(
        after["client.connected"],
        serde_json::json!(0),
        "a refused CONNECT leaves no live client"
    );

    let stats = metrics(&base, "/api/v1/stats").await;
    assert_eq!(
        stats[0]["connections.count"],
        serde_json::json!(0),
        "a refused CONNECT leaves no connection"
    );

    let count = metrics(&base, "/api/v1/sessions_count").await;
    assert_eq!(
        count,
        serde_json::json!("0"),
        "a refused CONNECT creates no session"
    );

    // A username that renders empty falls through to the default tenant,
    // so the same rule still serves an ordinary anonymous CONNECT.
    let control = connack_code(kernel.mqtt_port, "df41-control", None, 5).await;
    assert_eq!(control, 0x00, "an anonymous CONNECT must still succeed");

    kernel.finish().await;
}
