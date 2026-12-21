//! Integration tests for tenant-scoped rules, kv_store, and persistence over real MQTT sockets.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(5);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "pv09-socket-test-key-0001";

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
    cleanup_dirs: bool,
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        if self.cleanup_dirs {
            let _ = std::fs::remove_dir_all(&self.scratch);
            let _ = std::fs::remove_dir_all(&self.config_dir);
        }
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
        "pv09-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

async fn boot_kernel_with_dirs(
    name: &str,
    scratch: PathBuf,
    config_dir: PathBuf,
    cleanup_dirs: bool,
) -> Kernel {
    std::fs::create_dir_all(&config_dir).expect("create temp config dir");
    let bl_port = ephemeral_tcp_port();
    let mqtt_port = ephemeral_tcp_port();
    let api_port = ephemeral_tcp_port();

    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"pv09-{name}\"\n\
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
             allow_anonymous = true\n\
             \n\
             [[tenants.rules]]\n\
             attribute = \"tenant\"\n\
             expression = \"${{username}}\"\n",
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
        cleanup_dirs,
    };

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let deadline = tokio::time::Instant::now() + BOOT_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(status)) = kernel.child.try_wait() {
            panic!("kernel exited early during boot: {status:?}");
        }
        let up = tokio::time::timeout(
            Duration::from_millis(500),
            http.get(format!("{base}/healthz")).send(),
        )
        .await;
        if let Ok(Ok(res)) = up {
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
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("kernel failed to boot within timeout");
}

async fn boot_kernel(name: &str) -> Kernel {
    let tag = unique_tag(name);
    let scratch = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
    boot_kernel_with_dirs(name, scratch, config_dir, true).await
}

fn push_utf8(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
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

async fn mqtt_connect_with_username(
    port: u16,
    client_id: &str,
    username: &str,
) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("mqtt connect");
    let mut var_and_payload = Vec::new();
    push_utf8(&mut var_and_payload, "MQTT");
    var_and_payload.push(0x04); // 3.1.1
    var_and_payload.push(0x82); // username flag + clean session
    var_and_payload.extend_from_slice(&60u16.to_be_bytes());
    push_utf8(&mut var_and_payload, client_id);
    push_utf8(&mut var_and_payload, username);

    let mut pkt = vec![0x10];
    encode_remaining_len(var_and_payload.len(), &mut pkt);
    pkt.extend_from_slice(&var_and_payload);
    sock.write_all(&pkt).await.expect("write connect");

    let mut connack = [0u8; 4];
    sock.read_exact(&mut connack).await.expect("read connack");
    assert_eq!(connack[0], 0x20);
    assert_eq!(connack[3], 0x00, "CONNACK must succeed for {client_id}");
    sock
}

async fn mqtt_subscribe(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    push_utf8(&mut body, filter);
    body.push(0x00); // QoS 0
    let mut pkt = vec![0x82];
    encode_remaining_len(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    sock.write_all(&pkt).await.expect("write subscribe");

    let mut suback = [0u8; 5];
    sock.read_exact(&mut suback).await.expect("read suback");
    assert_eq!(suback[0], 0x90);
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
    let tlen = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = String::from_utf8_lossy(&body[2..2 + tlen]).to_string();
    let payload = body[2 + tlen..].to_vec();
    Some((topic, payload))
}

#[tokio::test]
async fn tenant_rule_republish_and_kv_store_isolation_through_sockets() {
    let kernel = boot_kernel("rules-iso").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    for ns in ["tenant-alpha", "tenant-beta"] {
        let res = http
            .post(format!("{base}/api/v1/mt/ns/{ns}"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("create ns");
        assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);
    }

    // Rule in tenant-alpha republishes sensors/# to out/alpha.
    let res = http
        .post(format!("{base}/api/v1/rules?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "rule-alpha",
            "sql": "SELECT * FROM \"sensors/#\"",
            "actions": [{
                "function": "republish",
                "args": { "topic": "out/alpha", "qos": 0 }
            }]
        }))
        .send()
        .await
        .expect("create rule-alpha");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // Per-tenant kv_store rules: put and get in each tenant.
    for (ns, val) in [("tenant-alpha", "val-a"), ("tenant-beta", "val-b")] {
        let res = http
            .post(format!("{base}/api/v1/rules?ns={ns}"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "id": format!("rule-kv-put-{ns}"),
                "sql": format!("SELECT kv_store_put('k', '{val}') AS v FROM \"kv/put\""),
                "actions": []
            }))
            .send()
            .await
            .expect("create kv put rule");
        assert_eq!(res.status(), reqwest::StatusCode::CREATED);

        let res = http
            .post(format!("{base}/api/v1/rules?ns={ns}"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "id": format!("rule-kv-get-{ns}"),
                "sql": "SELECT kv_store_get('k') AS v FROM \"kv/get\"",
                "actions": [{
                    "function": "republish",
                    "args": { "topic": "kv/out", "qos": 0 }
                }]
            }))
            .send()
            .await
            .expect("create kv get rule");
        assert_eq!(res.status(), reqwest::StatusCode::CREATED);
    }

    // Subscribers in tenant-alpha and tenant-beta subscribe to out/alpha and kv/out.
    let mut sub_alpha = mqtt_connect_with_username(kernel.mqtt_port, "sub-a", "tenant-alpha").await;
    mqtt_subscribe(&mut sub_alpha, 1, "out/alpha").await;
    mqtt_subscribe(&mut sub_alpha, 2, "kv/out").await;

    let mut sub_beta = mqtt_connect_with_username(kernel.mqtt_port, "sub-b", "tenant-beta").await;
    mqtt_subscribe(&mut sub_beta, 1, "out/alpha").await;
    mqtt_subscribe(&mut sub_beta, 2, "kv/out").await;

    // Publish from tenant-alpha: only sub_alpha receives hello-alpha on out/alpha.
    let mut pub_alpha = mqtt_connect_with_username(kernel.mqtt_port, "pub-a", "tenant-alpha").await;
    mqtt_publish(&mut pub_alpha, "sensors/1", br#"{"msg":"hello-alpha"}"#).await;

    let got = read_publish_timeout(&mut sub_alpha, STEP_TIMEOUT)
        .await
        .expect("tenant-alpha subscriber must receive republished message");
    assert_eq!(got.0, "out/alpha");
    assert!(
        String::from_utf8_lossy(&got.1).contains("hello-alpha"),
        "unexpected payload: {:?}",
        String::from_utf8_lossy(&got.1)
    );
    assert!(
        read_publish_timeout(&mut sub_beta, Duration::from_millis(300))
            .await
            .is_none(),
        "tenant-beta subscriber must not receive tenant-alpha republish"
    );

    // Publish from tenant-beta: neither subscriber receives hello-beta through rule-alpha.
    let mut pub_beta = mqtt_connect_with_username(kernel.mqtt_port, "pub-b", "tenant-beta").await;
    mqtt_publish(&mut pub_beta, "sensors/1", br#"{"msg":"hello-beta"}"#).await;
    assert!(
        read_publish_timeout(&mut sub_alpha, Duration::from_millis(300))
            .await
            .is_none(),
        "tenant-alpha must not receive tenant-beta publish"
    );
    assert!(
        read_publish_timeout(&mut sub_beta, Duration::from_millis(300))
            .await
            .is_none(),
        "tenant-beta must not trigger rule-alpha"
    );

    // kv_store isolation: tenant-alpha puts 'val-a', tenant-beta puts 'val-b'.
    mqtt_publish(&mut pub_alpha, "kv/put", b"{}").await;
    mqtt_publish(&mut pub_beta, "kv/put", b"{}").await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    mqtt_publish(&mut pub_alpha, "kv/get", b"{}").await;
    let kv_a = read_publish_timeout(&mut sub_alpha, STEP_TIMEOUT)
        .await
        .expect("tenant-alpha kv/out");
    assert_eq!(kv_a.0, "kv/out");
    assert!(
        String::from_utf8_lossy(&kv_a.1).contains("val-a"),
        "expected val-a, got {:?}",
        String::from_utf8_lossy(&kv_a.1)
    );

    mqtt_publish(&mut pub_beta, "kv/get", b"{}").await;
    let kv_b = read_publish_timeout(&mut sub_beta, STEP_TIMEOUT)
        .await
        .expect("tenant-beta kv/out");
    assert_eq!(kv_b.0, "kv/out");
    assert!(
        String::from_utf8_lossy(&kv_b.1).contains("val-b"),
        "expected val-b, got {:?}",
        String::from_utf8_lossy(&kv_b.1)
    );
}

#[tokio::test]
async fn tenant_resources_persist_across_kernel_restart() {
    let tag = unique_tag("persist");
    let scratch = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));

    let kernel =
        boot_kernel_with_dirs("persist-1", scratch.clone(), config_dir.clone(), false).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"ssrf": {"enable": true, "allow_cidrs": ["127.0.0.1/32"]}}))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!("{base}/api/v1/mt/ns/tenant-alpha"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({}))
        .send()
        .await
        .expect("create ns");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    let res = http
        .post(format!("{base}/api/v1/connectors?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "type": "http",
            "name": "conn-persist",
            "url": "http://127.0.0.1:19999/persist"
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    let res = http
        .post(format!("{base}/api/v1/actions?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "type": "http",
            "name": "act-persist",
            "connector": "conn-persist",
            "parameters": {"path": "/persist"}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    let res = http
        .post(format!("{base}/api/v1/rules?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "rule-persist",
            "sql": "SELECT * FROM \"sensors/#\"",
            "actions": ["http:act-persist"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    drop(kernel);

    // Restart kernel on the same data and config directories.
    let kernel2 = boot_kernel_with_dirs("persist-2", scratch, config_dir, true).await;
    let base2 = format!("http://127.0.0.1:{}", kernel2.api_port);

    let rules: serde_json::Value = http
        .get(format!("{base2}/api/v1/rules?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("list rules")
        .json()
        .await
        .expect("json");
    assert_eq!(rules["data"].as_array().expect("data").len(), 1);
    assert_eq!(rules["data"][0]["id"], serde_json::json!("rule-persist"));

    let actions: serde_json::Value = http
        .get(format!("{base2}/api/v1/actions?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("list actions")
        .json()
        .await
        .expect("json");
    assert_eq!(actions.as_array().expect("arr").len(), 1);
    assert_eq!(actions[0]["name"], serde_json::json!("act-persist"));

    let conns: serde_json::Value = http
        .get(format!("{base2}/api/v1/connectors?ns=tenant-alpha"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("list connectors")
        .json()
        .await
        .expect("json");
    assert_eq!(conns.as_array().expect("arr").len(), 1);
    assert_eq!(conns[0]["name"], serde_json::json!("conn-persist"));
}

#[test]
fn tenant_kv_store_enforces_10000_bound_and_counts_overflow() {
    let before = broker_rules::tenant_kv::overflow_count();
    let ctx = broker_rules::stdlib::RuleContext {
        rule_id: "r-cap".to_string(),
        tenant: "tenant-cap".to_string(),
        ..Default::default()
    };
    let _guard = broker_rules::stdlib::RuleContextGuard::enter(ctx);

    for i in 0..broker_rules::tenant_kv::MAX_TENANT_KV_ENTRIES {
        let key = serde_json::Value::String(format!("k-{i}"));
        let val = serde_json::Value::Number(serde_json::Number::from(i));
        let out = broker_rules::tenant_kv::kv_store_put(&[key, val.clone()]);
        assert_eq!(out, val);
    }
    let refused = broker_rules::tenant_kv::kv_store_put(&[
        serde_json::Value::String("k-overflow".to_string()),
        serde_json::Value::String("v".to_string()),
    ]);
    assert_eq!(refused, serde_json::Value::Null);
    assert!(broker_rules::tenant_kv::overflow_count() > before);
    broker_rules::tenant_kv::clear_tenant("tenant-cap");
}
