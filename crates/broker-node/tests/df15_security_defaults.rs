//! Real broker HTTP API and MQTT 5.0 socket regression tests for DF-15:
//! - Default-empty `auth.superusers` and `"default"`-tenant-only superuser bypass
//!   (publish + subscribe ACLs, exercising `broker-node/src/main.rs`).
//! - Zero-rule ACL enforcement (`no_match = "deny"`) after deleting the last rule
//!   or calling `PUT /api/v1/authorization/settings` over real MQTT PUBLISH/SUBSCRIBE.
//! - Default `auth.password_hash = "bcrypt"` and `dbauth.password_hash = "bcrypt"`
//!   with legacy SHA-256 verification, full MQTT 5.0 SCRAM-SHA-256 handshake,
//!   72-byte bcrypt enforcement, and real Redis `dbauth` CONNECT verification.

use base64::Engine as _;
use ring::{digest, hmac, pbkdf2};
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const STEP: Duration = Duration::from_secs(10);
const BOOT: Duration = Duration::from_secs(60);
const API_KEY: &str = "df15-e2e-security-defaults-key-01";

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    data_dir: PathBuf,
    cfg_dir: PathBuf,
    cleanup_data: bool,
}

impl Kernel {
    async fn stop(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        let _ = std::fs::remove_dir_all(&self.cfg_dir);
        if self.cleanup_data {
            let _ = std::fs::remove_dir_all(&self.data_dir);
        }
    }
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.cfg_dir);
        if self.cleanup_data {
            let _ = std::fs::remove_dir_all(&self.data_dir);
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
    for rel in [
        "../../target/debug/indramqtt",
        "../../target/ci-check/debug/indramqtt",
    ] {
        let p = manifest.join(rel);
        if p.is_file() {
            return p;
        }
    }
    panic!("indramqtt binary not found");
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

fn unique_tag(name: &str) -> String {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("df15-{name}-{}-{ns}", std::process::id())
}

async fn boot_kernel_with_data_dir(
    name: &str,
    data_dir: PathBuf,
    extra_toml: &str,
    cleanup_data: bool,
) -> Kernel {
    let http = reqwest::Client::new();
    for attempt in 0..3 {
        let tag = format!("{}-{attempt}", unique_tag(name));
        let cfg_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
        std::fs::create_dir_all(&cfg_dir).expect("create cfg dir");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let bl_port = free_port();
        let mqtt_port = free_port();
        let api_port = free_port();

        std::fs::write(
            cfg_dir.join("indra.toml"),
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
                 {extra_toml}\n",
                data_dir.display()
            ),
        )
        .expect("write indra.toml");

        let child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&cfg_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn indramqtt");

        let mut kernel = Kernel {
            child,
            mqtt_port,
            api_port,
            data_dir: data_dir.clone(),
            cfg_dir,
            cleanup_data,
        };

        let deadline = Instant::now() + BOOT;
        let base = format!("http://127.0.0.1:{api_port}");
        while Instant::now() < deadline {
            if let Ok(Some(_)) = kernel.child.try_wait() {
                break;
            }
            let up = tokio::time::timeout(
                Duration::from_millis(500),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if res.status().is_success()
                    && TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], mqtt_port)))
                        .await
                        .is_ok()
                {
                    return kernel;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        kernel.cleanup_data = false;
        drop(kernel);
    }
    panic!("indramqtt failed to boot for {name}");
}

async fn boot_kernel(name: &str, extra_toml: &str) -> Kernel {
    let data_dir = std::env::temp_dir().join(format!("indramqtt-{}-data", unique_tag(name)));
    boot_kernel_with_data_dir(name, data_dir, extra_toml, true).await
}

fn encode_varint(mut n: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            return out;
        }
    }
}

fn push_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u16).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn push_bin(buf: &mut Vec<u8>, data: &[u8]) {
    buf.extend_from_slice(&(data.len() as u16).to_be_bytes());
    buf.extend_from_slice(data);
}

fn encode_connect_v5(
    client_id: &str,
    username: Option<&str>,
    password: Option<&[u8]>,
    auth_method: Option<&str>,
    auth_data: Option<&[u8]>,
) -> Vec<u8> {
    let mut flags = 0x02u8; // Clean Start
    if username.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    let mut props = Vec::new();
    if let Some(method) = auth_method {
        props.push(0x15);
        push_str(&mut props, method);
    }
    if let Some(data) = auth_data {
        props.push(0x16);
        push_bin(&mut props, data);
    }
    let mut body = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, flags, 0x00, 0x3C];
    body.extend_from_slice(&encode_varint(props.len()));
    body.extend_from_slice(&props);
    push_str(&mut body, client_id);
    if let Some(u) = username {
        push_str(&mut body, u);
    }
    if let Some(p) = password {
        push_bin(&mut body, p);
    }
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn encode_auth_v5(reason: u8, method: &str, data: &[u8]) -> Vec<u8> {
    let mut props = Vec::new();
    props.push(0x15);
    push_str(&mut props, method);
    props.push(0x16);
    push_bin(&mut props, data);
    let mut body = vec![reason];
    body.extend_from_slice(&encode_varint(props.len()));
    body.extend_from_slice(&props);
    let mut pkt = vec![0xF0];
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn encode_publish_qos1_v5(topic: &str, packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    push_str(&mut body, topic);
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0x00); // Properties length = 0
    body.extend_from_slice(payload);
    let mut pkt = vec![0x32]; // PUBLISH QoS 1
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn encode_subscribe_v5(packet_id: u16, filter: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0x00); // Properties length = 0
    push_str(&mut body, filter);
    body.push(0x01); // QoS 1
    let mut pkt = vec![0x82]; // SUBSCRIBE
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

async fn send_pkt(sock: &mut TcpStream, pkt: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(pkt))
        .await
        .expect("write timeout")
        .expect("write pkt");
}

async fn recv_pkt(sock: &mut TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, async {
        let mut head = [0u8; 1];
        sock.read_exact(&mut head).await.expect("read head");
        let mut mult = 1usize;
        let mut rem = 0usize;
        loop {
            let mut b = [0u8; 1];
            sock.read_exact(&mut b).await.expect("read varint");
            rem += ((b[0] & 0x7F) as usize) * mult;
            if b[0] & 0x80 == 0 {
                break;
            }
            mult *= 128;
        }
        let mut body = vec![0u8; rem];
        sock.read_exact(&mut body).await.expect("read body");
        (head[0], body)
    })
    .await
    .expect("recv timeout")
}

fn decode_varint(buf: &[u8]) -> (usize, usize) {
    let mut mult = 1usize;
    let mut val = 0usize;
    for (i, &b) in buf.iter().enumerate() {
        val += ((b & 0x7F) as usize) * mult;
        if b & 0x80 == 0 {
            return (val, i + 1);
        }
        mult *= 128;
    }
    panic!("truncated varint");
}

fn parse_auth_props(buf: &[u8]) -> (Option<String>, Option<Vec<u8>>) {
    let (plen, used) = decode_varint(buf);
    let mut pos = used;
    let end = used + plen;
    let mut method = None;
    let mut data = None;
    while pos < end {
        let id = buf[pos];
        pos += 1;
        match id {
            0x15 => {
                let len = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
                pos += 2;
                method = Some(String::from_utf8(buf[pos..pos + len].to_vec()).expect("utf8"));
                pos += len;
            }
            0x16 => {
                let len = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
                pos += 2;
                data = Some(buf[pos..pos + len].to_vec());
                pos += len;
            }
            0x1F | 0x12 | 0x1A => {
                let len = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
                pos += 2 + len;
            }
            0x21 | 0x22 | 0x13 => pos += 2,
            0x24 | 0x25 | 0x28 | 0x29 | 0x2A => pos += 1,
            0x27 | 0x11 => pos += 4,
            0x26 => {
                let klen = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
                pos += 2 + klen;
                let vlen = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
                pos += 2 + vlen;
            }
            other => panic!("unexpected MQTT 5.0 property id 0x{other:02X}"),
        }
    }
    (method, data)
}

fn puback_reason(body: &[u8]) -> u8 {
    assert!(body.len() >= 2, "short PUBACK: {body:?}");
    if body.len() >= 3 {
        body[2]
    } else {
        0x00
    }
}

fn suback_reason(body: &[u8]) -> u8 {
    assert!(body.len() >= 4, "short SUBACK: {body:?}");
    let (plen, used) = decode_varint(&body[2..]);
    body[2 + used + plen]
}

async fn mqtt_connect(
    port: u16,
    client_id: &str,
    username: Option<&str>,
    password: Option<&[u8]>,
) -> (TcpStream, u8) {
    let mut sock = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect mqtt");
    send_pkt(
        &mut sock,
        &encode_connect_v5(client_id, username, password, None, None),
    )
    .await;
    let (head, body) = recv_pkt(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "expected CONNACK, got 0x{head:02X}");
    (sock, body[1])
}

async fn mqtt_publish_reason(sock: &mut TcpStream, topic: &str, pid: u16) -> u8 {
    send_pkt(sock, &encode_publish_qos1_v5(topic, pid, b"hello")).await;
    let (head, body) = recv_pkt(sock).await;
    assert_eq!(head & 0xF0, 0x40, "expected PUBACK, got 0x{head:02X}");
    puback_reason(&body)
}

async fn mqtt_subscribe_reason(sock: &mut TcpStream, filter: &str, pid: u16) -> u8 {
    send_pkt(sock, &encode_subscribe_v5(pid, filter)).await;
    let (head, body) = recv_pkt(sock).await;
    assert_eq!(head & 0xF0, 0x90, "expected SUBACK, got 0x{head:02X}");
    suback_reason(&body)
}

fn scram_sha256_client_final(
    client_first_bare: &str,
    server_first: &str,
    password: &str,
) -> (String, String) {
    let (mut r, mut s, mut i) = ("", "", 0u32);
    for part in server_first.split(',') {
        if let Some(v) = part.strip_prefix("r=") {
            r = v;
        } else if let Some(v) = part.strip_prefix("s=") {
            s = v;
        } else if let Some(v) = part.strip_prefix("i=") {
            i = v.parse().expect("scram iterations");
        }
    }
    let salt = base64::engine::general_purpose::STANDARD
        .decode(s)
        .expect("decode scram salt");
    let mut salted = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(i).expect("nonzero iterations"),
        &salt,
        password.as_bytes(),
        &mut salted,
    );
    let key = hmac::Key::new(hmac::HMAC_SHA256, &salted);
    let client_key = hmac::sign(&key, b"Client Key");
    let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
    let server_key = hmac::sign(&key, b"Server Key");

    let without_proof = format!("c=biws,r={r}");
    let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
    let client_sig = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA256, stored_key.as_ref()),
        auth_message.as_bytes(),
    );
    let proof: Vec<u8> = client_key
        .as_ref()
        .iter()
        .zip(client_sig.as_ref().iter())
        .map(|(a, b)| a ^ b)
        .collect();
    let server_sig = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA256, server_key.as_ref()),
        auth_message.as_bytes(),
    );
    let b64 = base64::engine::general_purpose::STANDARD;
    (
        format!("{without_proof},p={}", b64.encode(&proof)),
        format!("v={}", b64.encode(server_sig.as_ref())),
    )
}

fn sha256_hex(input: &[u8]) -> String {
    let d = digest::digest(&digest::SHA256, input);
    d.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn read_stored_password_hash(data_dir: &Path, username: &str) -> String {
    let state_text = std::fs::read_to_string(data_dir.join(broker_config::STATE_FILE_NAME))
        .expect("read state.toml");
    let parsed: toml::Value = toml::from_str(&state_text).expect("parse state.toml");
    let users = parsed["mqtt_users"]["users"]
        .as_array()
        .expect("mqtt_users.users array");
    for u in users {
        if u.get("username").and_then(|v| v.as_str()) == Some(username) {
            return u
                .get("password_hash")
                .and_then(|v| v.as_str())
                .expect("password_hash string")
                .to_string();
        }
    }
    panic!("user {username:?} not found in state.toml: {state_text}");
}

/// Minimal loopback Redis RESP server answering `GET` (for `mqtt:user:*`),
/// `HGETALL` (empty ACL hash), and connection-setup commands (`CLIENT`, `PING`, `SELECT`).
async fn spawn_fake_redis(users: HashMap<String, String>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake redis");
    let port = listener.local_addr().expect("redis addr").port();
    let users = Arc::new(users);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let users = Arc::clone(&users);
            tokio::spawn(async move {
                let (read_half, mut write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                loop {
                    let mut line = String::new();
                    match reader.read_line(&mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                    let Some(count_str) = trimmed.strip_prefix('*') else {
                        continue;
                    };
                    let Ok(count) = count_str.parse::<usize>() else {
                        break;
                    };
                    let mut args = Vec::with_capacity(count);
                    for _ in 0..count {
                        let mut len_line = String::new();
                        if reader.read_line(&mut len_line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let len: usize = len_line
                            .trim()
                            .strip_prefix('$')
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(0);
                        let mut buf = vec![0u8; len + 2];
                        if reader.read_exact(&mut buf).await.is_err() {
                            return;
                        }
                        args.push(String::from_utf8_lossy(&buf[..len]).to_string());
                    }
                    if args.is_empty() {
                        continue;
                    }
                    let cmd = args[0].to_ascii_uppercase();
                    let resp: Vec<u8> = match cmd.as_str() {
                        "PING" => b"+PONG\r\n".to_vec(),
                        "CLIENT" | "SELECT" => b"+OK\r\n".to_vec(),
                        "GET" if args.len() >= 2 => {
                            if let Some(val) = users.get(&args[1]) {
                                format!("${}\r\n{}\r\n", val.len(), val).into_bytes()
                            } else {
                                b"$-1\r\n".to_vec()
                            }
                        }
                        "HGETALL" => b"*0\r\n".to_vec(),
                        _ => b"+OK\r\n".to_vec(),
                    };
                    if write_half.write_all(&resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, handle)
}

#[tokio::test]
async fn df15_tenant_user_admin_cannot_bypass_acls_over_socket() {
    let http = reqwest::Client::new();

    // Part 1: Default broker has empty auth.superusers — user "admin" in
    // default tenant must NOT bypass publish or subscribe ACLs.
    let default_k = boot_kernel("superusers-default", "").await;
    let base1 = format!("http://127.0.0.1:{}", default_k.api_port);

    let r = http
        .post(format!("{base1}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&json!({"username": "admin", "password": "admin-default-pw"}))
        .send()
        .await
        .expect("create default admin");
    assert_eq!(r.status(), 201);

    let r = http
        .post(format!("{base1}/api/v1/auth/acls"))
        .bearer_auth(API_KEY)
        .json(&json!({
            "client_pattern": "*",
            "action": "all",
            "topic_pattern": "#",
            "allow": false
        }))
        .send()
        .await
        .expect("create deny-all acl");
    assert_eq!(r.status(), 201);

    let (mut sock, rc) = mqtt_connect(
        default_k.mqtt_port,
        "c-admin-default-empty",
        Some("admin"),
        Some(b"admin-default-pw"),
    )
    .await;
    assert_eq!(rc, 0x00, "admin connects");
    assert_eq!(
        mqtt_publish_reason(&mut sock, "sensors/temp", 1).await,
        0x87,
        "default-empty auth.superusers must deny admin PUBLISH"
    );
    assert_eq!(
        mqtt_subscribe_reason(&mut sock, "sensors/#", 2).await,
        0x87,
        "default-empty auth.superusers must deny admin SUBSCRIBE"
    );
    default_k.stop().await;

    // Part 2: Explicit auth.superusers = ["admin"] applies ONLY to "default"
    // tenant; a user named "admin" in non-default "tenant-a" must NOT bypass
    // publish or subscribe ACLs (exercises main.rs:2642).
    let scoped_k = boot_kernel(
        "superusers-scoped",
        "[auth]\nsuperusers = [\"admin\"]\n\n[[tenants.rules]]\nattribute = \"tenant\"\nexpression = \"${clientid}\"\n",
    )
    .await;
    let base2 = format!("http://127.0.0.1:{}", scoped_k.api_port);

    for (query, pass) in [("", "pw-default"), ("?tenant=tenant-a", "pw-tenant")] {
        let r = http
            .post(format!("{base2}/api/v1/auth/users{query}"))
            .bearer_auth(API_KEY)
            .json(&json!({"username": "admin", "password": pass}))
            .send()
            .await
            .expect("create admin user");
        assert_eq!(r.status(), 201, "create user {query}");

        let r = http
            .post(format!("{base2}/api/v1/auth/acls{query}"))
            .bearer_auth(API_KEY)
            .json(&json!({
                "client_pattern": "*",
                "action": "all",
                "topic_pattern": "#",
                "allow": false
            }))
            .send()
            .await
            .expect("create deny acl");
        assert_eq!(r.status(), 201, "create acl {query}");
    }

    let (mut def_sock, def_rc) = mqtt_connect(
        scoped_k.mqtt_port,
        "default",
        Some("admin"),
        Some(b"pw-default"),
    )
    .await;
    assert_eq!(def_rc, 0x00, "default-tenant admin connects");
    assert_eq!(
        mqtt_publish_reason(&mut def_sock, "sensors/temp", 1).await,
        0x00,
        "default-tenant superuser bypasses publish ACL"
    );
    assert_eq!(
        mqtt_subscribe_reason(&mut def_sock, "sensors/#", 2).await,
        0x01,
        "default-tenant superuser bypasses subscribe ACL"
    );

    let (mut ten_sock, ten_rc) = mqtt_connect(
        scoped_k.mqtt_port,
        "tenant-a",
        Some("admin"),
        Some(b"pw-tenant"),
    )
    .await;
    assert_eq!(ten_rc, 0x00, "tenant-a admin connects");
    assert_eq!(
        mqtt_publish_reason(&mut ten_sock, "sensors/temp", 1).await,
        0x87,
        "tenant-a admin must not bypass publish ACL"
    );
    assert_eq!(
        mqtt_subscribe_reason(&mut ten_sock, "sensors/#", 2).await,
        0x87,
        "tenant-a admin must not bypass subscribe ACL"
    );

    scoped_k.stop().await;
}

#[tokio::test]
async fn df15_zero_rule_acl_enforces_no_match_deny_over_socket() {
    let http = reqwest::Client::new();

    // Part 1: Fresh broker keeps bootstrap compatibility, then populating a
    // built-in ACL rule and deleting it down to zero enforces no_match = "deny"
    // on real MQTT PUBLISH and SUBSCRIBE packets.
    let k1 = boot_kernel("zero-rule-delete", "[auth]\nallow_anonymous = true\n").await;
    let base1 = format!("http://127.0.0.1:{}", k1.api_port);

    let (mut sock, rc) = mqtt_connect(k1.mqtt_port, "c-bootstrap", None, None).await;
    assert_eq!(rc, 0x00);
    assert_eq!(
        mqtt_publish_reason(&mut sock, "sensors/temp", 1).await,
        0x00,
        "fresh broker allows publish before any ACL rule or setting write"
    );
    assert_eq!(
        mqtt_subscribe_reason(&mut sock, "sensors/#", 2).await,
        0x01,
        "fresh broker allows subscribe before any ACL rule or setting write"
    );

    let r = http
        .post(format!(
            "{base1}/api/v1/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .json(&json!({"action": "publish", "permission": "allow", "topic": "other/#"}))
        .send()
        .await
        .expect("post rule");
    assert_eq!(r.status(), 201);

    let r = http
        .delete(format!(
            "{base1}/api/v1/authorization/sources/built_in_database/rules"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("delete all rules");
    assert_eq!(r.status(), 204);

    let (mut sock2, rc2) = mqtt_connect(k1.mqtt_port, "c-after-delete", None, None).await;
    assert_eq!(rc2, 0x00);
    assert_eq!(
        mqtt_publish_reason(&mut sock2, "sensors/temp", 1).await,
        0x87,
        "deleting last ACL rule must enforce no_match=deny on MQTT PUBLISH"
    );
    assert_eq!(
        mqtt_subscribe_reason(&mut sock2, "sensors/#", 2).await,
        0x87,
        "deleting last ACL rule must enforce no_match=deny on MQTT SUBSCRIBE"
    );
    k1.stop().await;

    // Part 2: Explicit PUT /api/v1/authorization/settings on a fresh broker
    // enforces no_match = "deny" over real MQTT sockets (exercises main.rs:11788-11790).
    let k2 = boot_kernel("zero-rule-settings", "[auth]\nallow_anonymous = true\n").await;
    let base2 = format!("http://127.0.0.1:{}", k2.api_port);

    let r = http
        .put(format!("{base2}/api/v1/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&json!({"no_match": "deny", "deny_action": "ignore"}))
        .send()
        .await
        .expect("put authz settings");
    assert_eq!(r.status(), 200);

    let (mut sock3, rc3) = mqtt_connect(k2.mqtt_port, "c-after-settings", None, None).await;
    assert_eq!(rc3, 0x00);
    assert_eq!(
        mqtt_publish_reason(&mut sock3, "sensors/temp", 1).await,
        0x87,
        "explicit PUT authorization/settings must deny MQTT PUBLISH"
    );
    assert_eq!(
        mqtt_subscribe_reason(&mut sock3, "sensors/#", 2).await,
        0x87,
        "explicit PUT authorization/settings must deny MQTT SUBSCRIBE"
    );
    k2.stop().await;
}

#[tokio::test]
async fn df15_password_hash_defaults_bcrypt_verifies_legacy_scram_and_dbauth() {
    let http = reqwest::Client::new();
    let shared_data_dir =
        std::env::temp_dir().join(format!("indramqtt-{}-shared-data", unique_tag("pwhash")));

    // Phase 1: Seed a legacy SHA-256 user on disk by running a broker configured
    // with auth.password_hash = "sha256", then shut it down.
    let legacy_k = boot_kernel_with_data_dir(
        "pwhash-legacy",
        shared_data_dir.clone(),
        "[auth]\npassword_hash = \"sha256\"\n",
        false,
    )
    .await;
    let legacy_base = format!("http://127.0.0.1:{}", legacy_k.api_port);
    let r = http
        .post(format!("{legacy_base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&json!({"username": "u-legacy", "password": "legacy-secret-pw"}))
        .send()
        .await
        .expect("create legacy sha256 user");
    assert_eq!(r.status(), 201);
    let legacy_hash = read_stored_password_hash(&shared_data_dir, "u-legacy");
    assert_eq!(
        legacy_hash.len(),
        64,
        "legacy user must be stored as 64-char hex sha256: {legacy_hash}"
    );
    legacy_k.stop().await;

    // Phase 2: Boot a DEFAULT broker (no auth.password_hash in indra.toml) on
    // the same data_dir. Verify new users hash with bcrypt, legacy SHA-256 still
    // authenticates over MQTT CONNECT, and full SCRAM-SHA-256 completes end-to-end.
    let default_k =
        boot_kernel_with_data_dir("pwhash-default", shared_data_dir.clone(), "", true).await;
    let base = format!("http://127.0.0.1:{}", default_k.api_port);

    let r = http
        .post(format!("{base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&json!({"username": "u-bcrypt", "password": "s3cret-bcrypt"}))
        .send()
        .await
        .expect("create bcrypt user");
    assert_eq!(r.status(), 201);
    let bcrypt_hash = read_stored_password_hash(&shared_data_dir, "u-bcrypt");
    assert!(
        bcrypt_hash.starts_with("$2"),
        "default broker must store bcrypt verifier, got: {bcrypt_hash}"
    );

    let pw_72 = "a".repeat(72);
    let r = http
        .post(format!("{base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&json!({"username": "u-72", "password": pw_72}))
        .send()
        .await
        .expect("create 72-byte user");
    assert_eq!(r.status(), 201);
    let bcrypt_72_hash = read_stored_password_hash(&shared_data_dir, "u-72");
    assert!(bcrypt_72_hash.starts_with("$2"));

    let (_s, rc) = mqtt_connect(
        default_k.mqtt_port,
        "c-bcrypt-ok",
        Some("u-bcrypt"),
        Some(b"s3cret-bcrypt"),
    )
    .await;
    assert_eq!(rc, 0x00, "default bcrypt user must authenticate");
    let (_s, rc) = mqtt_connect(
        default_k.mqtt_port,
        "c-bcrypt-bad",
        Some("u-bcrypt"),
        Some(b"wrong-pass"),
    )
    .await;
    assert_eq!(rc, 0x86, "wrong password must be denied");

    let (_s, rc) = mqtt_connect(
        default_k.mqtt_port,
        "c-legacy-ok",
        Some("u-legacy"),
        Some(b"legacy-secret-pw"),
    )
    .await;
    assert_eq!(rc, 0x00, "legacy sha256 verifier must still authenticate");

    // Full MQTT 5.0 SCRAM-SHA-256 handshake (CONNECT -> AUTH -> AUTH -> CONNACK).
    let create_authn = http
        .post(format!("{base}/api/v1/authentication"))
        .bearer_auth(API_KEY)
        .json(&json!({
            "mechanism": "scram",
            "backend": "built_in_database",
            "algorithm": "sha256"
        }))
        .send()
        .await
        .expect("create scram authn");
    assert_eq!(create_authn.status(), 200);
    let authn_json: serde_json::Value = create_authn.json().await.expect("authn json");
    let authn_id = authn_json["id"].as_str().expect("authn id");

    let create_scram_user = http
        .post(format!("{base}/api/v1/authentication/{authn_id}/users"))
        .bearer_auth(API_KEY)
        .json(&json!({"user_id": "u-scram", "password": "scram-password"}))
        .send()
        .await
        .expect("create scram user");
    assert_eq!(create_scram_user.status(), 201);
    let scram_user_hash = read_stored_password_hash(&shared_data_dir, "u-scram");
    assert!(
        scram_user_hash.starts_with("$2"),
        "SCRAM user created via HTTP must also store bcrypt verifier by default: {scram_user_hash}"
    );

    let mut scram_sock = TcpStream::connect(("127.0.0.1", default_k.mqtt_port))
        .await
        .expect("connect scram");
    let client_first_bare = "n=u-scram,r=df15nonce123";
    let client_first = format!("n,,{client_first_bare}");
    send_pkt(
        &mut scram_sock,
        &encode_connect_v5(
            "c-scram-ok",
            None,
            None,
            Some("SCRAM-SHA-256"),
            Some(client_first.as_bytes()),
        ),
    )
    .await;
    let (head, body) = recv_pkt(&mut scram_sock).await;
    assert_eq!(head & 0xF0, 0xF0, "expected AUTH packet");
    assert_eq!(body[0], 0x18, "expected Continue Authentication");
    let (resp_method, resp_data) = parse_auth_props(&body[1..]);
    assert_eq!(resp_method.as_deref(), Some("SCRAM-SHA-256"));
    let server_first = String::from_utf8(resp_data.expect("server-first")).expect("utf8");

    let (client_final, expected_server_final) =
        scram_sha256_client_final(client_first_bare, &server_first, "scram-password");
    send_pkt(
        &mut scram_sock,
        &encode_auth_v5(0x18, "SCRAM-SHA-256", client_final.as_bytes()),
    )
    .await;
    let (chead, cbody) = recv_pkt(&mut scram_sock).await;
    assert_eq!(chead & 0xF0, 0x20, "expected CONNACK after client-final");
    assert_eq!(cbody[1], 0x00, "SCRAM-SHA-256 must complete with 0x00");
    let (cmethod, cdata) = parse_auth_props(&cbody[2..]);
    assert_eq!(cmethod.as_deref(), Some("SCRAM-SHA-256"));
    assert_eq!(
        String::from_utf8(cdata.expect("server-final")).expect("utf8"),
        expected_server_final
    );

    default_k.stop().await;

    // Phase 3: Real Redis dbauth over MQTT CONNECT exercising
    // crates/broker-node/src/main.rs:12772 (default dbauth.password_hash = "bcrypt")
    // and crates/broker-auth/src/db.rs:160-193 (bcrypt, legacy SHA-256, and
    // 72-byte prefix truncation rejection).
    let mut redis_users = HashMap::new();
    redis_users.insert("mqtt:user:db-bcrypt".to_string(), bcrypt_hash);
    redis_users.insert(
        "mqtt:user:db-sha256".to_string(),
        sha256_hex(b"db-legacy-pw"),
    );
    redis_users.insert("mqtt:user:db-72".to_string(), bcrypt_72_hash);
    let (redis_port, redis_task) = spawn_fake_redis(redis_users).await;

    let db_k = boot_kernel(
        "dbauth-default",
        &format!("[dbauth]\nredis_url = \"redis://127.0.0.1:{redis_port}\"\n"),
    )
    .await;

    let (_s, rc) = mqtt_connect(
        db_k.mqtt_port,
        "c-db-bcrypt-ok",
        Some("db-bcrypt"),
        Some(b"s3cret-bcrypt"),
    )
    .await;
    assert_eq!(rc, 0x00, "dbauth bcrypt user must authenticate");

    let (_s, rc) = mqtt_connect(
        db_k.mqtt_port,
        "c-db-bcrypt-bad",
        Some("db-bcrypt"),
        Some(b"wrong-password"),
    )
    .await;
    assert_eq!(rc, 0x86, "dbauth wrong password must be rejected");

    let (_s, rc) = mqtt_connect(
        db_k.mqtt_port,
        "c-db-sha256-ok",
        Some("db-sha256"),
        Some(b"db-legacy-pw"),
    )
    .await;
    assert_eq!(
        rc, 0x00,
        "dbauth legacy sha256 verifier must still authenticate"
    );

    let (_s, rc) = mqtt_connect(
        db_k.mqtt_port,
        "c-db-72-ok",
        Some("db-72"),
        Some(pw_72.as_bytes()),
    )
    .await;
    assert_eq!(rc, 0x00, "dbauth 72-byte bcrypt password must authenticate");

    let mut pw_73 = pw_72.into_bytes();
    pw_73.push(b'b');
    let (_s, rc) = mqtt_connect(
        db_k.mqtt_port,
        "c-db-73-denied",
        Some("db-72"),
        Some(&pw_73),
    )
    .await;
    assert_eq!(
        rc, 0x86,
        "dbauth 73-byte password sharing 72-byte prefix must fail closed"
    );

    db_k.stop().await;
    redis_task.abort();
}
