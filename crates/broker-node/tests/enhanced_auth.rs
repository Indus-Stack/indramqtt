//! End-to-end socket tests for MQTT 5.0 enhanced authentication at CONNECT.

#[allow(dead_code)]
#[path = "../../broker-auth/src/jwks_test_support.rs"]
mod jwks_test_support;

use base64::Engine as _;
use jwks_test_support::{TestJwksServer, TestSigningKey};
use ring::{digest, hmac, pbkdf2};
use std::num::NonZeroU32;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const API_KEY: &str = "pv13-enhanced-auth-key-0001";
const STEP: Duration = Duration::from_secs(10);
const BOOT: Duration = Duration::from_secs(60);
const MAX_BOOT_ATTEMPTS: usize = 3; // bounded retry on transient ephemeral-port bind collisions
const STDERR_TAIL_BYTES: usize = 8192; // cap stderr excerpt read into failure diagnostics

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

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

struct AttemptDirs {
    scratch: std::path::PathBuf,
    config_dir: std::path::PathBuf,
    armed: bool,
}

impl AttemptDirs {
    fn disarm(mut self) -> (std::path::PathBuf, std::path::PathBuf) {
        self.armed = false;
        (
            std::mem::take(&mut self.scratch),
            std::mem::take(&mut self.config_dir),
        )
    }
}

impl Drop for AttemptDirs {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_dir_all(&self.scratch);
            let _ = std::fs::remove_dir_all(&self.config_dir);
        }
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

fn reserve_distinct_ports<const N: usize>() -> [u16; N] {
    let mut listeners = Vec::with_capacity(N);
    let mut ports = [0u16; N];
    for port in &mut ports {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("probe binds");
        *port = listener.local_addr().expect("probe addr").port();
        listeners.push(listener);
    }
    drop(listeners);
    ports
}

fn read_stderr_tail(path: &std::path::Path) -> String {
    use std::io::{Read, Seek, SeekFrom};

    let Ok(mut file) = std::fs::File::open(path) else {
        return String::new();
    };
    let Ok(len) = file.metadata().map(|m| m.len()) else {
        return String::new();
    };
    let cap = STDERR_TAIL_BYTES as u64;
    let start = len.saturating_sub(cap);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut buf = Vec::with_capacity(STDERR_TAIL_BYTES);
    if file.take(cap).read_to_end(&mut buf).is_err() {
        return String::new();
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn is_addr_in_use(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    [
        "address already in use",
        "eaddrinuse",
        "addrinuse",
        "os error 98",
        "os error 48",
        "os error 10048",
        "only one usage of each socket address",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

async fn boot_kernel(name: &str, extra_toml: &str) -> Kernel {
    let http = reqwest::Client::new();
    for attempt in 1..=MAX_BOOT_ATTEMPTS {
        let tag = format!(
            "pv13-{name}-{}-{attempt}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let scratch = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
        let dirs = AttemptDirs {
            scratch,
            config_dir,
            armed: true,
        };
        std::fs::create_dir_all(&dirs.scratch).expect("create scratch dir");
        std::fs::create_dir_all(&dirs.config_dir).expect("create config dir");
        let [bl_port, mqtt_port, api_port] = reserve_distinct_ports::<3>();
        std::fs::write(
            dirs.config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"{tag}\"\n\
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
                 {extra_toml}",
                dirs.scratch.display()
            ),
        )
        .expect("write indra.toml");

        let stderr_path = dirs.scratch.join(format!("stderr-{attempt}.log"));
        let stderr_file = std::fs::File::create(&stderr_path).expect("create stderr log");

        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&dirs.config_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::from(stderr_file))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn kernel");

        let deadline = tokio::time::Instant::now() + BOOT;
        loop {
            if let Some(status) = child.try_wait().expect("poll child") {
                let tail = read_stderr_tail(&stderr_path);
                drop(dirs);
                if is_addr_in_use(&tail) && attempt < MAX_BOOT_ATTEMPTS {
                    eprintln!(
                        "boot_kernel retry {attempt}/{MAX_BOOT_ATTEMPTS} on bind collision: {tail}"
                    );
                    break;
                }
                panic!("kernel exited early: {status}\nstderr tail:\n{tail}");
            }
            if let Ok(resp) = http
                .get(format!("http://127.0.0.1:{api_port}/healthz"))
                .timeout(Duration::from_secs(2))
                .send()
                .await
            {
                if resp.status().is_success() {
                    let (scratch, config_dir) = dirs.disarm();
                    return Kernel {
                        child,
                        mqtt_port,
                        api_port,
                        scratch,
                        config_dir,
                    };
                }
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                let tail = read_stderr_tail(&stderr_path);
                drop(dirs);
                panic!("boot timeout\nstderr tail:\n{tail}");
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }
    unreachable!("boot_kernel either returns Kernel or panics on final attempt");
}

async fn dial(port: u16) -> TcpStream {
    tokio::time::timeout(STEP, TcpStream::connect(("127.0.0.1", port)))
        .await
        .expect("dial timeout")
        .expect("dial tcp")
}

async fn send(sock: &mut TcpStream, bytes: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(bytes))
        .await
        .expect("write timeout")
        .expect("write tcp");
}

async fn recv(sock: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 1];
    tokio::time::timeout(STEP, sock.read_exact(&mut head))
        .await
        .expect("read head timeout")
        .expect("read head");
    let mut rem = 0usize;
    let mut shift = 0u32;
    loop {
        let mut b = [0u8; 1];
        tokio::time::timeout(STEP, sock.read_exact(&mut b))
            .await
            .expect("read varint timeout")
            .expect("read varint");
        rem |= usize::from(b[0] & 0x7F) << shift;
        if b[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    let mut body = vec![0u8; rem];
    if rem > 0 {
        tokio::time::timeout(STEP, sock.read_exact(&mut body))
            .await
            .expect("read body timeout")
            .expect("read body");
    }
    (head[0], body)
}

/// Wait for the socket to close within `STEP`.
/// A timeout names the calling line.
#[track_caller]
fn expect_closed(sock: &mut TcpStream) -> impl std::future::Future<Output = ()> + '_ {
    let location = std::panic::Location::caller();
    async move {
        let mut buf = [0u8; 16];
        tokio::time::timeout(STEP, async move {
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) => return,
                    Ok(_) => {}
                    Err(_) => return,
                }
            }
        })
        .await
        .unwrap_or_else(|e| {
            panic!(
                "{}:{}: socket did not close within STEP: {e}",
                location.file(),
                location.line()
            );
        });
    }
}

fn push_varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
}

fn push_str_prop(id: u8, s: &str, out: &mut Vec<u8>) {
    out.push(id);
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn push_bin_prop(id: u8, b: &[u8], out: &mut Vec<u8>) {
    out.push(id);
    out.extend_from_slice(&(b.len() as u16).to_be_bytes());
    out.extend_from_slice(b);
}

fn connect_v5(client_id: &str, auth_method: Option<&str>, auth_data: Option<&[u8]>) -> Vec<u8> {
    let mut props = Vec::new();
    if let Some(m) = auth_method {
        push_str_prop(0x15, m, &mut props);
    }
    if let Some(d) = auth_data {
        push_bin_prop(0x16, d, &mut props);
    }
    let mut body = Vec::new();
    body.extend_from_slice(b"\x00\x04MQTT\x05\x02\x00\x3c");
    push_varint(props.len(), &mut body);
    body.extend_from_slice(&props);
    body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());

    let mut pkt = vec![0x10];
    push_varint(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    pkt
}

fn auth_v5(reason: u8, auth_method: Option<&str>, auth_data: Option<&[u8]>) -> Vec<u8> {
    let mut props = Vec::new();
    if let Some(m) = auth_method {
        push_str_prop(0x15, m, &mut props);
    }
    if let Some(d) = auth_data {
        push_bin_prop(0x16, d, &mut props);
    }
    let mut body = vec![reason];
    push_varint(props.len(), &mut body);
    body.extend_from_slice(&props);

    let mut pkt = vec![0xF0];
    push_varint(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    pkt
}

fn parse_props_auth(body: &[u8]) -> (u8, Option<String>, Option<Vec<u8>>) {
    let reason = body[0];
    let (method, data) = parse_auth_props(&body[1..]);
    (reason, method, data)
}

fn parse_connack(body: &[u8]) -> (u8, Option<String>, Option<Vec<u8>>) {
    let reason = body[1];
    if body.len() <= 2 {
        return (reason, None, None);
    }
    let (method, data) = parse_auth_props(&body[2..]);
    (reason, method, data)
}

fn parse_auth_props(mut slice: &[u8]) -> (Option<String>, Option<Vec<u8>>) {
    if slice.is_empty() {
        return (None, None);
    }
    let mut plen = 0usize;
    let mut shift = 0u32;
    let mut idx = 0usize;
    while idx < slice.len() {
        let b = slice[idx];
        idx += 1;
        plen |= usize::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    slice = &slice[idx..idx + plen];
    let mut method = None;
    let mut data = None;
    let mut p = 0usize;
    while p < slice.len() {
        let id = slice[p];
        p += 1;
        match id {
            0x15 => {
                let len = u16::from_be_bytes([slice[p], slice[p + 1]]) as usize;
                p += 2;
                method = Some(String::from_utf8(slice[p..p + len].to_vec()).unwrap());
                p += len;
            }
            0x16 => {
                let len = u16::from_be_bytes([slice[p], slice[p + 1]]) as usize;
                p += 2;
                data = Some(slice[p..p + len].to_vec());
                p += len;
            }
            0x1C => {
                let len = u16::from_be_bytes([slice[p], slice[p + 1]]) as usize;
                p += 2 + len;
            }
            0x1F | 0x12 => {
                let len = u16::from_be_bytes([slice[p], slice[p + 1]]) as usize;
                p += 2 + len;
            }
            0x21 | 0x22 => p += 2,
            0x11 | 0x27 => p += 4,
            0x26 => {
                let klen = u16::from_be_bytes([slice[p], slice[p + 1]]) as usize;
                p += 2 + klen;
                let vlen = u16::from_be_bytes([slice[p], slice[p + 1]]) as usize;
                p += 2 + vlen;
            }
            other => panic!("unexpected prop {other}"),
        }
    }
    (method, data)
}

fn scram_client_final(
    sha512: bool,
    client_first_bare: &str,
    server_first: &str,
    password: &str,
) -> (String, String) {
    let mut r = "";
    let mut s = "";
    let mut i = 0u32;
    for part in server_first.split(',') {
        if let Some(v) = part.strip_prefix("r=") {
            r = v;
        } else if let Some(v) = part.strip_prefix("s=") {
            s = v;
        } else if let Some(v) = part.strip_prefix("i=") {
            i = v.parse().unwrap();
        }
    }
    let salt = base64::engine::general_purpose::STANDARD.decode(s).unwrap();
    let (pbkdf2_alg, hmac_alg, digest_alg, hlen) = if sha512 {
        (
            pbkdf2::PBKDF2_HMAC_SHA512,
            hmac::HMAC_SHA512,
            &digest::SHA512,
            64,
        )
    } else {
        (
            pbkdf2::PBKDF2_HMAC_SHA256,
            hmac::HMAC_SHA256,
            &digest::SHA256,
            32,
        )
    };
    let mut salted = vec![0u8; hlen];
    pbkdf2::derive(
        pbkdf2_alg,
        NonZeroU32::new(i).unwrap(),
        &salt,
        password.as_bytes(),
        &mut salted,
    );
    let key = hmac::Key::new(hmac_alg, &salted);
    let client_key = hmac::sign(&key, b"Client Key");
    let stored_key = digest::digest(digest_alg, client_key.as_ref());
    let server_key = hmac::sign(&key, b"Server Key");

    let without_proof = format!("c=biws,r={r}");
    let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
    let client_sig = hmac::sign(
        &hmac::Key::new(hmac_alg, stored_key.as_ref()),
        auth_message.as_bytes(),
    );
    let proof: Vec<u8> = client_key
        .as_ref()
        .iter()
        .zip(client_sig.as_ref().iter())
        .map(|(a, b)| a ^ b)
        .collect();
    let server_sig = hmac::sign(
        &hmac::Key::new(hmac_alg, server_key.as_ref()),
        auth_message.as_bytes(),
    );
    let client_final = format!(
        "{without_proof},p={}",
        base64::engine::general_purpose::STANDARD.encode(proof)
    );
    let expected_server_final = format!(
        "v={}",
        base64::engine::general_purpose::STANDARD.encode(server_sig.as_ref())
    );
    (client_final, expected_server_final)
}

#[tokio::test]
async fn scram_sha256_and_sha512_via_api_and_socket() {
    let kernel = boot_kernel("scram", "").await;
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let http = reqwest::Client::new();

    let create_authn = http
        .post(format!("{base}/api/v1/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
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

    let get_authn = http
        .get(format!("{base}/api/v1/authentication/{authn_id}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get scram authn");
    assert_eq!(get_authn.status(), 200);
    let get_json: serde_json::Value = get_authn.json().await.expect("get authn json");
    assert_eq!(get_json["mechanism"], "scram");

    let create_user = http
        .post(format!("{base}/api/v1/authentication/{authn_id}/users"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "user_id": "user1",
            "password": "secretpass"
        }))
        .send()
        .await
        .expect("create user1");
    assert_eq!(create_user.status(), 201);

    let list_users = http
        .get(format!("{base}/api/v1/authentication/{authn_id}/users"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("list users");
    assert_eq!(list_users.status(), 200);
    let list_json: serde_json::Value = list_users.json().await.expect("users json");
    assert!(list_json["data"].is_array());

    for (method, sha512) in [("SCRAM-SHA-256", false), ("SCRAM-SHA-512", true)] {
        let mut sock = dial(kernel.mqtt_port).await;
        let client_first_bare = "n=user1,r=clientnonce123";
        let client_first = format!("n,,{client_first_bare}");
        send(
            &mut sock,
            &connect_v5(
                &format!("cid-{method}"),
                Some(method),
                Some(client_first.as_bytes()),
            ),
        )
        .await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0xF0, "server sends AUTH challenge");
        let (reason, resp_method, data) = parse_props_auth(&body);
        assert_eq!(reason, 0x18);
        assert_eq!(resp_method.as_deref(), Some(method));
        let server_first = String::from_utf8(data.expect("server-first")).expect("utf8");

        let (client_final, expected_server_final) =
            scram_client_final(sha512, client_first_bare, &server_first, "secretpass");
        send(
            &mut sock,
            &auth_v5(0x18, Some(method), Some(client_final.as_bytes())),
        )
        .await;

        let (chead, cbody) = recv(&mut sock).await;
        assert_eq!(chead & 0xF0, 0x20, "server sends CONNACK");
        let (creason, cmethod, cdata) = parse_connack(&cbody);
        assert_eq!(creason, 0x00, "CONNACK success for {method}");
        assert_eq!(cmethod.as_deref(), Some(method));
        assert_eq!(
            String::from_utf8(cdata.expect("server-final")).expect("utf8"),
            expected_server_final
        );
    }

    kernel.finish().await;
}

#[tokio::test]
async fn scram_rejects_bad_proof_and_unknown_user_with_0x86() {
    let kernel = boot_kernel("scram-reject", "").await;
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let http = reqwest::Client::new();

    let create_authn = http
        .post(format!("{base}/api/v1/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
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

    let res = http
        .post(format!("{base}/api/v1/authentication/{authn_id}/users"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "user_id": "user1",
            "password": "secretpass"
        }))
        .send()
        .await
        .expect("create user1");
    assert_eq!(res.status(), 201);

    // Bad proof -> CONNACK 0x86 and socket closed.
    let mut bad_sock = dial(kernel.mqtt_port).await;
    let client_first_bare = "n=user1,r=noncebadproof";
    let client_first = format!("n,,{client_first_bare}");
    send(
        &mut bad_sock,
        &connect_v5(
            "cid-bad-proof",
            Some("SCRAM-SHA-256"),
            Some(client_first.as_bytes()),
        ),
    )
    .await;
    let (_h, body) = recv(&mut bad_sock).await;
    let server_first = String::from_utf8(parse_props_auth(&body).2.unwrap()).unwrap();
    let (bad_final, _) = scram_client_final(false, client_first_bare, &server_first, "wrongpass");
    send(
        &mut bad_sock,
        &auth_v5(0x18, Some("SCRAM-SHA-256"), Some(bad_final.as_bytes())),
    )
    .await;
    let (chead, cbody) = recv(&mut bad_sock).await;
    assert_eq!(chead & 0xF0, 0x20);
    assert_eq!(cbody[1], 0x86);
    expect_closed(&mut bad_sock).await;

    // Unknown user -> CONNACK 0x86 and socket closed.
    let mut unk_sock = dial(kernel.mqtt_port).await;
    send(
        &mut unk_sock,
        &connect_v5(
            "cid-unknown-user",
            Some("SCRAM-SHA-256"),
            Some(b"n,,n=no_such_user,r=nonceunk"),
        ),
    )
    .await;
    let (uhead, ubody) = recv(&mut unk_sock).await;
    assert_eq!(uhead & 0xF0, 0x20);
    assert_eq!(ubody[1], 0x86);
    expect_closed(&mut unk_sock).await;

    kernel.finish().await;
}

#[tokio::test]
async fn connect_protocol_errors_and_pre_connack_packets() {
    let kernel = boot_kernel("proto", "").await;
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let http = reqwest::Client::new();

    let create_authn = http
        .post(format!("{base}/api/v1/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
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

    let res = http
        .post(format!("{base}/api/v1/authentication/{authn_id}/users"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "user_id": "user1",
            "password": "secretpass"
        }))
        .send()
        .await
        .expect("create user1");
    assert_eq!(res.status(), 201);

    // Unknown auth method -> CONNACK 0x8C.
    let mut s1 = dial(kernel.mqtt_port).await;
    send(
        &mut s1,
        &connect_v5("cid-unk-method", Some("UNKNOWN-MECH"), None),
    )
    .await;
    let (h, b) = recv(&mut s1).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x8C);
    expect_closed(&mut s1).await;

    // Auth data without auth method -> CONNACK 0x82.
    let mut s2 = dial(kernel.mqtt_port).await;
    send(&mut s2, &connect_v5("cid-data-only", None, Some(b"data"))).await;
    let (h, b) = recv(&mut s2).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x82);
    expect_closed(&mut s2).await;

    // AUTH 0x00 during initial handshake -> CONNACK 0x82.
    let mut s3 = dial(kernel.mqtt_port).await;
    send(
        &mut s3,
        &connect_v5(
            "cid-auth-00",
            Some("SCRAM-SHA-256"),
            Some(b"n,,n=user1,r=nonce00"),
        ),
    )
    .await;
    let _ = recv(&mut s3).await;
    send(&mut s3, &auth_v5(0x00, Some("SCRAM-SHA-256"), None)).await;
    let (h, b) = recv(&mut s3).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x82);
    expect_closed(&mut s3).await;

    // PUBLISH before CONNACK -> socket closed.
    let mut s4 = dial(kernel.mqtt_port).await;
    send(
        &mut s4,
        &connect_v5(
            "cid-pub-early",
            Some("SCRAM-SHA-256"),
            Some(b"n,,n=user1,r=noncepub"),
        ),
    )
    .await;
    let _ = recv(&mut s4).await;
    send(&mut s4, &[0x30, 0x05, 0x00, 0x01, b'a', 0x00, b'x']).await;
    expect_closed(&mut s4).await;

    // DISCONNECT before CONNACK -> clean close.
    let mut s5 = dial(kernel.mqtt_port).await;
    send(
        &mut s5,
        &connect_v5(
            "cid-disc-early",
            Some("SCRAM-SHA-256"),
            Some(b"n,,n=user1,r=noncedisc"),
        ),
    )
    .await;
    let _ = recv(&mut s5).await;
    send(&mut s5, &[0xE0, 0x00]).await;
    expect_closed(&mut s5).await;

    // MQTT 3.1.1 CONNECT with property 0x15 -> socket closed.
    let mut s6 = dial(kernel.mqtt_port).await;
    send(
        &mut s6,
        b"\x10\x15\x00\x04MQTT\x04\x02\x00\x3c\x00\x03cid\x15\x00\x03JWT",
    )
    .await;
    expect_closed(&mut s6).await;

    // Pre-CONNACK AUTH 0x18 omitting Authentication Method -> CONNACK 0x82.
    let mut s7 = dial(kernel.mqtt_port).await;
    let bare_missing = "n=user1,r=noncemissing";
    let first_missing = format!("n,,{bare_missing}");
    send(
        &mut s7,
        &connect_v5(
            "cid-auth-missing-method",
            Some("SCRAM-SHA-256"),
            Some(first_missing.as_bytes()),
        ),
    )
    .await;
    let (h, b) = recv(&mut s7).await;
    assert_eq!(h & 0xF0, 0xF0);
    let server_first = String::from_utf8(parse_props_auth(&b).2.expect("server-first")).unwrap();
    let (valid_final, _) = scram_client_final(false, bare_missing, &server_first, "secretpass");
    send(&mut s7, &auth_v5(0x18, None, Some(valid_final.as_bytes()))).await;
    let (h, b) = recv(&mut s7).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x82);
    expect_closed(&mut s7).await;

    // Pre-CONNACK AUTH 0x18 with mismatched Authentication Method -> CONNACK 0x82.
    let mut s8 = dial(kernel.mqtt_port).await;
    let bare_mismatch = "n=user1,r=noncemismatch";
    let first_mismatch = format!("n,,{bare_mismatch}");
    send(
        &mut s8,
        &connect_v5(
            "cid-auth-mismatch-method",
            Some("SCRAM-SHA-256"),
            Some(first_mismatch.as_bytes()),
        ),
    )
    .await;
    let (h, b) = recv(&mut s8).await;
    assert_eq!(h & 0xF0, 0xF0);
    let server_first = String::from_utf8(parse_props_auth(&b).2.expect("server-first")).unwrap();
    let (valid_final, _) = scram_client_final(false, bare_mismatch, &server_first, "secretpass");
    send(
        &mut s8,
        &auth_v5(0x18, Some("JWT"), Some(valid_final.as_bytes())),
    )
    .await;
    let (h, b) = recv(&mut s8).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x82);
    expect_closed(&mut s8).await;

    // Re-authentication with unsupported method (SCRAM-SHA-512) -> DISCONNECT 0x8C.
    let mut s9 = dial(kernel.mqtt_port).await;
    let bare_512 = "n=user1,r=nonce512reauth";
    let first_512 = format!("n,,{bare_512}");
    send(
        &mut s9,
        &connect_v5(
            "cid-reauth-512-unsupported",
            Some("SCRAM-SHA-512"),
            Some(first_512.as_bytes()),
        ),
    )
    .await;
    let (h, b) = recv(&mut s9).await;
    assert_eq!(h & 0xF0, 0xF0);
    let server_first = String::from_utf8(parse_props_auth(&b).2.expect("server-first")).unwrap();
    let (valid_final, _) = scram_client_final(true, bare_512, &server_first, "secretpass");
    send(
        &mut s9,
        &auth_v5(0x18, Some("SCRAM-SHA-512"), Some(valid_final.as_bytes())),
    )
    .await;
    let (h, b) = recv(&mut s9).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x00);
    send(
        &mut s9,
        &auth_v5(0x19, Some("SCRAM-SHA-512"), Some(first_512.as_bytes())),
    )
    .await;
    let (h, b) = recv(&mut s9).await;
    assert_eq!(h & 0xF0, 0xE0);
    assert_eq!(b.first().copied().unwrap_or(0), 0x8C);
    expect_closed(&mut s9).await;

    kernel.finish().await;
}

#[tokio::test]
async fn jwt_enhanced_auth_connect_and_reject() {
    let signing = TestSigningKey::generate("pv13-key");
    let jwks = TestJwksServer::start(vec![signing.jwk_json()]).await;
    let cert_path = std::env::temp_dir().join(format!("pv13-jwks-{}.pem", std::process::id()));
    std::fs::write(&cert_path, jwks_test_support::TEST_CERT_PEM).expect("write cert");
    let extra = format!(
        "\n[jwks]\n\
         url = \"{}\"\n\
         issuer = \"https://issuer.example\"\n\
         audience = \"indra-mqtt\"\n\
         ca_cert = \"{}\"\n",
        jwks.url(),
        cert_path.display()
    );
    let kernel = boot_kernel("jwt", &extra).await;
    let token = signing.mint("https://issuer.example", "indra-mqtt", 3600, false);

    // Valid JWT -> CONNACK 0x00 echoing Authentication Method = "JWT" (0x15).
    let mut ok_sock = dial(kernel.mqtt_port).await;
    send(
        &mut ok_sock,
        &connect_v5("cid-jwt-ok", Some("JWT"), Some(token.as_bytes())),
    )
    .await;
    let (h, b) = recv(&mut ok_sock).await;
    assert_eq!(h & 0xF0, 0x20);
    let (creason, cmethod, cdata) = parse_connack(&b);
    assert_eq!(creason, 0x00);
    assert_eq!(
        cmethod.as_deref(),
        Some("JWT"),
        "JWT CONNACK echoes Authentication Method"
    );
    assert!(cdata.is_none(), "JWT CONNACK omits Authentication Data");

    // Invalid JWT -> CONNACK 0x86 and socket closed.
    let mut bad_sock = dial(kernel.mqtt_port).await;
    send(
        &mut bad_sock,
        &connect_v5("cid-jwt-bad", Some("JWT"), Some(b"not.a.jwt")),
    )
    .await;
    let (h, b) = recv(&mut bad_sock).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x86);
    expect_closed(&mut bad_sock).await;

    // Missing auth data -> CONNACK 0x86 and socket closed.
    let mut miss_sock = dial(kernel.mqtt_port).await;
    send(
        &mut miss_sock,
        &connect_v5("cid-jwt-miss", Some("JWT"), None),
    )
    .await;
    let (h, b) = recv(&mut miss_sock).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(b[1], 0x86);
    expect_closed(&mut miss_sock).await;

    let _ = std::fs::remove_file(&cert_path);
    kernel.finish().await;
}

#[tokio::test]
async fn refused_bind_does_not_increment_connections_and_closes() {
    let kernel = boot_kernel("refused-bind", "[auth]\nallow_anonymous = false\n").await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect_v5("cid-refused-bind", None, None)).await;
    let (h, b) = recv(&mut sock).await;
    assert_eq!(h & 0xF0, 0x20);
    let (reason, _, _) = parse_connack(&b);
    assert_ne!(reason, 0);
    expect_closed(&mut sock).await;

    let http = reqwest::Client::new();
    let stats: serde_json::Value = http
        .get(format!("http://127.0.0.1:{}/api/v1/stats", kernel.api_port))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get stats")
        .error_for_status()
        .expect("stats status")
        .json()
        .await
        .expect("stats json");
    assert_eq!(stats[0]["connections.count"], 0);
    assert_eq!(stats[0]["connections.max"], 0);

    kernel.finish().await;
}
