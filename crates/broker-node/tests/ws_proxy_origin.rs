//! Real WebSocket (`ws` and `wss`) integration tests for Origin checks,
//! trusted proxy header IP resolution, `indra.toml` startup config, and
//! live updates via `/api/v5/listeners/{id}`.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rustls::pki_types::pem::PemObject as _;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const BOOT: Duration = Duration::from_secs(60);
const API_KEY: &str = "ws-proxy-origin-test-key-01";

struct Kernel {
    child: tokio::process::Child,
    ws: u16,
    wss: u16,
    api: u16,
    dirs: [std::path::PathBuf; 2],
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        for d in &self.dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

async fn io<T>(m: &str, f: impl std::future::Future<Output = std::io::Result<T>>) -> T {
    tokio::time::timeout(STEP, f).await.expect(m).expect(m)
}

fn kernel_binary() -> std::path::PathBuf {
    if let Some(b) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return b.into();
    }
    let m = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    [
        "../../target/debug/indramqtt",
        "../../target/ci-check/debug/indramqtt",
    ]
    .into_iter()
    .map(|r| m.join(r))
    .find(|p| p.is_file())
    .expect("kernel binary not found")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn dial(port: u16) -> tokio::net::TcpStream {
    tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap()
}

async fn api(
    port: u16,
    method: reqwest::Method,
    path: &str,
    body: Option<serde_json::Value>,
) -> reqwest::Response {
    let req = reqwest::Client::new()
        .request(method, format!("http://127.0.0.1:{port}{path}"))
        .bearer_auth(API_KEY);
    let req = if let Some(b) = body {
        req.json(&b)
    } else {
        req
    };
    req.send().await.unwrap()
}

async fn boot_kernel(name: &str, ws_extra: &str, wss_extra: &str) -> Kernel {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tag = format!("wspo-{name}-{}-{ns}", std::process::id());
    let dirs = [
        std::env::temp_dir().join(format!("indramqtt-{tag}-data")),
        std::env::temp_dir().join(format!("indramqtt-{tag}-cfg")),
    ];
    std::fs::create_dir_all(&dirs[1]).unwrap();
    let [bl, mqtt, ws, wss, api_port] = loop {
        let p = [
            free_port(),
            free_port(),
            free_port(),
            free_port(),
            free_port(),
        ];
        if (0..5).all(|i| ((i + 1)..5).all(|j| p[i] != p[j])) {
            break p;
        }
    };
    let cfg = format!(
        "[node]\nid = \"{tag}\"\ndata_dir = \"{}\"\nbrokerlink_bind = \"127.0.0.1:{bl}\"\n\
         [listeners.tcp]\nbind = \"127.0.0.1:{mqtt}\"\n[listeners.ws]\nbind = \"127.0.0.1:{ws}\"\n{ws_extra}\n\
         [listeners.wss]\nbind = \"127.0.0.1:{wss}\"\n{wss_extra}\n[listeners.api]\nbind = \"127.0.0.1:{api_port}\"\n\
         [logging]\nlevel = \"warn\"\n",
        dirs[0].display(),
    );
    std::fs::write(dirs[1].join("indra.toml"), cfg).unwrap();
    let mut child = tokio::process::Command::new(kernel_binary())
        .args([
            "--config-dir",
            &dirs[1].to_string_lossy(),
            "--allow-anonymous",
        ])
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let http = reqwest::Client::new();
    let deadline = Instant::now() + BOOT;
    loop {
        if let Ok(Some(st)) = child.try_wait() {
            panic!("kernel exited early: {st}");
        }
        if http
            .get(format!("http://127.0.0.1:{api_port}/healthz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return Kernel {
                child,
                ws,
                wss,
                api: api_port,
                dirs,
            };
        }
        assert!(Instant::now() < deadline, "kernel boot timeout");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn ws_handshake<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    s: &mut S,
    port: u16,
    hdrs: &[(&str, &str)],
) -> String {
    let mut req = format!(
        "GET /mqtt HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n"
    );
    for (k, v) in hdrs {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    io("ws write", s.write_all(req.as_bytes())).await;
    let (mut head, mut byte) = (Vec::new(), [0u8; 1]);
    loop {
        io("ws read", s.read_exact(&mut byte)).await;
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            return String::from_utf8_lossy(&head)
                .lines()
                .next()
                .unwrap_or_default()
                .to_string();
        }
        assert!(head.len() <= 8192);
    }
}

fn connect311(cid: &str) -> Vec<u8> {
    let id = cid.as_bytes();
    let mut pkt = vec![
        0x10,
        (12 + id.len()) as u8,
        0,
        4,
        b'M',
        b'Q',
        b'T',
        b'T',
        4,
        2,
        0,
        60,
    ];
    pkt.extend_from_slice(&(id.len() as u16).to_be_bytes());
    pkt.extend_from_slice(id);
    pkt
}

async fn ws_send<S: AsyncWriteExt + Unpin>(s: &mut S, op: u8, pay: &[u8]) {
    const M: [u8; 4] = [0x12, 0x34, 0x56, 0x78];
    let mut f = vec![0x80 | op, 0x80 | pay.len() as u8];
    f.extend_from_slice(&M);
    f.extend(pay.iter().enumerate().map(|(i, b)| b ^ M[i % 4]));
    io("ws frame write", s.write_all(&f)).await;
}

async fn ws_recv<S: AsyncReadExt + AsyncWriteExt + Unpin>(s: &mut S) -> (u8, Vec<u8>) {
    loop {
        let mut h = [0u8; 2];
        io("ws frame head", s.read_exact(&mut h)).await;
        let mut pay = vec![0u8; (h[1] & 0x7F) as usize];
        io("ws frame pay", s.read_exact(&mut pay)).await;
        match h[0] & 0x0F {
            op @ (0x2 | 0x8 | 0xA) => return (op, pay),
            0x9 => ws_send(s, 0xA, &pay).await,
            op => panic!("unexpected WS opcode {op}"),
        }
    }
}

async fn ws_status(k: &Kernel, hdrs: &[(&str, &str)]) -> String {
    ws_handshake(&mut dial(k.ws).await, k.ws, hdrs).await
}

async fn put_ws(k: &Kernel, ws: serde_json::Value) {
    let r = api(
        k.api,
        reqwest::Method::PUT,
        "/api/v5/listeners/ws:default",
        Some(json!({ "websocket": ws })),
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::OK);
}

async fn conn_ip<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    s: &mut S,
    port: u16,
    api_port: u16,
    cid: &str,
    hdrs: &[(&str, &str)],
) -> String {
    assert!(ws_handshake(s, port, hdrs).await.contains("101"));
    ws_send(s, 0x2, &connect311(cid)).await;
    let (op, pay) = ws_recv(s).await;
    assert_eq!((op, &pay[..4]), (0x2, [0x20, 0x02, 0x00, 0x00].as_slice()));
    let r = api(
        api_port,
        reqwest::Method::GET,
        &format!("/api/v5/clients/{cid}"),
        None,
    )
    .await;
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = r.json().await.unwrap();
    ws_send(s, 0x8, &[]).await;
    body["ip_address"].as_str().unwrap().to_string()
}

async fn ws_ip(k: &Kernel, cid: &str, hdrs: &[(&str, &str)]) -> String {
    conn_ip(&mut dial(k.ws).await, k.ws, k.api, cid, hdrs).await
}

#[tokio::test]
async fn ws_startup_empty_proxy_address_allow_ignores_forwarded_header() {
    let k = boot_kernel(
        "empty-allow",
        "proxy_address_header = \"x-forwarded-for\"\nproxy_address_allow = []\n",
        "",
    )
    .await;
    assert_eq!(
        ws_ip(
            &k,
            "ws-empty-allow-cli",
            &[("X-Forwarded-For", "198.51.100.77")]
        )
        .await,
        "127.0.0.1"
    );
    k.finish().await;
}

#[tokio::test]
async fn ws_origin_validation_and_live_updates() {
    let k = boot_kernel("origin", "", "").await;
    assert!(ws_status(&k, &[("Origin", "https://evil.example")])
        .await
        .contains("101"));
    put_ws(
        &k,
        json!({
            "check_origin_enable": true,
            "allow_origin_absence": false,
            "check_origins": "https://app.example, https://admin.example:8443"
        }),
    )
    .await;
    for (hdrs, want) in [
        (&[("Origin", "https://evil.example")][..], "403"),
        (&[][..], "403"),
        (&[("Origin", "https://app.example")][..], "101"),
    ] {
        assert!(ws_status(&k, hdrs).await.contains(want));
    }
    put_ws(&k, json!({ "allow_origin_absence": true })).await;
    assert!(ws_status(&k, &[]).await.contains("101"));
    k.finish().await;
}

#[tokio::test]
async fn ws_proxy_header_resolution_modes_and_ip_ban() {
    let k = boot_kernel("proxy", "", "").await;
    put_ws(
        &k,
        json!({ "proxy_address_header": "x-forwarded-for", "proxy_address_allow": ["10.0.0.0/8"] }),
    )
    .await;
    assert_eq!(
        ws_ip(
            &k,
            "ws-untrusted-cli",
            &[("X-Forwarded-For", "198.51.100.10")]
        )
        .await,
        "127.0.0.1"
    );

    put_ws(
        &k,
        json!({ "proxy_address_allow": ["127.0.0.1/32", "10.0.0.0/8"] }),
    )
    .await;
    for (cid, xff, exp) in [
        ("ws-single-cli", "198.51.100.11", "198.51.100.11"),
        (
            "ws-multi-cli",
            "203.0.113.5, 198.51.100.22, 10.0.0.5, 127.0.0.1",
            "198.51.100.22",
        ),
        ("ws-all-trusted-cli", "10.0.0.1, 10.0.0.2", "10.0.0.1"),
        ("ws-invalid-hdr-cli", "not-an-ip", "127.0.0.1"),
    ] {
        assert_eq!(
            ws_ip(&k, cid, &[("X-Forwarded-For", xff)]).await,
            exp,
            "{cid}"
        );
    }

    put_ws(&k, json!({ "proxy_address_allow": ["0.0.0.0/0"] })).await;
    assert_eq!(
        ws_ip(&k, "ws-v6-hdr-cli", &[("X-Forwarded-For", "2001:db8::42")]).await,
        "2001:db8::42"
    );

    let ban = api(
        k.api,
        reqwest::Method::POST,
        "/api/v5/banned",
        Some(json!({ "as": "peerhost", "who": "198.51.100.99" })),
    )
    .await;
    assert!(ban.status().is_success());

    let mut s = dial(k.ws).await;
    assert!(
        ws_handshake(&mut s, k.ws, &[("X-Forwarded-For", "198.51.100.99")])
            .await
            .contains("101")
    );
    ws_send(&mut s, 0x2, &connect311("ws-banned-ip-cli")).await;
    let (op, pay) = ws_recv(&mut s).await;
    assert_eq!((op, pay[0]), (0x2, 0x20));
    assert_ne!(pay[3], 0, "banned resolved IP is refused");
    k.finish().await;
}

#[tokio::test]
async fn wss_origin_rejection_and_trusted_proxy_ip() {
    let cert_dir = std::env::temp_dir().join(format!("indramqtt-wss-certs-{}", std::process::id()));
    std::fs::create_dir_all(&cert_dir).unwrap();
    let ca_k = rcgen::KeyPair::generate().unwrap();
    let mut ca_p = rcgen::CertificateParams::new(vec![]).unwrap();
    ca_p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_p.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca = ca_p.self_signed(&ca_k).unwrap();
    let srv_k = rcgen::KeyPair::generate().unwrap();
    let mut srv_p =
        rcgen::CertificateParams::new(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    srv_p.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let srv = srv_p.signed_by(&srv_k, &ca, &ca_k).unwrap();
    let (cert_p, key_p) = (
        cert_dir.join("server-cert.pem"),
        cert_dir.join("server-key.pem"),
    );
    std::fs::write(&cert_p, srv.pem()).unwrap();
    std::fs::write(&key_p, srv_k.serialize_pem()).unwrap();

    let wss_extra = format!(
        "enabled = true\ncert_file = \"{}\"\nkey_file = \"{}\"\ncheck_origin_enable = true\n\
         allow_origin_absence = false\ncheck_origins = \"https://wss.example\"\n\
         proxy_address_header = \"x-forwarded-for\"\nproxy_address_allow = [\"127.0.0.1/32\"]\n",
        cert_p.display(),
        key_p.display(),
    );
    let k = boot_kernel("wss", "", &wss_extra).await;

    let mut roots = rustls::RootCertStore::empty();
    for c in rustls::pki_types::CertificateDer::pem_slice_iter(ca.pem().as_bytes()) {
        roots.add(c.unwrap()).unwrap();
    }
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let conn = tokio_rustls::TlsConnector::from(Arc::new(cfg));
    let sname = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).unwrap();

    let mut tls_bad = conn
        .connect(sname.clone(), dial(k.wss).await)
        .await
        .unwrap();
    assert!(
        ws_handshake(&mut tls_bad, k.wss, &[("Origin", "https://bad.example")])
            .await
            .contains("403")
    );
    drop(tls_bad);

    let mut tls_ok = conn.connect(sname, dial(k.wss).await).await.unwrap();
    let ip = conn_ip(
        &mut tls_ok,
        k.wss,
        k.api,
        "wss-proxy-cli",
        &[
            ("Origin", "https://wss.example"),
            ("X-Forwarded-For", "198.51.100.55"),
        ],
    )
    .await;
    assert_eq!(ip, "198.51.100.55");
    k.finish().await;
    let _ = std::fs::remove_dir_all(&cert_dir);
}

async fn ws_handshake_with_subprotocol(
    s: &mut tokio::net::TcpStream,
    port: u16,
    subprotocol: Option<&str>,
) -> (String, String) {
    let mut req = format!(
        "GET /mqtt HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
    );
    if let Some(proto) = subprotocol {
        req.push_str(&format!("Sec-WebSocket-Protocol: {proto}\r\n"));
    }
    req.push_str("\r\n");
    io("ws subproto write", s.write_all(req.as_bytes())).await;
    let (mut head, mut byte) = (Vec::new(), [0u8; 1]);
    loop {
        io("ws subproto read", s.read_exact(&mut byte)).await;
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            let full = String::from_utf8_lossy(&head).to_string();
            let status = full.lines().next().unwrap_or_default().to_string();
            return (status, full);
        }
        assert!(head.len() <= 8192);
    }
}

/// All documented MQTT WebSocket subprotocol tokens are negotiated and echoed,
/// while missing or unsupported tokens receive HTTP 400 Bad Request.
/// When the broker rejects equivalent MQTT subprotocols,
/// `assert!(status.starts_with("HTTP/1.1 101"), "accepted {offered}")` is the assertion that fails.
#[tokio::test]
async fn t_ws_sub_protocols_mqtt_equivalents() {
    let k = boot_kernel("subproto", "", "").await;

    for (offered, expected) in [
        ("mqtt", "mqtt"),
        ("mqttv3.1", "mqttv3.1"),
        ("mqttv3.1.1", "mqttv3.1.1"),
        ("mqtt-v3", "mqtt-v3"),
        ("mqtt-v3.1.1", "mqtt-v3.1.1"),
        ("mqtt-v5", "mqtt-v5"),
        ("chat, MQTTv3.1.1", "MQTTv3.1.1"),
    ] {
        let mut s = dial(k.ws).await;
        let (status, head) = ws_handshake_with_subprotocol(&mut s, k.ws, Some(offered)).await;
        assert!(
            status.starts_with("HTTP/1.1 101"),
            "expected 101 for {offered}, got: {status}"
        );
        let selected = head
            .lines()
            .find_map(|line| {
                let (name, val) = line.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("Sec-WebSocket-Protocol")
                    .then(|| val.trim().to_string())
            })
            .unwrap_or_default();
        assert_eq!(selected, expected, "echoed subprotocol for {offered}");

        if offered == "mqttv3.1.1" {
            ws_send(&mut s, 0x2, &connect311("subproto-cli")).await;
            let mut hdr = [0u8; 2];
            io("connack hdr", s.read_exact(&mut hdr)).await;
            assert_eq!(hdr[0] & 0x0F, 0x2, "binary frame");
            let mut pay = vec![0u8; (hdr[1] & 0x7F) as usize];
            io("connack pay", s.read_exact(&mut pay)).await;
            assert_eq!(pay[0], 0x20, "CONNACK received");
        }
    }

    for bad in [None, Some("not-mqtt")] {
        let mut s = dial(k.ws).await;
        let (status, _) = ws_handshake_with_subprotocol(&mut s, k.ws, bad).await;
        assert!(
            status.starts_with("HTTP/1.1 400"),
            "expected 400 for {bad:?}, got: {status}"
        );
    }

    k.finish().await;
}

#[tokio::test]
async fn ws_default_proxy_address_allow_ignores_forwarded_header() {
    let k = boot_kernel(
        "default-allow",
        "proxy_address_header = \"x-forwarded-for\"\n",
        "",
    )
    .await;
    assert_eq!(
        ws_ip(
            &k,
            "ws-default-empty-allow-cli",
            &[("X-Forwarded-For", "198.51.100.77")],
        )
        .await,
        "127.0.0.1"
    );
    k.finish().await;
}

#[test]
fn jwks_insecure_skip_verify_hidden_and_gated() {
    let bin = env!("CARGO_BIN_EXE_indramqtt");
    let help = std::process::Command::new(bin)
        .arg("--help")
        .output()
        .expect("run indramqtt --help");
    assert!(help.status.success());
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(
        !help_text.contains("jwks-insecure-skip-verify"),
        "--jwks-insecure-skip-verify must be hidden from --help"
    );

    let out = std::process::Command::new(bin)
        .arg("--jwks-insecure-skip-verify")
        .env_remove("INDRA_ALLOW_INSECURE_TEST_FLAGS")
        .output()
        .expect("run indramqtt with --jwks-insecure-skip-verify");
    assert!(
        !out.status.success(),
        "--jwks-insecure-skip-verify must fail without INDRA_ALLOW_INSECURE_TEST_FLAGS=1"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("INDRA_ALLOW_INSECURE_TEST_FLAGS=1"),
        "expected env var hint in stderr, got: {stderr}"
    );

    // Allowed path: INDRA_ALLOW_INSECURE_TEST_FLAGS=1 is exempted from
    // load_layered unknown-setting rejection and allows startup with the flag.
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let cfg_dir =
        std::env::temp_dir().join(format!("indramqtt-jwks-flag-{}-{ns}", std::process::id()));
    std::fs::create_dir_all(&cfg_dir).expect("create temp cfg dir");
    let ok = std::process::Command::new(bin)
        .arg("--check-config")
        .arg("--jwks-insecure-skip-verify")
        .arg("--config-dir")
        .arg(&cfg_dir)
        .env("INDRA_ALLOW_INSECURE_TEST_FLAGS", "1")
        .output()
        .expect("run indramqtt --check-config with INDRA_ALLOW_INSECURE_TEST_FLAGS=1");
    let _ = std::fs::remove_dir_all(&cfg_dir);
    assert!(
        ok.status.success(),
        "--jwks-insecure-skip-verify must succeed with INDRA_ALLOW_INSECURE_TEST_FLAGS=1: stdout={} stderr={}",
        String::from_utf8_lossy(&ok.stdout),
        String::from_utf8_lossy(&ok.stderr),
    );
    assert!(
        String::from_utf8_lossy(&ok.stdout).contains("ok"),
        "expected ok from --check-config, got: {}",
        String::from_utf8_lossy(&ok.stdout)
    );
}

#[tokio::test]
async fn jwks_insecure_skip_verify_boots_real_broker_when_allowed() {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tag = format!("jwks-allow-{}-{ns}", std::process::id());
    let data_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
    let cfg_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
    std::fs::create_dir_all(&cfg_dir).expect("create cfg dir");
    let (bl, tcp, api_port) = (free_port(), free_port(), free_port());
    let toml_body = format!(
        concat!(
            "[node]\n",
            "id = \"{tag}\"\n",
            "data_dir = \"{data}\"\n",
            "brokerlink_bind = \"127.0.0.1:{bl}\"\n",
            "[listeners.tcp]\n",
            "bind = \"127.0.0.1:{tcp}\"\n",
            "native = true\n",
            "[listeners.tls]\n",
            "enabled = false\n",
            "[listeners.ws]\n",
            "enabled = false\n",
            "[listeners.wss]\n",
            "enabled = false\n",
            "[listeners.api]\n",
            "bind = \"127.0.0.1:{api_port}\"\n",
            "[logging]\n",
            "level = \"warn\"\n",
        ),
        tag = tag,
        data = data_dir.display(),
        bl = bl,
        tcp = tcp,
        api_port = api_port,
    );
    std::fs::write(cfg_dir.join("indra.toml"), toml_body).expect("write indra.toml");
    let mut child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&cfg_dir)
        .arg("--jwks-insecure-skip-verify")
        .env("INDRA_ALLOW_INSECURE_TEST_FLAGS", "1")
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn indramqtt with --jwks-insecure-skip-verify");

    let client = reqwest::Client::new();
    let deadline = Instant::now() + BOOT;
    let mut ready = false;
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            let mut stderr = String::new();
            if let Some(mut pipe) = child.stderr.take() {
                let _ = pipe.read_to_string(&mut stderr).await;
            }
            let _ = std::fs::remove_dir_all(&data_dir);
            let _ = std::fs::remove_dir_all(&cfg_dir);
            panic!(
                "broker exited early ({status}) with INDRA_ALLOW_INSECURE_TEST_FLAGS=1: {stderr}"
            );
        }
        if let Ok(Ok(res)) = tokio::time::timeout(
            Duration::from_millis(400),
            client
                .get(format!("http://127.0.0.1:{api_port}/healthz"))
                .send(),
        )
        .await
        {
            if res.status().is_success() {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = child.kill().await;
    let _ = std::fs::remove_dir_all(&data_dir);
    let _ = std::fs::remove_dir_all(&cfg_dir);
    assert!(
        ready,
        "broker must become healthy when INDRA_ALLOW_INSECURE_TEST_FLAGS=1"
    );
}
