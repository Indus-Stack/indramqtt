//! Real-socket integration tests for hybrid post-quantum TLS key exchange (`X25519MLKEM768`).

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_config::{build_crypto_provider, BrokerConfig, PqcMode};
use rustls::pki_types::pem::PemObject as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const BOOT: Duration = Duration::from_secs(60);
const API_KEY: &str = "pqc-tls-test-key-01";

struct Kernel {
    child: tokio::process::Child,
    tls: u16,
    wss: u16,
    api: u16,
    dirs: [std::path::PathBuf; 3],
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        for d in &self.dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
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
    static RESERVED_PORTS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<u16>>> =
        std::sync::OnceLock::new();
    let reserved =
        RESERVED_PORTS.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
    for _ in 0..100 {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        if reserved.lock().unwrap().insert(port) {
            return port;
        }
    }
    panic!("failed to reserve an ephemeral port after 100 attempts");
}

fn generate_test_pki(dir: &std::path::Path) -> (String, std::path::PathBuf, std::path::PathBuf) {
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
    let cert_p = dir.join("server-cert.pem");
    let key_p = dir.join("server-key.pem");
    std::fs::write(&cert_p, srv.pem()).unwrap();
    std::fs::write(&key_p, srv_k.serialize_pem()).unwrap();
    (ca.pem(), cert_p, key_p)
}

async fn boot_kernel(name: &str, tls_extra: &str, wss_extra: &str) -> (Kernel, String) {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tag = format!("pqc-{name}-{}-{ns}", std::process::id());
    let dirs = [
        std::env::temp_dir().join(format!("indramqtt-{tag}-data")),
        std::env::temp_dir().join(format!("indramqtt-{tag}-cfg")),
        std::env::temp_dir().join(format!("indramqtt-{tag}-certs")),
    ];
    std::fs::create_dir_all(&dirs[0]).unwrap();
    std::fs::create_dir_all(&dirs[1]).unwrap();
    std::fs::create_dir_all(&dirs[2]).unwrap();
    let (ca_pem, cert_p, key_p) = generate_test_pki(&dirs[2]);

    let bl = free_port();
    let mqtt = free_port();
    let tls = free_port();
    let ws = free_port();
    let wss = free_port();
    let api_port = free_port();

    let tls_block = if tls_extra.is_empty() {
        format!("bind = \"127.0.0.1:{tls}\"")
    } else {
        format!(
            "enabled = true\nbind = \"127.0.0.1:{tls}\"\ncert_file = \"{}\"\nkey_file = \"{}\"\n{tls_extra}",
            cert_p.display(),
            key_p.display(),
        )
    };
    let wss_block = if wss_extra.is_empty() {
        format!("bind = \"127.0.0.1:{wss}\"")
    } else {
        format!(
            "enabled = true\nbind = \"127.0.0.1:{wss}\"\ncert_file = \"{}\"\nkey_file = \"{}\"\n{wss_extra}",
            cert_p.display(),
            key_p.display(),
        )
    };

    let cfg = format!(
        "[node]\nid = \"{tag}\"\ndata_dir = \"{}\"\nbrokerlink_bind = \"127.0.0.1:{bl}\"\n\
         [listeners.tcp]\nbind = \"127.0.0.1:{mqtt}\"\n\
         [listeners.tls]\n{tls_block}\n\
         [listeners.ws]\nbind = \"127.0.0.1:{ws}\"\n\
         [listeners.wss]\n{wss_block}\n\
         [listeners.api]\nbind = \"127.0.0.1:{api_port}\"\n\
         [logging]\nlevel = \"warn\"\n",
        dirs[0].display(),
    );
    std::fs::write(dirs[1].join("indra.toml"), cfg).unwrap();

    let stderr_path = dirs[0].join("stderr.log");
    let stderr_file = std::fs::File::create(&stderr_path).unwrap();
    let mut child = tokio::process::Command::new(kernel_binary())
        .args([
            "--config-dir",
            &dirs[1].to_string_lossy(),
            "--allow-anonymous",
        ])
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::from(stderr_file))
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let http = reqwest::Client::new();
    let deadline = Instant::now() + BOOT;
    loop {
        if let Ok(Some(st)) = child.try_wait() {
            let stderr = std::fs::read_to_string(&stderr_path).unwrap_or_default();
            panic!("kernel exited early: {st}\nstderr:\n{stderr}");
        }
        if http
            .get(format!("http://127.0.0.1:{api_port}/healthz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return (
                Kernel {
                    child,
                    tls,
                    wss,
                    api: api_port,
                    dirs,
                },
                ca_pem,
            );
        }
        assert!(Instant::now() < deadline, "kernel boot timeout");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn client_connector(ca_pem: &str, mode: PqcMode) -> tokio_rustls::TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    for c in rustls::pki_types::CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        roots.add(c.unwrap()).unwrap();
    }
    let provider = build_crypto_provider(mode);
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(cfg))
}

fn encode_mqtt5_connect(client_id: &str) -> Vec<u8> {
    let id = client_id.as_bytes();
    let mut body = Vec::new();
    body.extend_from_slice(&[0x00, 0x04]);
    body.extend_from_slice(b"MQTT");
    body.push(5); // MQTT 5.0
    body.push(0x02); // Clean Start
    body.extend_from_slice(&[0x00, 0x3C]); // Keepalive 60s
    body.push(0x00); // Properties len = 0
    body.extend_from_slice(&(id.len() as u16).to_be_bytes());
    body.extend_from_slice(id);
    let mut pkt = Vec::with_capacity(2 + body.len());
    pkt.push(0x10);
    assert!(body.len() < 128);
    pkt.push(body.len() as u8);
    pkt.extend_from_slice(&body);
    pkt
}

async fn mqtt5_connect(
    stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    client_id: &str,
) {
    let pkt = encode_mqtt5_connect(client_id);
    tokio::time::timeout(STEP, stream.write_all(&pkt))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(STEP, stream.flush())
        .await
        .unwrap()
        .unwrap();
    let mut hdr = [0u8; 4];
    tokio::time::timeout(STEP, stream.read_exact(&mut hdr))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hdr[0], 0x20, "expected CONNACK");
    assert_eq!(hdr[3], 0x00, "expected CONNACK reason code 0");
}

async fn api_get_text(port: u16, path: &str) -> String {
    let resp = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{port}{path}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "GET {path} -> {}",
        resp.status()
    );
    resp.text().await.unwrap()
}

async fn api_get_json(port: u16, path: &str) -> serde_json::Value {
    let resp = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{port}{path}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "GET {path} -> {}",
        resp.status()
    );
    resp.json().await.unwrap()
}

#[tokio::test]
async fn pqc_hybrid_default_negotiates_x25519mlkem768_and_falls_back_to_x25519() {
    let (k, ca_pem) = boot_kernel("hybrid", "verify = \"verify_none\"\n", "").await;
    let sname = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).unwrap();

    // 1. PQC-capable client negotiates X25519MLKEM768
    let pqc_conn = client_connector(&ca_pem, PqcMode::Hybrid);
    let tcp1 = tokio::net::TcpStream::connect(("127.0.0.1", k.tls))
        .await
        .unwrap();
    let mut tls1 = pqc_conn.connect(sname.clone(), tcp1).await.unwrap();
    let kx1 = tls1
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .expect("negotiated kx group");
    assert_eq!(kx1.name(), rustls::NamedGroup::X25519MLKEM768);
    mqtt5_connect(&mut tls1, "pqc-hybrid-cli").await;

    let metrics = api_get_text(k.api, "/api/v1/prometheus/node").await;
    assert!(
        metrics
            .contains("indramqtt_tls_handshakes_total{kx_group=\"X25519MLKEM768\",pqc=\"true\"} 1"),
        "missing PQC handshake metric in:\n{metrics}"
    );
    let info1 = api_get_json(k.api, "/api/v1/clients/pqc-hybrid-cli").await;
    assert_eq!(info1["tls_kx_group"], "X25519MLKEM768");
    assert_eq!(info1["tls_pqc"], true);

    // 2. Classical-only client falls back to X25519
    let classic_conn = client_connector(&ca_pem, PqcMode::Disabled);
    let tcp2 = tokio::net::TcpStream::connect(("127.0.0.1", k.tls))
        .await
        .unwrap();
    let mut tls2 = classic_conn.connect(sname, tcp2).await.unwrap();
    let kx2 = tls2
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .expect("negotiated kx group");
    assert_eq!(kx2.name(), rustls::NamedGroup::X25519);
    mqtt5_connect(&mut tls2, "pqc-classic-cli").await;

    let metrics2 = api_get_text(k.api, "/api/v1/prometheus/node").await;
    assert!(
        metrics2.contains("indramqtt_tls_handshakes_total{kx_group=\"X25519\",pqc=\"false\"} 1"),
        "missing classical handshake metric in:\n{metrics2}"
    );
    let info2 = api_get_json(k.api, "/api/v1/clients/pqc-classic-cli").await;
    assert_eq!(info2["tls_kx_group"], "X25519");
    assert_eq!(info2["tls_pqc"], false);

    drop(tls1);
    drop(tls2);
    k.finish().await;
}

#[tokio::test]
async fn pqc_required_accepts_pqc_and_rejects_classical_only() {
    let (k, ca_pem) = boot_kernel("required", "post_quantum = \"required\"\n", "").await;
    let sname = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).unwrap();

    // PQC client succeeds
    let pqc_conn = client_connector(&ca_pem, PqcMode::Hybrid);
    let tcp1 = tokio::net::TcpStream::connect(("127.0.0.1", k.tls))
        .await
        .unwrap();
    let mut tls1 = pqc_conn.connect(sname.clone(), tcp1).await.unwrap();
    let kx1 = tls1
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .expect("negotiated kx group");
    assert_eq!(kx1.name(), rustls::NamedGroup::X25519MLKEM768);
    mqtt5_connect(&mut tls1, "pqc-req-cli").await;

    // Classical-only client is rejected at TLS handshake
    let classic_conn = client_connector(&ca_pem, PqcMode::Disabled);
    let tcp2 = tokio::net::TcpStream::connect(("127.0.0.1", k.tls))
        .await
        .unwrap();
    let res = classic_conn.connect(sname, tcp2).await;
    assert!(
        res.is_err(),
        "classical-only client must fail when post_quantum = required"
    );

    drop(tls1);
    k.finish().await;
}

#[tokio::test]
async fn pqc_disabled_negotiates_classical_even_with_pqc_client() {
    let (k, ca_pem) = boot_kernel("disabled", "post_quantum = \"disabled\"\n", "").await;
    let sname = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).unwrap();

    let pqc_conn = client_connector(&ca_pem, PqcMode::Hybrid);
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", k.tls))
        .await
        .unwrap();
    let mut tls = pqc_conn.connect(sname, tcp).await.unwrap();
    let kx = tls
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .expect("negotiated kx group");
    assert_eq!(kx.name(), rustls::NamedGroup::X25519);
    mqtt5_connect(&mut tls, "pqc-off-cli").await;

    let info = api_get_json(k.api, "/api/v1/clients/pqc-off-cli").await;
    assert_eq!(info["tls_kx_group"], "X25519");
    assert_eq!(info["tls_pqc"], false);

    drop(tls);
    k.finish().await;
}

#[tokio::test]
async fn pqc_wss_listener_negotiates_x25519mlkem768() {
    let (k, ca_pem) = boot_kernel("wss", "", "verify = \"verify_none\"\n").await;
    let sname = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).unwrap();

    let pqc_conn = client_connector(&ca_pem, PqcMode::Hybrid);
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", k.wss))
        .await
        .unwrap();
    let tls = pqc_conn.connect(sname, tcp).await.unwrap();
    let kx = tls
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .expect("negotiated kx group");
    assert_eq!(kx.name(), rustls::NamedGroup::X25519MLKEM768);

    let metrics = api_get_text(k.api, "/api/v1/prometheus/node").await;
    assert!(
        metrics
            .contains("indramqtt_tls_handshakes_total{kx_group=\"X25519MLKEM768\",pqc=\"true\"} 1"),
        "missing WSS PQC handshake metric in:\n{metrics}"
    );

    drop(tls);
    k.finish().await;
}

#[test]
fn pqc_config_rejects_invalid_mode() {
    for section in ["listeners.tls", "listeners.wss", "listeners.api", "cluster"] {
        let toml = format!("[{section}]\npost_quantum = \"invalid\"\n");
        assert!(
            BrokerConfig::parse_toml(&toml).is_err(),
            "{section}.post_quantum must reject invalid mode"
        );
    }
    let default_cfg = BrokerConfig::default();
    assert_eq!(default_cfg.listeners.tls.post_quantum, PqcMode::Hybrid);
    assert_eq!(default_cfg.listeners.wss.post_quantum, PqcMode::Hybrid);
    assert_eq!(default_cfg.listeners.api.post_quantum, PqcMode::Hybrid);
    assert_eq!(default_cfg.cluster.post_quantum, PqcMode::Hybrid);
}
