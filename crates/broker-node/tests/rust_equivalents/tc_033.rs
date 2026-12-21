//! Integration tests for broker-node socket close, TLS handshake errors, and
//! certificate extraction.
//! These tests also verify negotiated TLS parameters, internal pub/sub
//! delivery, and connection info via sockets and the HTTP API.

use rustls::pki_types::pem::PemObject;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Per-operation timeout for socket I/O and HTTP API calls.
/// Reason: bounds every wait so a missing packet or stalled response fails cleanly.
const STEP: Duration = Duration::from_secs(10);

/// Maximum wait for kernel startup and listener readiness.
/// Reason: covers cold starts under concurrent CI load.
const BOOT: Duration = Duration::from_secs(60);

/// Maximum attempts to boot the kernel with fresh ephemeral ports.
/// Reason: guards against rare ephemeral port races with sibling test processes.
const BOOT_RETRIES: u32 = 3;

/// Delay between readiness or cleanup polls.
/// Reason: keeps polling responsive without busy-spinning a CPU core.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Delay between boot readiness checks.
/// Reason: matches standard kernel startup poll cadence.
const BOOT_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Timeout wait for observing server-side TLS handshake expiration.
/// Reason: exceeds `TLS_HANDSHAKE_TIMEOUT` (10s in `native.rs`) by 5s so a
/// stalled peer reliably sees server close rather than racing the boundary.
const TLS_HANDSHAKE_WAIT: Duration = Duration::from_secs(15);

/// Per-request timeout for health probe during boot.
/// Reason: prevents one stalled probe from consuming the entire boot budget.
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Static bearer token for management API calls in this test module.
/// Reason: isolates test authentication with an explicit key passed via `INDRA_API_KEYS`.
const API_KEY: &str = "tc-033-test-key-0001";

/// Number of ports needed for a plain kernel (brokerlink, mqtt, ws, api).
/// Reason: each listener binds a distinct loopback port.
const PLAIN_PORT_COUNT: usize = 4;

/// Number of ports needed for a TLS-enabled kernel (brokerlink, mqtt, ws, api, tls).
/// Reason: adds one dedicated loopback port for `[listeners.tls]`.
const TLS_PORT_COUNT: usize = 5;

/// Default MQTT keepalive in seconds for test connections.
/// Reason: stays well above `STEP` so keepalive never fires during normal assertions.
const DEFAULT_KEEPALIVE_SECS: u16 = 60;

/// MQTT 3.1.1 CONNECT fixed header byte.
/// Reason: protocol constant from MQTT 3.1.1 section 3.1.1.
const MQTT_CONNECT_HEADER: u8 = 0x10;

/// MQTT CONNACK fixed header byte.
/// Reason: protocol constant from MQTT 3.1.1 section 3.2.1.
const MQTT_CONNACK_HEADER: u8 = 0x20;

/// MQTT PUBLISH fixed header type nibble.
/// Reason: protocol constant from MQTT 3.1.1 section 3.3.1.
const MQTT_PUBLISH_TYPE: u8 = 0x30;

/// MQTT PUBLISH fixed header for QoS 1 with DUP=0 and RETAIN=0.
/// Reason: protocol constant from MQTT 3.1.1 section 3.3.1.
const MQTT_PUBLISH_QOS1_HEADER: u8 = 0x32;

/// MQTT PUBACK fixed header byte.
/// Reason: protocol constant from MQTT 3.1.1 section 3.4.1.
const MQTT_PUBACK_HEADER: u8 = 0x40;

/// MQTT SUBSCRIBE fixed header byte (reserved bits 0010).
/// Reason: protocol constant from MQTT 3.1.1 section 3.8.1.
const MQTT_SUBSCRIBE_HEADER: u8 = 0x82;

/// MQTT SUBACK fixed header byte.
/// Reason: protocol constant from MQTT 3.1.1 section 3.9.1.
const MQTT_SUBACK_HEADER: u8 = 0x90;

/// MQTT DISCONNECT fixed header byte.
/// Reason: protocol constant from MQTT 3.1.1 section 3.14.1.
const MQTT_DISCONNECT_HEADER: u8 = 0xE0;

/// High nibble mask for MQTT packet type extraction.
/// Reason: packet type occupies bits 7..4 of the fixed header byte.
const MQTT_TYPE_MASK: u8 = 0xF0;

/// MQTT 3.1.1 protocol level value (`4` = MQTT 3.1.1).
/// Reason: protocol constant from MQTT 3.1.1 section 3.1.2.2.
const MQTT_LEVEL_311: u8 = 0x04;

/// MQTT remaining-length continuation bit, payload mask, radix, and shift bound.
/// Reason: variable-byte integer encoding from MQTT 3.1.1 section 2.2.3.
const RL_CONTINUATION_BIT: u8 = 0x80;
const RL_VALUE_MASK: u8 = 0x7F;
const RL_RADIX: usize = 128;
const RL_MAX_MULTIPLIER: usize = 128 * 128 * 128;

/// TLS record content type for an alert record (`21` = `0x15`).
/// Reason: RFC 8446 and RFC 5246 record layer constant.
const TLS_ALERT_CONTENT_TYPE: u8 = 0x15;

/// Bounded buffer size for reading a TLS handshake failure reply.
/// Reason: a TLS alert record is 7 bytes; 512 bytes caps read memory safely.
const TLS_REPLY_BUF_BYTES: usize = 512;

/// Complete malformed TLS 1.2 Handshake record carrying a 2-byte ClientHello.
/// Reason: the 6-byte record length matches the 4-byte header plus 2-byte body.
/// The TLS library defragments immediately, fails decoding, and sends a fatal alert.
const MALFORMED_TLS_HANDSHAKE_RECORD: &[u8] = &[
    0x16, 0x03, 0x03, 0x00, 0x06, 0x01, 0x00, 0x00, 0x02, 0x03, 0x03,
];

/// Packet identifier used for test SUBSCRIBE frames.
/// Reason: non-zero 16-bit identifier required by MQTT 3.1.1 section 2.3.1.
const TEST_SUB_PACKET_ID: u16 = 1;

/// Packet identifier used for test QoS 1 PUBLISH frames.
/// Reason: non-zero 16-bit identifier required by MQTT 3.1.1 section 2.3.1.
const TEST_PUB_PACKET_ID: u16 = 7;

/// HTTP status code for successful resource retrieval.
/// Reason: RFC 9110 status code constant.
const HTTP_OK: u16 = 200;

/// HTTP status code when the broker removes a clean-session client.
/// Reason: `GET /api/v1/clients/:clientid` returns 404 when the client does not exist.
const HTTP_NOT_FOUND: u16 = 404;

#[derive(Clone, Copy)]
struct TlsOptions<'a> {
    require_client_cert: bool,
    peer_cert_as_username: Option<&'a str>,
}

struct ClientIdentity {
    cert_pem: String,
    key_pem: String,
}

struct TlsMaterials {
    ca_pem: String,
    ca_path: std::path::PathBuf,
    valid_client: ClientIdentity,
    rogue_client: ClientIdentity,
}

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    tls_port: Option<u16>,
    api_port: u16,
    scratch: std::path::PathBuf,
    config_dir: std::path::PathBuf,
    tls: Option<TlsMaterials>,
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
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

fn indra_binary() -> std::path::PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indra") {
        return std::path::PathBuf::from(built);
    }
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indra"),
        manifest.join("../../target/ci-check/debug/indra"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("indra binary not found: build the workspace first");
}

fn ephemeral_port() -> u16 {
    let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
        panic!("bind ephemeral probe port");
    };
    let Ok(addr) = listener.local_addr() else {
        panic!("read ephemeral probe address");
    };
    addr.port()
}

fn distinct_ports(n: usize) -> Vec<u16> {
    loop {
        let mut ports = Vec::with_capacity(n);
        for _ in 0..n {
            ports.push(ephemeral_port());
        }
        let mut unique = ports.clone();
        unique.sort();
        unique.dedup();
        if unique.len() == n {
            return ports;
        }
    }
}

fn make_ca(common_name: &str) -> (rcgen::KeyPair, rcgen::Certificate) {
    let Ok(key) = rcgen::KeyPair::generate() else {
        panic!("generate CA keypair");
    };
    let Ok(mut params) = rcgen::CertificateParams::new(Vec::<String>::new()) else {
        panic!("create CA certificate params");
    };
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, common_name);
    let Ok(cert) = params.self_signed(&key) else {
        panic!("self-sign CA certificate");
    };
    (key, cert)
}

fn make_client_identity(
    common_name: &str,
    ca_cert: &rcgen::Certificate,
    ca_key: &rcgen::KeyPair,
) -> ClientIdentity {
    let Ok(key) = rcgen::KeyPair::generate() else {
        panic!("generate client keypair");
    };
    let Ok(mut params) = rcgen::CertificateParams::new(Vec::<String>::new()) else {
        panic!("create client certificate params");
    };
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, common_name);
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    let Ok(cert) = params.signed_by(&key, ca_cert, ca_key) else {
        panic!("sign client certificate");
    };
    ClientIdentity {
        cert_pem: cert.pem(),
        key_pem: key.serialize_pem(),
    }
}

/// Generates a trusted CA, a loopback server certificate, a trusted client
/// certificate, and an untrusted rogue-CA client certificate.
fn generate_tls_materials(
    config_dir: &std::path::Path,
    client_cn: &str,
) -> (TlsMaterials, std::path::PathBuf, std::path::PathBuf) {
    let (ca_key, ca_cert) = make_ca("indramqtt-tc033-ca");
    let ca_pem = ca_cert.pem();

    let Ok(srv_key) = rcgen::KeyPair::generate() else {
        panic!("generate server keypair");
    };
    let Ok(mut srv_params) =
        rcgen::CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()])
    else {
        panic!("create server certificate params");
    };
    srv_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let Ok(srv_cert) = srv_params.signed_by(&srv_key, &ca_cert, &ca_key) else {
        panic!("sign server certificate");
    };

    let valid_client = make_client_identity(client_cn, &ca_cert, &ca_key);
    let (rogue_ca_key, rogue_ca_cert) = make_ca("indramqtt-tc033-rogue-ca");
    let rogue_client = make_client_identity("tc-033-rogue-client", &rogue_ca_cert, &rogue_ca_key);

    let ca_path = config_dir.join("ca.pem");
    let cert_path = config_dir.join("server-cert.pem");
    let key_path = config_dir.join("server-key.pem");
    if let Err(err) = std::fs::write(&ca_path, &ca_pem) {
        panic!("write ca.pem: {err}");
    }
    if let Err(err) = std::fs::write(&cert_path, srv_cert.pem()) {
        panic!("write server-cert.pem: {err}");
    }
    if let Err(err) = std::fs::write(&key_path, srv_key.serialize_pem()) {
        panic!("write server-key.pem: {err}");
    }

    (
        TlsMaterials {
            ca_pem,
            ca_path,
            valid_client,
            rogue_client,
        },
        cert_path,
        key_path,
    )
}

async fn boot_kernel(name: &str, tls_opts: Option<TlsOptions<'_>>, client_cn: &str) -> Kernel {
    for attempt in 1..=BOOT_RETRIES {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let run_tag = format!("tc-033-{name}-{}-{nanos}-{attempt}", std::process::id());
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        if let Err(err) = std::fs::create_dir_all(&config_dir) {
            panic!("create temp config dir: {err}");
        }

        let num_ports = if tls_opts.is_some() {
            TLS_PORT_COUNT
        } else {
            PLAIN_PORT_COUNT
        };
        let ports = distinct_ports(num_ports);
        let (bl_port, mqtt_port, ws_port, api_port) = (ports[0], ports[1], ports[2], ports[3]);
        let tls_port = tls_opts.map(|_| ports[4]);

        let mut config = format!(
            "[node]\n\
             id = \"{run_tag}\"\n\
             data_dir = \"{}\"\n\
             brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
             native = true\n\
             \n\
             [listeners.ws]\n\
             bind = \"127.0.0.1:{ws_port}\"\n\
             native = true\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [logging]\n\
             level = \"warn\"\n",
            scratch.display(),
        );

        let tls_materials = if let Some(opts) = tls_opts {
            let (materials, cert_file, key_file) = generate_tls_materials(&config_dir, client_cn);
            let Some(tls_port_val) = tls_port else {
                panic!("TLS port missing when TLS is enabled");
            };
            let verify_mode = if opts.require_client_cert {
                "verify_peer"
            } else {
                "verify_none"
            };
            let fail_no_cert = if opts.require_client_cert {
                "true"
            } else {
                "false"
            };
            let cert_as_user = opts.peer_cert_as_username.unwrap_or("disabled");
            config.push_str(&format!(
                "\n[listeners.tls]\n\
                 enabled = true\n\
                 bind = \"127.0.0.1:{tls_port_val}\"\n\
                 native = true\n\
                 cert_file = \"{}\"\n\
                 key_file = \"{}\"\n\
                 cacertfile = \"{}\"\n\
                 verify = \"{verify_mode}\"\n\
                 fail_if_no_peer_cert = {fail_no_cert}\n\
                 peer_cert_as_username = \"{cert_as_user}\"\n",
                cert_file.display(),
                key_file.display(),
                materials.ca_path.display(),
            ));
            Some(materials)
        } else {
            None
        };

        if let Err(err) = std::fs::write(config_dir.join("indra.toml"), config) {
            panic!("write indra.toml: {err}");
        }

        let Ok(mut child) = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
        else {
            panic!("spawn indramqtt");
        };

        let Ok(http) = reqwest::Client::builder()
            .timeout(HEALTH_PROBE_TIMEOUT)
            .build()
        else {
            panic!("build bounded health probe HTTP client");
        };
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = std::time::Instant::now() + BOOT;
        loop {
            let up = tokio::time::timeout(
                HEALTH_PROBE_TIMEOUT,
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(Ok(text)) = tokio::time::timeout(HEALTH_PROBE_TIMEOUT, res.text()).await {
                    let tcp_ready = tokio::time::timeout(
                        HEALTH_PROBE_TIMEOUT,
                        tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port)),
                    )
                    .await
                    .is_ok_and(|res| res.is_ok());
                    let tls_ready = match tls_port {
                        Some(port) => tokio::time::timeout(
                            HEALTH_PROBE_TIMEOUT,
                            tokio::net::TcpStream::connect(("127.0.0.1", port)),
                        )
                        .await
                        .is_ok_and(|res| res.is_ok()),
                        None => true,
                    };
                    if text == "OK" && tcp_ready && tls_ready {
                        return Kernel {
                            child,
                            mqtt_port,
                            tls_port,
                            api_port,
                            scratch,
                            config_dir,
                            tls: tls_materials,
                        };
                    }
                }
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                panic!("kernel never opened API {api_port} and MQTT {mqtt_port}");
            }
            if let Ok(Some(status)) = child.try_wait() {
                let _ = child.kill().await;
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                if attempt >= BOOT_RETRIES {
                    panic!("kernel exited during boot: {status}");
                }
                break;
            }
            tokio::time::sleep(BOOT_POLL_INTERVAL).await;
        }
    }
    panic!("kernel never started after retries");
}

fn build_tls_connector(
    ca_pem: &str,
    identity: Option<&ClientIdentity>,
) -> tokio_rustls::TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    for item in rustls::pki_types::CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        let Ok(der) = item else {
            panic!("parse CA certificate PEM");
        };
        if let Err(err) = roots.add(der) {
            panic!("add CA root: {err}");
        }
    }
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let Ok(builder) =
        rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions()
    else {
        panic!("configure TLS protocol versions");
    };
    let with_roots = builder.with_root_certificates(roots);
    let client_config = match identity {
        Some(client) => {
            let mut chain = Vec::new();
            for item in
                rustls::pki_types::CertificateDer::pem_slice_iter(client.cert_pem.as_bytes())
            {
                let Ok(der) = item else {
                    panic!("parse client certificate PEM");
                };
                chain.push(der);
            }
            let Some(key_item) =
                rustls::pki_types::PrivateKeyDer::pem_slice_iter(client.key_pem.as_bytes()).next()
            else {
                panic!("missing client private key PEM");
            };
            let Ok(key) = key_item else {
                panic!("parse client private key PEM");
            };
            let Ok(cfg) = with_roots.with_client_auth_cert(chain, key) else {
                panic!("configure client certificate auth");
            };
            cfg
        }
        None => with_roots.with_no_client_auth(),
    };
    tokio_rustls::TlsConnector::from(std::sync::Arc::new(client_config))
}

async fn dial_tcp(port: u16) -> tokio::net::TcpStream {
    let Ok(dialed) =
        tokio::time::timeout(STEP, tokio::net::TcpStream::connect(("127.0.0.1", port))).await
    else {
        panic!("TCP dial to port {port} timed out");
    };
    let Ok(sock) = dialed else {
        panic!("TCP dial to port {port} failed");
    };
    sock
}

async fn connect_plain(kernel: &Kernel, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial_tcp(kernel.mqtt_port).await;
    send_bytes(
        &mut sock,
        &connect311(client_id, true, DEFAULT_KEEPALIVE_SECS),
    )
    .await;
    let (head, body) = recv_packet(&mut sock).await;
    assert_eq!(head, MQTT_CONNACK_HEADER, "CONNACK header for {client_id}");
    assert_eq!(body, vec![0x00, 0x00], "CONNECT accepted for {client_id}");
    sock
}

async fn connect_tls(
    kernel: &Kernel,
    client_id: &str,
    identity: Option<&ClientIdentity>,
) -> tokio_rustls::client::TlsStream<tokio::net::TcpStream> {
    let Some(tls_port) = kernel.tls_port else {
        panic!("TLS port not configured");
    };
    let Some(materials) = kernel.tls.as_ref() else {
        panic!("TLS materials not configured");
    };
    let connector = build_tls_connector(&materials.ca_pem, identity);
    let tcp = dial_tcp(tls_port).await;
    let Ok(server_name) = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()) else {
        panic!("construct server name");
    };
    let Ok(handshake) = tokio::time::timeout(STEP, connector.connect(server_name, tcp)).await
    else {
        panic!("TLS handshake timed out for {client_id}");
    };
    let Ok(mut tls) = handshake else {
        panic!("TLS handshake failed for {client_id}");
    };
    send_bytes(
        &mut tls,
        &connect311(client_id, true, DEFAULT_KEEPALIVE_SECS),
    )
    .await;
    let (head, body) = recv_packet(&mut tls).await;
    assert_eq!(
        head, MQTT_CONNACK_HEADER,
        "TLS CONNACK header for {client_id}"
    );
    assert_eq!(
        body,
        vec![0x00, 0x00],
        "TLS CONNECT accepted for {client_id}"
    );
    tls
}

#[derive(Debug)]
enum TlsConnectOutcome {
    TlsRejected,
    MqttAccepted,
    MqttReply(u8, Vec<u8>),
    TimedOut(&'static str),
}

/// Asserts that a TLS connect attempt fails at the TLS layer.
/// Panics if the handshake passes to MQTT or times out.
fn assert_tls_rejected(outcome: TlsConnectOutcome, context: &str) {
    match outcome {
        TlsConnectOutcome::TlsRejected => {}
        TlsConnectOutcome::MqttAccepted => {
            panic!("{context}: TLS handshake and MQTT CONNECT succeeded");
        }
        TlsConnectOutcome::MqttReply(head, body) => {
            panic!("{context}: TLS handshake passed and reached MQTT reply 0x{head:02x} {body:?}");
        }
        TlsConnectOutcome::TimedOut(stage) => {
            panic!("{context}: timed out during {stage}");
        }
    }
}

/// Runs a TLS handshake and MQTT 3.1.1 CONNECT.
/// Returns a typed outcome separating TLS errors, MQTT replies, and timeouts.
async fn try_tls_mqtt_connect(
    kernel: &Kernel,
    client_id: &str,
    identity: Option<&ClientIdentity>,
) -> TlsConnectOutcome {
    let Some(tls_port) = kernel.tls_port else {
        panic!("TLS port not configured");
    };
    let Some(materials) = kernel.tls.as_ref() else {
        panic!("TLS materials not configured");
    };
    let connector = build_tls_connector(&materials.ca_pem, identity);
    let tcp = dial_tcp(tls_port).await;
    let Ok(server_name) = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()) else {
        panic!("invalid server name");
    };
    let mut tls = match tokio::time::timeout(STEP, connector.connect(server_name, tcp)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(_)) => return TlsConnectOutcome::TlsRejected,
        Err(_) => return TlsConnectOutcome::TimedOut("TLS handshake"),
    };
    // TLS 1.3 delivers client-certificate alerts after ServerFinished.
    // Send CONNECT so a TLS alert or an MQTT reply becomes visible.
    let packet = connect311(client_id, true, DEFAULT_KEEPALIVE_SECS);
    match tokio::time::timeout(STEP, tls.write_all(&packet)).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => return TlsConnectOutcome::TlsRejected,
        Err(_) => return TlsConnectOutcome::TimedOut("write CONNECT"),
    }
    match tokio::time::timeout(STEP, tls.flush()).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => return TlsConnectOutcome::TlsRejected,
        Err(_) => return TlsConnectOutcome::TimedOut("flush CONNECT"),
    }
    match tokio::time::timeout(STEP, read_mqtt_packet(&mut tls)).await {
        Ok(Ok((MQTT_CONNACK_HEADER, body))) if body == [0x00, 0x00] => {
            TlsConnectOutcome::MqttAccepted
        }
        Ok(Ok((head, body))) => TlsConnectOutcome::MqttReply(head, body),
        Ok(Err(_)) => TlsConnectOutcome::TlsRejected,
        Err(_) => TlsConnectOutcome::TimedOut("read CONNACK"),
    }
}

fn encode_remaining_length(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % RL_RADIX) as u8;
        len /= RL_RADIX;
        if len > 0 {
            byte |= RL_CONTINUATION_BIT;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
    out
}

fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

fn connect311(client_id: &str, clean: bool, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', MQTT_LEVEL_311];
    rest.push(if clean { 0x02 } else { 0x00 });
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![MQTT_CONNECT_HEADER];
    packet.extend_from_slice(&encode_remaining_length(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn subscribe_packet(packet_id: u16, subs: &[(&str, u8)]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    for (filter, qos) in subs {
        rest.extend_from_slice(&mqtt_str(filter));
        rest.push(*qos);
    }
    let mut packet = vec![MQTT_SUBSCRIBE_HEADER];
    packet.extend_from_slice(&encode_remaining_length(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn publish_qos1_packet(packet_id: u16, topic: &str, payload: &[u8]) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.extend_from_slice(payload);
    let mut packet = vec![MQTT_PUBLISH_QOS1_HEADER];
    packet.extend_from_slice(&encode_remaining_length(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn puback_packet(packet_id: u16) -> Vec<u8> {
    let [hi, lo] = packet_id.to_be_bytes();
    vec![MQTT_PUBACK_HEADER, 0x02, hi, lo]
}

fn decode_publish_body(head: u8, body: &[u8]) -> (String, Option<u16>, Vec<u8>) {
    assert_eq!(
        head & MQTT_TYPE_MASK,
        MQTT_PUBLISH_TYPE,
        "expected PUBLISH header, got 0x{head:02x}"
    );
    assert!(
        body.len() >= 2,
        "PUBLISH body shorter than topic length prefix: {body:?}"
    );
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    assert!(
        body.len() >= 2 + topic_len,
        "PUBLISH body shorter than topic length {topic_len}"
    );
    let Ok(topic) = std::str::from_utf8(&body[2..2 + topic_len]) else {
        panic!("PUBLISH topic is not valid UTF-8");
    };
    let qos = (head >> 1) & 0x03;
    let (packet_id, payload_offset) = if qos > 0 {
        assert!(
            body.len() >= 4 + topic_len,
            "QoS {qos} PUBLISH body missing packet id"
        );
        let pid = u16::from_be_bytes([body[2 + topic_len], body[3 + topic_len]]);
        (Some(pid), 4 + topic_len)
    } else {
        (None, 2 + topic_len)
    };
    (
        topic.to_string(),
        packet_id,
        body[payload_offset..].to_vec(),
    )
}

async fn send_bytes<S>(sock: &mut S, bytes: &[u8])
where
    S: AsyncWriteExt + Unpin,
{
    let Ok(written) = tokio::time::timeout(STEP, sock.write_all(bytes)).await else {
        panic!("socket write timed out");
    };
    if let Err(err) = written {
        panic!("socket write failed: {err}");
    }
    let Ok(flushed) = tokio::time::timeout(STEP, sock.flush()).await else {
        panic!("socket flush timed out");
    };
    if let Err(err) = flushed {
        panic!("socket flush failed: {err}");
    }
}

async fn read_mqtt_packet<S>(sock: &mut S) -> std::io::Result<(u8, Vec<u8>)>
where
    S: AsyncReadExt + Unpin,
{
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await?;
        remaining += ((byte[0] & RL_VALUE_MASK) as usize) * multiplier;
        if byte[0] & RL_CONTINUATION_BIT == 0 {
            break;
        }
        multiplier *= RL_RADIX;
        if multiplier > RL_MAX_MULTIPLIER {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "remaining length overflow",
            ));
        }
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}

async fn recv_packet<S>(sock: &mut S) -> (u8, Vec<u8>)
where
    S: AsyncReadExt + Unpin,
{
    let Ok(received) = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await else {
        panic!("packet receive timed out");
    };
    let Ok(packet) = received else {
        panic!("packet receive failed");
    };
    packet
}

async fn api_get(api_port: u16, path: &str) -> (u16, String) {
    let Ok(res) = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{api_port}{path}"))
        .header("Authorization", format!("Bearer {API_KEY}"))
        .timeout(STEP)
        .send()
        .await
    else {
        panic!("API GET {path} failed");
    };
    let status = res.status().as_u16();
    let Ok(text) = res.text().await else {
        panic!("API GET {path} body read failed");
    };
    (status, text)
}

fn parse_json(body: &str, context: &str) -> serde_json::Value {
    let Ok(val) = serde_json::from_str(body) else {
        panic!("{context}: invalid JSON: {body}");
    };
    val
}

/// Abrupt peer close triggers EOF detection in `native.rs` and releases the
/// clean-session state.
/// The client disappears from the management API before a fresh session reconnects.
#[tokio::test]
async fn tc_033_connection_closed_error_detected() {
    let kernel = boot_kernel("closed", None, "tc-033-unused").await;
    let client_id = "tc-033-closed-client";

    let sock = connect_plain(&kernel, client_id).await;
    let (status_before, body_before) =
        api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(
        status_before, HTTP_OK,
        "connected client visible: {body_before}"
    );
    let before_json = parse_json(&body_before, "connected client");
    assert_eq!(before_json["connected"], true, "client initially connected");

    // Close the TCP stream without sending DISCONNECT to trigger EOF.
    drop(sock);

    // Poll until the broker releases the clean-session entry after EOF detection.
    let deadline = std::time::Instant::now() + STEP;
    let mut last_status = HTTP_OK;
    let mut last_body = String::new();
    while std::time::Instant::now() < deadline {
        let (status, body) =
            api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
        last_status = status;
        last_body = body;
        if status == HTTP_NOT_FOUND {
            break;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    assert_eq!(
        last_status, HTTP_NOT_FOUND,
        "abrupt socket close must release clean session: {last_body}"
    );

    // Confirm a fresh connection with the same client id succeeds after cleanup.
    let sock2 = connect_plain(&kernel, client_id).await;
    let (status_after, body_after) =
        api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(
        status_after, HTTP_OK,
        "reconnected client visible: {body_after}"
    );
    let after_json = parse_json(&body_after, "reconnected client");
    assert_eq!(
        after_json["connected"], true,
        "client connected after redial"
    );

    drop(sock2);
    kernel.finish().await;
}

/// Required client-certificate mode rejects missing and untrusted-CA client
/// certificates during the TLS handshake.
/// The broker leaves no MQTT session and continues serving a valid CA-signed client.
#[tokio::test]
async fn tc_033_tls_handshake_rejects_missing_and_untrusted_client_cert() {
    let tls_opts = Some(TlsOptions {
        require_client_cert: true,
        peer_cert_as_username: None,
    });
    let kernel = boot_kernel("tls-reject", tls_opts, "tc-033-valid-client").await;

    let missing_outcome = try_tls_mqtt_connect(&kernel, "tc-033-no-cert", None).await;
    assert_tls_rejected(missing_outcome, "missing client certificate");
    let (missing_status, missing_body) =
        api_get(kernel.api_port, "/api/v1/clients/tc-033-no-cert").await;
    assert_eq!(
        missing_status, HTTP_NOT_FOUND,
        "rejected no-cert peer must not leave a session: {missing_body}"
    );

    let Some(materials) = kernel.tls.as_ref() else {
        panic!("TLS materials missing");
    };
    let rogue_outcome =
        try_tls_mqtt_connect(&kernel, "tc-033-rogue-cert", Some(&materials.rogue_client)).await;
    assert_tls_rejected(rogue_outcome, "untrusted-CA client certificate");
    let (rogue_status, rogue_body) =
        api_get(kernel.api_port, "/api/v1/clients/tc-033-rogue-cert").await;
    assert_eq!(
        rogue_status, HTTP_NOT_FOUND,
        "rejected untrusted-CA peer must not leave a session: {rogue_body}"
    );

    let valid_stream = connect_tls(
        &kernel,
        "tc-033-valid-client",
        Some(&materials.valid_client),
    )
    .await;
    let (valid_status, valid_body) =
        api_get(kernel.api_port, "/api/v1/clients/tc-033-valid-client").await;
    assert_eq!(
        valid_status, HTTP_OK,
        "valid mTLS client visible: {valid_body}"
    );
    let valid_json = parse_json(&valid_body, "valid mTLS client");
    assert_eq!(valid_json["connected"], true, "valid mTLS client connected");

    drop(valid_stream);
    kernel.finish().await;
}

/// A malformed TLS handshake record receives a TLS alert and closes without
/// MQTT DISCONNECT.
/// A silent TCP peer closes at the server TLS handshake deadline.
/// Valid TLS connections succeed afterward.
#[tokio::test]
async fn tc_033_tls_handshake_corrupt_record_and_timeout_close() {
    let tls_opts = Some(TlsOptions {
        require_client_cert: false,
        peer_cert_as_username: None,
    });
    let kernel = boot_kernel("tls-err-timeout", tls_opts, "tc-033-unused").await;
    let Some(tls_port) = kernel.tls_port else {
        panic!("TLS port missing");
    };

    // Part A: malformed TLS handshake record triggers fatal alert and close.
    let mut bad_tls = dial_tcp(tls_port).await;
    send_bytes(&mut bad_tls, MALFORMED_TLS_HANDSHAKE_RECORD).await;
    let mut reply = Vec::new();
    let mut buf = [0u8; TLS_REPLY_BUF_BYTES];
    loop {
        match tokio::time::timeout(STEP, bad_tls.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                reply.extend_from_slice(&buf[..n]);
                assert!(
                    reply.len() <= TLS_REPLY_BUF_BYTES,
                    "TLS error reply exceeded bound"
                );
            }
            Ok(Err(err))
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                break;
            }
            Ok(Err(err)) => panic!("unexpected socket error on malformed TLS record: {err}"),
            Err(_) => panic!("malformed TLS record connection stayed open past timeout"),
        }
    }
    let Some(&first_byte) = reply.first() else {
        panic!("TLS listener closed malformed handshake without sending a TLS alert");
    };
    assert_eq!(
        first_byte, TLS_ALERT_CONTENT_TYPE,
        "malformed TLS handshake must emit a TLS alert record: {reply:?}"
    );
    assert_ne!(
        first_byte, MQTT_DISCONNECT_HEADER,
        "failed TLS handshake must never emit MQTT DISCONNECT"
    );

    // Part B: silent peer triggers server-side TLS_HANDSHAKE_TIMEOUT close.
    let mut silent_peer = dial_tcp(tls_port).await;
    let mut silent_buf = [0u8; TLS_REPLY_BUF_BYTES];
    let closed_by_timeout =
        match tokio::time::timeout(TLS_HANDSHAKE_WAIT, silent_peer.read(&mut silent_buf)).await {
            Ok(Ok(0)) => true,
            Ok(Err(err))
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                true
            }
            Ok(Ok(n)) => panic!("silent TLS peer received unexpected {n} bytes before close"),
            Ok(Err(err)) => panic!("silent TLS peer read error: {err}"),
            Err(_) => false,
        };
    assert!(
        closed_by_timeout,
        "TLS listener must close a silent peer after TLS_HANDSHAKE_TIMEOUT"
    );

    // Part C: valid TLS connection succeeds after error and timeout handling.
    let valid = connect_tls(&kernel, "tc-033-tls-recovered", None).await;
    let (status, body) = api_get(kernel.api_port, "/api/v1/clients/tc-033-tls-recovered").await;
    assert_eq!(status, HTTP_OK, "recovered TLS client visible: {body}");
    let value = parse_json(&body, "recovered TLS client");
    assert_eq!(value["connected"], true, "recovered TLS client connected");

    drop(valid);
    kernel.finish().await;
}

/// Plain TCP connections omit TLS parameters and certificate identity.
/// An mTLS connection extracts the peer certificate CN via `peer_cert_fields`
/// and maps it to the session username.
#[tokio::test]
async fn tc_033_tls_peer_cert_fields() {
    let tls_opts = Some(TlsOptions {
        require_client_cert: true,
        peer_cert_as_username: Some("cn"),
    });
    let expected_cn = "tc-033-cert-user";
    let kernel = boot_kernel("tls-cert-cn", tls_opts, expected_cn).await;

    // Non-TLS connection has no handshake parameters or certificate username.
    let plain_id = "tc-033-plain-no-tls";
    let plain_sock = connect_plain(&kernel, plain_id).await;
    let (plain_status, plain_body) =
        api_get(kernel.api_port, &format!("/api/v1/clients/{plain_id}")).await;
    assert_eq!(
        plain_status, HTTP_OK,
        "plain client show succeeds: {plain_body}"
    );
    let plain_json = parse_json(&plain_body, "plain client");
    assert_eq!(plain_json["connected"], true, "plain client connected");
    assert!(
        plain_json.get("tls_kx_group").is_none(),
        "plain TCP must omit tls_kx_group: {plain_json}"
    );
    assert!(
        plain_json.get("tls_pqc").is_none(),
        "plain TCP must omit tls_pqc: {plain_json}"
    );
    assert!(
        plain_json.get("username").is_none(),
        "anonymous plain TCP must omit username: {plain_json}"
    );

    // mTLS connection extracts the client certificate CN into session username.
    let Some(materials) = kernel.tls.as_ref() else {
        panic!("TLS materials missing");
    };
    let tls_id = "tc-033-mtls-cn-client";
    let tls_sock = connect_tls(&kernel, tls_id, Some(&materials.valid_client)).await;
    let (tls_status, tls_body) =
        api_get(kernel.api_port, &format!("/api/v1/clients/{tls_id}")).await;
    assert_eq!(tls_status, HTTP_OK, "mTLS client show succeeds: {tls_body}");
    let tls_json = parse_json(&tls_body, "mTLS client");
    assert_eq!(tls_json["connected"], true, "mTLS client connected");
    assert_eq!(
        tls_json["username"].as_str(),
        Some(expected_cn),
        "peer certificate CN must populate session username: {tls_json}"
    );

    drop(tls_sock);
    drop(plain_sock);
    kernel.finish().await;
}

/// Completed TLS handshakes record negotiated key-exchange group and PQC status
/// on the live session and expose them through the client detail API.
#[tokio::test]
async fn tc_033_tls_peer_cert_completion() {
    let tls_opts = Some(TlsOptions {
        require_client_cert: false,
        peer_cert_as_username: None,
    });
    let kernel = boot_kernel("tls-params", tls_opts, "tc-033-unused").await;
    let client_id = "tc-033-tls-params-client";

    let tls = connect_tls(&kernel, client_id, None).await;
    let Some(kx_group) = tls.get_ref().1.negotiated_key_exchange_group() else {
        panic!("TLS connection missing negotiated key exchange group");
    };
    let expected_kx_group = format!("{:?}", kx_group.name());
    let expected_pqc = broker_config::is_pqc_kx_group(kx_group.name());

    let (status, body) = api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(status, HTTP_OK, "client show succeeds: {body}");
    let value = parse_json(&body, "TLS client detail");
    assert_eq!(value["connected"], true, "TLS client connected: {value}");
    assert_eq!(
        value["tls_kx_group"].as_str(),
        Some(expected_kx_group.as_str()),
        "tls_kx_group must match negotiated group: {value}"
    );
    assert_eq!(
        value["tls_pqc"].as_bool(),
        Some(expected_pqc),
        "tls_pqc must match negotiated group PQC flag: {value}"
    );

    drop(tls);
    kernel.finish().await;
}

/// Subscribing over MQTT and publishing through both the management CLI publish
/// path and an MQTT client delivers exact topics and payloads to the subscriber.
#[tokio::test]
async fn tc_033_internal_pubsub_path() {
    let kernel = boot_kernel("pubsub", None, "tc-033-unused").await;
    let sub_id = "tc-033-pubsub-sub";
    let pub_id = "tc-033-pubsub-pub";
    let api_topic = "tc-033/api-topic";
    let mqtt_topic = "tc-033/mqtt-topic";

    let mut sub_sock = connect_plain(&kernel, sub_id).await;
    send_bytes(
        &mut sub_sock,
        &subscribe_packet(TEST_SUB_PACKET_ID, &[(api_topic, 1), (mqtt_topic, 1)]),
    )
    .await;
    let (suback_head, suback_body) = recv_packet(&mut sub_sock).await;
    assert_eq!(suback_head, MQTT_SUBACK_HEADER, "SUBACK header");
    let [sub_hi, sub_lo] = TEST_SUB_PACKET_ID.to_be_bytes();
    assert_eq!(
        suback_body,
        vec![sub_hi, sub_lo, 0x01, 0x01],
        "SUBACK grants QoS 1 for both topics"
    );

    // Path 1: management CLI publish routes through /api/v1/publish to subscriber.
    let Ok(cmd_res) = tokio::time::timeout(
        STEP,
        tokio::process::Command::new(indra_binary())
            .arg("ctl")
            .arg("--endpoint")
            .arg(format!("http://127.0.0.1:{}", kernel.api_port))
            .arg("--api-key")
            .arg(API_KEY)
            .arg("publish")
            .arg("--topic")
            .arg(api_topic)
            .arg("--payload")
            .arg("tc-033-api-payload")
            .arg("--qos")
            .arg("1")
            .output(),
    )
    .await
    else {
        panic!("indra ctl publish timed out");
    };
    let Ok(out) = cmd_res else {
        panic!("spawn indra ctl publish");
    };
    assert!(
        out.status.success(),
        "indra ctl publish must succeed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let (api_pub_head, api_pub_body) = recv_packet(&mut sub_sock).await;
    let (got_api_topic, api_pid, got_api_payload) =
        decode_publish_body(api_pub_head, &api_pub_body);
    assert_eq!(got_api_topic, api_topic, "CLI publish topic matches");
    assert_eq!(
        got_api_payload, b"tc-033-api-payload",
        "CLI publish payload matches"
    );
    if let Some(pid) = api_pid {
        send_bytes(&mut sub_sock, &puback_packet(pid)).await;
    }

    // Path 2: MQTT client publish routes through kernel router to subscriber.
    let mut pub_sock = connect_plain(&kernel, pub_id).await;
    send_bytes(
        &mut pub_sock,
        &publish_qos1_packet(TEST_PUB_PACKET_ID, mqtt_topic, b"tc-033-mqtt-payload"),
    )
    .await;
    let (puback_head, puback_body) = recv_packet(&mut pub_sock).await;
    assert_eq!(
        puback_head, MQTT_PUBACK_HEADER,
        "PUBACK header for publisher"
    );
    let [pub_hi, pub_lo] = TEST_PUB_PACKET_ID.to_be_bytes();
    assert_eq!(
        puback_body,
        vec![pub_hi, pub_lo],
        "PUBACK packet id matches"
    );

    let (mqtt_pub_head, mqtt_pub_body) = recv_packet(&mut sub_sock).await;
    let (got_mqtt_topic, mqtt_pid, got_mqtt_payload) =
        decode_publish_body(mqtt_pub_head, &mqtt_pub_body);
    assert_eq!(got_mqtt_topic, mqtt_topic, "MQTT publish topic matches");
    assert_eq!(
        got_mqtt_payload, b"tc-033-mqtt-payload",
        "MQTT publish payload matches"
    );
    if let Some(pid) = mqtt_pid {
        send_bytes(&mut sub_sock, &puback_packet(pid)).await;
    }

    drop(pub_sock);
    drop(sub_sock);
    kernel.finish().await;
}

/// Connection info endpoint returns exact client identifier, connected status,
/// loopback peer address, protocol metadata, and negotiated keepalive.
#[tokio::test]
async fn tc_033_get_conn_info() {
    let kernel = boot_kernel("info", None, "tc-033-unused").await;
    let client_id = "tc-033-info-client";

    let sock = connect_plain(&kernel, client_id).await;
    let (status, body) = api_get(kernel.api_port, &format!("/api/v1/clients/{client_id}")).await;
    assert_eq!(status, HTTP_OK, "client show succeeds: {body}");
    let value = parse_json(&body, "client detail");
    assert_eq!(
        value["clientid"].as_str(),
        Some(client_id),
        "clientid matches: {value}"
    );
    assert_eq!(value["connected"], true, "connected is true: {value}");
    assert_eq!(
        value["ip_address"].as_str(),
        Some("127.0.0.1"),
        "peer ip_address matches loopback: {value}"
    );
    assert_eq!(
        value["proto_name"].as_str(),
        Some("MQTT"),
        "proto_name matches: {value}"
    );
    assert_eq!(
        value["proto_ver"].as_u64(),
        Some(u64::from(MQTT_LEVEL_311)),
        "proto_ver matches MQTT 3.1.1: {value}"
    );
    assert_eq!(
        value["keepalive"].as_u64(),
        Some(u64::from(DEFAULT_KEEPALIVE_SECS)),
        "keepalive matches CONNECT value: {value}"
    );

    drop(sock);
    kernel.finish().await;
}
