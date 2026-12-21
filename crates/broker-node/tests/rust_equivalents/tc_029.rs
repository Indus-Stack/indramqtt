//! Broker-node integration tests for shutdown connector close, listener startup,
//! TLS certificate subject attributes, and TLS key material paths.

use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes as AxumBytes;
use axum::http::StatusCode as AxumStatus;
use axum::routing::post;
use axum::Router;
use parking_lot::Mutex;
use reqwest::{Client, Method};
use rustls::pki_types::pem::PemObject as _;
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener as TokioTcpListener, TcpSocket, TcpStream};
use tokio::time::timeout;

use crate::support::{
    boot_kernel, connect311, connect5, distinct_ports, ephemeral_port, kernel_binary, mqtt_str,
    parse_connack5, publish5, rl, tag, API_KEY, BOOT, STEP,
};

/// Timeout for one health probe request during kernel boot.
/// Reason: prevents one stalled probe from consuming the full boot budget.
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Delay between readiness probes while a test kernel starts.
/// Reason: keeps boot polling responsive without high CPU load.
const BOOT_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Delay between rule metric polls before orderly shutdown.
/// Reason: loopback dispatch completes quickly while avoiding tight busy loops.
const METRIC_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Retry limit when an ephemeral port collides during test kernel boot.
/// Reason: absorbs rare port races with sibling test processes.
const BOOT_RETRIES: u32 = 3;

/// Maximum wait for orderly shutdown with a failing connector sink.
/// Reason: covers SHUTDOWN_GRACE (10s) plus SHUTDOWN_CONNECTOR_FLUSH (5s).
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(15);

/// Keepalive interval in seconds for test MQTT connections.
/// Reason: exceeds STEP so keepalive never disconnects an active test client.
const MQTT_KEEPALIVE_SECS: u16 = 60;

/// MQTT fixed header byte for CONNECT packets.
/// Reason: MQTT 3.1.1 section 3.1.1 control packet type.
const MQTT_CONNECT_HEADER: u8 = 0x10;

/// MQTT fixed header byte for CONNACK packets.
/// Reason: MQTT 3.1.1 section 3.2.1 control packet type.
const MQTT_CONNACK_HEADER: u8 = 0x20;

/// MQTT fixed header byte for PUBACK packets.
/// Reason: MQTT 3.1.1 section 3.4.1 control packet type.
const MQTT_PUBACK_HEADER: u8 = 0x40;

/// MQTT fixed header byte for DISCONNECT packets.
/// Reason: MQTT 5.0 section 3.14.1 control packet type.
const MQTT_DISCONNECT_HEADER: u8 = 0xE0;

/// MQTT 3.1.1 protocol level byte.
/// Reason: MQTT 3.1.1 section 3.1.2.2 protocol level constant.
const MQTT_LEVEL_311: u8 = 0x04;

/// MQTT 3.1.1 CONNECT flags for clean session with username only.
/// Reason: MQTT 3.1.1 section 3.1.2.3 sets bits 7 (username) and 1 (clean).
const MQTT_CONNECT_CLEAN_USERNAME_FLAGS: u8 = 0x82;

/// MQTT QoS 1 level for buffered shutdown test publishes.
/// Reason: MQTT 5.0 section 4.3.2 guarantees PUBACK after broker ingest.
const MQTT_QOS1: u8 = 1;

/// MQTT 5.0 DISCONNECT reason code for server shutting down.
/// Reason: MQTT 5.0 section 3.14.2.1 server shutting down reason code.
const MQTT_V5_DISCONNECT_SHUTDOWN: u8 = 0x8B;

/// Zero topic alias maximum disables MQTT 5.0 topic aliases.
/// Reason: MQTT 5.0 section 3.1.2.11.5 default when aliases are unused.
const MQTT_V5_ALIAS_NONE: u16 = 0;

/// MQTT 3.1.1 CONNACK body for clean session accepted.
/// Reason: MQTT 3.1.1 section 3.2.2 sets session present 0 and return code 0.
const MQTT_CONNACK_ACCEPTED_311: [u8; 2] = [0x00, 0x00];

/// MQTT 5.0 CONNACK reason code for success.
/// Reason: MQTT 5.0 section 3.2.2.2 success reason code.
const MQTT_CONNACK_OK: u8 = 0x00;

/// Continuation bit in MQTT remaining-length encoding.
/// Reason: MQTT 3.1.1 section 2.2.3 variable-byte integer flag.
const RL_CONTINUATION_BIT: u8 = 0x80;

/// Value mask for seven payload bits in MQTT remaining-length bytes.
/// Reason: MQTT 3.1.1 section 2.2.3 variable-byte integer mask.
const RL_VALUE_MASK: u8 = 0x7F;

/// Base radix for MQTT variable-byte integer multipliers.
/// Reason: MQTT 3.1.1 section 2.2.3 encodes seven bits per byte.
const RL_RADIX: usize = 128;

/// Maximum valid multiplier for four-byte MQTT remaining lengths.
/// Reason: MQTT 3.1.1 section 2.2.3 caps remaining length at four bytes.
const RL_MAX_MULTIPLIER: usize = 128 * 128 * 128;

/// Read buffer size when asserting an orderly peer socket close.
/// Reason: bounds stack allocation while catching unexpected trailing bytes.
const CLOSE_READ_BUF_BYTES: usize = 64;

/// Batch size for shutdown webhook connectors.
/// Reason: exceeds BUFFERED_ROW_COUNT so rows stay buffered until shutdown.
const WEBHOOK_BATCH_SIZE: u64 = 100;

/// Linger duration in milliseconds for shutdown webhook connectors.
/// Reason: exceeds test duration so only orderly shutdown flushes rows.
const WEBHOOK_LINGER_MS: u64 = 60_000;

/// Retry limit for shutdown webhook connectors.
/// Reason: zero retries make failing sink errors complete quickly at stop.
const WEBHOOK_MAX_RETRIES: u64 = 0;

/// Number of buffered QoS 1 messages sent to each shutdown connector.
/// Reason: two rows prove multi-row batching and exact unsent row counts.
const BUFFERED_ROW_COUNT: u64 = 2;

/// Maximum webhook batches that the healthy loopback recorder stores.
/// Reason: applies the 10 000 entry bound from RULEBOOK.md R-CLARIFY-1121 item 6.
const MAX_HEALTHY_RECORDS: usize = 10_000;

/// First MQTT packet identifier used on the failing connector topic.
/// Reason: MQTT 5.0 section 2.2.1 requires non-zero packet identifiers.
const PACKET_ID_FAIL_FIRST: u16 = 1;

/// Second MQTT packet identifier used on the failing connector topic.
/// Reason: MQTT 5.0 section 2.2.1 requires distinct active identifiers.
const PACKET_ID_FAIL_SECOND: u16 = 2;

/// First MQTT packet identifier used on the healthy connector topic.
/// Reason: MQTT 5.0 section 2.2.1 requires distinct active identifiers.
const PACKET_ID_OK_FIRST: u16 = 3;

/// Second MQTT packet identifier used on the healthy connector topic.
/// Reason: MQTT 5.0 section 2.2.1 requires distinct active identifiers.
const PACKET_ID_OK_SECOND: u16 = 4;

/// HTTP 200 status code for successful management requests.
/// Reason: RFC 9110 section 15.3.1 OK status code.
const HTTP_OK: u16 = 200;

/// HTTP 201 status code for created connector and rule resources.
/// Reason: RFC 9110 section 15.3.2 Created status code.
const HTTP_CREATED: u16 = 201;

/// HTTP 400 status code for rejected listener start requests.
/// Reason: RFC 9110 section 15.5.1 Bad Request status code.
const HTTP_BAD_REQUEST: u16 = 400;

/// Port count for a logged plain kernel (brokerlink, mqtt, api).
/// Reason: each enabled listener binds a distinct loopback port.
const LOGGED_KERNEL_PORT_COUNT: usize = 3;

/// Port count for a TLS-without-WS boot failure probe (brokerlink, mqtt, api, tls).
/// Reason: each enabled listener binds a distinct loopback port.
const TLS_NO_WS_PORT_COUNT: usize = 4;

/// Port count for an mTLS kernel (brokerlink, mqtt, ws, api, tls).
/// Reason: each enabled listener binds a distinct loopback port.
const TLS_KERNEL_PORT_COUNT: usize = 5;

/// Listen backlog for one loopback port blocker socket.
/// Reason: one slot suffices to hold the address in LISTEN state.
const BLOCKER_BACKLOG: u32 = 1;

/// Wildcard ephemeral port number for OS port assignment.
/// Reason: port zero asks the OS to pick an unused loopback port.
const EPHEMERAL_BIND_PORT: u16 = 0;

/// X.509 OID components for the Subject Title attribute (`2.5.4.12`).
/// Reason: ITU-T X.520 id-at-title attribute identifier.
const OID_X509_TITLE: &[u64] = &[2, 5, 4, 12];

/// PEM-encoded client certificate and private key pair.
struct ClientIdentity {
    cert_pem: String,
    key_pem: String,
}

/// Running kernel configured with a CA-backed mTLS listener.
struct TlsKernel {
    child: tokio::process::Child,
    tls_port: u16,
    api_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
    ca_pem: String,
    ca_cert: rcgen::Certificate,
    ca_key: rcgen::KeyPair,
}

impl TlsKernel {
    /// Signs a client certificate with the given ordered subject attributes.
    fn issue_client_cert(&self, attrs: &[(rcgen::DnType, &str)]) -> ClientIdentity {
        let Ok(key) = rcgen::KeyPair::generate() else {
            panic!("generate client keypair");
        };
        let Ok(mut params) = rcgen::CertificateParams::new(Vec::<String>::new()) else {
            panic!("create client certificate params");
        };
        let mut dn = rcgen::DistinguishedName::new();
        for (dn_type, value) in attrs {
            dn.push(dn_type.clone(), *value);
        }
        params.distinguished_name = dn;
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let Ok(cert) = params.signed_by(&key, &self.ca_cert, &self.ca_key) else {
            panic!("sign client certificate");
        };
        ClientIdentity {
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }

    /// Stops the kernel process and removes temporary directories.
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = timeout(STEP, self.child.wait()).await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

/// Running plain kernel whose stdout and stderr write to a log file.
struct LoggedKernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
    log_path: PathBuf,
}

impl LoggedKernel {
    /// Removes temporary directories after the kernel exits.
    async fn cleanup(mut self) {
        let _ = self.child.kill().await;
        let _ = timeout(STEP, self.child.wait()).await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

/// Builds a bounded reqwest client with the given request timeout.
fn bounded_http_client(request_timeout: Duration) -> Client {
    let Ok(client) = Client::builder().timeout(request_timeout).build() else {
        panic!("build bounded HTTP client");
    };
    client
}

/// Allocates `count` distinct free loopback ports.
fn distinct_port_vec(count: usize) -> Vec<u16> {
    loop {
        let mut ports = Vec::with_capacity(count);
        for _ in 0..count {
            ports.push(ephemeral_port());
        }
        let mut sorted = ports.clone();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() == count {
            return ports;
        }
    }
}

/// Sends one authenticated management API request within `STEP`.
async fn api_request(
    http: &Client,
    method: Method,
    api_port: u16,
    path: &str,
    body: Option<Value>,
) -> (u16, String) {
    let mut req = http
        .request(method, format!("http://127.0.0.1:{api_port}{path}"))
        .bearer_auth(API_KEY);
    if let Some(payload) = body {
        req = req.json(&payload);
    }
    let Ok(sent) = timeout(STEP, req.send()).await else {
        panic!("API request timed out for {path}");
    };
    let Ok(response) = sent else {
        panic!("API request failed for {path}");
    };
    let status = response.status().as_u16();
    let Ok(read) = timeout(STEP, response.text()).await else {
        panic!("API body read timed out for {path}");
    };
    let Ok(text) = read else {
        panic!("API body read failed for {path}");
    };
    (status, text)
}

/// Parses a JSON payload and panics with context on invalid JSON.
fn parse_json(body: &str, context: &str) -> Value {
    let Ok(parsed) = serde_json::from_str::<Value>(body) else {
        panic!("parse JSON for {context}: {body}");
    };
    parsed
}

/// Opens a loopback TCP stream within `STEP`.
async fn dial_tcp(port: u16) -> TcpStream {
    let Ok(connected) = timeout(STEP, TcpStream::connect(("127.0.0.1", port))).await else {
        panic!("TCP dial timed out for port {port}");
    };
    let Ok(stream) = connected else {
        panic!("TCP dial failed for port {port}");
    };
    stream
}

/// Writes and flushes raw bytes onto a stream within `STEP`.
async fn send_bytes<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) {
    let Ok(written) = timeout(STEP, stream.write_all(bytes)).await else {
        panic!("socket write timed out");
    };
    if let Err(err) = written {
        panic!("socket write failed: {err}");
    }
    let Ok(flushed) = timeout(STEP, stream.flush()).await else {
        panic!("socket flush timed out");
    };
    if let Err(err) = flushed {
        panic!("socket flush failed: {err}");
    }
}

/// Reads one complete MQTT packet from any async byte stream.
async fn read_packet<S: AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    stream.read_exact(&mut head).await?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).await?;
        remaining += usize::from(byte[0] & RL_VALUE_MASK) * multiplier;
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
    stream.read_exact(&mut body).await?;
    Ok((head[0], body))
}

/// Reads one MQTT packet from a stream within `STEP`.
async fn recv_packet<S: AsyncRead + Unpin>(stream: &mut S) -> (u8, Vec<u8>) {
    let Ok(read) = timeout(STEP, read_packet(stream)).await else {
        panic!("timed out waiting for MQTT packet");
    };
    let Ok(packet) = read else {
        panic!("failed reading MQTT packet");
    };
    packet
}

/// Asserts that the peer closes the stream without sending extra bytes.
async fn assert_peer_closed<S: AsyncRead + Unpin>(stream: &mut S, context: &str) {
    let mut buf = [0u8; CLOSE_READ_BUF_BYTES];
    match timeout(STEP, stream.read(&mut buf)).await {
        Ok(Ok(0)) => {}
        Ok(Err(err))
            if matches!(
                err.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) => {}
        Ok(Ok(n)) => panic!("{context}: read {n} unexpected bytes: {:?}", &buf[..n]),
        Ok(Err(err)) => panic!("{context}: unexpected read error: {err}"),
        Err(_) => panic!("{context}: timed out waiting for peer close"),
    }
}

/// Builds an MQTT 3.1.1 CONNECT packet with clean session and username.
fn connect311_with_username(client_id: &str, username: &str, keepalive: u16) -> Vec<u8> {
    let mut rest = mqtt_str("MQTT");
    rest.push(MQTT_LEVEL_311);
    rest.push(MQTT_CONNECT_CLEAN_USERNAME_FLAGS);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    let mut packet = vec![MQTT_CONNECT_HEADER];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Generates a CA and loopback server certificate in `dir`.
fn write_ca_and_server_cert(
    dir: &Path,
) -> (
    rcgen::KeyPair,
    rcgen::Certificate,
    PathBuf,
    PathBuf,
    PathBuf,
) {
    let Ok(ca_key) = rcgen::KeyPair::generate() else {
        panic!("generate CA keypair");
    };
    let Ok(mut ca_params) = rcgen::CertificateParams::new(Vec::<String>::new()) else {
        panic!("create CA certificate params");
    };
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let mut ca_dn = rcgen::DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "indramqtt-tc029-ca");
    ca_params.distinguished_name = ca_dn;
    let Ok(ca_cert) = ca_params.self_signed(&ca_key) else {
        panic!("self-sign CA certificate");
    };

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

    let ca_path = dir.join("ca.pem");
    let cert_path = dir.join("server-cert.pem");
    let key_path = dir.join("server-key.pem");
    if let Err(err) = std::fs::write(&ca_path, ca_cert.pem()) {
        panic!("write ca.pem: {err}");
    }
    if let Err(err) = std::fs::write(&cert_path, srv_cert.pem()) {
        panic!("write server-cert.pem: {err}");
    }
    if let Err(err) = std::fs::write(&key_path, srv_key.serialize_pem()) {
        panic!("write server-key.pem: {err}");
    }
    (ca_key, ca_cert, ca_path, cert_path, key_path)
}

/// Polls `/healthz` and required listener ports until the kernel is ready.
async fn wait_kernel_ready(
    child: &mut tokio::process::Child,
    api_port: u16,
    ports: &[u16],
) -> Result<(), String> {
    let http = bounded_http_client(HEALTH_PROBE_TIMEOUT);
    let url = format!("http://127.0.0.1:{api_port}/healthz");
    let deadline = Instant::now() + BOOT;
    loop {
        let mut healthy = false;
        if let Ok(Ok(res)) = timeout(HEALTH_PROBE_TIMEOUT, http.get(&url).send()).await {
            if let Ok(Ok(text)) = timeout(HEALTH_PROBE_TIMEOUT, res.text()).await {
                healthy = text == "OK";
            }
        }
        if healthy {
            let mut all_open = true;
            for &port in ports {
                let open = timeout(
                    HEALTH_PROBE_TIMEOUT,
                    TcpStream::connect(("127.0.0.1", port)),
                )
                .await
                .is_ok_and(|res| res.is_ok());
                if !open {
                    all_open = false;
                    break;
                }
            }
            if all_open {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("kernel did not become ready on API {api_port}"));
        }
        if let Ok(Some(status)) = child.try_wait() {
            return Err(format!("kernel exited during boot: {status}"));
        }
        tokio::time::sleep(BOOT_POLL_INTERVAL).await;
    }
}

/// Boots a kernel with a CA-verified mTLS listener and `peer_cert_as_username`.
async fn boot_tls_kernel(name: &str, peer_cert_as_username: &str) -> TlsKernel {
    for attempt in 1..=BOOT_RETRIES {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        if let Err(err) = std::fs::create_dir_all(&config_dir) {
            panic!("create temp config dir: {err}");
        }
        let ports = distinct_port_vec(TLS_KERNEL_PORT_COUNT);
        let (bl_port, mqtt_port, ws_port, api_port, tls_port) =
            (ports[0], ports[1], ports[2], ports[3], ports[4]);
        let (ca_key, ca_cert, ca_path, cert_path, key_path) = write_ca_and_server_cert(&config_dir);
        let ca_pem = ca_cert.pem();

        let config = format!(
            "[node]\n\
             id = \"tc29-{run_tag}\"\n\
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
             [listeners.tls]\n\
             enabled = true\n\
             bind = \"127.0.0.1:{tls_port}\"\n\
             native = true\n\
             cert_file = \"{}\"\n\
             key_file = \"{}\"\n\
             cacertfile = \"{}\"\n\
             verify = \"verify_peer\"\n\
             fail_if_no_peer_cert = true\n\
             peer_cert_as_username = \"{peer_cert_as_username}\"\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [logging]\n\
             level = \"warn\"\n",
            scratch.display(),
            cert_path.display(),
            key_path.display(),
            ca_path.display(),
        );
        if let Err(err) = std::fs::write(config_dir.join("indra.toml"), config) {
            panic!("write indra.toml: {err}");
        }

        let Ok(mut child) = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
        else {
            panic!("spawn TLS kernel");
        };

        match wait_kernel_ready(&mut child, api_port, &[mqtt_port, tls_port]).await {
            Ok(()) => {
                return TlsKernel {
                    child,
                    tls_port,
                    api_port,
                    scratch,
                    config_dir,
                    ca_pem,
                    ca_cert,
                    ca_key,
                };
            }
            Err(err) => {
                let _ = child.kill().await;
                let _ = timeout(STEP, child.wait()).await;
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                if attempt >= BOOT_RETRIES {
                    panic!("TLS kernel boot failed after retries: {err}");
                }
            }
        }
    }
    panic!("TLS kernel never started");
}

/// Boots a plain kernel with info logging captured to `kernel.log`.
async fn boot_logged_kernel(name: &str) -> LoggedKernel {
    for attempt in 1..=BOOT_RETRIES {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        if let Err(err) = std::fs::create_dir_all(&config_dir) {
            panic!("create temp config dir: {err}");
        }
        let ports = distinct_port_vec(LOGGED_KERNEL_PORT_COUNT);
        let (bl_port, mqtt_port, api_port) = (ports[0], ports[1], ports[2]);
        let config = format!(
            "[node]\n\
             id = \"tc29-{run_tag}\"\n\
             data_dir = \"{}\"\n\
             brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
             \n\
             [listeners.tcp]\n\
             enabled = true\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
             native = true\n\
             \n\
             [listeners.ws]\n\
             enabled = false\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [logging]\n\
             level = \"info\"\n",
            scratch.display(),
        );
        if let Err(err) = std::fs::write(config_dir.join("indra.toml"), config) {
            panic!("write indra.toml: {err}");
        }

        let log_path = config_dir.join("kernel.log");
        let Ok(out_file) = OpenOptions::new().create(true).append(true).open(&log_path) else {
            panic!("open kernel.log");
        };
        let Ok(err_file) = out_file.try_clone() else {
            panic!("clone kernel.log handle");
        };

        let Ok(mut child) = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .env("NO_COLOR", "1")
            .stdout(Stdio::from(out_file))
            .stderr(Stdio::from(err_file))
            .kill_on_drop(true)
            .spawn()
        else {
            panic!("spawn logged kernel");
        };

        match wait_kernel_ready(&mut child, api_port, &[mqtt_port]).await {
            Ok(()) => {
                return LoggedKernel {
                    child,
                    mqtt_port,
                    api_port,
                    scratch,
                    config_dir,
                    log_path,
                };
            }
            Err(err) => {
                let _ = child.kill().await;
                let _ = timeout(STEP, child.wait()).await;
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                if attempt >= BOOT_RETRIES {
                    panic!("logged kernel boot failed after retries: {err}");
                }
            }
        }
    }
    panic!("logged kernel never started");
}

/// Connects an mTLS MQTT 3.1.1 client and asserts CONNACK accepted.
async fn connect_tls_client(
    kernel: &TlsKernel,
    client_id: &str,
    identity: &ClientIdentity,
    username: Option<&str>,
) -> tokio_rustls::client::TlsStream<TcpStream> {
    let mut roots = rustls::RootCertStore::empty();
    for item in rustls::pki_types::CertificateDer::pem_slice_iter(kernel.ca_pem.as_bytes()) {
        let Ok(der) = item else {
            panic!("parse CA PEM");
        };
        if let Err(err) = roots.add(der) {
            panic!("add CA root: {err}");
        }
    }
    let mut chain = Vec::new();
    for item in rustls::pki_types::CertificateDer::pem_slice_iter(identity.cert_pem.as_bytes()) {
        let Ok(der) = item else {
            panic!("parse client cert PEM");
        };
        chain.push(der);
    }
    let Some(key_item) =
        rustls::pki_types::PrivateKeyDer::pem_slice_iter(identity.key_pem.as_bytes()).next()
    else {
        panic!("missing client private key");
    };
    let Ok(key) = key_item else {
        panic!("parse client private key");
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let Ok(builder) =
        rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions()
    else {
        panic!("configure TLS client protocol versions");
    };
    let Ok(client_config) = builder
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)
    else {
        panic!("configure mTLS client identity");
    };
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let tcp = dial_tcp(kernel.tls_port).await;
    let Ok(server_name) = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()) else {
        panic!("build loopback server name");
    };
    let Ok(handshake) = timeout(STEP, connector.connect(server_name, tcp)).await else {
        panic!("TLS handshake timed out for {client_id}");
    };
    let Ok(mut tls) = handshake else {
        panic!("TLS handshake failed for {client_id}");
    };
    let packet = match username {
        Some(user) => connect311_with_username(client_id, user, MQTT_KEEPALIVE_SECS),
        None => connect311(client_id, true, MQTT_KEEPALIVE_SECS),
    };
    send_bytes(&mut tls, &packet).await;
    let (head, body) = recv_packet(&mut tls).await;
    assert_eq!(head, MQTT_CONNACK_HEADER, "CONNACK header for {client_id}");
    assert_eq!(
        body.as_slice(),
        MQTT_CONNACK_ACCEPTED_311.as_slice(),
        "CONNACK accepted for {client_id}"
    );
    tls
}

/// Runs `indramqtt` with `toml_body`, waits for exit within `BOOT`, and returns status and stderr.
async fn run_boot_failure(name: &str, toml_body: &str) -> (std::process::ExitStatus, String) {
    let run_tag = tag(name);
    let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
    if let Err(err) = std::fs::create_dir_all(&config_dir) {
        panic!("create boot-failure config dir: {err}");
    }
    let rendered = toml_body
        .replace("__RUN_TAG__", &run_tag)
        .replace("__DATA_DIR__", &scratch.display().to_string());
    if let Err(err) = std::fs::write(config_dir.join("indra.toml"), rendered) {
        panic!("write boot-failure indra.toml: {err}");
    }
    let Ok(child) = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", API_KEY)
        .env("NO_COLOR", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
    else {
        panic!("spawn boot-failure kernel");
    };
    let Ok(waited) = timeout(BOOT, child.wait_with_output()).await else {
        panic!("boot-failure kernel did not exit within BOOT");
    };
    let Ok(output) = waited else {
        panic!("collect boot-failure output");
    };
    let _ = std::fs::remove_dir_all(&scratch);
    let _ = std::fs::remove_dir_all(&config_dir);
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status, stderr)
}

/// Binds a reusable loopback LISTEN socket to occupy `port`.
fn occupy_loopback_port(port: u16) -> TokioTcpListener {
    let Ok(socket) = TcpSocket::new_v4() else {
        panic!("create IPv4 blocker socket");
    };
    if let Err(err) = socket.set_reuseaddr(true) {
        panic!("set reuseaddr on blocker socket: {err}");
    }
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    if let Err(err) = socket.bind(addr) {
        panic!("bind blocker socket on {addr}: {err}");
    }
    let Ok(listener) = socket.listen(BLOCKER_BACKLOG) else {
        panic!("listen on blocker socket {addr}");
    };
    listener
}

/// Polls a rule until `actions.success` reaches `expected` within `STEP`.
async fn wait_rule_success(http: &Client, api_port: u16, rule_id: &str, expected: u64) {
    let path = format!("/api/v1/rules/{rule_id}/metrics");
    let deadline = Instant::now() + STEP;
    loop {
        let (status, body) = api_request(http, Method::GET, api_port, &path, None).await;
        assert_eq!(status, HTTP_OK, "read rule metrics for {rule_id}: {body}");
        let parsed = parse_json(&body, "rule metrics");
        let Some(count) = parsed["metrics"]["actions.success"].as_u64() else {
            panic!("missing actions.success in rule metrics: {body}");
        };
        if count >= expected {
            return;
        }
        if Instant::now() >= deadline {
            panic!("rule {rule_id} actions.success={count}, expected {expected}: {body}");
        }
        tokio::time::sleep(METRIC_POLL_INTERVAL).await;
    }
}

/// Verifies that `peer_cert_as_username = "dn"` preserves one subject attribute
/// across two distinct CA-signed client certificates.
async fn assert_dn_attribute_preserved(
    name: &str,
    attr_type: rcgen::DnType,
    first_val: &str,
    second_val: &str,
    expected_first_dn: &str,
    expected_second_dn: &str,
) {
    let kernel = boot_tls_kernel(name, "dn").await;
    let http = bounded_http_client(STEP);

    let first_cert = kernel.issue_client_cert(&[
        (rcgen::DnType::CommonName, "tc029-a"),
        (attr_type.clone(), first_val),
    ]);
    let second_cert = kernel.issue_client_cert(&[
        (rcgen::DnType::CommonName, "tc029-b"),
        (attr_type, second_val),
    ]);

    let first_id = format!("tc029-{name}-a");
    let second_id = format!("tc029-{name}-b");
    let first_sock = connect_tls_client(&kernel, &first_id, &first_cert, None).await;
    let second_sock = connect_tls_client(&kernel, &second_id, &second_cert, None).await;

    let (status_a, body_a) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        &format!("/api/v1/clients/{first_id}"),
        None,
    )
    .await;
    assert_eq!(status_a, HTTP_OK, "show first client: {body_a}");
    let json_a = parse_json(&body_a, "first mTLS client");
    assert_eq!(json_a["connected"].as_bool(), Some(true));
    assert_eq!(
        json_a["username"].as_str(),
        Some(expected_first_dn),
        "first certificate DN must preserve exact attribute: {json_a}"
    );

    let (status_b, body_b) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        &format!("/api/v1/clients/{second_id}"),
        None,
    )
    .await;
    assert_eq!(status_b, HTTP_OK, "show second client: {body_b}");
    let json_b = parse_json(&body_b, "second mTLS client");
    assert_eq!(json_b["connected"].as_bool(), Some(true));
    assert_eq!(
        json_b["username"].as_str(),
        Some(expected_second_dn),
        "second certificate DN must preserve exact attribute: {json_b}"
    );

    drop(second_sock);
    drop(first_sock);
    kernel.finish().await;
}

/// Orderly shutdown finishes cleanly when one connector sink fails at stop.
/// The failing sink reports unsent rows while a healthy sibling sink flushes.
#[tokio::test]
async fn tc_029_orderly_stop_completes_with_failing_connector_sink() {
    let failing_hits = Arc::new(AtomicUsize::new(0));
    let failing_hits_srv = failing_hits.clone();
    let failing_app = Router::new().route(
        "/fail",
        post(move || {
            let hits = failing_hits_srv.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (AxumStatus::INTERNAL_SERVER_ERROR, "sink error")
            }
        }),
    );
    let Ok(failing_listener) = TokioTcpListener::bind("127.0.0.1:0").await else {
        panic!("bind failing webhook listener");
    };
    let Ok(failing_addr) = failing_listener.local_addr() else {
        panic!("read failing webhook addr");
    };
    let failing_task = tokio::spawn(async move {
        let _ = axum::serve(failing_listener, failing_app).await;
    });

    let healthy_records: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let healthy_overflow = Arc::new(AtomicUsize::new(0));
    let healthy_records_srv = healthy_records.clone();
    let healthy_overflow_srv = healthy_overflow.clone();
    let healthy_app = Router::new().route(
        "/ok",
        post(move |body: AxumBytes| {
            let records = healthy_records_srv.clone();
            let overflow = healthy_overflow_srv.clone();
            async move {
                let mut guard = records.lock();
                if guard.len() >= MAX_HEALTHY_RECORDS {
                    overflow.fetch_add(1, Ordering::SeqCst);
                    return (AxumStatus::TOO_MANY_REQUESTS, "recorder full");
                }
                guard.push(body.to_vec());
                (AxumStatus::OK, "ok")
            }
        }),
    );
    let Ok(healthy_listener) = TokioTcpListener::bind("127.0.0.1:0").await else {
        panic!("bind healthy webhook listener");
    };
    let Ok(healthy_addr) = healthy_listener.local_addr() else {
        panic!("read healthy webhook addr");
    };
    let healthy_task = tokio::spawn(async move {
        let _ = axum::serve(healthy_listener, healthy_app).await;
    });

    let mut kernel = boot_logged_kernel("stop-dead-sink").await;
    let http = bounded_http_client(STEP);

    let (ssrf_status, ssrf_body) = api_request(
        &http,
        Method::PUT,
        kernel.api_port,
        "/api/v1/rule_engine",
        Some(json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } })),
    )
    .await;
    assert_eq!(
        ssrf_status, HTTP_OK,
        "allow loopback SSRF CIDR: {ssrf_body}"
    );

    let fail_id = "tc029-failing-sink";
    let ok_id = "tc029-healthy-sink";
    let (status_fail_conn, body_fail_conn) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/direct/connectors",
        Some(json!({
            "id": fail_id,
            "kind": "webhook",
            "config": {
                "url": format!("http://{failing_addr}/fail"),
                "batch_size": WEBHOOK_BATCH_SIZE,
                "linger_ms": WEBHOOK_LINGER_MS,
                "max_retries": WEBHOOK_MAX_RETRIES,
                "body_format": "jsonbatcharray",
            }
        })),
    )
    .await;
    assert_eq!(
        status_fail_conn, HTTP_CREATED,
        "create failing connector: {body_fail_conn}"
    );

    let (status_ok_conn, body_ok_conn) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/direct/connectors",
        Some(json!({
            "id": ok_id,
            "kind": "webhook",
            "config": {
                "url": format!("http://{healthy_addr}/ok"),
                "batch_size": WEBHOOK_BATCH_SIZE,
                "linger_ms": WEBHOOK_LINGER_MS,
                "max_retries": WEBHOOK_MAX_RETRIES,
                "body_format": "jsonbatcharray",
            }
        })),
    )
    .await;
    assert_eq!(
        status_ok_conn, HTTP_CREATED,
        "create healthy connector: {body_ok_conn}"
    );

    let (status_fail_rule, body_fail_rule) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/direct/rules",
        Some(json!({
            "name": "tc029-fail-rule",
            "topic_filter": "tc029/stop/fail",
            "sql_query": "SELECT * FROM \"tc029/stop/fail\"",
            "actions": [{ "type": "forwardconnector", "connector_id": fail_id }],
        })),
    )
    .await;
    assert_eq!(
        status_fail_rule, HTTP_CREATED,
        "create failing rule: {body_fail_rule}"
    );
    let fail_rule_json = parse_json(&body_fail_rule, "failing rule");
    let Some(fail_rule_id) = fail_rule_json["id"].as_str() else {
        panic!("missing failing rule id: {fail_rule_json}");
    };

    let (status_ok_rule, body_ok_rule) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/direct/rules",
        Some(json!({
            "name": "tc029-ok-rule",
            "topic_filter": "tc029/stop/ok",
            "sql_query": "SELECT * FROM \"tc029/stop/ok\"",
            "actions": [{ "type": "forwardconnector", "connector_id": ok_id }],
        })),
    )
    .await;
    assert_eq!(
        status_ok_rule, HTTP_CREATED,
        "create healthy rule: {body_ok_rule}"
    );
    let ok_rule_json = parse_json(&body_ok_rule, "healthy rule");
    let Some(ok_rule_id) = ok_rule_json["id"].as_str() else {
        panic!("missing healthy rule id: {ok_rule_json}");
    };

    let mut client = dial_tcp(kernel.mqtt_port).await;
    send_bytes(
        &mut client,
        &connect5(
            "tc029-stop-v5",
            true,
            MQTT_KEEPALIVE_SECS,
            MQTT_V5_ALIAS_NONE,
        ),
    )
    .await;
    let (conn_head, conn_body) = recv_packet(&mut client).await;
    assert_eq!(conn_head, MQTT_CONNACK_HEADER);
    let (present, reason, _) = parse_connack5(&conn_body);
    assert!(!present, "clean MQTT 5 session has session_present=false");
    assert_eq!(reason, MQTT_CONNACK_OK);

    let publishes = [
        ("tc029/stop/fail", PACKET_ID_FAIL_FIRST, br#"{"seq":1}"#),
        ("tc029/stop/fail", PACKET_ID_FAIL_SECOND, br#"{"seq":2}"#),
        ("tc029/stop/ok", PACKET_ID_OK_FIRST, br#"{"seq":1}"#),
        ("tc029/stop/ok", PACKET_ID_OK_SECOND, br#"{"seq":2}"#),
    ];
    for (topic, packet_id, payload) in publishes {
        send_bytes(
            &mut client,
            &publish5(topic, packet_id, MQTT_QOS1, false, None, payload),
        )
        .await;
        let (ack_head, ack_body) = recv_packet(&mut client).await;
        assert_eq!(ack_head, MQTT_PUBACK_HEADER);
        assert_eq!(ack_body.as_slice(), packet_id.to_be_bytes().as_slice());
    }

    wait_rule_success(&http, kernel.api_port, fail_rule_id, BUFFERED_ROW_COUNT).await;
    wait_rule_success(&http, kernel.api_port, ok_rule_id, BUFFERED_ROW_COUNT).await;
    assert_eq!(
        failing_hits.load(Ordering::SeqCst),
        0,
        "failing sink stays buffered before shutdown"
    );
    assert!(
        healthy_records.lock().is_empty(),
        "healthy sink stays buffered before shutdown"
    );

    let stop_started = Instant::now();
    let Some(pid) = kernel.child.id() else {
        panic!("running kernel missing PID");
    };
    let Ok(kill_status) = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(pid.to_string())
        .status()
    else {
        panic!("send SIGTERM to kernel");
    };
    assert!(kill_status.success(), "kill -TERM command succeeds");

    let (disc_head, disc_body) = recv_packet(&mut client).await;
    assert_eq!(disc_head, MQTT_DISCONNECT_HEADER);
    assert_eq!(
        disc_body.as_slice(),
        [MQTT_V5_DISCONNECT_SHUTDOWN].as_slice()
    );
    assert_peer_closed(&mut client, "MQTT 5 client closes after DISCONNECT 0x8B").await;

    let Ok(exited) = timeout(SHUTDOWN_BUDGET, kernel.child.wait()).await else {
        panic!("kernel did not complete orderly shutdown within budget");
    };
    let Ok(exit_status) = exited else {
        panic!("wait for orderly kernel exit");
    };
    let stop_elapsed = stop_started.elapsed();
    assert!(
        exit_status.success(),
        "orderly shutdown exits zero despite failing sink: {exit_status}"
    );
    assert!(
        stop_elapsed < SHUTDOWN_BUDGET,
        "orderly stop took {stop_elapsed:?}, expected under {SHUTDOWN_BUDGET:?}"
    );

    assert_eq!(
        failing_hits.load(Ordering::SeqCst),
        1,
        "shutdown flush must attempt the failing connector sink once"
    );
    assert_eq!(
        healthy_overflow.load(Ordering::SeqCst),
        0,
        "healthy loopback recorder must not exceed its bound"
    );
    let captured = healthy_records.lock().clone();
    assert_eq!(
        captured.len(),
        1,
        "healthy sibling connector must flush one batch at shutdown"
    );
    let Ok(flushed_json) = serde_json::from_slice::<Value>(&captured[0]) else {
        panic!("parse flushed healthy batch JSON");
    };
    assert_eq!(flushed_json, json!([{ "seq": 1 }, { "seq": 2 }]));

    let Ok(log_text) = std::fs::read_to_string(&kernel.log_path) else {
        panic!("read kernel.log");
    };
    assert!(
        log_text.contains("connector flush failed"),
        "log records failing sink flush error: {log_text}"
    );
    assert!(
        log_text.contains("rows not sent at stop"),
        "log records unsent rows warning: {log_text}"
    );
    assert!(
        log_text.contains(&format!("connector={fail_id}")),
        "log names failing connector id: {log_text}"
    );
    assert!(
        log_text.contains(&format!("rows={BUFFERED_ROW_COUNT}")),
        "log reports exact unsent row count: {log_text}"
    );
    assert!(
        log_text.contains("Kernel stopped orderly"),
        "log records orderly stop completion: {log_text}"
    );

    failing_task.abort();
    healthy_task.abort();
    kernel.cleanup().await;
}

/// Failed listener startup reports the listener error cause and keeps the listener stopped.
/// Boot exits non-zero with the bind cause, and runtime start returns 400 BAD_REQUEST.
#[tokio::test]
async fn tc_029_failed_listener_startup_reports_cause_and_stays_stopped() {
    let boot_blocker = occupy_loopback_port(EPHEMERAL_BIND_PORT);
    let Ok(blocked_addr) = boot_blocker.local_addr() else {
        panic!("read boot blocker addr");
    };
    let occupied_port = blocked_addr.port();
    let (bl_port, api_port) = loop {
        let (bl, _, _, api) = distinct_ports();
        if bl != occupied_port && api != occupied_port {
            break (bl, api);
        }
    };
    let boot_toml = format!(
        "[node]\n\
         id = \"tc29-__RUN_TAG__\"\n\
         data_dir = \"__DATA_DIR__\"\n\
         brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
         \n\
         [listeners.tcp]\n\
         enabled = true\n\
         bind = \"127.0.0.1:{occupied_port}\"\n\
         native = true\n\
         \n\
         [listeners.ws]\n\
         enabled = false\n\
         \n\
         [listeners.api]\n\
         bind = \"127.0.0.1:{api_port}\"\n\
         \n\
         [logging]\n\
         level = \"warn\"\n"
    );
    let (status, stderr) = run_boot_failure("tc029-boot-bind-fail", &boot_toml).await;
    drop(boot_blocker);
    let occupied_bind = format!("127.0.0.1:{occupied_port}");
    assert!(!status.success(), "occupied listener port fails boot");
    assert!(
        stderr.contains("listeners tcp:default"),
        "stderr names failed listener id: {stderr}"
    );
    assert!(
        stderr.contains(&occupied_bind),
        "stderr preserves failed bind address: {stderr}"
    );
    assert!(
        stderr.contains("Address already in use") || stderr.contains("os error"),
        "stderr preserves OS bind cause: {stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "stderr exits cleanly without panic: {stderr}"
    );

    let kernel = boot_kernel("tc029-runtime-start-fail", None, "").await;
    let http = bounded_http_client(STEP);

    let (stop_status, stop_body) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/listeners/tcp:default/stop",
        None,
    )
    .await;
    assert_eq!(stop_status, HTTP_OK, "stop tcp:default: {stop_body}");

    let runtime_blocker = occupy_loopback_port(kernel.mqtt_port);
    let expected_bind = format!("127.0.0.1:{}", kernel.mqtt_port);
    let (start_status, start_body) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/listeners/tcp:default/start",
        None,
    )
    .await;
    assert_eq!(
        start_status, HTTP_BAD_REQUEST,
        "runtime start fails on occupied port: {start_body}"
    );
    let start_err = parse_json(&start_body, "failed listener start error");
    assert_eq!(start_err["code"].as_str(), Some("BAD_REQUEST"));
    let Some(msg) = start_err["message"].as_str() else {
        panic!("missing error message: {start_err}");
    };
    assert!(
        msg.contains("tcp:default") && msg.contains(&expected_bind),
        "error message names listener and bind address: {msg}"
    );
    assert!(
        msg.contains("Address already in use") || msg.contains("os error"),
        "error message preserves OS bind cause: {msg}"
    );

    let (show_status, show_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        "/api/v1/listeners/tcp:default",
        None,
    )
    .await;
    assert_eq!(show_status, HTTP_OK, "show stopped listener: {show_body}");
    let show_json = parse_json(&show_body, "stopped listener");
    assert_eq!(show_json["running"].as_bool(), Some(false));
    assert_eq!(show_json["enable"].as_bool(), Some(true));
    assert_eq!(show_json["bind"].as_str(), Some(expected_bind.as_str()));

    drop(runtime_blocker);
    let (recover_status, recover_body) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/listeners/tcp:default/start",
        None,
    )
    .await;
    assert_eq!(
        recover_status, HTTP_OK,
        "listener starts once port frees: {recover_body}"
    );
    kernel.finish().await;
}

/// Successful listener startup marks the listener running, reports its bind address,
/// and serves live MQTT clients across stop and start transitions.
#[tokio::test]
async fn tc_029_successful_listener_startup_reports_running_and_serves_clients() {
    let kernel = boot_kernel("tc029-listen-ok", None, "").await;
    let http = bounded_http_client(STEP);
    let expected_bind = format!("127.0.0.1:{}", kernel.mqtt_port);

    let (detail_status, detail_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        "/api/v1/listeners/tcp:default",
        None,
    )
    .await;
    assert_eq!(detail_status, HTTP_OK, "get tcp:default: {detail_body}");
    let detail = parse_json(&detail_body, "tcp:default detail");
    assert_eq!(detail["id"].as_str(), Some("tcp:default"));
    assert_eq!(detail["type"].as_str(), Some("tcp"));
    assert_eq!(detail["enable"].as_bool(), Some(true));
    assert_eq!(detail["running"].as_bool(), Some(true));
    assert_eq!(detail["bind"].as_str(), Some(expected_bind.as_str()));

    let (group_status, group_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        "/api/v1/listeners_status",
        None,
    )
    .await;
    assert_eq!(group_status, HTTP_OK, "get listeners_status: {group_body}");
    let groups = parse_json(&group_body, "listeners_status");
    let Some(group_list) = groups.as_array() else {
        panic!("listeners_status is not an array: {groups}");
    };
    let Some(tcp_group) = group_list
        .iter()
        .find(|row| row["type"].as_str() == Some("tcp"))
    else {
        panic!("missing tcp group in listeners_status: {groups}");
    };
    assert_eq!(tcp_group["enable"].as_bool(), Some(true));
    assert_eq!(tcp_group["status"]["running"].as_bool(), Some(true));
    let Some(ids) = tcp_group["ids"].as_array() else {
        panic!("missing ids in tcp group: {tcp_group}");
    };
    assert!(
        ids.iter().any(|id| id.as_str() == Some("tcp:default")),
        "tcp group includes tcp:default: {tcp_group}"
    );

    let mut sock1 = dial_tcp(kernel.mqtt_port).await;
    send_bytes(
        &mut sock1,
        &connect311("tc029-ok-initial", true, MQTT_KEEPALIVE_SECS),
    )
    .await;
    let (h1, b1) = recv_packet(&mut sock1).await;
    assert_eq!(h1, MQTT_CONNACK_HEADER);
    assert_eq!(b1.as_slice(), MQTT_CONNACK_ACCEPTED_311.as_slice());
    drop(sock1);

    let (stop_status, stop_body) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/listeners/tcp:default/stop",
        None,
    )
    .await;
    assert_eq!(stop_status, HTTP_OK, "stop tcp:default: {stop_body}");

    let (stopped_status, stopped_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        "/api/v1/listeners/tcp:default",
        None,
    )
    .await;
    assert_eq!(stopped_status, HTTP_OK);
    let stopped_json = parse_json(&stopped_body, "stopped tcp:default");
    assert_eq!(stopped_json["running"].as_bool(), Some(false));

    let (start_status, start_body) = api_request(
        &http,
        Method::POST,
        kernel.api_port,
        "/api/v1/listeners/tcp:default/start",
        None,
    )
    .await;
    assert_eq!(start_status, HTTP_OK, "start tcp:default: {start_body}");

    let (started_status, started_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        "/api/v1/listeners/tcp:default",
        None,
    )
    .await;
    assert_eq!(started_status, HTTP_OK);
    let started_json = parse_json(&started_body, "restarted tcp:default");
    assert_eq!(started_json["running"].as_bool(), Some(true));

    let mut sock2 = dial_tcp(kernel.mqtt_port).await;
    send_bytes(
        &mut sock2,
        &connect311("tc029-ok-restarted", true, MQTT_KEEPALIVE_SECS),
    )
    .await;
    let (h2, b2) = recv_packet(&mut sock2).await;
    assert_eq!(h2, MQTT_CONNACK_HEADER);
    assert_eq!(b2.as_slice(), MQTT_CONNACK_ACCEPTED_311.as_slice());
    drop(sock2);

    kernel.finish().await;
}

/// An mTLS certificate with an empty common name produces no mapped username.
/// Anonymous sessions omit `username`, and credentialed sessions keep the CONNECT username.
#[tokio::test]
async fn tc_029_empty_common_name_omits_cert_username() {
    let kernel = boot_tls_kernel("empty-cn", "cn").await;
    let http = bounded_http_client(STEP);

    let empty_cn_cert = kernel.issue_client_cert(&[(rcgen::DnType::CommonName, "")]);
    let valid_cn_cert = kernel.issue_client_cert(&[(rcgen::DnType::CommonName, "tc029-valid-cn")]);

    let anon_id = "tc029-empty-cn-anon";
    let fallback_id = "tc029-empty-cn-fallback";
    let valid_id = "tc029-valid-cn-peer";

    let anon_sock = connect_tls_client(&kernel, anon_id, &empty_cn_cert, None).await;
    let fallback_sock = connect_tls_client(
        &kernel,
        fallback_id,
        &empty_cn_cert,
        Some("connect-fallback"),
    )
    .await;
    let valid_sock = connect_tls_client(&kernel, valid_id, &valid_cn_cert, None).await;

    let (anon_status, anon_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        &format!("/api/v1/clients/{anon_id}"),
        None,
    )
    .await;
    assert_eq!(anon_status, HTTP_OK, "show empty-CN client: {anon_body}");
    let anon_json = parse_json(&anon_body, "empty-CN anonymous client");
    assert_eq!(anon_json["connected"].as_bool(), Some(true));
    assert!(
        anon_json.get("username").is_none(),
        "empty CN must omit session username: {anon_json}"
    );

    let (fb_status, fb_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        &format!("/api/v1/clients/{fallback_id}"),
        None,
    )
    .await;
    assert_eq!(fb_status, HTTP_OK, "show fallback client: {fb_body}");
    let fb_json = parse_json(&fb_body, "empty-CN fallback client");
    assert_eq!(fb_json["connected"].as_bool(), Some(true));
    assert_eq!(
        fb_json["username"].as_str(),
        Some("connect-fallback"),
        "empty CN must not overwrite CONNECT username: {fb_json}"
    );

    let (valid_status, valid_body) = api_request(
        &http,
        Method::GET,
        kernel.api_port,
        &format!("/api/v1/clients/{valid_id}"),
        None,
    )
    .await;
    assert_eq!(valid_status, HTTP_OK, "show valid-CN client: {valid_body}");
    let valid_json = parse_json(&valid_body, "valid-CN sibling client");
    assert_eq!(valid_json["connected"].as_bool(), Some(true));
    assert_eq!(
        valid_json["username"].as_str(),
        Some("tc029-valid-cn"),
        "non-empty CN maps to session username: {valid_json}"
    );

    drop(valid_sock);
    drop(fallback_sock);
    drop(anon_sock);
    kernel.finish().await;
}

/// Client certificate subject extraction preserves the exact country attribute (`C=`).
#[tokio::test]
async fn tc_029_peer_cert_subject_preserves_country() {
    assert_dn_attribute_preserved(
        "country",
        rcgen::DnType::CountryName,
        "IN",
        "JP",
        "CN=tc029-a, C=IN",
        "CN=tc029-b, C=JP",
    )
    .await;
}

/// Client certificate subject extraction preserves the exact locality attribute (`L=`).
#[tokio::test]
async fn tc_029_peer_cert_subject_preserves_locality() {
    assert_dn_attribute_preserved(
        "locality",
        rcgen::DnType::LocalityName,
        "Bengaluru",
        "Kyoto",
        "CN=tc029-a, L=Bengaluru",
        "CN=tc029-b, L=Kyoto",
    )
    .await;
}

/// Client certificate subject extraction preserves the exact organization attribute (`O=`).
#[tokio::test]
async fn tc_029_peer_cert_subject_preserves_organization() {
    assert_dn_attribute_preserved(
        "org",
        rcgen::DnType::OrganizationName,
        "Indra Telemetry",
        "Indra Edge",
        "CN=tc029-a, O=Indra Telemetry",
        "CN=tc029-b, O=Indra Edge",
    )
    .await;
}

/// Client certificate subject extraction preserves the exact organizational unit (`OU=`).
#[tokio::test]
async fn tc_029_peer_cert_subject_preserves_organizational_unit() {
    assert_dn_attribute_preserved(
        "ou",
        rcgen::DnType::OrganizationalUnitName,
        "Kernel Team",
        "Broker Ops",
        "CN=tc029-a, OU=Kernel Team",
        "CN=tc029-b, OU=Broker Ops",
    )
    .await;
}

/// Client certificate subject extraction preserves the exact state attribute (`ST=`).
#[tokio::test]
async fn tc_029_peer_cert_subject_preserves_state() {
    assert_dn_attribute_preserved(
        "state",
        rcgen::DnType::StateOrProvinceName,
        "Karnataka",
        "Hokkaido",
        "CN=tc029-a, ST=Karnataka",
        "CN=tc029-b, ST=Hokkaido",
    )
    .await;
}

/// Client certificate subject extraction preserves the exact title attribute (`2.5.4.12`).
#[tokio::test]
async fn tc_029_peer_cert_subject_preserves_title() {
    assert_dn_attribute_preserved(
        "title",
        rcgen::DnType::CustomDnType(OID_X509_TITLE.to_vec()),
        "Device Gateway",
        "Fleet Relay",
        "CN=tc029-a, title=Device Gateway",
        "CN=tc029-b, title=Fleet Relay",
    )
    .await;
}

/// Missing server certificate or private key paths refuse kernel boot without panicking.
#[tokio::test]
async fn tc_029_missing_tls_key_material_path_refuses_boot() {
    let fixture_dir = std::env::temp_dir().join(format!("indramqtt-{}", tag("tc029-bad-tls-path")));
    if let Err(err) = std::fs::create_dir_all(&fixture_dir) {
        panic!("create TLS fixture dir: {err}");
    }
    let (_, _, _, valid_cert, valid_key) = write_ca_and_server_cert(&fixture_dir);
    let missing_cert = fixture_dir.join("missing-cert.pem");
    let missing_key = fixture_dir.join("missing-key.pem");

    let cases = [
        ("missing-cert", missing_cert.as_path(), valid_key.as_path()),
        ("missing-key", valid_cert.as_path(), missing_key.as_path()),
    ];
    for (label, cert_path, key_path) in cases {
        let ports = distinct_port_vec(TLS_NO_WS_PORT_COUNT);
        let (bl_port, mqtt_port, api_port, tls_port) = (ports[0], ports[1], ports[2], ports[3]);
        let toml_body = format!(
            "[node]\n\
             id = \"tc29-__RUN_TAG__\"\n\
             data_dir = \"__DATA_DIR__\"\n\
             brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
             \n\
             [listeners.tcp]\n\
             enabled = true\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
             native = true\n\
             \n\
             [listeners.ws]\n\
             enabled = false\n\
             \n\
             [listeners.tls]\n\
             enabled = true\n\
             bind = \"127.0.0.1:{tls_port}\"\n\
             native = true\n\
             cert_file = \"{}\"\n\
             key_file = \"{}\"\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [logging]\n\
             level = \"warn\"\n",
            cert_path.display(),
            key_path.display(),
        );
        let (status, stderr) = run_boot_failure(&format!("tc029-{label}"), &toml_body).await;
        assert!(
            !status.success(),
            "{label}: missing TLS file must refuse boot"
        );
        assert!(
            stderr.contains("listeners ssl:default"),
            "{label}: stderr names failed TLS listener: {stderr}"
        );
        assert!(
            stderr.contains("No such file") || stderr.contains("os error"),
            "{label}: stderr preserves missing-file OS cause: {stderr}"
        );
        assert!(
            !stderr.contains("panicked"),
            "{label}: boot failure must not panic: {stderr}"
        );
    }

    let _ = std::fs::remove_dir_all(&fixture_dir);
}
