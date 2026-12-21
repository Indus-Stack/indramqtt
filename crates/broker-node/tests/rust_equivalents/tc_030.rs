//! Integration tests for TLS CA trust paths, all-listener bind failure,
//! and connectionless CoAP publish and observe fan-out.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use broker_gateway::coap::{option_number, CoapCode, CoapMessage, CoapOption, CoapType};
use bytes::Bytes;
use tokio::net::{TcpListener as TokioTcpListener, TcpSocket, UdpSocket};
use tokio::time::timeout;

use crate::support::{
    boot_kernel, connect_client, dial, ephemeral_port, kernel_binary, parse_publish, recv, send,
    subscribe, tag, API_KEY, BOOT, STEP,
};

/// Ephemeral port number requested from the OS.
/// Reason: avoids port collisions with sibling test processes.
const EPHEMERAL_BIND_PORT: u16 = 0;

/// Listen backlog for loopback port blockers.
/// Reason: a small queue occupies the port cleanly for bind-failure tests.
const BLOCKER_BACKLOG: u32 = 16;

/// Maximum attempts to collect distinct loopback TCP ports.
/// Reason: bounds the port-probing loop deterministically.
const PORT_PROBE_LIMIT: usize = 64;

/// Distinct TCP ports needed to start a TLS boot-failure probe.
/// Reason: brokerlink, TCP, API, and TLS each require one distinct port.
const TLS_BOOT_PORT_COUNT: usize = 4;

/// Distinct free TCP ports needed alongside two occupied listener ports.
/// Reason: brokerlink and API each require one unoccupied port.
const ALL_FAIL_PORT_COUNT: usize = 2;

/// Maximum UDP datagram buffer size for CoAP gateway exchanges.
/// Reason: matches the 2048-byte gateway receive buffer in the kernel.
const COAP_MAX_DATAGRAM: usize = 2048;

/// Upper bound on options assembled for one CoAP test request.
/// Reason: caps per-request option allocation to a small fixed count.
const COAP_MAX_OPTIONS: usize = 16;

/// CoAP Observe option register value 0 per RFC 7641 section 2.
/// Reason: zero requests an observe registration on the target topic.
const COAP_OBSERVE_REGISTER: &[u8] = b"\x00";

/// Confirmable CoAP message identifier for observe registration.
/// Reason: non-default identifier separates registration from publish.
const COAP_OBSERVE_MID: u16 = 4101;

/// Confirmable CoAP message identifier for connectionless publish.
/// Reason: distinct identifier verifies exact ACK correlation.
const COAP_PUBLISH_MID: u16 = 4102;

/// CoAP token attached to the connectionless observer.
/// Reason: multi-byte token verifies notification token correlation.
const COAP_OBSERVE_TOKEN: &[u8] = b"obs30";

/// CoAP token attached to the connectionless publish request.
/// Reason: distinct token separates publish ACK from observer traffic.
const COAP_PUBLISH_TOKEN: &[u8] = b"pub30";

/// Topic used by the connectionless CoAP pub/sub test.
/// Reason: multi-segment topic proves full URI path translation.
const COAP_PUBSUB_TOPIC: &str = "telemetry/coap/connless";

/// Payload published through the connectionless CoAP gateway.
/// Reason: distinctive payload verifies end-to-end delivery without truncation.
const COAP_PUBSUB_PAYLOAD: &[u8] = b"coap-reading-84.2";

/// MQTT 3.1.1 keepalive interval for test subscribers in seconds.
/// Reason: stays bounded while exceeding the single-step read timeout.
const MQTT_KEEPALIVE_SECS: u16 = 30;

/// Non-default packet identifier for MQTT SUBSCRIBE verification.
/// Reason: avoids default identifier 1 masking packet-id mismatches.
const MQTT_SUB_PACKET_ID: u16 = 71;

/// MQTT 3.1.1 SUBACK fixed header byte per MQTT 3.1.1 section 3.9.
/// Reason: verifies exact control packet type on subscribe confirmation.
const MQTT_SUBACK_HEADER: u8 = 0x90;

/// Granted QoS 0 return code in MQTT 3.1.1 SUBACK per section 3.9.3.
/// Reason: confirms the broker accepts the QoS 0 subscription.
const MQTT_QOS0_GRANTED: u8 = 0x00;

/// Mask isolating the upper control-packet type nibble per MQTT 3.1.1 section 2.2.
/// Reason: PUBLISH flags occupy the lower four bits of the header byte.
const MQTT_PACKET_TYPE_MASK: u8 = 0xF0;

/// MQTT PUBLISH control-packet type nibble per MQTT 3.1.1 section 3.3.
/// Reason: confirms the inbound MQTT packet is a PUBLISH delivery.
const MQTT_PUBLISH_TYPE: u8 = 0x30;

/// Removes one temporary test directory when dropped.
struct DirGuard(PathBuf);

impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Collects `count` distinct free loopback TCP ports excluding `excluded`.
fn collect_distinct_ports(count: usize, excluded: &[u16]) -> Vec<u16> {
    let mut ports = Vec::with_capacity(count);
    for _ in 0..PORT_PROBE_LIMIT {
        let port = ephemeral_port();
        if !excluded.contains(&port) && !ports.contains(&port) {
            ports.push(port);
            if ports.len() == count {
                return ports;
            }
        }
    }
    panic!("collect {count} distinct loopback ports within {PORT_PROBE_LIMIT} probes");
}

/// Reserves one ephemeral loopback UDP port for a test CoAP gateway.
fn ephemeral_udp_port() -> u16 {
    let Ok(sock) = std::net::UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT)) else {
        panic!("bind loopback UDP probe socket");
    };
    let Ok(addr) = sock.local_addr() else {
        panic!("read loopback UDP probe addr");
    };
    addr.port()
}

/// Binds a reusable loopback LISTEN socket to occupy `port`.
fn occupy_loopback_port(port: u16) -> TokioTcpListener {
    let Ok(socket) = TcpSocket::new_v4() else {
        panic!("create IPv4 blocker socket");
    };
    if let Err(err) = socket.set_reuseaddr(true) {
        panic!("set reuseaddr on blocker socket: {err}");
    }
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    if let Err(err) = socket.bind(addr) {
        panic!("bind blocker socket on {addr}: {err}");
    }
    let Ok(listener) = socket.listen(BLOCKER_BACKLOG) else {
        panic!("listen on blocker socket {addr}");
    };
    listener
}

/// Generates a self-signed CA and CA-signed loopback server certificate in `dir`.
fn write_server_cert_and_key(dir: &Path) -> (PathBuf, PathBuf) {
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
    ca_dn.push(rcgen::DnType::CommonName, "indramqtt-tc030-ca");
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

    let cert_path = dir.join("server-cert.pem");
    let key_path = dir.join("server-key.pem");
    if let Err(err) = std::fs::write(&cert_path, srv_cert.pem()) {
        panic!("write server-cert.pem: {err}");
    }
    if let Err(err) = std::fs::write(&key_path, srv_key.serialize_pem()) {
        panic!("write server-key.pem: {err}");
    }
    (cert_path, key_path)
}

/// Runs `indramqtt` with `toml_body`, waits for exit within `BOOT`, and returns status and stderr.
async fn run_boot_failure(name: &str, toml_body: &str) -> (std::process::ExitStatus, String) {
    let run_tag = tag(name);
    let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
    let _scratch_guard = DirGuard(scratch.clone());
    let _config_guard = DirGuard(config_dir.clone());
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
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status, stderr)
}

/// Builds a confirmable CoAP request targeting `/ps/<topic>` without session credentials.
fn build_coap_pubsub_request(
    code: CoapCode,
    message_id: u16,
    token: &[u8],
    topic: &str,
    observe: bool,
    payload: &[u8],
) -> CoapMessage {
    let mut options = Vec::with_capacity(COAP_MAX_OPTIONS);
    if observe {
        options.push(CoapOption {
            number: option_number::OBSERVE,
            value: Bytes::from_static(COAP_OBSERVE_REGISTER),
        });
    }
    options.push(CoapOption {
        number: option_number::URI_PATH,
        value: Bytes::from_static(b"ps"),
    });
    for segment in topic.split('/') {
        if !segment.is_empty() {
            assert!(
                options.len() < COAP_MAX_OPTIONS,
                "CoAP option count must stay within bound"
            );
            options.push(CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::copy_from_slice(segment.as_bytes()),
            });
        }
    }
    CoapMessage {
        message_type: CoapType::Confirmable,
        code,
        message_id,
        token: Bytes::copy_from_slice(token),
        options,
        payload: Bytes::copy_from_slice(payload),
    }
}

/// Receives and decodes one bounded CoAP UDP datagram within `STEP`.
async fn recv_coap_datagram(sock: &UdpSocket, label: &str) -> CoapMessage {
    let mut buf = [0u8; COAP_MAX_DATAGRAM];
    let Ok(recv_res) = timeout(STEP, sock.recv_from(&mut buf)).await else {
        panic!("{label}: timed out waiting for CoAP datagram");
    };
    let Ok((len, _)) = recv_res else {
        panic!("{label}: UDP receive failed");
    };
    let Ok(msg) = CoapMessage::decode(&buf[..len]) else {
        panic!("{label}: CoAP decode failed");
    };
    msg
}

/// Missing client CA trust file refuses TLS listener boot under both verification switches.
#[tokio::test]
async fn tc_030_missing_tls_ca_trust_path_refuses_boot() {
    let fixture_dir = std::env::temp_dir().join(format!("indramqtt-{}", tag("tc030-bad-ca-path")));
    let _fixture_guard = DirGuard(fixture_dir.clone());
    if let Err(err) = std::fs::create_dir_all(&fixture_dir) {
        panic!("create TLS fixture dir: {err}");
    }
    let (valid_cert, valid_key) = write_server_cert_and_key(&fixture_dir);
    let missing_ca = fixture_dir.join("missing-ca-roots.pem");

    let cases = [
        (
            "verify-peer",
            "verify = \"verify_peer\"\nverify_client_cert = false",
        ),
        (
            "legacy-verify",
            "verify = \"verify_none\"\nverify_client_cert = true",
        ),
    ];
    for (label, verify_lines) in cases {
        let ports = collect_distinct_ports(TLS_BOOT_PORT_COUNT, &[]);
        let (bl_port, mqtt_port, api_port, tls_port) = (ports[0], ports[1], ports[2], ports[3]);
        let toml_body = format!(
            "[node]\n\
             id = \"tc30-__RUN_TAG__\"\n\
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
             {verify_lines}\n\
             cacertfile = \"{}\"\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [logging]\n\
             level = \"warn\"\n",
            valid_cert.display(),
            valid_key.display(),
            missing_ca.display(),
        );
        let (status, stderr) = run_boot_failure(&format!("tc030-ca-{label}"), &toml_body).await;
        assert!(
            !status.success(),
            "{label}: missing CA trust file must refuse boot"
        );
        assert!(
            stderr.contains("listeners ssl:default"),
            "{label}: stderr must name failed TLS listener: {stderr}"
        );
        assert!(
            stderr.contains("No such file") || stderr.contains("os error"),
            "{label}: stderr must preserve missing-file OS cause: {stderr}"
        );
        assert!(
            !stderr.contains("panicked"),
            "{label}: boot refusal must not panic: {stderr}"
        );
    }
}

/// Kernel boot exits non-zero when every enabled MQTT listener fails to bind.
#[tokio::test]
async fn tc_030_all_enabled_listeners_failing_refuses_boot() {
    let tcp_blocker = occupy_loopback_port(EPHEMERAL_BIND_PORT);
    let Ok(tcp_addr) = tcp_blocker.local_addr() else {
        panic!("read tcp blocker addr");
    };
    let ws_blocker = occupy_loopback_port(EPHEMERAL_BIND_PORT);
    let Ok(ws_addr) = ws_blocker.local_addr() else {
        panic!("read ws blocker addr");
    };
    let tcp_port = tcp_addr.port();
    let ws_port = ws_addr.port();
    let free_ports = collect_distinct_ports(ALL_FAIL_PORT_COUNT, &[tcp_port, ws_port]);
    let (bl_port, api_port) = (free_ports[0], free_ports[1]);

    let toml_body = format!(
        "[node]\n\
         id = \"tc30-__RUN_TAG__\"\n\
         data_dir = \"__DATA_DIR__\"\n\
         brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
         \n\
         [listeners.tcp]\n\
         enabled = true\n\
         bind = \"127.0.0.1:{tcp_port}\"\n\
         native = true\n\
         \n\
         [listeners.ws]\n\
         enabled = true\n\
         bind = \"127.0.0.1:{ws_port}\"\n\
         native = true\n\
         \n\
         [listeners.tls]\n\
         enabled = false\n\
         \n\
         [listeners.wss]\n\
         enabled = false\n\
         \n\
         [listeners.api]\n\
         bind = \"127.0.0.1:{api_port}\"\n\
         \n\
         [logging]\n\
         level = \"warn\"\n"
    );

    let (status, stderr) = run_boot_failure("tc030-all-listeners-fail", &toml_body).await;
    drop(tcp_blocker);
    drop(ws_blocker);

    let tcp_bind = format!("127.0.0.1:{tcp_port}");
    assert!(
        !status.success(),
        "kernel must refuse boot when all enabled listeners fail"
    );
    assert!(
        stderr.contains("listeners tcp:default"),
        "stderr must name failed listener id: {stderr}"
    );
    assert!(
        stderr.contains(&tcp_bind),
        "stderr must preserve failed bind address: {stderr}"
    );
    assert!(
        stderr.contains("Address already in use") || stderr.contains("os error"),
        "stderr must preserve OS bind cause: {stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "boot refusal must not panic: {stderr}"
    );
}

/// Connectionless CoAP observe and publish delivers notifications to CoAP and MQTT subscribers.
#[tokio::test]
async fn tc_030_coap_connectionless_pubsub_notifies_observer() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-coap-connless", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let mut mqtt_sub = dial(kernel.mqtt_port).await;
    let session_present = connect_client(
        &mut mqtt_sub,
        "tc030-coap-mqtt-sub",
        true,
        MQTT_KEEPALIVE_SECS,
    )
    .await;
    assert!(
        !session_present,
        "clean MQTT subscriber starts without prior session"
    );
    send(
        &mut mqtt_sub,
        &subscribe(MQTT_SUB_PACKET_ID, &[(COAP_PUBSUB_TOPIC, 0)]),
    )
    .await;
    let (suback_head, suback_body) = recv(&mut mqtt_sub).await;
    assert_eq!(suback_head, MQTT_SUBACK_HEADER, "SUBACK header byte");
    let [sub_hi, sub_lo] = MQTT_SUB_PACKET_ID.to_be_bytes();
    assert_eq!(
        suback_body.as_slice(),
        [sub_hi, sub_lo, MQTT_QOS0_GRANTED].as_slice(),
        "SUBACK grants QoS 0 for CoAP topic"
    );

    let Ok(observer_udp) = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT)).await else {
        panic!("bind CoAP observer UDP socket");
    };
    let Ok(publisher_udp) = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT)).await else {
        panic!("bind CoAP publisher UDP socket");
    };

    let obs_req = build_coap_pubsub_request(
        CoapCode::GET,
        COAP_OBSERVE_MID,
        COAP_OBSERVE_TOKEN,
        COAP_PUBSUB_TOPIC,
        true,
        b"",
    );
    let Ok(obs_send) = timeout(STEP, observer_udp.send_to(&obs_req.encode(), coap_addr)).await
    else {
        panic!("send connectionless CoAP observe request in time");
    };
    if let Err(err) = obs_send {
        panic!("send connectionless CoAP observe request: {err}");
    }
    let obs_ack = recv_coap_datagram(&observer_udp, "connectionless observe ACK").await;
    assert_eq!(
        obs_ack.message_type,
        CoapType::Acknowledgement,
        "observe registration returns ACK"
    );
    assert_eq!(
        obs_ack.code,
        CoapCode::CONTENT,
        "observe registration returns 2.05 CONTENT"
    );
    assert_eq!(
        obs_ack.message_id, COAP_OBSERVE_MID,
        "observe ACK echoes request message id"
    );
    assert_eq!(
        obs_ack.token.as_ref(),
        COAP_OBSERVE_TOKEN,
        "observe ACK echoes request token"
    );
    assert!(
        obs_ack
            .options
            .iter()
            .any(|opt| opt.number == option_number::OBSERVE),
        "observe ACK carries Observe option"
    );
    assert!(
        obs_ack.payload.is_empty(),
        "initial observe ACK carries empty payload before first publish"
    );

    let pub_req = build_coap_pubsub_request(
        CoapCode::POST,
        COAP_PUBLISH_MID,
        COAP_PUBLISH_TOKEN,
        COAP_PUBSUB_TOPIC,
        false,
        COAP_PUBSUB_PAYLOAD,
    );
    let Ok(pub_send) = timeout(STEP, publisher_udp.send_to(&pub_req.encode(), coap_addr)).await
    else {
        panic!("send connectionless CoAP publish request in time");
    };
    if let Err(err) = pub_send {
        panic!("send connectionless CoAP publish request: {err}");
    }
    let pub_ack = recv_coap_datagram(&publisher_udp, "connectionless publish ACK").await;
    assert_eq!(
        pub_ack.message_type,
        CoapType::Acknowledgement,
        "publish returns ACK"
    );
    assert_eq!(
        pub_ack.code,
        CoapCode::CHANGED,
        "connectionless publish returns 2.04 CHANGED"
    );
    assert_eq!(
        pub_ack.message_id, COAP_PUBLISH_MID,
        "publish ACK echoes request message id"
    );
    assert_eq!(
        pub_ack.token.as_ref(),
        COAP_PUBLISH_TOKEN,
        "publish ACK echoes request token"
    );

    let notify = recv_coap_datagram(&observer_udp, "connectionless observe notification").await;
    assert_eq!(
        notify.message_type,
        CoapType::NonConfirmable,
        "observe notification uses NON message type"
    );
    assert_eq!(
        notify.code,
        CoapCode::CONTENT,
        "observe notification returns 2.05 CONTENT"
    );
    assert_eq!(
        notify.token.as_ref(),
        COAP_OBSERVE_TOKEN,
        "observe notification carries registered observer token"
    );
    assert!(
        notify
            .options
            .iter()
            .any(|opt| opt.number == option_number::OBSERVE),
        "observe notification carries Observe sequence option"
    );
    assert_eq!(
        notify.payload.as_ref(),
        COAP_PUBSUB_PAYLOAD,
        "observe notification carries exact published payload"
    );

    let (pub_head, pub_body) = recv(&mut mqtt_sub).await;
    assert_eq!(
        pub_head & MQTT_PACKET_TYPE_MASK,
        MQTT_PUBLISH_TYPE,
        "MQTT subscriber receives PUBLISH packet"
    );
    let delivered = parse_publish(pub_head, &pub_body);
    assert_eq!(
        delivered.topic, COAP_PUBSUB_TOPIC,
        "MQTT delivery carries exact CoAP topic"
    );
    assert_eq!(
        delivered.payload.as_slice(),
        COAP_PUBSUB_PAYLOAD,
        "MQTT delivery carries exact CoAP payload"
    );
    assert_eq!(delivered.qos, 0, "MQTT delivery arrives at QoS 0");

    kernel.finish().await;
}

/// Helper: builds a CoAP request with explicit message type, path, queries, and optional Observe value.
#[allow(clippy::too_many_arguments)]
fn build_coap_req_opts(
    message_type: CoapType,
    code: CoapCode,
    message_id: u16,
    token: &[u8],
    path: &str,
    queries: &[&str],
    observe: Option<&[u8]>,
    payload: &[u8],
) -> CoapMessage {
    let mut options = Vec::with_capacity(COAP_MAX_OPTIONS);
    if let Some(obs_val) = observe {
        options.push(CoapOption {
            number: option_number::OBSERVE,
            value: Bytes::copy_from_slice(obs_val),
        });
    }
    for segment in path.trim_start_matches('/').split('/') {
        if !segment.is_empty() {
            options.push(CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::copy_from_slice(segment.as_bytes()),
            });
        }
    }
    for q in queries {
        options.push(CoapOption {
            number: option_number::URI_QUERY,
            value: Bytes::copy_from_slice(q.as_bytes()),
        });
    }
    CoapMessage {
        message_type,
        code,
        message_id,
        token: Bytes::copy_from_slice(token),
        options,
        payload: Bytes::copy_from_slice(payload),
    }
}

/// Helper: attempts to receive and decode a CoAP datagram within `wait`.
async fn try_recv_coap_datagram(
    sock: &UdpSocket,
    wait: std::time::Duration,
) -> Option<CoapMessage> {
    let mut buf = [0u8; COAP_MAX_DATAGRAM];
    match timeout(wait, sock.recv_from(&mut buf)).await {
        Ok(Ok((len, _))) => CoapMessage::decode(&buf[..len]).ok(),
        _ => None,
    }
}

/// Helper: parses an MQTT 5 PUBLISH packet returning `(qos, retain, packet_id, expiry, payload)`.
fn parse_publish5_with_expiry(header: u8, body: &[u8]) -> (u8, bool, u16, Option<u32>, Vec<u8>) {
    let qos = (header >> 1) & 0x03;
    let retain = header & 0x01 != 0;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2 + topic_len..];
    let packet_id = if qos > 0 {
        let id = u16::from_be_bytes([rest[0], rest[1]]);
        rest = &rest[2..];
        id
    } else {
        0
    };
    let (prop_len, used) = crate::support::decode_varint(rest).expect("property length");
    rest = &rest[used..];
    let mut props = &rest[..prop_len];
    let mut expiry = None;
    while !props.is_empty() {
        let (id, used) = crate::support::decode_varint(props).expect("property id");
        props = &props[used..];
        match id {
            1 => props = &props[1..],
            2 => {
                expiry = Some(u32::from_be_bytes([props[0], props[1], props[2], props[3]]));
                props = &props[4..];
            }
            11 => {
                let (_, used) = crate::support::decode_varint(props).expect("sub id");
                props = &props[used..];
            }
            35 => props = &props[2..],
            3 | 8 | 9 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => panic!("unexpected PUBLISH5 property {id}"),
        }
    }
    (qos, retain, packet_id, expiry, rest[prop_len..].to_vec())
}

/// Helper: enables CoAP gateway authentication with built-in user `admin`/`public`.
async fn enable_coap_auth(api_port: u16) -> reqwest::Client {
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let r1 = http
        .post(format!("{base}/api/v1/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database"
        }))
        .send()
        .await
        .expect("create built_in_database authn");
    assert!(
        r1.status().is_success() || r1.status() == reqwest::StatusCode::BAD_REQUEST,
        "unexpected authn setup status: {}",
        r1.status()
    );
    let r2 = http
        .post(format!(
            "{base}/api/v1/authentication/password_based:built_in_database/users"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "user_id": "admin",
            "password": "public"
        }))
        .send()
        .await
        .expect("create admin user");
    assert!(
        r2.status().is_success() || r2.status() == reqwest::StatusCode::BAD_REQUEST,
        "unexpected user setup status: {}",
        r2.status()
    );
    let r3 = http
        .post(format!("{base}/api/v1/gateways/coap/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database",
            "user_id_type": "username"
        }))
        .send()
        .await
        .expect("enable coap authn");
    assert_eq!(r3.status(), reqwest::StatusCode::CREATED);
    http
}

/// Live-kernel CoAP publish query options (`retain`, `qos`, `expiry`) and invalid query rejections.
#[tokio::test]
async fn tc_030_publish_options() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-pub-opts", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let mut mqtt_sub = dial(kernel.mqtt_port).await;
    send(
        &mut mqtt_sub,
        &crate::support::connect5("tc030-pubopts-sub", true, MQTT_KEEPALIVE_SECS, 0),
    )
    .await;
    let (h, b) = recv(&mut mqtt_sub).await;
    assert_eq!(h, 0x20);
    let (_, reason, _) = crate::support::parse_connack5(&b);
    assert_eq!(reason, 0);

    send(
        &mut mqtt_sub,
        &crate::support::subscribe_v5(MQTT_SUB_PACKET_ID, &[("opt/topic/+", 1)], 0),
    )
    .await;
    let (sub_h, _) = recv(&mut mqtt_sub).await;
    assert_eq!(sub_h, MQTT_SUBACK_HEADER);

    let http = reqwest::Client::new();
    let metrics_url = format!("http://127.0.0.1:{}/api/v1/metrics", kernel.api_port);
    let before_json: serde_json::Value = http
        .get(&metrics_url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("metrics before")
        .json()
        .await
        .expect("metrics json before");
    let qos1_before = before_json["messages.qos1.received"].as_u64().unwrap_or(0);

    let udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind udp");

    // POST and PUT with retain=false&qos=1&expiry=60
    for (idx, (code, path, payload)) in [
        (CoapCode::POST, "ps/opt/topic/one", b"p1".as_slice()),
        (CoapCode::PUT, "ps/opt/topic/two", b"p2".as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
        let req = build_coap_req_opts(
            CoapType::Confirmable,
            code,
            300 + idx as u16,
            b"po",
            path,
            &["retain=false", "qos=1", "expiry=60"],
            None,
            payload,
        );
        udp.send_to(&req.encode(), coap_addr)
            .await
            .expect("send pub");
        let ack = recv_coap_datagram(&udp, "publish opts ACK").await;
        assert_eq!(ack.code, CoapCode::CHANGED);

        let (ph, pb) = recv(&mut mqtt_sub).await;
        assert_eq!(ph & MQTT_PACKET_TYPE_MASK, MQTT_PUBLISH_TYPE);
        let (qos, retain, pid, expiry, body) = parse_publish5_with_expiry(ph, &pb);
        assert_eq!(qos, 1, "CoAP qos=1 must deliver at QoS 1");
        assert!(!retain, "retain=false must not set MQTT retain flag");
        let exp = expiry.expect("expiry=60 must set MQTT 5 message expiry interval");
        assert!((1..=60).contains(&exp), "expiry {exp} must be <= 60");
        assert_eq!(body.as_slice(), payload);
        send(&mut mqtt_sub, &crate::support::ack(0x40, pid)).await;
    }

    let after_json: serde_json::Value = http
        .get(&metrics_url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("metrics after")
        .json()
        .await
        .expect("metrics json after");
    let qos1_after = after_json["messages.qos1.received"].as_u64().unwrap_or(0);
    assert!(
        qos1_after >= qos1_before + 2,
        "messages.qos1.received must increment by at least 2 (before={qos1_before}, after={qos1_after})"
    );

    // retain=false did not retain on opt/topic/one
    let get_non_retained = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        310,
        b"nr",
        "ps/opt/topic/one",
        &[],
        None,
        b"",
    );
    udp.send_to(&get_non_retained.encode(), coap_addr)
        .await
        .expect("send get non-retained");
    let nr_reply = recv_coap_datagram(&udp, "get non-retained").await;
    assert_eq!(nr_reply.code, CoapCode::NOT_FOUND);

    // Omitted ?retain= retains by default
    let post_default_ret = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        311,
        b"dr",
        "ps/opt/topic/ret",
        &[],
        None,
        b"kept",
    );
    udp.send_to(&post_default_ret.encode(), coap_addr)
        .await
        .expect("send default retain");
    assert_eq!(
        recv_coap_datagram(&udp, "default retain ACK").await.code,
        CoapCode::CHANGED
    );

    let get_retained = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        312,
        b"gr",
        "ps/opt/topic/ret",
        &[],
        None,
        b"",
    );
    udp.send_to(&get_retained.encode(), coap_addr)
        .await
        .expect("send get retained");
    let gr_reply = recv_coap_datagram(&udp, "get retained").await;
    assert_eq!(gr_reply.code, CoapCode::CONTENT);
    assert_eq!(gr_reply.payload.as_ref(), b"kept");

    // Invalid publish options and wildcard DELETE return 4.00 Bad Request
    let invalid_cases: &[(CoapCode, &str, &[&str])] = &[
        (CoapCode::POST, "ps/opt/bad", &["retain=maybe"]),
        (CoapCode::POST, "ps/opt/bad", &["qos=3"]),
        (CoapCode::POST, "ps/opt/bad", &["expiry=bad"]),
        (CoapCode::POST, "ps/opt/bad", &["qos=0", "qos=1"]),
        (CoapCode::POST, "ps/opt/bad", &["retain"]),
        (CoapCode::DELETE, "ps/a/#", &[]),
    ];
    for (idx, (code, path, queries)) in invalid_cases.iter().enumerate() {
        let bad_req = build_coap_req_opts(
            CoapType::Confirmable,
            *code,
            320 + idx as u16,
            b"bd",
            path,
            queries,
            None,
            b"x",
        );
        udp.send_to(&bad_req.encode(), coap_addr)
            .await
            .expect("send invalid query");
        let reply = recv_coap_datagram(&udp, "invalid query reply").await;
        assert_eq!(
            reply.code,
            CoapCode::BAD_REQUEST,
            "invalid case {idx} ({path} {queries:?}) must return 4.00"
        );
    }

    kernel.finish().await;
}

/// Live-kernel wildcard observe `GET /ps/abc/+` receives notifications and stops after `Observe=1`.
#[tokio::test]
async fn tc_030_wildcard_observe() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-wild-obs", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let obs_udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind obs udp");
    let pub_udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind pub udp");

    // Plain GET /ps/abc/+ without Observe returns 4.04 Not Found (not 4.00)
    let plain_get = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        400,
        b"pw",
        "ps/abc/+",
        &[],
        None,
        b"",
    );
    obs_udp
        .send_to(&plain_get.encode(), coap_addr)
        .await
        .expect("send plain wild get");
    assert_eq!(
        recv_coap_datagram(&obs_udp, "plain wild get").await.code,
        CoapCode::NOT_FOUND
    );

    // Register wildcard Observe=0 on /ps/abc/+
    let reg = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        401,
        b"wt1",
        "ps/abc/+",
        &[],
        Some(COAP_OBSERVE_REGISTER),
        b"",
    );
    obs_udp
        .send_to(&reg.encode(), coap_addr)
        .await
        .expect("send wild observe");
    let reg_ack = recv_coap_datagram(&obs_udp, "wild observe ACK").await;
    assert_eq!(reg_ack.code, CoapCode::CONTENT);
    assert!(reg_ack
        .options
        .iter()
        .any(|o| o.number == option_number::OBSERVE));

    // Matching publish triggers notification
    let pub_match = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        402,
        b"pm",
        "ps/abc/temp",
        &[],
        None,
        b"22C",
    );
    pub_udp
        .send_to(&pub_match.encode(), coap_addr)
        .await
        .expect("send matching pub");
    assert_eq!(
        recv_coap_datagram(&pub_udp, "matching pub ACK").await.code,
        CoapCode::CHANGED
    );
    let notify = recv_coap_datagram(&obs_udp, "wild notify").await;
    assert_eq!(notify.code, CoapCode::CONTENT);
    assert_eq!(notify.token.as_ref(), b"wt1");
    assert_eq!(notify.payload.as_ref(), b"22C");

    // Non-matching publish does not notify
    let pub_other = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        403,
        b"po",
        "ps/other/temp",
        &[],
        None,
        b"99C",
    );
    pub_udp
        .send_to(&pub_other.encode(), coap_addr)
        .await
        .expect("send other pub");
    assert_eq!(
        recv_coap_datagram(&pub_udp, "other pub ACK").await.code,
        CoapCode::CHANGED
    );
    assert!(
        try_recv_coap_datagram(&obs_udp, std::time::Duration::from_millis(200))
            .await
            .is_none(),
        "non-matching topic must not notify wildcard observer"
    );

    // Observe=1 cancels wildcard observation
    let cancel = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        404,
        b"wt1",
        "ps/abc/+",
        &[],
        Some(b"\x01"),
        b"",
    );
    obs_udp
        .send_to(&cancel.encode(), coap_addr)
        .await
        .expect("send wild observe=1");
    let cancel_ack = recv_coap_datagram(&obs_udp, "wild cancel ACK").await;
    assert_eq!(cancel_ack.code, CoapCode::NOT_FOUND);

    let pub_after = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        405,
        b"pa",
        "ps/abc/temp",
        &[],
        None,
        b"23C",
    );
    pub_udp
        .send_to(&pub_after.encode(), coap_addr)
        .await
        .expect("send post-cancel pub");
    assert_eq!(
        recv_coap_datagram(&pub_udp, "post-cancel pub ACK")
            .await
            .code,
        CoapCode::CHANGED
    );
    assert!(
        try_recv_coap_datagram(&obs_udp, std::time::Duration::from_millis(200))
            .await
            .is_none(),
        "Observe=1 must stop wildcard notifications"
    );

    kernel.finish().await;
}

/// Live-kernel `Observe=1` token isolation and CoAP auth logout stopping wildcard observe.
#[tokio::test]
async fn tc_030_observe_1() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-obs1-logout", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let _http = enable_coap_auth(kernel.api_port).await;
    let udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind udp");

    let login = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        500,
        b"lg",
        "mqtt/connection",
        &["clientid=obsclient", "username=admin", "password=public"],
        None,
        b"",
    );
    udp.send_to(&login.encode(), coap_addr)
        .await
        .expect("send login");
    let login_ack = recv_coap_datagram(&udp, "coap login ACK").await;
    assert_eq!(login_ack.code, CoapCode::CREATED);
    let session_tok = std::str::from_utf8(&login_ack.payload)
        .expect("utf8 token")
        .to_string();
    let tok_q = format!("token={session_tok}");

    let reg = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        501,
        b"wauth",
        "ps/abc/+",
        &["clientid=obsclient", &tok_q],
        Some(COAP_OBSERVE_REGISTER),
        b"",
    );
    udp.send_to(&reg.encode(), coap_addr)
        .await
        .expect("send auth wild observe");
    assert_eq!(
        recv_coap_datagram(&udp, "auth wild observe ACK").await.code,
        CoapCode::CONTENT
    );

    // Publish before logout notifies
    let pub1 = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        502,
        b"p1",
        "ps/abc/one",
        &["clientid=obsclient", &tok_q],
        None,
        b"before-logout",
    );
    udp.send_to(&pub1.encode(), coap_addr)
        .await
        .expect("send pub1");
    let mut got_notify = false;
    for _ in 0..2 {
        let msg = recv_coap_datagram(&udp, "pub1 or notify").await;
        if msg.token.as_ref() == b"wauth" {
            assert_eq!(msg.payload.as_ref(), b"before-logout");
            got_notify = true;
        } else {
            assert_eq!(msg.code, CoapCode::CHANGED);
        }
    }
    assert!(
        got_notify,
        "observer must receive notification before logout"
    );

    // Logout via DELETE /mqtt/connection
    let logout = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::DELETE,
        503,
        b"lo",
        "mqtt/connection",
        &["clientid=obsclient", &tok_q],
        None,
        b"",
    );
    udp.send_to(&logout.encode(), coap_addr)
        .await
        .expect("send logout");
    assert_eq!(
        recv_coap_datagram(&udp, "logout ACK").await.code,
        CoapCode::DELETED
    );

    // Publish from MQTT after CoAP logout must not notify logged-out CoAP observer
    let mut mqtt_pub = dial(kernel.mqtt_port).await;
    let mut conn_rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC2];
    conn_rest.extend_from_slice(&MQTT_KEEPALIVE_SECS.to_be_bytes());
    conn_rest.extend_from_slice(&crate::support::mqtt_str("tc030-obs1-mqpub"));
    conn_rest.extend_from_slice(&crate::support::mqtt_str("admin"));
    conn_rest.extend_from_slice(&crate::support::mqtt_str("public"));
    let mut conn_pkt = vec![0x10];
    conn_pkt.extend_from_slice(&crate::support::rl(conn_rest.len()));
    conn_pkt.extend_from_slice(&conn_rest);
    send(&mut mqtt_pub, &conn_pkt).await;
    let (conn_head, conn_body) = recv(&mut mqtt_pub).await;
    assert_eq!(conn_head, 0x20);
    let (_, conn_rc) = crate::support::parse_connack311(&conn_body);
    assert_eq!(conn_rc, 0, "authenticated MQTT publisher must be accepted");
    let pkt = crate::support::publish311("abc/two", 0, 0, false, b"after-logout");
    send(&mut mqtt_pub, &pkt).await;

    assert!(
        try_recv_coap_datagram(&udp, std::time::Duration::from_millis(250))
            .await
            .is_none(),
        "CoAP auth logout must stop wildcard notifications"
    );

    kernel.finish().await;
}

/// Live-kernel CoAP `Reset` cancels active observation and stops subsequent notifications.
#[tokio::test]
async fn tc_030_reset() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-reset-live", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let obs_udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind obs udp");
    let pub_udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind pub udp");

    let reg = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        600,
        b"rt1",
        "ps/rst/topic",
        &[],
        Some(COAP_OBSERVE_REGISTER),
        b"",
    );
    obs_udp
        .send_to(&reg.encode(), coap_addr)
        .await
        .expect("send observe");
    assert_eq!(
        recv_coap_datagram(&obs_udp, "observe ACK").await.code,
        CoapCode::CONTENT
    );

    let pub1 = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        601,
        b"p1",
        "ps/rst/topic",
        &[],
        None,
        b"n1",
    );
    pub_udp
        .send_to(&pub1.encode(), coap_addr)
        .await
        .expect("send pub1");
    assert_eq!(
        recv_coap_datagram(&pub_udp, "pub1 ACK").await.code,
        CoapCode::CHANGED
    );

    let notify = recv_coap_datagram(&obs_udp, "rst notify").await;
    assert_eq!(notify.code, CoapCode::CONTENT);
    assert_eq!(notify.payload.as_ref(), b"n1");

    // Send Reset for the notification message ID
    let rst = CoapMessage::reset(notify.message_id);
    obs_udp
        .send_to(&rst.encode(), coap_addr)
        .await
        .expect("send Reset");
    assert!(
        try_recv_coap_datagram(&obs_udp, std::time::Duration::from_millis(100))
            .await
            .is_none(),
        "Reset must produce no reply"
    );

    // Subsequent publish must not notify after Reset
    let pub2 = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        602,
        b"p2",
        "ps/rst/topic",
        &[],
        None,
        b"n2",
    );
    pub_udp
        .send_to(&pub2.encode(), coap_addr)
        .await
        .expect("send pub2");
    assert_eq!(
        recv_coap_datagram(&pub_udp, "pub2 ACK").await.code,
        CoapCode::CHANGED
    );
    assert!(
        try_recv_coap_datagram(&obs_udp, std::time::Duration::from_millis(200))
            .await
            .is_none(),
        "Reset must cancel observer"
    );

    kernel.finish().await;
}

/// Live-kernel capacity rejection on retained topic returns `2.05 Content` without `Observe`.
#[tokio::test]
async fn tc_030_capacity_fallback() {
    use broker_gateway::coap::MAX_OBSERVED_TOPICS;

    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-cap-fallback", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind udp");

    // Publish retained payload on cap/overflow first
    let pub_ret = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::POST,
        700,
        b"cr",
        "ps/cap/overflow",
        &[],
        None,
        b"retained-ovf",
    );
    udp.send_to(&pub_ret.encode(), coap_addr)
        .await
        .expect("send retained pub");
    assert_eq!(
        recv_coap_datagram(&udp, "retained pub ACK").await.code,
        CoapCode::CHANGED
    );

    // Fill MAX_OBSERVED_TOPICS distinct observed topics over UDP
    for t in 0..MAX_OBSERVED_TOPICS {
        let path = format!("ps/cap/{t}");
        let reg = build_coap_req_opts(
            CoapType::Confirmable,
            CoapCode::GET,
            1000 + (t as u16),
            b"cf",
            &path,
            &[],
            Some(COAP_OBSERVE_REGISTER),
            b"",
        );
        udp.send_to(&reg.encode(), coap_addr)
            .await
            .expect("send cap fill");
        let ack = recv_coap_datagram(&udp, "cap fill ACK").await;
        assert_eq!(ack.code, CoapCode::CONTENT);
    }

    // Overflow Observe=0 GET on retained topic returns 2.05 Content WITHOUT Observe option
    let ovf = build_coap_req_opts(
        CoapType::Confirmable,
        CoapCode::GET,
        9000,
        b"ov",
        "ps/cap/overflow",
        &[],
        Some(COAP_OBSERVE_REGISTER),
        b"",
    );
    udp.send_to(&ovf.encode(), coap_addr)
        .await
        .expect("send overflow GET");
    let ovf_reply = recv_coap_datagram(&udp, "overflow GET reply").await;
    assert_eq!(ovf_reply.code, CoapCode::CONTENT);
    assert_eq!(ovf_reply.payload.as_ref(), b"retained-ovf");
    assert!(
        !ovf_reply
            .options
            .iter()
            .any(|o| o.number == option_number::OBSERVE),
        "capacity-rejected GET on retained topic must omit Observe option"
    );

    kernel.finish().await;
}

/// Live-kernel pre-auth empty `Reset` produces no `4.01 Unauthorized`.
#[tokio::test]
async fn tc_030_pre_auth_reset() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-pre-auth-rst", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let _http = enable_coap_auth(kernel.api_port).await;
    let udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind udp");

    // Pre-auth empty Reset must be ignored silently (never 4.01)
    let rst = CoapMessage::reset(999);
    udp.send_to(&rst.encode(), coap_addr)
        .await
        .expect("send pre-auth Reset");
    assert!(
        try_recv_coap_datagram(&udp, std::time::Duration::from_millis(200))
            .await
            .is_none(),
        "pre-auth empty Reset must not produce 4.01 Unauthorized or any reply"
    );

    kernel.finish().await;
}

/// Live-kernel `NON` auth errors reply with `NON` `4.01 Unauthorized`.
#[tokio::test]
async fn tc_030_non_auth_replies() {
    let coap_port = ephemeral_udp_port();
    let extra_toml = format!("\n[gateway]\ncoap_bind = \"127.0.0.1:{coap_port}\"\n");
    let kernel = boot_kernel("tc030-non-auth", None, &extra_toml).await;
    let coap_addr = SocketAddr::from(([127, 0, 0, 1], coap_port));

    let _http = enable_coap_auth(kernel.api_port).await;
    let udp = UdpSocket::bind(("127.0.0.1", EPHEMERAL_BIND_PORT))
        .await
        .expect("bind udp");

    let non_get = build_coap_req_opts(
        CoapType::NonConfirmable,
        CoapCode::GET,
        801,
        b"ng1",
        "ps/secret/topic",
        &[],
        None,
        b"",
    );
    udp.send_to(&non_get.encode(), coap_addr)
        .await
        .expect("send NON GET");
    let reply = recv_coap_datagram(&udp, "NON auth reply").await;
    assert_eq!(reply.message_type, CoapType::NonConfirmable);
    assert_eq!(reply.code, CoapCode::UNAUTHORIZED);
    assert_eq!(reply.message_id, 801);
    assert_eq!(reply.token.as_ref(), b"ng1");

    let non_bad_creds = build_coap_req_opts(
        CoapType::NonConfirmable,
        CoapCode::POST,
        802,
        b"np1",
        "ps/secret/topic",
        &["username=bad", "password=bad"],
        None,
        b"x",
    );
    udp.send_to(&non_bad_creds.encode(), coap_addr)
        .await
        .expect("send NON POST bad creds");
    let reply2 = recv_coap_datagram(&udp, "NON bad creds reply").await;
    assert_eq!(reply2.message_type, CoapType::NonConfirmable);
    assert_eq!(reply2.code, CoapCode::UNAUTHORIZED);
    assert_eq!(reply2.message_id, 802);
    assert_eq!(reply2.token.as_ref(), b"np1");

    kernel.finish().await;
}
