//! Real-socket integration tests for tenant data counters (WT-04, WT-05)
//! and the Prometheus restart marker (WT-06).

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use broker_config::{build_crypto_provider, PqcMode};
use rustls::pki_types::pem::PemObject as _;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(10);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "wt-b-counters-test-key-0001";

struct Kernel {
    broker: common::TestBroker,
    _cert_dir: Option<tempfile::TempDir>,
    mqtt_port: u16,
    api_port: u16,
}

impl Drop for Kernel {
    fn drop(&mut self) {
        self.broker.stop();
    }
}

async fn boot_kernel(name: &str) -> Kernel {
    let broker = common::BrokerBuilder::new()
        .config_toml(format!(
            "[node]\n\
             id = \"wtb-{name}\"\n\
             data_dir = \"{{DATA_DIR}}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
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
             bind = \"127.0.0.1:0\"\n\
             \n\
             [auth]\n\
             allow_anonymous = true\n\
             \n\
             [[tenants.rules]]\n\
             attribute = \"tenant\"\n\
             expression = \"${{username}}\"\n"
        ))
        .allow_anonymous()
        .api_key(API_KEY)
        .boot_timeout(BOOT_TIMEOUT)
        .start();
    let mqtt_port = broker.mqtt_port();
    let api_port = broker.api_port();
    Kernel {
        broker,
        _cert_dir: None,
        mqtt_port,
        api_port,
    }
}

fn generate_test_pki(dir: &std::path::Path) -> (String, std::path::PathBuf, std::path::PathBuf) {
    let ca_k = rcgen::KeyPair::generate().expect("ca key");
    let mut ca_p = rcgen::CertificateParams::new(vec![]).expect("ca params");
    ca_p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_p.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca = ca_p.self_signed(&ca_k).expect("ca self sign");
    let srv_k = rcgen::KeyPair::generate().expect("srv key");
    let mut srv_p =
        rcgen::CertificateParams::new(vec!["127.0.0.1".into(), "localhost".into()]).expect("srv p");
    srv_p.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let srv = srv_p.signed_by(&srv_k, &ca, &ca_k).expect("sign srv");
    let cert_p = dir.join("server-cert.pem");
    let key_p = dir.join("server-key.pem");
    std::fs::write(&cert_p, srv.pem()).expect("write cert");
    std::fs::write(&key_p, srv_k.serialize_pem()).expect("write key");
    (ca.pem(), cert_p, key_p)
}

async fn lookup_listener_port(api_port: u16, id: &str) -> u16 {
    let http = reqwest::Client::new();
    let body: serde_json::Value = http
        .get(format!("http://127.0.0.1:{api_port}/api/v1/listeners"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("GET /api/v1/listeners")
        .json()
        .await
        .expect("listeners JSON");
    let rows = body
        .as_array()
        .or_else(|| body.get("data").and_then(|v| v.as_array()))
        .expect("listeners array");
    let bind = rows
        .iter()
        .find(|r| r.get("id").and_then(|v| v.as_str()) == Some(id))
        .and_then(|r| r.get("bind").and_then(|v| v.as_str()))
        .unwrap_or_else(|| panic!("listener {id} missing from {body}"));
    bind.rsplit(':')
        .next()
        .expect("port suffix")
        .parse()
        .expect("valid port")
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

fn frame_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut pkt = vec![first];
    encode_remaining_len(body.len(), &mut pkt);
    pkt.extend_from_slice(body);
    pkt
}

async fn read_mqtt_packet<S: AsyncRead + Unpin>(sock: &mut S) -> (u8, Vec<u8>) {
    let first = tokio::time::timeout(STEP_TIMEOUT, sock.read_u8())
        .await
        .expect("read packet type timeout")
        .expect("read packet type");
    let mut rem_len: usize = 0;
    let mut mult: usize = 1;
    loop {
        let b = tokio::time::timeout(STEP_TIMEOUT, sock.read_u8())
            .await
            .expect("read rem len timeout")
            .expect("read rem len");
        rem_len += usize::from(b & 0x7F) * mult;
        if b & 0x80 == 0 {
            break;
        }
        mult *= 128;
    }
    let mut body = vec![0u8; rem_len];
    if rem_len > 0 {
        tokio::time::timeout(STEP_TIMEOUT, sock.read_exact(&mut body))
            .await
            .expect("read body timeout")
            .expect("read body");
    }
    (first, body)
}

fn build_connect_311(client_id: &str, username: Option<&str>, clean_session: bool) -> Vec<u8> {
    let mut body = Vec::new();
    push_utf8(&mut body, "MQTT");
    body.push(0x04);
    let mut flags = 0u8;
    if clean_session {
        flags |= 0x02;
    }
    if username.is_some() {
        flags |= 0x80;
    }
    body.push(flags);
    body.extend_from_slice(&60u16.to_be_bytes());
    push_utf8(&mut body, client_id);
    if let Some(u) = username {
        push_utf8(&mut body, u);
    }
    frame_packet(0x10, &body)
}

fn build_connect_5(
    client_id: &str,
    username: Option<&str>,
    clean_start: bool,
    session_expiry: Option<u32>,
    will: Option<(&str, &[u8], u8, Option<u32>)>,
) -> Vec<u8> {
    let mut body = Vec::new();
    push_utf8(&mut body, "MQTT");
    body.push(0x05);
    let mut flags = 0u8;
    if clean_start {
        flags |= 0x02;
    }
    if let Some((_, _, wqos, _)) = will {
        flags |= 0x04 | ((wqos & 0x03) << 3);
    }
    if username.is_some() {
        flags |= 0x80;
    }
    body.push(flags);
    body.extend_from_slice(&60u16.to_be_bytes());
    let mut props = Vec::new();
    if let Some(exp) = session_expiry {
        props.push(0x11); // Session Expiry Interval
        props.extend_from_slice(&exp.to_be_bytes());
    }
    encode_remaining_len(props.len(), &mut body);
    body.extend_from_slice(&props);
    push_utf8(&mut body, client_id);
    if let Some((wtopic, wpayload, _, wdelay)) = will {
        let mut wprops = Vec::new();
        if let Some(delay) = wdelay {
            wprops.push(0x18); // Will Delay Interval
            wprops.extend_from_slice(&delay.to_be_bytes());
        }
        encode_remaining_len(wprops.len(), &mut body);
        body.extend_from_slice(&wprops);
        push_utf8(&mut body, wtopic);
        body.extend_from_slice(&(wpayload.len() as u16).to_be_bytes());
        body.extend_from_slice(wpayload);
    }
    if let Some(u) = username {
        push_utf8(&mut body, u);
    }
    frame_packet(0x10, &body)
}

fn build_subscribe_311(packet_id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    push_utf8(&mut body, filter);
    body.push(qos);
    frame_packet(0x82, &body)
}

fn build_subscribe_5(packet_id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0x00); // properties len = 0
    push_utf8(&mut body, filter);
    body.push(qos);
    frame_packet(0x82, &body)
}

fn build_publish_311(
    topic: &str,
    payload: &[u8],
    qos: u8,
    retain: bool,
    packet_id: u16,
) -> Vec<u8> {
    let mut body = Vec::new();
    push_utf8(&mut body, topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(payload);
    let first = 0x30 | ((qos & 0x03) << 1) | u8::from(retain);
    frame_packet(first, &body)
}

fn build_publish_5(
    topic: &str,
    payload: &[u8],
    qos: u8,
    retain: bool,
    packet_id: u16,
    props_section: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    push_utf8(&mut body, topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    encode_remaining_len(props_section.len(), &mut body);
    body.extend_from_slice(props_section);
    body.extend_from_slice(payload);
    let first = 0x30 | ((qos & 0x03) << 1) | u8::from(retain);
    frame_packet(first, &body)
}

async fn mqtt311_connect_stream<S: AsyncRead + AsyncWrite + Unpin>(
    sock: &mut S,
    client_id: &str,
    username: Option<&str>,
    clean_session: bool,
) {
    sock.write_all(&build_connect_311(client_id, username, clean_session))
        .await
        .expect("write CONNECT 3.1.1");
    let (first, resp) = read_mqtt_packet(sock).await;
    assert_eq!(first, 0x20, "expected CONNACK");
    assert_eq!(resp[1], 0x00, "expected CONNACK rc 0");
}

async fn mqtt311_connect(
    port: u16,
    client_id: &str,
    username: Option<&str>,
) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("tcp connect");
    mqtt311_connect_stream(&mut sock, client_id, username, true).await;
    sock
}

async fn mqtt5_connect(
    port: u16,
    client_id: &str,
    username: Option<&str>,
    clean_start: bool,
    session_expiry: Option<u32>,
    will: Option<(&str, &[u8], u8, Option<u32>)>,
) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("tcp connect");
    sock.write_all(&build_connect_5(
        client_id,
        username,
        clean_start,
        session_expiry,
        will,
    ))
    .await
    .expect("write CONNECT 5");
    let (first, resp) = read_mqtt_packet(&mut sock).await;
    assert_eq!(first, 0x20, "expected CONNACK");
    assert_eq!(resp[1], 0x00, "expected v5 CONNACK rc 0");
    sock
}

async fn mqtt311_subscribe<S: AsyncRead + AsyncWrite + Unpin>(
    sock: &mut S,
    packet_id: u16,
    filter: &str,
    qos: u8,
) {
    sock.write_all(&build_subscribe_311(packet_id, filter, qos))
        .await
        .expect("write SUBSCRIBE 3.1.1");
    let (first, _resp) = read_mqtt_packet(sock).await;
    assert_eq!(first, 0x90, "expected SUBACK");
}

async fn mqtt5_subscribe<S: AsyncRead + AsyncWrite + Unpin>(
    sock: &mut S,
    packet_id: u16,
    filter: &str,
    qos: u8,
) {
    sock.write_all(&build_subscribe_5(packet_id, filter, qos))
        .await
        .expect("write SUBSCRIBE 5");
    let (first, _resp) = read_mqtt_packet(sock).await;
    assert_eq!(first, 0x90, "expected SUBACK");
}

async fn create_namespace(client: &reqwest::Client, api_port: u16, ns: &str) {
    let res = client
        .post(format!("http://127.0.0.1:{api_port}/api/v1/mt/ns/{ns}"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({}))
        .send()
        .await
        .expect("create ns");
    assert!(
        res.status().is_success(),
        "create ns {ns} failed: {}",
        res.status()
    );
}

async fn delete_namespace(client: &reqwest::Client, api_port: u16, ns: &str) {
    let res = client
        .delete(format!("http://127.0.0.1:{api_port}/api/v1/mt/ns/{ns}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("delete ns");
    assert!(
        res.status().is_success(),
        "delete ns {ns} failed: {}",
        res.status()
    );
}

async fn get_ns_metrics(client: &reqwest::Client, api_port: u16, ns: &str) -> serde_json::Value {
    let res = client
        .get(format!(
            "http://127.0.0.1:{api_port}/api/v1/mt/ns/{ns}/metrics"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get ns metrics");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    let json: serde_json::Value = res.json().await.expect("metrics json");
    json["metrics"].clone()
}

fn parse_prom_metric(body: &str, metric: &str, ns: Option<&str>) -> Option<String> {
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match ns {
            Some(ns_val) => {
                let prefix = format!("{metric}{{namespace=\"{ns_val}\"}} ");
                if let Some(rest) = line.strip_prefix(&prefix) {
                    return Some(rest.trim().to_string());
                }
            }
            None => {
                let prefix = format!("{metric} ");
                if let Some(rest) = line.strip_prefix(&prefix) {
                    return Some(rest.trim().to_string());
                }
            }
        }
    }
    None
}

async fn ws_connect(port: u16) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("ws tcp connect");
    let req = format!(
        "GET /mqtt HTTP/1.1\r\n\
         Host: 127.0.0.1:{port}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Protocol: mqtt\r\n\r\n"
    );
    sock.write_all(req.as_bytes())
        .await
        .expect("write ws upgrade");
    let mut resp = Vec::new();
    let mut buf = [0u8; 1];
    while !resp.ends_with(b"\r\n\r\n") {
        tokio::time::timeout(STEP_TIMEOUT, sock.read_exact(&mut buf))
            .await
            .expect("ws handshake timeout")
            .expect("ws handshake read");
        resp.push(buf[0]);
    }
    let header_str = String::from_utf8_lossy(&resp);
    assert!(
        header_str.starts_with("HTTP/1.1 101"),
        "expected 101 Switching Protocols, got: {header_str}"
    );
    sock
}

async fn ws_send_binary(sock: &mut tokio::net::TcpStream, payload: &[u8]) {
    let mut frame = Vec::with_capacity(payload.len() + 10);
    frame.push(0x82); // FIN + binary
    assert!(
        payload.len() < 126,
        "test helper supports < 126 byte WS frames"
    );
    frame.push(0x80 | (payload.len() as u8)); // masked
    let mask = [0x12, 0x34, 0x56, 0x78];
    frame.extend_from_slice(&mask);
    for (i, &b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i % 4]);
    }
    sock.write_all(&frame).await.expect("write ws binary");
}

async fn ws_recv_binary(sock: &mut tokio::net::TcpStream) -> Vec<u8> {
    let b0 = tokio::time::timeout(STEP_TIMEOUT, sock.read_u8())
        .await
        .expect("ws read b0 timeout")
        .expect("ws read b0");
    let _opcode = b0 & 0x0F;
    let b1 = tokio::time::timeout(STEP_TIMEOUT, sock.read_u8())
        .await
        .expect("ws read b1 timeout")
        .expect("ws read b1");
    let len = usize::from(b1 & 0x7F);
    let mut data = vec![0u8; len];
    if len > 0 {
        tokio::time::timeout(STEP_TIMEOUT, sock.read_exact(&mut data))
            .await
            .expect("ws read payload timeout")
            .expect("ws read payload");
    }
    data
}

#[tokio::test]
async fn qos0_qos1_qos2_fanout_and_keepalive_exact_bytes() {
    let k = boot_kernel("qos").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "acme").await;

    let mut sub1 = mqtt311_connect(k.mqtt_port, "sub-1", Some("acme")).await;
    let mut sub2 = mqtt311_connect(k.mqtt_port, "sub-2", Some("acme")).await;
    mqtt311_subscribe(&mut sub1, 1, "sensors/#", 2).await;
    mqtt311_subscribe(&mut sub2, 2, "sensors/#", 2).await;
    let mut pubc = mqtt311_connect(k.mqtt_port, "pub-1", Some("acme")).await;

    // 1. QoS 0 -> 2 subscribers (1x in, 2x out)
    let t0 = "sensors/q0";
    let p0 = b"alpha";
    pubc.write_all(&build_publish_311(t0, p0, 0, false, 0))
        .await
        .expect("pub qos0");
    assert_eq!(read_mqtt_packet(&mut sub1).await.0 & 0xF0, 0x30);
    assert_eq!(read_mqtt_packet(&mut sub2).await.0 & 0xF0, 0x30);

    // 2. QoS 1 -> 2 subscribers (1x in, 2x out)
    let t1 = "sensors/q1";
    let p1 = b"bravo-123";
    pubc.write_all(&build_publish_311(t1, p1, 1, false, 10))
        .await
        .expect("pub qos1");
    let (ack_t, _) = read_mqtt_packet(&mut pubc).await;
    assert_eq!(ack_t, 0x40, "expected PUBACK");
    for sub in [&mut sub1, &mut sub2] {
        let (f, body) = read_mqtt_packet(sub).await;
        assert_eq!(f & 0xF0, 0x30);
        let tlen = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let pid = u16::from_be_bytes([body[2 + tlen], body[3 + tlen]]);
        sub.write_all(&[0x40, 0x02, (pid >> 8) as u8, pid as u8])
            .await
            .expect("send PUBACK");
    }

    // 3. QoS 2 -> 2 subscribers (1x in, 2x out)
    let t2 = "sensors/q2";
    let p2 = b"charlie-4567";
    pubc.write_all(&build_publish_311(t2, p2, 2, false, 20))
        .await
        .expect("pub qos2");
    let (rec_t, _) = read_mqtt_packet(&mut pubc).await;
    assert_eq!(rec_t, 0x50, "expected PUBREC");
    pubc.write_all(&[0x62, 0x02, 0x00, 20])
        .await
        .expect("send PUBREL");
    let (comp_t, _) = read_mqtt_packet(&mut pubc).await;
    assert_eq!(comp_t, 0x70, "expected PUBCOMP");
    for sub in [&mut sub1, &mut sub2] {
        let (f, body) = read_mqtt_packet(sub).await;
        assert_eq!(f & 0xF0, 0x30);
        let tlen = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let pid = u16::from_be_bytes([body[2 + tlen], body[3 + tlen]]);
        sub.write_all(&[0x50, 0x02, (pid >> 8) as u8, pid as u8])
            .await
            .expect("send PUBREC");
        let (rel_t, _) = read_mqtt_packet(sub).await;
        assert_eq!(rel_t, 0x62, "expected PUBREL");
        sub.write_all(&[0x70, 0x02, (pid >> 8) as u8, pid as u8])
            .await
            .expect("send PUBCOMP");
    }

    // 4. Keep-alive PINGREQ / PINGRESP must add 0 data bytes
    pubc.write_all(&[0xC0, 0x00]).await.expect("send PINGREQ");
    let (ping_resp, _) = read_mqtt_packet(&mut pubc).await;
    assert_eq!(ping_resp, 0xD0, "expected PINGRESP");

    let expected_in =
        ((t0.len() + p0.len()) + (t1.len() + p1.len()) + (t2.len() + p2.len())) as u64;
    let expected_out = expected_in * 2;
    let m = get_ns_metrics(&client, k.api_port, "acme").await;
    assert_eq!(m["messages.received"].as_u64(), Some(3), "m={m}");
    assert_eq!(m["bytes.received"].as_u64(), Some(expected_in), "m={m}");
    assert_eq!(m["messages.sent"].as_u64(), Some(6), "m={m}");
    assert_eq!(m["bytes.sent"].as_u64(), Some(expected_out), "m={m}");
}

#[tokio::test]
async fn mqtt5_properties_and_v5_to_v311_exact_bytes() {
    let k = boot_kernel("v5props").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "v5t").await;

    let mut sub_v5 = mqtt5_connect(k.mqtt_port, "sub-v5", Some("v5t"), true, None, None).await;
    mqtt5_subscribe(&mut sub_v5, 1, "props/test", 0).await;

    let mut sub_v311 = mqtt311_connect(k.mqtt_port, "sub-311", Some("v5t")).await;
    mqtt311_subscribe(&mut sub_v311, 2, "props/test", 0).await;

    let mut pub_v5 = mqtt5_connect(k.mqtt_port, "pub-v5", Some("v5t"), true, None, None).await;

    let mut props = Vec::new();
    // Payload-Format-Indicator = 1 (2 bytes)
    props.push(0x01);
    props.push(0x01);
    // Message-Expiry-Interval = 120 (5 bytes)
    props.push(0x02);
    props.extend_from_slice(&120u32.to_be_bytes());
    // Content-Type = "application/json" (1 + 2 + 16 = 19 bytes)
    props.push(0x03);
    push_utf8(&mut props, "application/json");
    // Response-Topic = "resp/1" (1 + 2 + 6 = 9 bytes)
    props.push(0x08);
    push_utf8(&mut props, "resp/1");
    // Correlation-Data = b"corr" (1 + 2 + 4 = 7 bytes)
    props.push(0x09);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"corr");
    // User-Property ("k", "val") (1 + 2 + 1 + 2 + 3 = 9 bytes)
    props.push(0x26);
    push_utf8(&mut props, "k");
    push_utf8(&mut props, "val");
    assert_eq!(props.len(), 51);

    let topic = "props/test";
    let payload = b"{\"ok\":true}";
    pub_v5
        .write_all(&build_publish_5(topic, payload, 0, false, 0, &props))
        .await
        .expect("pub v5");

    assert_eq!(read_mqtt_packet(&mut sub_v5).await.0 & 0xF0, 0x30);
    assert_eq!(read_mqtt_packet(&mut sub_v311).await.0 & 0xF0, 0x30);

    let expected_v5 = (topic.len() + props.len() + payload.len()) as u64;
    let expected_v311 = (topic.len() + payload.len()) as u64;
    let m = get_ns_metrics(&client, k.api_port, "v5t").await;
    assert_eq!(m["messages.received"].as_u64(), Some(1), "m={m}");
    assert_eq!(m["bytes.received"].as_u64(), Some(expected_v5), "m={m}");
    assert_eq!(m["messages.sent"].as_u64(), Some(2), "m={m}");
    assert_eq!(
        m["bytes.sent"].as_u64(),
        Some(expected_v5 + expected_v311),
        "m={m}"
    );
}

#[tokio::test]
async fn tcp_tls_and_websocket_transports_exact_bytes() {
    let cert_dir = tempfile::tempdir().expect("temp cert dir");
    let (ca_pem, cert_p, key_p) = generate_test_pki(cert_dir.path());
    let broker = common::BrokerBuilder::new()
        .config_toml(format!(
            "[node]\n\
             id = \"wtb-transports\"\n\
             data_dir = \"{{DATA_DIR}}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
             native = true\n\
             \n\
             [listeners.tls]\n\
             enabled = true\n\
             bind = \"127.0.0.1:0\"\n\
             cert_file = \"{}\"\n\
             key_file = \"{}\"\n\
             \n\
             [listeners.ws]\n\
             enabled = true\n\
             bind = \"127.0.0.1:0\"\n\
             path = \"/mqtt\"\n\
             \n\
             [listeners.wss]\n\
             enabled = false\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:0\"\n\
             \n\
             [auth]\n\
             allow_anonymous = true\n\
             \n\
             [[tenants.rules]]\n\
             attribute = \"tenant\"\n\
             expression = \"${{username}}\"\n",
            cert_p.display(),
            key_p.display()
        ))
        .allow_anonymous()
        .api_key(API_KEY)
        .boot_timeout(BOOT_TIMEOUT)
        .start();
    let api_port = broker.api_port();
    let tls_port = lookup_listener_port(api_port, "ssl:default").await;
    let ws_port = lookup_listener_port(api_port, "ws:default").await;
    let k = Kernel {
        mqtt_port: broker.mqtt_port(),
        api_port,
        broker,
        _cert_dir: Some(cert_dir),
    };

    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "trans").await;

    // TLS subscriber
    let mut roots = rustls::RootCertStore::empty();
    let ca_cert = rustls::pki_types::CertificateDer::from_pem_slice(ca_pem.as_bytes()).expect("ca");
    roots.add(ca_cert).expect("add ca");
    let provider = build_crypto_provider(PqcMode::default());
    let tls_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("tls versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_cfg));
    let tcp_for_tls = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], tls_port)))
        .await
        .expect("tls tcp connect");
    let server_name = rustls::pki_types::ServerName::try_from("localhost").expect("server name");
    let mut tls_sub = connector
        .connect(server_name, tcp_for_tls)
        .await
        .expect("tls handshake");
    mqtt311_connect_stream(&mut tls_sub, "tls-sub", Some("trans"), true).await;
    mqtt311_subscribe(&mut tls_sub, 1, "xport/msg", 0).await;

    // WebSocket publisher
    let mut ws_pub = ws_connect(ws_port).await;
    ws_send_binary(
        &mut ws_pub,
        &build_connect_311("ws-pub", Some("trans"), true),
    )
    .await;
    let ws_connack = ws_recv_binary(&mut ws_pub).await;
    assert_eq!(ws_connack[0], 0x20, "expected WS CONNACK");

    let topic = "xport/msg";
    let payload = b"over-ws-to-tls";
    ws_send_binary(&mut ws_pub, &build_publish_311(topic, payload, 0, false, 0)).await;

    let (first, _body) = read_mqtt_packet(&mut tls_sub).await;
    assert_eq!(first & 0xF0, 0x30, "expected PUBLISH over TLS");

    let expected = (topic.len() + payload.len()) as u64;
    let m = get_ns_metrics(&client, k.api_port, "trans").await;
    assert_eq!(m["messages.received"].as_u64(), Some(1), "m={m}");
    assert_eq!(m["bytes.received"].as_u64(), Some(expected), "m={m}");
    assert_eq!(m["messages.sent"].as_u64(), Some(1), "m={m}");
    assert_eq!(m["bytes.sent"].as_u64(), Some(expected), "m={m}");
}

#[tokio::test]
async fn shared_retained_delayed_will_and_offline_replay_exact_bytes() {
    let k = boot_kernel("paths").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "paths").await;

    let mut expected_in = 0u64;
    let mut expected_out = 0u64;
    let mut expected_msgs_in = 0u64;
    let mut expected_msgs_out = 0u64;

    // 1. Shared subscription: 2 members, 1 publish -> 1x in, 1x out
    let mut sh1 = mqtt311_connect(k.mqtt_port, "sh-1", Some("paths")).await;
    let mut sh2 = mqtt311_connect(k.mqtt_port, "sh-2", Some("paths")).await;
    mqtt311_subscribe(&mut sh1, 1, "$share/g1/jobs/+", 0).await;
    mqtt311_subscribe(&mut sh2, 2, "$share/g1/jobs/+", 0).await;
    let mut pubc = mqtt311_connect(k.mqtt_port, "pub-paths", Some("paths")).await;
    let sh_topic = "jobs/1";
    let sh_payload = b"work-item";
    pubc.write_all(&build_publish_311(sh_topic, sh_payload, 0, false, 0))
        .await
        .expect("pub shared");
    tokio::select! {
        pkt = read_mqtt_packet(&mut sh1) => assert_eq!(pkt.0 & 0xF0, 0x30),
        pkt = read_mqtt_packet(&mut sh2) => assert_eq!(pkt.0 & 0xF0, 0x30),
    }
    expected_in += (sh_topic.len() + sh_payload.len()) as u64;
    expected_out += (sh_topic.len() + sh_payload.len()) as u64;
    expected_msgs_in += 1;
    expected_msgs_out += 1;
    drop(sh1);
    drop(sh2);

    // 2. Retained message: publish retained, then subscribe
    let ret_topic = "state/door";
    let ret_payload = b"closed";
    pubc.write_all(&build_publish_311(ret_topic, ret_payload, 0, true, 0))
        .await
        .expect("pub retained");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut ret_sub = mqtt311_connect(k.mqtt_port, "ret-sub", Some("paths")).await;
    mqtt311_subscribe(&mut ret_sub, 3, "state/door", 0).await;
    assert_eq!(read_mqtt_packet(&mut ret_sub).await.0 & 0xF0, 0x30);
    expected_in += (ret_topic.len() + ret_payload.len()) as u64;
    expected_out += (ret_topic.len() + ret_payload.len()) as u64;
    expected_msgs_in += 1;
    expected_msgs_out += 1;
    drop(ret_sub);

    // 3. Delayed message ($delayed/1/later/ev)
    let mut del_sub = mqtt311_connect(k.mqtt_port, "del-sub", Some("paths")).await;
    mqtt311_subscribe(&mut del_sub, 4, "later/ev", 0).await;
    let del_in_topic = "$delayed/1/later/ev";
    let del_out_topic = "later/ev";
    let del_payload = b"delayed-val";
    pubc.write_all(&build_publish_311(del_in_topic, del_payload, 0, false, 0))
        .await
        .expect("pub delayed");
    assert_eq!(read_mqtt_packet(&mut del_sub).await.0 & 0xF0, 0x30);
    expected_in += (del_in_topic.len() + del_payload.len()) as u64;
    expected_out += (del_out_topic.len() + del_payload.len()) as u64;
    expected_msgs_in += 1;
    expected_msgs_out += 1;
    drop(del_sub);

    // 4. Last will with Will-Delay-Interval = 1s (will_delay.rs)
    let mut will_sub = mqtt311_connect(k.mqtt_port, "will-sub", Some("paths")).await;
    mqtt311_subscribe(&mut will_sub, 5, "lwt/gone", 0).await;
    let will_topic = "lwt/gone";
    let will_payload = b"bye-delayed";
    let will_cli = mqtt5_connect(
        k.mqtt_port,
        "will-cli",
        Some("paths"),
        true,
        Some(5),
        Some((will_topic, will_payload, 0, Some(1))),
    )
    .await;
    // Ungraceful close triggers delayed will after 1 second
    drop(will_cli);
    assert_eq!(read_mqtt_packet(&mut will_sub).await.0 & 0xF0, 0x30);
    expected_out += (will_topic.len() + will_payload.len()) as u64;
    expected_msgs_out += 1;
    drop(will_sub);

    // 5. Offline queue replay
    let mut off_sub =
        mqtt5_connect(k.mqtt_port, "off-sub", Some("paths"), false, Some(60), None).await;
    mqtt5_subscribe(&mut off_sub, 6, "offline/q", 1).await;
    // Cleanly disconnect so session persists
    off_sub.write_all(&[0xE0, 0x00]).await.expect("disconnect");
    drop(off_sub);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let off_topic = "offline/q";
    let off_payload = b"queued-while-away";
    pubc.write_all(&build_publish_311(off_topic, off_payload, 1, false, 30))
        .await
        .expect("pub offline");
    assert_eq!(read_mqtt_packet(&mut pubc).await.0, 0x40);
    expected_in += (off_topic.len() + off_payload.len()) as u64;
    expected_msgs_in += 1;

    // Reconnect persistent subscriber -> receives replayed message
    let mut off_sub2 =
        mqtt5_connect(k.mqtt_port, "off-sub", Some("paths"), false, Some(60), None).await;
    let (f, body) = read_mqtt_packet(&mut off_sub2).await;
    assert_eq!(f & 0xF0, 0x30, "expected replayed PUBLISH");
    let tlen = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let pid = u16::from_be_bytes([body[2 + tlen], body[3 + tlen]]);
    off_sub2
        .write_all(&[0x40, 0x02, (pid >> 8) as u8, pid as u8])
        .await
        .expect("PUBACK replay");
    expected_out += (off_topic.len() + off_payload.len()) as u64;
    expected_msgs_out += 1;

    let m = get_ns_metrics(&client, k.api_port, "paths").await;
    assert_eq!(
        m["messages.received"].as_u64(),
        Some(expected_msgs_in),
        "m={m}"
    );
    assert_eq!(m["bytes.received"].as_u64(), Some(expected_in), "m={m}");
    assert_eq!(
        m["messages.sent"].as_u64(),
        Some(expected_msgs_out),
        "m={m}"
    );
    assert_eq!(m["bytes.sent"].as_u64(), Some(expected_out), "m={m}");
}

#[tokio::test]
async fn api_publish_and_rule_output_exact_bytes() {
    let k = boot_kernel("api-rule").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "acme").await;

    // 1. API publish (default tenant)
    let mut def_sub = mqtt311_connect(k.mqtt_port, "def-sub", None).await;
    mqtt311_subscribe(&mut def_sub, 1, "api/out", 0).await;
    let api_topic = "api/out";
    let api_payload = "from-http-api";
    let res = client
        .post(format!("http://127.0.0.1:{}/api/v1/publish", k.api_port))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "topic": api_topic,
            "payload": api_payload,
            "qos": 0,
            "retain": false
        }))
        .send()
        .await
        .expect("POST /publish");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    assert_eq!(read_mqtt_packet(&mut def_sub).await.0 & 0xF0, 0x30);

    // Check default tenant counters via /api/v1/mt/ns/default/metrics
    let def_m = get_ns_metrics(&client, k.api_port, "default").await;
    let expected_api = (api_topic.len() + api_payload.len()) as u64;
    assert_eq!(def_m["messages.sent"].as_u64(), Some(1), "def_m={def_m}");
    assert_eq!(
        def_m["bytes.sent"].as_u64(),
        Some(expected_api),
        "def_m={def_m}"
    );

    // 2. Tenant rule republish in "acme"
    let rule_res = client
        .post(format!("http://127.0.0.1:{}/api/v1/rules", k.api_port))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "acme-repub",
            "namespace": "acme",
            "sql": "SELECT payload FROM \"raw/in\"",
            "actions": [
                {
                    "function": "republish",
                    "args": {
                        "topic": "rule/out",
                        "qos": 0,
                        "payload": "${payload}"
                    }
                }
            ]
        }))
        .send()
        .await
        .expect("create rule");
    assert!(
        rule_res.status().is_success(),
        "create rule failed: {}",
        rule_res.status()
    );

    let mut rule_sub = mqtt311_connect(k.mqtt_port, "rule-sub", Some("acme")).await;
    mqtt311_subscribe(&mut rule_sub, 2, "rule/out", 0).await;
    let mut rule_pub = mqtt311_connect(k.mqtt_port, "rule-pub", Some("acme")).await;

    let in_topic = "raw/in";
    let out_topic = "rule/out";
    let payload = b"rule-payload";
    rule_pub
        .write_all(&build_publish_311(in_topic, payload, 0, false, 0))
        .await
        .expect("pub rule in");
    let (rule_first, rule_body) = read_mqtt_packet(&mut rule_sub).await;
    assert_eq!(rule_first & 0xF0, 0x30);
    let delivered_tlen = usize::from(u16::from_be_bytes([rule_body[0], rule_body[1]]));
    let delivered_topic = std::str::from_utf8(&rule_body[2..2 + delivered_tlen]).expect("utf8");
    let delivered_payload = &rule_body[2 + delivered_tlen..];
    assert_eq!(delivered_topic, out_topic);
    assert!(!delivered_payload.is_empty());

    let acme_m = get_ns_metrics(&client, k.api_port, "acme").await;
    assert_eq!(
        acme_m["messages.received"].as_u64(),
        Some(1),
        "acme={acme_m}"
    );
    assert_eq!(
        acme_m["bytes.received"].as_u64(),
        Some((in_topic.len() + payload.len()) as u64),
        "acme={acme_m}"
    );
    assert_eq!(acme_m["messages.sent"].as_u64(), Some(1), "acme={acme_m}");
    assert_eq!(
        acme_m["bytes.sent"].as_u64(),
        Some((delivered_topic.len() + delivered_payload.len()) as u64),
        "acme={acme_m}"
    );
}

#[tokio::test]
async fn two_tenants_simultaneous_isolation_and_exact_sum() {
    let k = boot_kernel("two-tenants").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "alpha").await;
    create_namespace(&client, k.api_port, "beta").await;

    let mut sub_a = mqtt311_connect(k.mqtt_port, "shared-id", Some("alpha")).await;
    let mut sub_b = mqtt311_connect(k.mqtt_port, "shared-id", Some("beta")).await;
    mqtt311_subscribe(&mut sub_a, 1, "data/#", 0).await;
    mqtt311_subscribe(&mut sub_b, 2, "data/#", 0).await;

    let mut pub_a = mqtt311_connect(k.mqtt_port, "pub-a", Some("alpha")).await;
    let mut pub_b = mqtt311_connect(k.mqtt_port, "pub-b", Some("beta")).await;

    let ta = "data/a";
    let pa = b"from-alpha-111";
    let tb = "data/beta/long";
    let pb = b"from-beta-2222222";

    pub_a
        .write_all(&build_publish_311(ta, pa, 0, false, 0))
        .await
        .expect("pub alpha");
    pub_b
        .write_all(&build_publish_311(tb, pb, 0, false, 0))
        .await
        .expect("pub beta");

    assert_eq!(read_mqtt_packet(&mut sub_a).await.0 & 0xF0, 0x30);
    assert_eq!(read_mqtt_packet(&mut sub_b).await.0 & 0xF0, 0x30);

    let exp_a = (ta.len() + pa.len()) as u64;
    let exp_b = (tb.len() + pb.len()) as u64;

    let prom = client
        .get(format!(
            "http://127.0.0.1:{}/api/v1/prometheus/namespaced_stats",
            k.api_port
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("prom namespaced_stats")
        .text()
        .await
        .expect("prom text");

    let a_rx: u64 = parse_prom_metric(&prom, "indramqtt_bytes_received_total", Some("alpha"))
        .expect("alpha rx")
        .parse()
        .unwrap();
    let a_tx: u64 = parse_prom_metric(&prom, "indramqtt_bytes_sent_total", Some("alpha"))
        .expect("alpha tx")
        .parse()
        .unwrap();
    let b_rx: u64 = parse_prom_metric(&prom, "indramqtt_bytes_received_total", Some("beta"))
        .expect("beta rx")
        .parse()
        .unwrap();
    let b_tx: u64 = parse_prom_metric(&prom, "indramqtt_bytes_sent_total", Some("beta"))
        .expect("beta tx")
        .parse()
        .unwrap();

    assert_eq!(a_rx, exp_a);
    assert_eq!(a_tx, exp_a);
    assert_eq!(b_rx, exp_b);
    assert_eq!(b_tx, exp_b);
    // Sum of non-default tenant counters equals exact test total.
    assert_eq!(a_rx + b_rx, exp_a + exp_b);
    assert_eq!(a_tx + b_tx, exp_a + exp_b);
}

#[tokio::test]
async fn tenant_deleted_and_recreated_starts_at_zero() {
    let k = boot_kernel("del-recreate").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "ephemeral").await;

    let mut sub = mqtt311_connect(k.mqtt_port, "sub-1", Some("ephemeral")).await;
    mqtt311_subscribe(&mut sub, 1, "t/a", 0).await;
    let mut pubc = mqtt311_connect(k.mqtt_port, "pub-1", Some("ephemeral")).await;
    pubc.write_all(&build_publish_311("t/a", b"hello", 0, false, 0))
        .await
        .expect("pub");
    assert_eq!(read_mqtt_packet(&mut sub).await.0 & 0xF0, 0x30);
    drop(sub);
    drop(pubc);

    let before = get_ns_metrics(&client, k.api_port, "ephemeral").await;
    assert_eq!(before["messages.received"].as_u64(), Some(1));
    assert_eq!(before["bytes.received"].as_u64(), Some(8));
    assert_eq!(before["messages.sent"].as_u64(), Some(1));
    assert_eq!(before["bytes.sent"].as_u64(), Some(8));

    delete_namespace(&client, k.api_port, "ephemeral").await;
    create_namespace(&client, k.api_port, "ephemeral").await;

    let after = get_ns_metrics(&client, k.api_port, "ephemeral").await;
    assert_eq!(after["messages.received"].as_u64(), Some(0));
    assert_eq!(after["bytes.received"].as_u64(), Some(0));
    assert_eq!(after["messages.sent"].as_u64(), Some(0));
    assert_eq!(after["bytes.sent"].as_u64(), Some(0));
}

#[tokio::test]
async fn broker_restart_changes_start_time_and_tenant_caller_scoped() {
    let client = reqwest::Client::new();

    let k1 = boot_kernel("restart-1").await;
    create_namespace(&client, k1.api_port, "alpha").await;
    create_namespace(&client, k1.api_port, "beta").await;

    // Create a tenant-scoped API key for "alpha"
    let key_res = client
        .post(format!("http://127.0.0.1:{}/api/v1/api_key", k1.api_port))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "name": "alpha-reader",
            "role": "administrator",
            "namespace": "alpha"
        }))
        .send()
        .await
        .expect("create alpha api key");
    assert!(
        key_res.status().is_success(),
        "create api key failed: {}",
        key_res.status()
    );
    let key_json: serde_json::Value = key_res.json().await.expect("key json");
    let alpha_key = key_json["api_key"].as_str().expect("api_key");
    let alpha_secret = key_json["api_secret"].as_str().expect("api_secret");

    // Tenant caller sees only own namespace + process_start_time_seconds
    let tenant_prom = client
        .get(format!(
            "http://127.0.0.1:{}/api/v1/prometheus/namespaced_stats",
            k1.api_port
        ))
        .basic_auth(alpha_key, Some(alpha_secret))
        .send()
        .await
        .expect("tenant prom")
        .text()
        .await
        .expect("tenant prom text");
    assert!(tenant_prom.contains("namespace=\"alpha\""), "{tenant_prom}");
    assert!(!tenant_prom.contains("namespace=\"beta\""), "{tenant_prom}");
    let t1_str = parse_prom_metric(&tenant_prom, "process_start_time_seconds", None)
        .expect("process_start_time_seconds in k1");
    let t1: f64 = t1_str.parse().expect("parse t1");
    assert!(t1 > 1_700_000_000.0, "t1={t1}");

    drop(k1);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let k2 = boot_kernel("restart-2").await;
    create_namespace(&client, k2.api_port, "alpha").await;
    let prom2 = client
        .get(format!(
            "http://127.0.0.1:{}/api/v1/prometheus/namespaced_stats",
            k2.api_port
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("prom k2")
        .text()
        .await
        .expect("prom k2 text");
    let t2_str = parse_prom_metric(&prom2, "process_start_time_seconds", None)
        .expect("process_start_time_seconds in k2");
    let t2: f64 = t2_str.parse().expect("parse t2");
    assert_ne!(t1_str, t2_str, "restart marker must change on restart");
    assert!(t2 > t1, "restart marker must advance: t1={t1}, t2={t2}");
}

#[tokio::test]
async fn mqtt5_explicit_zero_pfi_vs_absent_properties_exact_ingress_bytes() {
    let k = boot_kernel("pfi0").await;
    let client = reqwest::Client::new();
    create_namespace(&client, k.api_port, "pfi-zero").await;
    create_namespace(&client, k.api_port, "pfi-absent").await;

    // 1. MQTT 5.0 QoS 0 PUBLISH with topic "t", empty payload, and explicit PFI = 0 ([0x01, 0x00]).
    let mut sub_zero = mqtt5_connect(
        k.mqtt_port,
        "sub-pfi-zero",
        Some("pfi-zero"),
        true,
        None,
        None,
    )
    .await;
    mqtt5_subscribe(&mut sub_zero, 1, "t", 0).await;
    let mut pub_zero = mqtt5_connect(
        k.mqtt_port,
        "pub-pfi-zero",
        Some("pfi-zero"),
        true,
        None,
        None,
    )
    .await;
    pub_zero
        .write_all(&build_publish_5("t", b"", 0, false, 0, &[0x01, 0x00]))
        .await
        .expect("pub explicit PFI=0");
    assert_eq!(read_mqtt_packet(&mut sub_zero).await.0 & 0xF0, 0x30);

    let m_zero = get_ns_metrics(&client, k.api_port, "pfi-zero").await;
    assert_eq!(
        m_zero["messages.received"].as_u64(),
        Some(1),
        "m_zero={m_zero}"
    );
    assert_eq!(
        m_zero["bytes.received"].as_u64(),
        Some(3),
        "explicit PFI=0 must meter topic(1) + props(2) + payload(0) = 3: m_zero={m_zero}"
    );

    // 2. Control: MQTT 5.0 QoS 0 PUBLISH with topic "t", empty payload, and NO properties ([0x00]).
    let mut sub_absent = mqtt5_connect(
        k.mqtt_port,
        "sub-pfi-absent",
        Some("pfi-absent"),
        true,
        None,
        None,
    )
    .await;
    mqtt5_subscribe(&mut sub_absent, 2, "t", 0).await;
    let mut pub_absent = mqtt5_connect(
        k.mqtt_port,
        "pub-pfi-absent",
        Some("pfi-absent"),
        true,
        None,
        None,
    )
    .await;
    pub_absent
        .write_all(&build_publish_5("t", b"", 0, false, 0, &[]))
        .await
        .expect("pub absent props");
    assert_eq!(read_mqtt_packet(&mut sub_absent).await.0 & 0xF0, 0x30);

    let m_absent = get_ns_metrics(&client, k.api_port, "pfi-absent").await;
    assert_eq!(
        m_absent["messages.received"].as_u64(),
        Some(1),
        "m_absent={m_absent}"
    );
    assert_eq!(
        m_absent["bytes.received"].as_u64(),
        Some(1),
        "absent properties must meter topic(1) + props(0) + payload(0) = 1: m_absent={m_absent}"
    );
}

async fn get_server_metrics(client: &reqwest::Client, api_port: u16) -> serde_json::Value {
    let res = client
        .get(format!("http://127.0.0.1:{api_port}/api/v1/metrics"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get server metrics");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    res.json().await.expect("server metrics json")
}

#[tokio::test]
async fn qos1_retry_counts_tenant_without_inflating_server_totals() {
    let broker = common::BrokerBuilder::new()
        .config_toml(
            "[node]\n\
             id = \"wtb-qos1-retry\"\n\
             data_dir = \"{DATA_DIR}\"\n\
             \n\
             [session]\n\
             retry_interval_ms = 400\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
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
             bind = \"127.0.0.1:0\"\n\
             \n\
             [auth]\n\
             allow_anonymous = true\n\
             \n\
             [[tenants.rules]]\n\
             attribute = \"tenant\"\n\
             expression = \"${username}\"\n",
        )
        .allow_anonymous()
        .api_key(API_KEY)
        .boot_timeout(BOOT_TIMEOUT)
        .start();
    let mqtt_port = broker.mqtt_port();
    let api_port = broker.api_port();
    let _k = Kernel {
        broker,
        _cert_dir: None,
        mqtt_port,
        api_port,
    };

    let client = reqwest::Client::new();
    create_namespace(&client, api_port, "retry-ns").await;

    let mut sub = mqtt311_connect(mqtt_port, "sub-retry", Some("retry-ns")).await;
    mqtt311_subscribe(&mut sub, 1, "retry/topic", 1).await;

    let mut pubc = mqtt311_connect(mqtt_port, "pub-retry", Some("retry-ns")).await;
    let topic = "retry/topic";
    let payload = b"retry-body";
    let expected_data_bytes = (topic.len() + payload.len()) as u64;
    pubc.write_all(&build_publish_311(topic, payload, 1, false, 1))
        .await
        .expect("pub qos1");
    let (ack_first, _) = read_mqtt_packet(&mut pubc).await;
    assert_eq!(ack_first, 0x40, "expected PUBACK for publisher");

    // Receive initial QoS 1 PUBLISH and intentionally withhold PUBACK.
    let (first1, body1) = read_mqtt_packet(&mut sub).await;
    assert_eq!(first1 & 0xF0, 0x30, "expected initial PUBLISH");
    assert_eq!(first1 & 0x08, 0, "initial PUBLISH must not set DUP");

    let server_before = get_server_metrics(&client, api_port).await;
    assert_eq!(
        server_before["messages.delivered"].as_u64(),
        Some(1),
        "server_before={server_before}"
    );
    assert_eq!(
        server_before["packets.publish.sent"].as_u64(),
        Some(1),
        "server_before={server_before}"
    );
    let server_bytes_before = server_before["bytes.sent"]
        .as_u64()
        .expect("server bytes.sent");
    assert!(server_bytes_before > 0);

    // Wait for at least one QoS 1 retry (DUP=1) without sending PUBACK.
    let (first2, body2) = read_mqtt_packet(&mut sub).await;
    assert_eq!(first2 & 0xF0, 0x30, "expected retried PUBLISH");
    assert_ne!(first2 & 0x08, 0, "retried PUBLISH must set DUP");
    assert_eq!(body1, body2, "retried PUBLISH body should match initial");

    // Acknowledge the retry so no further retries fire while we read metrics.
    let topic_len = u16::from_be_bytes([body2[0], body2[1]]) as usize;
    let pid_hi = body2[2 + topic_len];
    let pid_lo = body2[3 + topic_len];
    sub.write_all(&[0x40, 0x02, pid_hi, pid_lo])
        .await
        .expect("write PUBACK");

    let tenant_after = get_ns_metrics(&client, api_port, "retry-ns").await;
    let tenant_sent_msgs = tenant_after["messages.sent"]
        .as_u64()
        .expect("tenant messages.sent");
    let tenant_sent_bytes = tenant_after["bytes.sent"]
        .as_u64()
        .expect("tenant bytes.sent");
    assert!(
        tenant_sent_msgs >= 2,
        "tenant messages.sent must count initial delivery + retry: {tenant_after}"
    );
    assert_eq!(
        tenant_sent_bytes,
        tenant_sent_msgs * expected_data_bytes,
        "tenant bytes.sent must match exact data bytes per delivery: {tenant_after}"
    );

    let server_after = get_server_metrics(&client, api_port).await;
    assert_eq!(
        server_after["messages.delivered"].as_u64(),
        Some(1),
        "QoS 1 retry must not inflate server messages.delivered: {server_after}"
    );
    assert_eq!(
        server_after["packets.publish.sent"].as_u64(),
        Some(1),
        "QoS 1 retry must not inflate server packets.publish.sent: {server_after}"
    );
    assert_eq!(
        server_after["messages.sent"].as_u64(),
        Some(1),
        "QoS 1 retry must not inflate server messages.sent: {server_after}"
    );
    assert_eq!(
        server_after["bytes.sent"].as_u64(),
        Some(server_bytes_before),
        "QoS 1 retry must not inflate server bytes.sent: {server_after}"
    );
}
