//! MQTT 5.0 Will Delay Interval integration tests.
//!
//! Boots a kernel subprocess and speaks MQTT 5.0 over real TCP sockets and the
//! HTTP management API to verify property `0x18` decoding, error codes,
//! delayed will publication, reconnect cancellation, session expiry interaction,
//! `DISCONNECT 0x04`, and `DELETE /api/v5/clients/{clientid}`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const API_KEY: &str = "will-delay-test-key-0001";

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

fn ephemeral_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("probe binds")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn tag(name: &str) -> String {
    format!(
        "will-delay-{name}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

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

async fn boot() -> Kernel {
    let scratch = std::env::temp_dir().join(tag("scratch"));
    let config_dir = std::env::temp_dir().join(tag("config"));
    std::fs::create_dir_all(&scratch).expect("create scratch");
    std::fs::create_dir_all(&config_dir).expect("create config dir");

    let mqtt_port = ephemeral_port();
    let api_port = ephemeral_port();

    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"will-delay\"\n\
             data_dir = \"{}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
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
             [auth]\n\
             allow_anonymous = true\n",
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let mut child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .env("INDRA_API_KEYS", API_KEY)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn kernel");

    let boot_deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if tokio::net::TcpStream::connect(format!("127.0.0.1:{mqtt_port}"))
            .await
            .is_ok()
            && tokio::net::TcpStream::connect(format!("127.0.0.1:{api_port}"))
                .await
                .is_ok()
        {
            break;
        }
        if std::time::Instant::now() >= boot_deadline {
            let _ = child.kill().await;
            panic!("kernel never opened MQTT port {mqtt_port} and API port {api_port}");
        }
        if let Ok(Some(status)) = child.try_wait() {
            let _ = child.kill().await;
            panic!("kernel exited during boot: {status}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    Kernel {
        child,
        mqtt_port,
        api_port,
        scratch,
        config_dir,
    }
}

fn rl(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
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
    out
}

fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

fn connect5(client_id: &str, clean: bool, session_expiry: Option<u32>) -> Vec<u8> {
    connect5_with_raw_will(client_id, clean, session_expiry, None)
}

fn connect5_with_will(
    client_id: &str,
    clean: bool,
    session_expiry: Option<u32>,
    will_topic: &str,
    will_payload: &[u8],
    will_delay: Option<u32>,
) -> Vec<u8> {
    let mut will_props = Vec::new();
    if let Some(delay) = will_delay {
        will_props.push(0x18);
        will_props.extend_from_slice(&delay.to_be_bytes());
    }
    connect5_with_raw_will(
        client_id,
        clean,
        session_expiry,
        Some((will_props, will_topic, will_payload)),
    )
}

fn connect5_with_raw_will(
    client_id: &str,
    clean: bool,
    session_expiry: Option<u32>,
    will: Option<(Vec<u8>, &str, &[u8])>,
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    let mut flags: u8 = if clean { 0x02 } else { 0x00 };
    if will.is_some() {
        flags |= 0x04;
    }
    rest.push(flags);
    rest.extend_from_slice(&60u16.to_be_bytes());

    let mut prop_bytes = Vec::new();
    if let Some(se) = session_expiry {
        prop_bytes.push(0x11);
        prop_bytes.extend_from_slice(&se.to_be_bytes());
    }
    rest.extend_from_slice(&rl(prop_bytes.len()));
    rest.extend_from_slice(&prop_bytes);

    rest.extend_from_slice(&mqtt_str(client_id));
    if let Some((will_props, topic, payload)) = will {
        rest.extend_from_slice(&rl(will_props.len()));
        rest.extend_from_slice(&will_props);
        rest.extend_from_slice(&mqtt_str(topic));
        rest.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        rest.extend_from_slice(payload);
    }

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn subscribe(packet_id: u16, topic: &str) -> Vec<u8> {
    let mut rest = packet_id.to_be_bytes().to_vec();
    rest.extend_from_slice(&rl(0));
    rest.extend_from_slice(&mqtt_str(topic));
    rest.push(0x00);
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn disconnect_v5(reason: u8) -> Vec<u8> {
    vec![0xE0, 0x01, reason]
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await.expect("read head");
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await.expect("read len byte");
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await.expect("read body");
    (head[0], body)
}

async fn send_recv(sock: &mut tokio::net::TcpStream, data: &[u8]) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, sock.write_all(data))
        .await
        .expect("send timeout")
        .expect("send");
    tokio::time::timeout(STEP, read_packet(sock))
        .await
        .expect("recv timeout")
}

fn decode_publish_payload(body: &[u8]) -> (&str, &[u8]) {
    let tlen = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + tlen]).expect("topic utf8");
    let mut pos = 2 + tlen;
    // v5 properties length (varint)
    let mut prop_len = 0usize;
    let mut mul = 1usize;
    loop {
        let b = body[pos];
        pos += 1;
        prop_len += ((b & 0x7F) as usize) * mul;
        if b & 0x80 == 0 {
            break;
        }
        mul *= 128;
    }
    pos += prop_len;
    (topic, &body[pos..])
}

async fn connect_sub(port: u16, id: &str, topic: &str) -> tokio::net::TcpStream {
    let mut sub = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .expect("connect sub");
    let (h, b) = send_recv(&mut sub, &connect5(id, true, None)).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);
    let (h, _) = send_recv(&mut sub, &subscribe(1, topic)).await;
    assert_eq!(h, 0x90);
    sub
}

#[tokio::test]
async fn will_delay_publishes_after_interval_on_abnormal_disconnect() {
    let k = boot().await;
    let mut sub = connect_sub(k.mqtt_port, "sub-delay-1", "will/delayed").await;

    let mut pub_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect pub");
    let pkt = connect5_with_will(
        "pub-delay-1",
        false,
        Some(30),
        "will/delayed",
        b"delayed-bye",
        Some(2),
    );
    let (h, b) = send_recv(&mut pub_sock, &pkt).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);
    drop(pub_sock);

    // Must not arrive during the first second.
    let early = tokio::time::timeout(Duration::from_millis(1000), read_packet(&mut sub)).await;
    assert!(early.is_err(), "will arrived before delay elapsed");

    // Must arrive after the 2-second delay.
    let (h, body) = tokio::time::timeout(Duration::from_secs(4), read_packet(&mut sub))
        .await
        .expect("will arrived after delay");
    assert_eq!(h & 0xF0, 0x30);
    let (topic, payload) = decode_publish_payload(&body);
    assert_eq!(topic, "will/delayed");
    assert_eq!(payload, b"delayed-bye");

    k.finish().await;
}

#[tokio::test]
async fn will_delay_cancelled_by_reconnect_with_clean_start_false() {
    let k = boot().await;
    let mut sub = connect_sub(k.mqtt_port, "sub-cancel", "will/cancel").await;

    let mut pub_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect pub");
    let pkt = connect5_with_will(
        "pub-cancel",
        false,
        Some(30),
        "will/cancel",
        b"never-sent",
        Some(5),
    );
    let (h, b) = send_recv(&mut pub_sock, &pkt).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);
    drop(pub_sock);

    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut reconn = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("reconnect pub");
    let (h, b) = send_recv(&mut reconn, &connect5("pub-cancel", false, Some(30))).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);

    let none = tokio::time::timeout(Duration::from_secs(6), read_packet(&mut sub)).await;
    assert!(none.is_err(), "cancelled will must never publish");

    drop(reconn);
    k.finish().await;
}

#[tokio::test]
async fn will_delay_capped_by_session_expiry_interval() {
    let k = boot().await;
    let mut sub = connect_sub(k.mqtt_port, "sub-exp", "will/expiry").await;

    let mut pub_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect pub");
    let pkt = connect5_with_will(
        "pub-exp",
        false,
        Some(2),
        "will/expiry",
        b"expired-will",
        Some(10),
    );
    let (h, b) = send_recv(&mut pub_sock, &pkt).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);
    drop(pub_sock);

    let (h, body) = tokio::time::timeout(Duration::from_secs(5), read_packet(&mut sub))
        .await
        .expect("will arrived at session expiry (2s)");
    assert_eq!(h & 0xF0, 0x30);
    let (topic, payload) = decode_publish_payload(&body);
    assert_eq!(topic, "will/expiry");
    assert_eq!(payload, b"expired-will");

    k.finish().await;
}

#[tokio::test]
async fn will_delay_armed_by_disconnect_0x04() {
    let k = boot().await;
    let mut sub = connect_sub(k.mqtt_port, "sub-d04", "will/d04").await;

    let mut pub_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect pub");
    let pkt = connect5_with_will("pub-d04", false, Some(30), "will/d04", b"d04-will", Some(2));
    let (h, b) = send_recv(&mut pub_sock, &pkt).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);

    pub_sock
        .write_all(&disconnect_v5(0x04))
        .await
        .expect("send disconnect 0x04");
    drop(pub_sock);

    let early = tokio::time::timeout(Duration::from_millis(1000), read_packet(&mut sub)).await;
    assert!(early.is_err(), "DISCONNECT 0x04 will arrived too early");

    let (h, body) = tokio::time::timeout(Duration::from_secs(4), read_packet(&mut sub))
        .await
        .expect("DISCONNECT 0x04 will arrived after delay");
    assert_eq!(h & 0xF0, 0x30);
    let (_, payload) = decode_publish_payload(&body);
    assert_eq!(payload, b"d04-will");

    k.finish().await;
}

#[tokio::test]
async fn will_delay_armed_by_http_delete_client() {
    let k = boot().await;
    let mut sub = connect_sub(k.mqtt_port, "sub-kick", "will/kicked").await;

    let mut pub_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect pub");
    let pkt = connect5_with_will(
        "pub-kick",
        false,
        Some(30),
        "will/kicked",
        b"kicked-will",
        Some(2),
    );
    let (h, b) = send_recv(&mut pub_sock, &pkt).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);

    let client = reqwest::Client::new();
    let resp = client
        .delete(format!(
            "http://127.0.0.1:{}/api/v5/clients/pub-kick",
            k.api_port
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("DELETE /api/v5/clients/pub-kick");
    assert_eq!(resp.status().as_u16(), 204);

    let early = tokio::time::timeout(Duration::from_millis(1000), read_packet(&mut sub)).await;
    assert!(early.is_err(), "kicked will arrived before delay");

    let (h, body) = tokio::time::timeout(Duration::from_secs(4), read_packet(&mut sub))
        .await
        .expect("kicked will arrived after delay");
    assert_eq!(h & 0xF0, 0x30);
    let (_, payload) = decode_publish_payload(&body);
    assert_eq!(payload, b"kicked-will");

    k.finish().await;
}

#[tokio::test]
async fn will_delay_rejects_duplicate_0x82_and_truncated_0x81() {
    let k = boot().await;

    // Duplicate 0x18 -> CONNACK 0x82
    let mut s_dup = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect dup");
    let dup_props = vec![0x18, 0, 0, 0, 1, 0x18, 0, 0, 0, 2];
    let pkt_dup = connect5_with_raw_will("dup-c", true, None, Some((dup_props, "w/dup", b"x")));
    let (h, b) = send_recv(&mut s_dup, &pkt_dup).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x82, "duplicate 0x18 must return CONNACK 0x82");

    // Truncated 0x18 -> CONNACK 0x81
    let mut s_trunc = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect trunc");
    let trunc_props = vec![0x18, 0, 1];
    let pkt_trunc =
        connect5_with_raw_will("trunc-c", true, None, Some((trunc_props, "w/trunc", b"x")));
    let (h, b) = send_recv(&mut s_trunc, &pkt_trunc).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x81, "truncated 0x18 must return CONNACK 0x81");

    k.finish().await;
}

#[tokio::test]
async fn will_delay_clean_start_true_takeover_publishes_immediately() {
    let k = boot().await;
    let mut sub = connect_sub(k.mqtt_port, "sub-takeover", "will/takeover").await;

    let mut pub_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("connect pub");
    let pkt = connect5_with_will(
        "pub-takeover",
        false,
        Some(30),
        "will/takeover",
        b"takeover-will",
        Some(10),
    );
    let (h, b) = send_recv(&mut pub_sock, &pkt).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);
    drop(pub_sock);

    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut new_sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", k.mqtt_port))
        .await
        .expect("reconnect clean_start=true");
    let (h, b) = send_recv(&mut new_sock, &connect5("pub-takeover", true, Some(30))).await;
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);

    let (h, body) = tokio::time::timeout(Duration::from_secs(3), read_packet(&mut sub))
        .await
        .expect("clean_start=true takeover must publish pending will immediately");
    assert_eq!(h & 0xF0, 0x30);
    let (_, payload) = decode_publish_payload(&body);
    assert_eq!(payload, b"takeover-will");

    k.finish().await;
}
