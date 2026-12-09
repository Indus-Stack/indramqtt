//! QoS 2 inbound limits integration tests.
//!
//! Boots a kernel subprocess and speaks MQTT 5.0/3.1.1 over real TCP sockets to
//! verify that inbound QoS 2 message limits and timeouts work correctly.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(1);

const API_KEY: &str = "qos2-limits-test-key";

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
        "qos2-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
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
             id = \"qos2-limits-test\"\n\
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
        .kill_on_drop(true)
        .env("INDRA_API_KEYS", API_KEY)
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

fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

fn connect5(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    proto_level: u8,
    session_expiry: Option<u32>,
) -> Vec<u8> {
    let connect_flags: u8 = if clean { 0x02 } else { 0x00 };
    let mut rest = vec![0x00, 0x04];
    rest.extend_from_slice(b"MQTT");
    rest.push(proto_level);
    rest.push(connect_flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    if proto_level == 5 {
        let mut prop_bytes = Vec::new();
        if let Some(se) = session_expiry {
            prop_bytes.push(0x11); // session expiry interval
            prop_bytes.extend_from_slice(&se.to_be_bytes());
        }
        rest.extend_from_slice(&rl(prop_bytes.len()));
        rest.extend_from_slice(&prop_bytes);
    }
    rest.extend_from_slice(&mqtt_str(client_id));

    let mut packet = vec![0x10]; // CONNECT
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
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
        .expect("send")
        .expect("send failed");
    read_packet(sock).await
}

async fn send_only(sock: &mut tokio::net::TcpStream, data: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(data))
        .await
        .expect("send")
        .expect("send failed");
}

fn parse_connack(body: &[u8]) -> (u8, u8) {
    (body[0], body[1])
}

fn disconnect() -> Vec<u8> {
    vec![0xE0, 0x00]
}

async fn get_metrics(api_port: u16) -> serde_json::Value {
    let url = format!("http://127.0.0.1:{api_port}/api/v5/metrics");
    let resp = reqwest::Client::new()
        .get(&url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("metrics request");
    let status = resp.status();
    assert_eq!(status, reqwest::StatusCode::OK, "metrics status: {status}");
    resp.json().await.expect("metrics json")
}

fn metrics_messages_dropped(metrics: &serde_json::Value) -> u64 {
    metrics["messages.dropped"]
        .as_u64()
        .expect("messages_dropped present")
}

async fn mqtt_connect(
    mqtt_port: u16,
    client_id: &str,
    clean: bool,
    proto_level: u8,
) -> tokio::net::TcpStream {
    mqtt_connect_with_expiry(mqtt_port, client_id, clean, proto_level, None).await
}

async fn mqtt_connect_with_expiry(
    mqtt_port: u16,
    client_id: &str,
    clean: bool,
    proto_level: u8,
    session_expiry: Option<u32>,
) -> tokio::net::TcpStream {
    let addr = format!("127.0.0.1:{mqtt_port}");
    let packet = connect5(client_id, clean, 60, proto_level, session_expiry);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        match (async {
            let mut sock = tokio::net::TcpStream::connect(addr.clone())
                .await
                .map_err(|e| format!("connect mqtt: {e}"))?;
            tokio::time::timeout(STEP, sock.write_all(&packet))
                .await
                .map_err(|e| format!("send connect: {e}"))?
                .map_err(|e| format!("connect send failed: {e}"))?;
            let (_cmd, body) = read_packet(&mut sock).await;
            let (_flags, rc) = parse_connack(&body);
            if rc != 0 {
                return Err(format!("connack rc: {rc}"));
            }
            Ok::<_, String>(sock)
        })
        .await
        {
            Ok(sock) => return sock,
            Err(e) => {
                if std::time::Instant::now() >= deadline {
                    panic!("mqtt_connect failed after deadline: {e}");
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

fn publish_qos2(
    dup: bool,
    qos: u8,
    retain: bool,
    packet_id: u16,
    topic: &str,
    payload: &[u8],
    proto_level: u8,
) -> Vec<u8> {
    let mut flags: u8 = 0x30; // PUBLISH
    if dup {
        flags |= 0x08;
    }
    flags |= qos << 1;
    if retain {
        flags |= 0x01;
    }

    let topic_bytes = mqtt_str(topic);
    let mut rest = topic_bytes;
    rest.extend_from_slice(&packet_id.to_be_bytes());
    if proto_level == 5 {
        rest.push(0x00); // empty MQTT 5.0 properties
    }
    rest.extend_from_slice(payload);

    let mut packet = vec![flags];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

#[tokio::test]
async fn max_awaiting_rel_m500_pubrec_0x93() {
    // PV-11: When an MQTT 5.0 publisher sends a new QoS 2 PUBLISH and
    // awaiting_rel_cnt reaches max_awaiting_rel, the broker replies with
    // PUBREC reason code 0x93.
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let _api_port = kernel.api_port;

    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub", true, 5).await;

    // Publish exactly max_awaiting_rel (100) QoS 2 messages.
    let mut packet_id: u16 = 1;
    for _ in 0..100 {
        let p = publish_qos2(
            false,
            2,
            false,
            packet_id,
            "test/qos2/limits",
            b"payload",
            5,
        );
        let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
        assert_eq!(cmd, 0x50, "PUBLISH acked");
        packet_id += 1;
    }

    // Send one more QoS 2 PUBLISH: [MQTT-3.5.2-1], [MQTT-3.3.4-7] require
    // DISCONNECT 0x93 followed by connection close (never PUBREC 0x93).
    let p = publish_qos2(
        false,
        2,
        false,
        packet_id,
        "test/qos2/limits",
        b"extra-payload",
        5,
    );
    let (cmd, body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0xE0, "DISCONNECT cmd expected, got {cmd:02x}");
    assert_eq!(
        body.first().copied(),
        Some(0x93),
        "DISCONNECT reason code must be 0x93, got {body:?}"
    );
    let mut eof_buf = [0u8; 8];
    let closed = tokio::time::timeout(STEP, pub_sock.read(&mut eof_buf)).await;
    assert!(
        matches!(closed, Ok(Ok(0)) | Ok(Err(_))),
        "broker must close socket after DISCONNECT 0x93, got {closed:?}"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn max_awaiting_rel_m311_closes_connection() {
    // PV-11: When an MQTT 3.1.1 publisher sends a QoS 2 PUBLISH and
    // awaiting_rel_cnt reaches max_awaiting_rel, the broker closes the
    // TCP connection without sending PUBREC.
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let _api_port = kernel.api_port;

    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub", true, 4).await;

    // Publish exactly max_awaiting_rel (100) QoS 2 messages.
    let mut packet_id: u16 = 1;
    for _ in 0..100 {
        let p = publish_qos2(
            false,
            2,
            false,
            packet_id,
            "test/qos2/limits",
            b"payload",
            4,
        );
        let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
        assert_eq!(cmd, 0x50, "PUBLISH acked");
        packet_id += 1;
    }
    let p = publish_qos2(
        false,
        2,
        false,
        packet_id,
        "test/qos2/limits",
        b"extra-payload",
        4,
    );
    send_only(&mut pub_sock, &p).await;
    let mut buf = [0u8; 64];
    let result = tokio::time::timeout(STEP, pub_sock.read(&mut buf))
        .await
        .expect("read timed out instead of closing connection");
    // The connection should be closed (EOF or reset) without sending PUBREC.
    match result {
        Ok(0) | Err(_) => {}
        Ok(n) => panic!(
            "Connection should have been closed without PUBREC when awaiting_rel_cnt reaches max_awaiting_rel, got {n} bytes"
        ),
    }

    kernel.finish().await;
}

#[tokio::test]
async fn await_rel_timeout_drops_messages() {
    // PV-11: When elapsed seconds since arrival equal or exceed await_rel_timeout,
    // the broker drops the awaiting QoS 2 message and frees the packet identifier.
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    // Set a very short timeout (1 second) via the API.
    let put_resp = reqwest::Client::new()
        .put(format!(
            "http://127.0.0.1:{api_port}/api/v5/configs/global_zone"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mqtt": {
                "await_rel_timeout": "1s"
            }
        }))
        .send()
        .await
        .expect("put global_zone");
    assert_eq!(put_resp.status(), reqwest::StatusCode::OK);

    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub", true, 5).await;

    // Publish a QoS 2 message.
    let p = publish_qos2(false, 2, false, 1, "test/qos2/limits", b"payload", 5);
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x50, "PUBLISH acked");

    // Wait for the timeout to expire.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // The message should have been dropped; the counter should reflect it.
    let metrics = get_metrics(api_port).await;
    let dropped = metrics_messages_dropped(&metrics);
    assert_eq!(dropped, 1, "messages_dropped should be 1 after timeout");

    kernel.finish().await;
}

#[tokio::test]
async fn duplicate_dpub_flag_pubrec_00() {
    // PV-11: When a publisher resends a QoS 2 PUBLISH with the DUP flag set
    // to true, the broker replies with PUBREC reason code 0x00.
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let _api_port = kernel.api_port;

    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub", true, 5).await;

    // Publish a QoS 2 message.
    let p = publish_qos2(false, 2, false, 1, "test/qos2/limits", b"payload", 5);
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x50, "PUBLISH acked");

    // Resend with DUP=true and the same packet identifier.
    let p = publish_qos2(true, 2, false, 1, "test/qos2/limits", b"resent-payload", 5);
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    // Should reply PUBREC with reason code 0x00.
    assert_eq!(cmd, 0x50, "PUBREC cmd: {cmd:02x}"); // 0x50 = PUBREC
    let (_pid, reason) = decode_qos2_meta_with_reason(&_body);
    assert_eq!(
        reason, 0x00,
        "PUBREC reason code must be 0x00 for DUP resend, got {reason:02x}"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn reconnect_after_timeout_accepts_new_publish() {
    // PV-11: When a client disconnects and reconnects after await_rel_timeout
    // elapses, the expired packet identifiers accept new QoS 2 PUBLISH packets.
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    // Set a short timeout (1 second).
    let put_resp = reqwest::Client::new()
        .put(format!(
            "http://127.0.0.1:{api_port}/api/v5/configs/global_zone"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mqtt": {
                "await_rel_timeout": "1s"
            }
        }))
        .send()
        .await
        .expect("put global_zone");
    assert_eq!(put_resp.status(), reqwest::StatusCode::OK);

    let mut pub_sock =
        mqtt_connect_with_expiry(mqtt_port, "client-pub", false, 5, Some(3600)).await;

    // Publish a QoS 2 message.
    let p = publish_qos2(false, 2, false, 1, "test/qos2/limits", b"payload", 5);
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x50, "PUBLISH acked");

    // Disconnect the publisher.
    send_only(&mut pub_sock, &disconnect()).await;
    drop(pub_sock);

    // Wait for the timeout to expire.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Reconnect with clean start false so the session persists.
    let mut pub_sock2 =
        mqtt_connect_with_expiry(mqtt_port, "client-pub", false, 5, Some(3600)).await;

    // Publish a new QoS 2 message with a new packet identifier - should be accepted.
    let p = publish_qos2(false, 2, false, 1, "test/qos2/limits", b"new-payload", 5);
    let (cmd, _body) = send_recv(&mut pub_sock2, &p).await;
    // Should be accepted (the old expired identifier no longer blocks).
    assert_eq!(
        cmd, 0x50,
        "new PUBLISH after reconnect acked, cmd: {cmd:02x}"
    );

    kernel.finish().await;
}

// Helper: decode QoS 2 meta with reason code.
fn decode_qos2_meta_with_reason(meta: &[u8]) -> (u16, u8) {
    if meta.len() < 2 {
        return (0, 0);
    }
    let packet_id = u16::from_be_bytes([meta[0], meta[1]]);
    let reason_code = if meta.len() >= 3 { meta[2] } else { 0 };
    (packet_id, reason_code)
}

#[tokio::test]
async fn clients_api_exposes_awaiting_rel_cnt_and_max() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    let mut pub_sock = mqtt_connect(mqtt_port, "client-api-qos2", true, 5).await;

    for packet_id in 1..=3u16 {
        let p = publish_qos2(
            false,
            2,
            false,
            packet_id,
            "test/qos2/limits",
            b"payload",
            5,
        );
        let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
        assert_eq!(cmd, 0x50, "PUBLISH acked");
    }

    let http = reqwest::Client::new();

    // Check GET /api/v5/clients/{clientid}.
    let detail_resp = http
        .get(format!(
            "http://127.0.0.1:{api_port}/api/v5/clients/client-api-qos2"
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get client detail");
    assert_eq!(detail_resp.status(), reqwest::StatusCode::OK);
    let detail: serde_json::Value = detail_resp.json().await.expect("client detail json");
    assert_eq!(detail["awaiting_rel_cnt"], 3);
    assert_eq!(detail["awaiting_rel_max"], 100);

    // Check GET /api/v5/clients list.
    let list_resp = http
        .get(format!("http://127.0.0.1:{api_port}/api/v5/clients"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("list clients");
    assert_eq!(list_resp.status(), reqwest::StatusCode::OK);
    let list: serde_json::Value = list_resp.json().await.expect("clients list json");
    let items = list["data"].as_array().expect("clients data array");
    let entry = items
        .iter()
        .find(|item| item["clientid"] == "client-api-qos2")
        .expect("client-api-qos2 present in list");
    assert_eq!(entry["awaiting_rel_cnt"], 3);
    assert_eq!(entry["awaiting_rel_max"], 100);

    kernel.finish().await;
}

#[tokio::test]
async fn global_zone_api_reads_updates_and_rejects_invalid() {
    let kernel = boot().await;
    let api_port = kernel.api_port;
    let url = format!("http://127.0.0.1:{api_port}/api/v5/configs/global_zone");
    let http = reqwest::Client::new();

    // GET /api/v5/configs/global_zone returns defaults.
    let get_resp = http
        .get(&url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get global_zone");
    assert_eq!(get_resp.status(), reqwest::StatusCode::OK);
    let initial: serde_json::Value = get_resp.json().await.expect("initial global_zone json");
    assert_eq!(initial["mqtt"]["max_awaiting_rel"], 100);
    assert_eq!(initial["mqtt"]["await_rel_timeout"], "300s");

    // PUT /api/v5/configs/global_zone updates both fields (including > 10_000).
    let put_resp = http
        .put(&url)
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mqtt": {
                "max_awaiting_rel": 15000,
                "await_rel_timeout": "120s"
            }
        }))
        .send()
        .await
        .expect("put global_zone");
    assert_eq!(put_resp.status(), reqwest::StatusCode::OK);
    let updated: serde_json::Value = put_resp.json().await.expect("updated global_zone json");
    assert_eq!(updated["mqtt"]["max_awaiting_rel"], 15000);
    assert_eq!(updated["mqtt"]["await_rel_timeout"], "120s");

    // GET reflects the updated values.
    let get_after = http
        .get(&url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get global_zone after put");
    assert_eq!(get_after.status(), reqwest::StatusCode::OK);
    let after_json: serde_json::Value = get_after.json().await.expect("after global_zone json");
    assert_eq!(after_json["mqtt"]["max_awaiting_rel"], 15000);
    assert_eq!(after_json["mqtt"]["await_rel_timeout"], "120s");

    // Invalid max_awaiting_rel (0) returns 400 UPDATE_FAILED.
    let bad_max = http
        .put(&url)
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mqtt": {
                "max_awaiting_rel": 0
            }
        }))
        .send()
        .await
        .expect("put invalid max_awaiting_rel");
    assert_eq!(bad_max.status(), reqwest::StatusCode::BAD_REQUEST);
    let bad_max_json: serde_json::Value = bad_max.json().await.expect("bad_max json");
    assert_eq!(bad_max_json["code"], "UPDATE_FAILED");

    // Invalid await_rel_timeout returns 400 UPDATE_FAILED.
    let bad_timeout = http
        .put(&url)
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mqtt": {
                "await_rel_timeout": "not-a-duration"
            }
        }))
        .send()
        .await
        .expect("put invalid await_rel_timeout");
    assert_eq!(bad_timeout.status(), reqwest::StatusCode::BAD_REQUEST);
    let bad_timeout_json: serde_json::Value = bad_timeout.json().await.expect("bad_timeout json");
    assert_eq!(bad_timeout_json["code"], "UPDATE_FAILED");

    kernel.finish().await;
}
