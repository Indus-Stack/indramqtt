//! DF-32: Full MQTT 3.1 (`MQIsdp` / Version 3) protocol preservation & wire
//! semantics over real TCP sockets and the management REST API.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(350);
const API_KEY: &str = "df32-mqtt31-test-key";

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
        "df32-{name}-{}-{}",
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
        let _ = self.child.wait().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

async fn boot(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("{run_tag}-cfg"));
        std::fs::create_dir_all(&scratch).expect("create scratch");
        std::fs::create_dir_all(&config_dir).expect("create config dir");

        let mqtt_port = ephemeral_port();
        let api_port = ephemeral_port();
        let bl_port = ephemeral_port();

        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"{run_tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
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

        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        let mut ready = false;
        while std::time::Instant::now() < deadline {
            if child.try_wait().expect("poll child").is_some() {
                break;
            }
            if tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
                .await
                .is_ok()
                && tokio::net::TcpStream::connect(("127.0.0.1", api_port))
                    .await
                    .is_ok()
            {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if ready {
            return Kernel {
                child,
                mqtt_port,
                api_port,
                scratch,
                config_dir,
            };
        }
        let _ = child.kill().await;
        let _ = child.wait().await;
        let _ = std::fs::remove_dir_all(&scratch);
        let _ = std::fs::remove_dir_all(&config_dir);
    }
    panic!("kernel failed to boot");
}

fn encode_rl(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            return out;
        }
    }
}

fn mqtt_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + bytes.len());
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
    out
}

fn mqtt_str(s: &str) -> Vec<u8> {
    mqtt_bytes(s.as_bytes())
}

fn frame_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    out.extend_from_slice(&encode_rl(body.len()));
    out.extend_from_slice(body);
    out
}

fn connect_v31(client_id: &str, flags: u8, keepalive: u16) -> Vec<u8> {
    let mut body = vec![0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, flags];
    body.extend_from_slice(&keepalive.to_be_bytes());
    body.extend_from_slice(&mqtt_str(client_id));
    frame_packet(0x10, &body)
}

fn connect_v311(client_id: &str, clean: bool, keepalive: u16) -> Vec<u8> {
    let flags = if clean { 0x02 } else { 0x00 };
    let mut body = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, flags];
    body.extend_from_slice(&keepalive.to_be_bytes());
    body.extend_from_slice(&mqtt_str(client_id));
    frame_packet(0x10, &body)
}

fn subscribe_raw(first: u8, packet_id: u16, filters: &[(&str, u8)]) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    for (filter, qos) in filters {
        body.extend_from_slice(&mqtt_str(filter));
        body.push(*qos);
    }
    frame_packet(first, &body)
}

fn unsubscribe_raw(first: u8, packet_id: u16, filters: &[&str]) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    for filter in filters {
        body.extend_from_slice(&mqtt_str(filter));
    }
    frame_packet(first, &body)
}

fn publish_raw(first: u8, topic: &str, packet_id: Option<u16>, payload: &[u8]) -> Vec<u8> {
    let mut body = mqtt_str(topic);
    if let Some(pid) = packet_id {
        body.extend_from_slice(&pid.to_be_bytes());
    }
    body.extend_from_slice(payload);
    frame_packet(first, &body)
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut mult = 1usize;
    let mut rem = 0usize;
    loop {
        let mut b = [0u8; 1];
        sock.read_exact(&mut b).await?;
        rem += ((b[0] & 0x7F) as usize) * mult;
        if b[0] & 0x80 == 0 {
            break;
        }
        mult *= 128;
    }
    let mut body = vec![0u8; rem];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}

async fn recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, read_packet(sock))
        .await
        .expect("packet in time")
        .expect("packet reads cleanly")
}

async fn send(sock: &mut tokio::net::TcpStream, bytes: &[u8]) {
    sock.write_all(bytes).await.expect("write packet");
}

async fn assert_closes(sock: &mut tokio::net::TcpStream, msg: &str) {
    let res = tokio::time::timeout(STEP, read_packet(sock)).await;
    assert!(matches!(res, Ok(Err(_))), "{msg}, got: {res:?}");
}

#[tokio::test]
async fn df32_connack_session_present_zero_and_clients_api_reports_proto_ver_3() {
    let kernel = boot("v31-sp-api").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // 1. Initial MQTT 3.1 connect with CleanSession=0.
    let mut s1 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s1");
    send(&mut s1, &connect_v31("v31-persist-1", 0x00, 60)).await;
    let (h, b) = recv(&mut s1).await;
    assert_eq!((h, b), (0x20, vec![0x00, 0x00]));

    // 2. Management API /api/v1/clients reports proto_ver: 3 and proto_name: "MQIsdp".
    let resp = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/v31-persist-1"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("clients api in time")
    .expect("clients api sends");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let doc: serde_json::Value = resp.json().await.expect("json body");
    assert_eq!(doc["proto_ver"], 3, "client API must report proto_ver 3");
    assert_eq!(
        doc["proto_name"], "MQIsdp",
        "client API must report proto_name MQIsdp"
    );

    // Clean disconnect so persistent session remains stored.
    send(&mut s1, &[0xE0, 0x00]).await;
    drop(s1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 3. Reconnect with CleanSession=0 on MQTT 3.1: CONNACK byte 1 MUST be 0x00.
    let mut s2 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s2");
    send(&mut s2, &connect_v31("v31-persist-1", 0x00, 60)).await;
    let (h, b) = recv(&mut s2).await;
    assert_eq!(
        (h, b),
        (0x20, vec![0x00, 0x00]),
        "MQTT 3.1 reconnect with existing session must write 0x00 in CONNACK byte 1"
    );
    send(&mut s2, &[0xE0, 0x00]).await;
    drop(s2);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 4. Contrast: MQTT 3.1.1 reconnect with CleanSession=0 sets Session Present = 0x01.
    let mut s3 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s3");
    send(&mut s3, &connect_v311("v31-persist-1", false, 60)).await;
    let (h, b) = recv(&mut s3).await;
    assert_eq!(
        (h, b),
        (0x20, vec![0x01, 0x00]),
        "MQTT 3.1.1 reconnect must set Session Present = 0x01"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn df32_suback_never_0x80_and_malformed_filter_closes_connection() {
    let kernel = boot("v31-suback").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Default deny with ignore; allow only `allowed/#` for subscribe and all for publisher.
    let r = http
        .put(format!("{base}/api/v1/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "no_match": "deny", "deny_action": "ignore" }))
        .send()
        .await
        .expect("put authz settings");
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    for rule in [
        serde_json::json!({
            "clientid": "v31-pub",
            "action": "publish",
            "topic": "#",
            "permission": "allow"
        }),
        serde_json::json!({
            "clientid": "v31-sub",
            "action": "subscribe",
            "topic": "allowed/#",
            "permission": "allow"
        }),
    ] {
        let resp = http
            .post(format!(
                "{base}/api/v1/authorization/sources/built_in_database/rules"
            ))
            .bearer_auth(API_KEY)
            .json(&rule)
            .send()
            .await
            .expect("post authz rule");
        assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    }

    let mut sub = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect sub");
    send(&mut sub, &connect_v31("v31-sub", 0x02, 60)).await;
    assert_eq!(recv(&mut sub).await, (0x20, vec![0x00, 0x00]));

    // Unauthorized SUBSCRIBE on v3.1 returns requested QoS (never 0x80) and does NOT route.
    send(
        &mut sub,
        &subscribe_raw(0x82, 1, &[("secret/data", 1), ("allowed/ok", 0)]),
    )
    .await;
    let (h, b) = recv(&mut sub).await;
    assert_eq!(h, 0x90);
    assert_eq!(
        b,
        vec![0x00, 0x01, 0x01, 0x00],
        "v3.1 SUBACK must return clamped requested QoS, never 0x80"
    );

    let mut pubc = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect pub");
    send(&mut pubc, &connect_v31("v31-pub", 0x02, 60)).await;
    assert_eq!(recv(&mut pubc).await, (0x20, vec![0x00, 0x00]));

    send(&mut pubc, &publish_raw(0x30, "secret/data", None, b"nope")).await;
    send(&mut pubc, &publish_raw(0x30, "allowed/ok", None, b"yes")).await;

    // Only `allowed/ok` should arrive; `secret/data` must never be delivered.
    let (ph, pb) = recv(&mut sub).await;
    assert_eq!(ph & 0xF0, 0x30);
    let tlen = u16::from_be_bytes([pb[0], pb[1]]) as usize;
    assert_eq!(&pb[2..2 + tlen], b"allowed/ok");
    assert_eq!(&pb[2 + tlen..], b"yes");
    assert!(
        tokio::time::timeout(QUIET, read_packet(&mut sub))
            .await
            .is_err(),
        "no message should be delivered for unauthorized subscription"
    );

    // Syntactically invalid Topic Filter closes connection on BOTH v3.1 and v3.1.1.
    send(&mut sub, &subscribe_raw(0x82, 2, &[("bad/#/filter", 0)])).await;
    assert_closes(&mut sub, "v3.1 invalid topic filter must close socket").await;

    let mut sub4 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect sub4");
    send(&mut sub4, &connect_v311("v311-sub-bad", true, 60)).await;
    assert_eq!(recv(&mut sub4).await, (0x20, vec![0x00, 0x00]));
    send(&mut sub4, &subscribe_raw(0x82, 3, &[("bad/#/filter", 0)])).await;
    assert_closes(&mut sub4, "v3.1.1 invalid topic filter must close socket").await;

    // With deny_action == disconnect, unauthorized v3.1 SUBSCRIBE disconnects instead of granting.
    let r = http
        .put(format!("{base}/api/v1/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "no_match": "deny", "deny_action": "disconnect" }))
        .send()
        .await
        .expect("put authz disconnect");
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    let mut sub_disc = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect sub_disc");
    send(&mut sub_disc, &connect_v31("v31-sub-disc", 0x02, 60)).await;
    assert_eq!(recv(&mut sub_disc).await, (0x20, vec![0x00, 0x00]));
    send(
        &mut sub_disc,
        &subscribe_raw(0x82, 4, &[("secret/data", 1)]),
    )
    .await;
    assert_closes(
        &mut sub_disc,
        "v3.1 unauthorized SUBSCRIBE with deny_action=disconnect must close socket",
    )
    .await;

    kernel.finish().await;
}

#[tokio::test]
async fn df32_dup1_retries_on_pubrel_subscribe_unsubscribe_and_qos0_publish() {
    let kernel = boot("v31-dup1").await;

    let mut c = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect v31");
    send(&mut c, &connect_v31("v31-dup-client", 0x02, 60)).await;
    assert_eq!(recv(&mut c).await, (0x20, vec![0x00, 0x00]));

    // SUBSCRIBE with DUP=1 (0x8A) and non-zero upper bits in requested QoS (0xFD -> QoS 1).
    send(&mut c, &subscribe_raw(0x8A, 11, &[("v31/dup/#", 0xFD)])).await;
    assert_eq!(recv(&mut c).await, (0x90, vec![0x00, 0x0B, 0x01]));

    // QoS 0 PUBLISH with DUP=1 (0x38) succeeds on v3.1 and delivers to subscriber.
    send(&mut c, &publish_raw(0x38, "v31/dup/q0", None, b"dup-q0")).await;
    let (ph, pb) = recv(&mut c).await;
    assert_eq!(ph & 0xF0, 0x30);
    let tlen = u16::from_be_bytes([pb[0], pb[1]]) as usize;
    assert_eq!(&pb[2..2 + tlen], b"v31/dup/q0");
    assert_eq!(&pb[2 + tlen..], b"dup-q0");

    // QoS 2 PUBLISH followed by retried PUBREL with DUP=1 (0x6A) receives PUBCOMP.
    send(&mut c, &publish_raw(0x34, "v31/dup/q2", Some(22), b"q2")).await;
    assert_eq!(recv(&mut c).await, (0x50, vec![0x00, 0x16]));
    send(&mut c, &[0x6A, 0x02, 0x00, 0x16]).await;

    let mut got_pubcomp = false;
    for _ in 0..3 {
        let (h, b) = recv(&mut c).await;
        if h == 0x70 && b == vec![0x00, 0x16] {
            got_pubcomp = true;
            break;
        }
    }
    assert!(
        got_pubcomp,
        "retried PUBREL with DUP=1 must receive PUBCOMP"
    );

    // Retried UNSUBSCRIBE with DUP=1 (0xAA) receives UNSUBACK.
    send(&mut c, &unsubscribe_raw(0xAA, 33, &["v31/dup/#"])).await;
    let mut got_unsuback = false;
    for _ in 0..3 {
        let (h, b) = recv(&mut c).await;
        if h == 0xB0 && b == vec![0x00, 0x21] {
            got_unsuback = true;
            break;
        }
    }
    assert!(
        got_unsuback,
        "retried UNSUBSCRIBE with DUP=1 must receive UNSUBACK"
    );

    // Contrast: MQTT 3.1.1 rejects SUBSCRIBE with DUP=1 (0x8A).
    let mut c4 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect v311");
    send(&mut c4, &connect_v311("v311-dup-client", true, 60)).await;
    assert_eq!(recv(&mut c4).await, (0x20, vec![0x00, 0x00]));
    send(&mut c4, &subscribe_raw(0x8A, 1, &[("v311/dup", 0)])).await;
    assert_closes(&mut c4, "v3.1.1 SUBSCRIBE with DUP=1 must close socket").await;

    kernel.finish().await;
}

#[tokio::test]
async fn df32_client_id_bounds_1_to_23_chars() {
    let kernel = boot("v31-cid-bounds").await;

    // Empty Client ID with CleanSession=1 -> CONNACK 0x02 + close.
    let mut s_empty_clean = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect empty clean");
    send(&mut s_empty_clean, &connect_v31("", 0x02, 60)).await;
    assert_eq!(recv(&mut s_empty_clean).await, (0x20, vec![0x00, 0x02]));
    assert_closes(&mut s_empty_clean, "empty v3.1 client id closes").await;

    // 24-char Client ID -> CONNACK 0x02 + close.
    let cid_24 = "a".repeat(24);
    let mut s_24 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect 24");
    send(&mut s_24, &connect_v31(&cid_24, 0x02, 60)).await;
    assert_eq!(recv(&mut s_24).await, (0x20, vec![0x00, 0x02]));
    assert_closes(&mut s_24, "24-char v3.1 client id closes").await;

    // 1-char Client ID -> succeeds.
    let mut s_1 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect 1");
    send(&mut s_1, &connect_v31("x", 0x02, 60)).await;
    assert_eq!(recv(&mut s_1).await, (0x20, vec![0x00, 0x00]));

    // 23-char Client ID -> succeeds.
    let cid_23 = "b".repeat(23);
    let mut s_23 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect 23");
    send(&mut s_23, &connect_v31(&cid_23, 0x02, 60)).await;
    assert_eq!(recv(&mut s_23).await, (0x20, vec![0x00, 0x00]));

    // Contrast: 24-char Client ID on MQTT 3.1.1 succeeds.
    let mut s_24_v4 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect 24 v4");
    send(&mut s_24_v4, &connect_v311(&cid_24, true, 60)).await;
    assert_eq!(recv(&mut s_24_v4).await, (0x20, vec![0x00, 0x00]));

    kernel.finish().await;
}

#[tokio::test]
async fn df32_connect_remaining_length_precedence_and_legacy_flags() {
    let kernel = boot("v31-rl-flags").await;

    // Username + Password flags set (0xC2), Remaining Length ends after Client ID.
    let mut s1 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s1");
    send(&mut s1, &connect_v31("v31-rl-both", 0xC2, 60)).await;
    assert_eq!(recv(&mut s1).await, (0x20, vec![0x00, 0x00]));

    // Username + Password flags set (0xC2), Username present, Remaining Length ends before Password.
    let mut s2 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s2");
    let mut body2 = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0xC2, 0x00, 60,
    ];
    body2.extend_from_slice(&mqtt_str("v31-rl-pass"));
    body2.extend_from_slice(&mqtt_str("alice"));
    send(&mut s2, &frame_packet(0x10, &body2)).await;
    assert_eq!(recv(&mut s2).await, (0x20, vec![0x00, 0x00]));

    // Will Flag=0 with Will QoS=2, Will Retain=1, Reserved bit 0=1 (flags=0x33).
    let mut s3 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s3");
    send(&mut s3, &connect_v31("v31-legacy-flags", 0x33, 60)).await;
    assert_eq!(recv(&mut s3).await, (0x20, vec![0x00, 0x00]));

    // Raw binary (non-UTF-8) Will payload and Password accepted on v3.1 (V31-12).
    let mut s4 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect s4");
    let mut body4 = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0xC6, 0x00, 60,
    ];
    body4.extend_from_slice(&mqtt_str("v31-bin-creds"));
    body4.extend_from_slice(&mqtt_str("v31/will"));
    body4.extend_from_slice(&mqtt_bytes(&[0x80, 0xFF, 0x00]));
    body4.extend_from_slice(&mqtt_str("bob"));
    body4.extend_from_slice(&mqtt_bytes(&[0xFF, 0xFE, 0x00, 0x80]));
    send(&mut s4, &frame_packet(0x10, &body4)).await;
    assert_eq!(recv(&mut s4).await, (0x20, vec![0x00, 0x00]));

    kernel.finish().await;
}
