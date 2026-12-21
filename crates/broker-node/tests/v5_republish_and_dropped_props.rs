#![allow(non_snake_case)]
//! Live MQTT v5 socket and HTTP API integration tests for republish v5
//! properties and `$events/message_dropped` `pub_props` forwarding.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const API_KEY: &str = "v5-repub-drop-test-key-0001";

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
        "v5repub-{name}-{}-{}",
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

async fn boot(name: &str) -> Kernel {
    let scratch = std::env::temp_dir().join(tag(&format!("{name}-scratch")));
    let config_dir = std::env::temp_dir().join(tag(&format!("{name}-config")));
    std::fs::create_dir_all(&scratch).expect("create scratch");
    std::fs::create_dir_all(&config_dir).expect("create config dir");

    let bl_port = ephemeral_port();
    let mqtt_port = ephemeral_port();
    let ws_port = ephemeral_port();
    let api_port = ephemeral_port();

    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"v5-repub-{name}\"\n\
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
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let mut child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn kernel");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
            .await
            .is_ok()
        {
            break;
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("kernel exited during boot: {status}");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "mqtt port {mqtt_port} did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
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
        let mut b = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            b |= 0x80;
        }
        out.push(b);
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

fn mqtt_bin(b: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + b.len());
    out.extend_from_slice(&(b.len() as u16).to_be_bytes());
    out.extend_from_slice(b);
    out
}

fn connect5(client_id: &str, auth: Option<(&str, &[u8])>) -> Vec<u8> {
    let flags = match auth {
        Some(_) => 0xC2,
        None => 0x02,
    };
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, flags];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    if let Some((user, pass)) = auth {
        rest.extend_from_slice(&mqtt_str(user));
        rest.extend_from_slice(&mqtt_bin(pass));
    }
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

fn subscribe5(packet_id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(filter));
    rest.push(qos);
    let mut pkt = vec![0x82];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

#[derive(Default)]
struct PubProps<'a> {
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    content_type: Option<&'a str>,
    response_topic: Option<&'a str>,
    correlation_data: Option<&'a [u8]>,
    user_properties: Vec<(&'a str, &'a str)>,
}

fn publish5(topic: &str, props: &PubProps<'_>, payload: &[u8]) -> Vec<u8> {
    let mut p = Vec::new();
    if let Some(pf) = props.payload_format {
        p.push(0x01);
        p.push(pf);
    }
    if let Some(exp) = props.message_expiry {
        p.push(0x02);
        p.extend_from_slice(&exp.to_be_bytes());
    }
    if let Some(ct) = props.content_type {
        p.push(0x03);
        p.extend_from_slice(&mqtt_str(ct));
    }
    if let Some(rt) = props.response_topic {
        p.push(0x08);
        p.extend_from_slice(&mqtt_str(rt));
    }
    if let Some(cd) = props.correlation_data {
        p.push(0x09);
        p.extend_from_slice(&mqtt_bin(cd));
    }
    for (k, v) in &props.user_properties {
        p.push(0x26);
        p.extend_from_slice(&mqtt_str(k));
        p.extend_from_slice(&mqtt_str(v));
    }
    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&rl(p.len()));
    rest.extend_from_slice(&p);
    rest.extend_from_slice(payload);
    let mut pkt = vec![0x30];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

#[derive(Debug)]
struct DecodedPublish {
    topic: String,
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    content_type: Option<String>,
    response_topic: Option<String>,
    correlation_data: Option<Vec<u8>>,
    user_properties: Vec<(String, String)>,
    payload: Vec<u8>,
}

fn read_varint(buf: &[u8], pos: &mut usize) -> usize {
    let mut mul = 1usize;
    let mut val = 0usize;
    loop {
        let b = buf[*pos];
        *pos += 1;
        val += usize::from(b & 0x7f) * mul;
        if b & 0x80 == 0 {
            return val;
        }
        mul *= 128;
    }
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut first = [0u8; 1];
    tokio::time::timeout(STEP, sock.read_exact(&mut first))
        .await
        .expect("read packet header timeout")
        .expect("read packet header");
    let mut mul = 1usize;
    let mut rem = 0usize;
    loop {
        let mut b = [0u8; 1];
        tokio::time::timeout(STEP, sock.read_exact(&mut b))
            .await
            .expect("read varint timeout")
            .expect("read varint");
        rem += usize::from(b[0] & 0x7f) * mul;
        if b[0] & 0x80 == 0 {
            break;
        }
        mul *= 128;
    }
    let mut body = vec![0u8; rem];
    tokio::time::timeout(STEP, sock.read_exact(&mut body))
        .await
        .expect("read body timeout")
        .expect("read body");
    (first[0], body)
}

fn decode_publish5(body: &[u8]) -> DecodedPublish {
    let mut pos = 0;
    let tlen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
    pos += 2;
    let topic = String::from_utf8(body[pos..pos + tlen].to_vec()).expect("utf8 topic");
    pos += tlen;
    let prop_len = read_varint(body, &mut pos);
    let prop_end = pos + prop_len;

    let mut payload_format = None;
    let mut message_expiry = None;
    let mut content_type = None;
    let mut response_topic = None;
    let mut correlation_data = None;
    let mut user_properties = Vec::new();

    while pos < prop_end {
        let id = body[pos];
        pos += 1;
        match id {
            0x01 => {
                payload_format = Some(body[pos]);
                pos += 1;
            }
            0x02 => {
                message_expiry = Some(u32::from_be_bytes([
                    body[pos],
                    body[pos + 1],
                    body[pos + 2],
                    body[pos + 3],
                ]));
                pos += 4;
            }
            0x03 => {
                let len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                content_type = Some(String::from_utf8(body[pos..pos + len].to_vec()).expect("ct"));
                pos += len;
            }
            0x08 => {
                let len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                response_topic =
                    Some(String::from_utf8(body[pos..pos + len].to_vec()).expect("rt"));
                pos += len;
            }
            0x09 => {
                let len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                correlation_data = Some(body[pos..pos + len].to_vec());
                pos += len;
            }
            0x26 => {
                let klen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let k = String::from_utf8(body[pos..pos + klen].to_vec()).expect("uk");
                pos += klen;
                let vlen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let v = String::from_utf8(body[pos..pos + vlen].to_vec()).expect("uv");
                pos += vlen;
                user_properties.push((k, v));
            }
            other => panic!("unexpected MQTT v5 property id {other:#x}"),
        }
    }

    DecodedPublish {
        topic,
        payload_format,
        message_expiry,
        content_type,
        response_topic,
        correlation_data,
        user_properties,
        payload: body[prop_end..].to_vec(),
    }
}

async fn connect_and_sub(
    port: u16,
    cid: &str,
    filter: &str,
    auth: Option<(&str, &[u8])>,
) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect mqtt");
    sock.write_all(&connect5(cid, auth))
        .await
        .expect("write connect");
    let (h, body) = read_packet(&mut sock).await;
    assert_eq!(h & 0xF0, 0x20, "expected CONNACK");
    assert_eq!(body.get(1).copied(), Some(0), "expected CONNACK success");

    sock.write_all(&subscribe5(1, filter, 0))
        .await
        .expect("write subscribe");
    let (h, _) = read_packet(&mut sock).await;
    assert_eq!(h & 0xF0, 0x90, "expected SUBACK");
    sock
}

#[tokio::test]
async fn republish_forwards_all_five_v5_properties_and_omits_pfi_zero_or_gt_one() {
    let kernel = boot("repub-v5").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    for (name, topic_in, topic_out, pfi, mei, up) in [
        ("r-one", "in/v5/one", "out/v5/one", "1", "120", "${up}"),
        ("r-gtone", "in/v5/gtone", "out/v5/gtone", "${pfi}", "60", ""),
        ("r-zero", "in/v5/zero", "out/v5/zero", "0", "30", ""),
    ] {
        let resp = http
            .post(format!("{base}/api/v1/rules"))
            .bearer_auth(API_KEY)
            .json(&json!({
                "name": name,
                "sql": format!("SELECT * FROM \"{topic_in}\""),
                "actions": [{
                    "function": "republish",
                    "args": {
                        "topic": topic_out,
                        "payload": "${payload}",
                        "user_properties": up,
                        "mqtt_properties": {
                            "Payload-Format-Indicator": pfi,
                            "Message-Expiry-Interval": mei,
                            "Content-Type": "application/json",
                            "Response-Topic": "reply/topic",
                            "Correlation-Data": "corr-1"
                        }
                    }
                }]
            }))
            .send()
            .await
            .expect("create rule");
        assert_eq!(resp.status(), 201, "rule {name}");
    }

    let mut sub = connect_and_sub(kernel.mqtt_port, "v5-repub-sub", "out/v5/#", None).await;
    let mut pub_sock = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect pub");
    pub_sock
        .write_all(&connect5("v5-repub-pub", None))
        .await
        .expect("write connect");
    let (h, _) = read_packet(&mut pub_sock).await;
    assert_eq!(h & 0xF0, 0x20);

    pub_sock
        .write_all(&publish5(
            "in/v5/one",
            &PubProps::default(),
            br#"{"up":{"k":"v"}}"#,
        ))
        .await
        .expect("pub one");
    let (h, body) = read_packet(&mut sub).await;
    assert_eq!(h & 0xF0, 0x30);
    let m1 = decode_publish5(&body);
    assert_eq!(m1.topic, "out/v5/one");
    assert_eq!(m1.payload_format, Some(1));
    assert_eq!(m1.message_expiry, Some(120));
    assert_eq!(m1.content_type.as_deref(), Some("application/json"));
    assert_eq!(m1.response_topic.as_deref(), Some("reply/topic"));
    assert_eq!(m1.correlation_data.as_deref(), Some(b"corr-1".as_slice()));
    assert_eq!(m1.user_properties, vec![("k".to_string(), "v".to_string())]);

    // 258 masks to 2 (> 1), so Payload-Format-Indicator is omitted on the wire
    // while the remaining v5 properties stay intact.
    pub_sock
        .write_all(&publish5(
            "in/v5/gtone",
            &PubProps::default(),
            br#"{"pfi":258}"#,
        ))
        .await
        .expect("pub gtone");
    let (h, body) = read_packet(&mut sub).await;
    assert_eq!(h & 0xF0, 0x30);
    let m2 = decode_publish5(&body);
    assert_eq!(m2.topic, "out/v5/gtone");
    assert_eq!(m2.payload_format, None);
    assert_eq!(m2.message_expiry, Some(60));
    assert_eq!(m2.content_type.as_deref(), Some("application/json"));
    assert_eq!(m2.response_topic.as_deref(), Some("reply/topic"));
    assert_eq!(m2.correlation_data.as_deref(), Some(b"corr-1".as_slice()));

    pub_sock
        .write_all(&publish5("in/v5/zero", &PubProps::default(), br#"{}"#))
        .await
        .expect("pub zero");
    let (h, body) = read_packet(&mut sub).await;
    assert_eq!(h & 0xF0, 0x30);
    let m3 = decode_publish5(&body);
    assert_eq!(m3.topic, "out/v5/zero");
    assert_eq!(m3.payload_format, None);
    assert_eq!(m3.message_expiry, Some(30));

    kernel.finish().await;
}

#[tokio::test]
async fn message_dropped_forwards_pub_props_on_quota_exceeded() {
    let kernel = boot("drop-pub-props").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let resp = http
        .post(format!("{base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&json!({
            "username": "drop-quota-user",
            "password": "pw",
            "quotas": {
                "max_publish_rate": 1,
                "max_publish_burst": 1
            }
        }))
        .send()
        .await
        .expect("create quota user");
    assert_eq!(resp.status(), 201);

    let resp = http
        .post(format!("{base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&json!({
            "username": "drop-observer-user",
            "password": "pw"
        }))
        .send()
        .await
        .expect("create observer user");
    assert_eq!(resp.status(), 201);

    let resp = http
        .post(format!("{base}/api/v1/rules"))
        .bearer_auth(API_KEY)
        .json(&json!({
            "name": "drop-observer",
            "sql": "SELECT * FROM \"$events/message_dropped\"",
            "actions": [{
                "function": "republish",
                "args": {
                    "topic": "out/dropped",
                    "payload": "${.}",
                    "user_properties": "${pub_props.'User-Property'}"
                }
            }]
        }))
        .send()
        .await
        .expect("create drop rule");
    assert_eq!(resp.status(), 201);

    let mut observer = connect_and_sub(
        kernel.mqtt_port,
        "drop-observer-sub",
        "out/dropped",
        Some(("drop-observer-user", b"pw")),
    )
    .await;

    let mut pub_sock = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect pub");
    pub_sock
        .write_all(&connect5(
            "drop-pub-client",
            Some(("drop-quota-user", b"pw")),
        ))
        .await
        .expect("write connect");
    let (h, body) = read_packet(&mut pub_sock).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(body.get(1).copied(), Some(0));

    let v5_props = PubProps {
        payload_format: Some(1),
        message_expiry: Some(90),
        content_type: Some("text/plain"),
        response_topic: Some("reply/drop"),
        correlation_data: Some(b"cd-drop"),
        user_properties: vec![("k", "v1"), ("k", "v2")],
    };

    // First publish consumes the single burst token.
    pub_sock
        .write_all(&publish5("drop/burst/topic", &v5_props, b"one"))
        .await
        .expect("pub burst");
    // Second publish immediately exceeds max_publish_rate/burst (quota_exceeded).
    pub_sock
        .write_all(&publish5("drop/quota/topic", &v5_props, b"two"))
        .await
        .expect("pub quota drop");
    // Sync on pub_sock so the broker processes the dropped publish before draining.
    pub_sock.write_all(&[0xC0, 0x00]).await.expect("pingreq");
    let (ph, _) = read_packet(&mut pub_sock).await;
    assert_eq!(ph, 0xD0);

    // Send one publish from an unlimited client so dispatch_ingress drains engine.input.
    observer
        .write_all(&publish5("probe/drain", &PubProps::default(), b"{}"))
        .await
        .expect("pub drain");

    let (h, body) = read_packet(&mut observer).await;
    assert_eq!(h & 0xF0, 0x30);
    let decoded = decode_publish5(&body);
    assert_eq!(
        decoded.user_properties,
        vec![("k".to_string(), "v2".to_string())]
    );
    let ev: Value = serde_json::from_slice(&decoded.payload).expect("event json");
    assert_eq!(ev["reason"], json!("quota_exceeded"));
    assert_eq!(ev["pub_props"]["Payload-Format-Indicator"], json!(1));
    assert_eq!(ev["pub_props"]["Message-Expiry-Interval"], json!(90));
    assert_eq!(ev["pub_props"]["Content-Type"], json!("text/plain"));
    assert_eq!(ev["pub_props"]["Response-Topic"], json!("reply/drop"));
    assert_eq!(ev["pub_props"]["Correlation-Data"], json!("cd-drop"));
    assert_eq!(ev["pub_props"]["User-Property"], json!({"k": "v2"}));

    kernel.finish().await;
}
