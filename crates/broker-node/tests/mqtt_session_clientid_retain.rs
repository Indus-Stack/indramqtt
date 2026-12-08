//! E2E socket tests for DF-29 MQTT session lifecycle, anonymous ClientId
//! assignment, non-v5 live retain flag handling, and oversized QoS 0 retain clear.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Upper bound for one MQTT packet exchange on localhost.
const STEP: Duration = Duration::from_secs(10);
/// Upper bound for broker boot on localhost.
const BOOT: Duration = Duration::from_secs(60);
/// Quiet period confirming no unexpected PUBLISH arrives.
const QUIET: Duration = Duration::from_millis(600);
/// Management API key used only to wait on `/healthz`.
const API_KEY: &str = "df29-conformance-test-key-01";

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

fn distinct_ports() -> (u16, u16, u16, u16) {
    loop {
        let (a, b, c, d) = (
            ephemeral_port(),
            ephemeral_port(),
            ephemeral_port(),
            ephemeral_port(),
        );
        if a != b && a != c && a != d && b != c && b != d && c != d {
            return (a, b, c, d);
        }
    }
}

async fn boot_kernel(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!(
            "df29-{name}-{}-{}-{attempt}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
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
            .expect("spawn indramqtt");
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = std::time::Instant::now() + BOOT;
        loop {
            let up = tokio::time::timeout(
                Duration::from_secs(2),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(text) = res.text().await {
                    if text == "OK"
                        && tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
                            .await
                            .is_ok()
                    {
                        return Kernel {
                            child,
                            mqtt_port,
                            api_port,
                            scratch,
                            config_dir,
                        };
                    }
                }
            }
            if let Ok(Some(_)) = child.try_wait() {
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "kernel {run_tag} did not boot within {:?}",
                BOOT
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    panic!("kernel {name} failed to boot after retries");
}

async fn dial(port: u16) -> tokio::net::TcpStream {
    tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("dial mqtt listener")
}

async fn send(sock: &mut tokio::net::TcpStream, bytes: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(bytes))
        .await
        .expect("write timeout")
        .expect("write succeeds");
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut mult = 1usize;
    let mut rem = 0usize;
    loop {
        let mut b = [0u8; 1];
        sock.read_exact(&mut b).await?;
        rem += usize::from(b[0] & 0x7F) * mult;
        if b[0] & 0x80 == 0 {
            break;
        }
        mult *= 128;
    }
    let mut body = vec![0u8; rem];
    if rem > 0 {
        sock.read_exact(&mut body).await?;
    }
    Ok((head[0], body))
}

async fn recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, read_packet(sock))
        .await
        .expect("recv timeout")
        .expect("recv succeeds")
}

fn encode_varint(mut n: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
    out
}

fn decode_varint(mut bytes: &[u8]) -> Option<(usize, usize)> {
    let mut value = 0usize;
    let mut used = 0usize;
    loop {
        let byte = *bytes.first()?;
        bytes = &bytes[1..];
        used += 1;
        value += usize::from(byte & 0x7F) * 128usize.pow(used as u32 - 1);
        if byte & 0x80 == 0 {
            return Some((value, used));
        }
        if used == 4 {
            return None;
        }
    }
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u16).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn frame(head: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 4 + body.len());
    out.push(head);
    out.extend_from_slice(&encode_varint(body.len()));
    out.extend_from_slice(body);
    out
}

fn connect311(client_id: &str, clean_session: bool, keepalive: u16) -> Vec<u8> {
    let mut body = Vec::new();
    put_str(&mut body, "MQTT");
    body.push(4);
    body.push(if clean_session { 0x02 } else { 0x00 });
    body.extend_from_slice(&keepalive.to_be_bytes());
    put_str(&mut body, client_id);
    frame(0x10, &body)
}

fn connect5(client_id: &str, clean_start: bool, keepalive: u16) -> Vec<u8> {
    let mut body = Vec::new();
    put_str(&mut body, "MQTT");
    body.push(5);
    body.push(if clean_start { 0x02 } else { 0x00 });
    body.extend_from_slice(&keepalive.to_be_bytes());
    body.push(0); // property length 0
    put_str(&mut body, client_id);
    frame(0x10, &body)
}

fn subscribe311(packet_id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    put_str(&mut body, filter);
    body.push(qos);
    frame(0x82, &body)
}

fn subscribe5(packet_id: u16, filter: &str, options: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0); // property length 0
    put_str(&mut body, filter);
    body.push(options);
    frame(0x82, &body)
}

fn publish311(topic: &str, packet_id: u16, qos: u8, retain: bool, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    put_str(&mut body, topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(payload);
    frame(0x30 | (qos << 1) | u8::from(retain), &body)
}

fn parse_connack5_assigned_id(body: &[u8]) -> (bool, u8, Option<String>) {
    assert!(body.len() >= 3, "v5 CONNACK too short");
    let present = body[0] & 0x01 != 0;
    let reason = body[1];
    let (prop_len, used) = decode_varint(&body[2..]).expect("CONNACK property len");
    let mut props = &body[2 + used..][..prop_len];
    let mut assigned = None;
    while !props.is_empty() {
        let (id, used) = decode_varint(props).expect("CONNACK prop id");
        props = &props[used..];
        match id {
            0x12 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                let text = std::str::from_utf8(&props[2..2 + len])
                    .expect("assigned client id UTF-8")
                    .to_string();
                assigned = Some(text);
                props = &props[2 + len..];
            }
            0x11 | 0x27 => props = &props[4..],
            0x21 | 0x22 => props = &props[2..],
            0x1C | 0x1F => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                props = &props[2 + len..];
            }
            0x26 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            other => panic!("unexpected v5 CONNACK property 0x{other:02x}"),
        }
    }
    (present, reason, assigned)
}

fn parse_publish311(head: u8, body: &[u8]) -> (String, u8, bool, u16, Vec<u8>) {
    let qos = (head >> 1) & 0x03;
    let retain = head & 0x01 != 0;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + topic_len])
        .expect("topic UTF-8")
        .to_string();
    let mut rest = &body[2 + topic_len..];
    let packet_id = if qos > 0 {
        let id = u16::from_be_bytes([rest[0], rest[1]]);
        rest = &rest[2..];
        id
    } else {
        0
    };
    (topic, qos, retain, packet_id, rest.to_vec())
}

#[tokio::test]
async fn df29_clean_session_disconnect_then_durable_reconnect_preserves_state() {
    let kernel = boot_kernel("session-lifecycle").await;
    let cid = "df29-lifecycle-e2e";

    // 1. Connect with CleanSession=1, subscribe, then cleanly disconnect.
    let mut c1 = dial(kernel.mqtt_port).await;
    send(&mut c1, &connect311(cid, true, 60)).await;
    let (head, body) = recv(&mut c1).await;
    assert_eq!(head, 0x20);
    assert_eq!(body, vec![0x00, 0x00]);
    send(&mut c1, &subscribe311(1, "df29/clean/sub", 1)).await;
    let (head, _) = recv(&mut c1).await;
    assert_eq!(head, 0x90);
    send(&mut c1, &[0xE0, 0x00]).await;
    drop(c1);
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 2. Reconnect with CleanSession=0: must see Session Present = 0.
    let mut c2 = dial(kernel.mqtt_port).await;
    send(&mut c2, &connect311(cid, false, 60)).await;
    let (head, body) = recv(&mut c2).await;
    assert_eq!(head, 0x20);
    assert_eq!(
        body,
        vec![0x00, 0x00],
        "CleanSession=0 after CleanSession=1 disconnect must report Session Present = 0"
    );
    send(&mut c2, &subscribe311(2, "df29/durable/sub", 1)).await;
    let (head, _) = recv(&mut c2).await;
    assert_eq!(head, 0x90);
    send(&mut c2, &[0xE0, 0x00]).await;
    drop(c2);
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 3. Publish QoS 1 while durable client is offline.
    let mut pub_c = dial(kernel.mqtt_port).await;
    send(&mut pub_c, &connect311("df29-pub-offline", true, 60)).await;
    let (head, body) = recv(&mut pub_c).await;
    assert_eq!(head, 0x20);
    assert_eq!(body[1], 0x00);
    send(
        &mut pub_c,
        &publish311("df29/durable/sub", 10, 1, false, b"queued-for-durable"),
    )
    .await;
    let (head, _) = recv(&mut pub_c).await;
    assert_eq!(head, 0x40);

    // 4. Reconnect with CleanSession=0: must see Session Present = 1 and replay.
    let mut c3 = dial(kernel.mqtt_port).await;
    send(&mut c3, &connect311(cid, false, 60)).await;
    let (head, body) = recv(&mut c3).await;
    assert_eq!(head, 0x20);
    assert_eq!(
        body,
        vec![0x01, 0x00],
        "durable session must survive disconnect and report Session Present = 1"
    );
    let (head, body) = recv(&mut c3).await;
    assert_eq!(head & 0xF0, 0x30);
    let (topic, qos, _, _, payload) = parse_publish311(head, &body);
    assert_eq!(topic, "df29/durable/sub");
    assert_eq!(qos, 1);
    assert_eq!(payload, b"queued-for-durable");

    kernel.finish().await;
}

#[tokio::test]
async fn df29_concurrent_empty_client_ids_stay_connected_and_v5_assigns_id() {
    let kernel = boot_kernel("anon-clientid").await;

    // Two concurrent MQTT 3.1.1 clients with empty ClientId and CleanSession=1.
    let mut v4_a = dial(kernel.mqtt_port).await;
    send(&mut v4_a, &connect311("", true, 60)).await;
    let (head, body) = recv(&mut v4_a).await;
    assert_eq!(head, 0x20);
    assert_eq!(body, vec![0x00, 0x00]);

    let mut v4_b = dial(kernel.mqtt_port).await;
    send(&mut v4_b, &connect311("", true, 60)).await;
    let (head, body) = recv(&mut v4_b).await;
    assert_eq!(head, 0x20);
    assert_eq!(body, vec![0x00, 0x00]);

    // Both v3.1.1 clients remain connected (no 0x8E takeover) and receive independently.
    send(&mut v4_a, &subscribe311(1, "df29/anon/v4", 0)).await;
    assert_eq!(recv(&mut v4_a).await.0, 0x90);
    send(&mut v4_b, &subscribe311(2, "df29/anon/v4", 0)).await;
    assert_eq!(recv(&mut v4_b).await.0, 0x90);
    send(
        &mut v4_b,
        &publish311("df29/anon/v4", 0, 0, false, b"both-alive"),
    )
    .await;
    let (ha, ba) = recv(&mut v4_a).await;
    assert_eq!(ha & 0xF0, 0x30);
    assert_eq!(parse_publish311(ha, &ba).4, b"both-alive");
    let (hb, bb) = recv(&mut v4_b).await;
    assert_eq!(hb & 0xF0, 0x30);
    assert_eq!(parse_publish311(hb, &bb).4, b"both-alive");

    // Two concurrent MQTT 5.0 clients with empty ClientId and CleanStart=1.
    let mut v5_a = dial(kernel.mqtt_port).await;
    send(&mut v5_a, &connect5("", true, 60)).await;
    let (head, body) = recv(&mut v5_a).await;
    assert_eq!(head, 0x20);
    let (present_a, reason_a, assigned_a) = parse_connack5_assigned_id(&body);
    assert!(!present_a);
    assert_eq!(reason_a, 0);
    let id_a = assigned_a.expect("v5 CONNACK must include Assigned Client Identifier (0x12)");
    assert!(!id_a.is_empty());

    let mut v5_b = dial(kernel.mqtt_port).await;
    send(&mut v5_b, &connect5("", true, 60)).await;
    let (head, body) = recv(&mut v5_b).await;
    assert_eq!(head, 0x20);
    let (present_b, reason_b, assigned_b) = parse_connack5_assigned_id(&body);
    assert!(!present_b);
    assert_eq!(reason_b, 0);
    let id_b =
        assigned_b.expect("second v5 CONNACK must include Assigned Client Identifier (0x12)");
    assert!(!id_b.is_empty());
    assert_ne!(
        id_a, id_b,
        "concurrent anonymous clients must receive distinct IDs"
    );

    // Both v5 clients remain connected (PINGREQ -> PINGRESP).
    send(&mut v5_a, &[0xC0, 0x00]).await;
    assert_eq!(recv(&mut v5_a).await, (0xD0, Vec::new()));
    send(&mut v5_b, &[0xC0, 0x00]).await;
    assert_eq!(recv(&mut v5_b).await, (0xD0, Vec::new()));

    // A non-empty ClientId v5 CONNECT must not emit Assigned Client Identifier.
    let mut v5_named = dial(kernel.mqtt_port).await;
    send(&mut v5_named, &connect5("df29-explicit-v5", true, 60)).await;
    let (head, body) = recv(&mut v5_named).await;
    assert_eq!(head, 0x20);
    let (_, reason_named, assigned_named) = parse_connack5_assigned_id(&body);
    assert_eq!(reason_named, 0);
    assert!(
        assigned_named.is_none(),
        "explicit ClientId must not receive Assigned Client Identifier"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn df29_non_v5_live_retained_clears_retain_flag_while_new_sub_gets_retain_1() {
    let kernel = boot_kernel("retain-flag").await;
    let topic = "df29/retain/live";

    // Existing MQTT 3.1.1 subscriber.
    let mut existing_v4 = dial(kernel.mqtt_port).await;
    send(&mut existing_v4, &connect311("df29-existing-v4", true, 60)).await;
    assert_eq!(recv(&mut existing_v4).await, (0x20, vec![0x00, 0x00]));
    send(&mut existing_v4, &subscribe311(1, topic, 1)).await;
    assert_eq!(recv(&mut existing_v4).await.0, 0x90);

    // Existing MQTT 5.0 subscriber with RAP=1 (0x08 | QoS 1 = 0x09) keeps RETAIN=1.
    let mut existing_v5_rap = dial(kernel.mqtt_port).await;
    send(
        &mut existing_v5_rap,
        &connect5("df29-existing-v5-rap", true, 60),
    )
    .await;
    let (_, body) = recv(&mut existing_v5_rap).await;
    assert_eq!(parse_connack5_assigned_id(&body).1, 0);
    send(&mut existing_v5_rap, &subscribe5(2, topic, 0x09)).await;
    assert_eq!(recv(&mut existing_v5_rap).await.0, 0x90);

    // Publish retained QoS 1 message.
    let mut pub_c = dial(kernel.mqtt_port).await;
    send(&mut pub_c, &connect311("df29-ret-pub", true, 60)).await;
    assert_eq!(recv(&mut pub_c).await, (0x20, vec![0x00, 0x00]));
    send(&mut pub_c, &publish311(topic, 7, 1, true, b"retained-live")).await;
    assert_eq!(recv(&mut pub_c).await.0, 0x40);

    // Existing v3.1.1 subscriber MUST receive RETAIN=0 ([MQTT-3.3.1-9]).
    let (head, body) = recv(&mut existing_v4).await;
    assert_eq!(head & 0xF0, 0x30);
    let (got_topic, _, got_retain, _, got_payload) = parse_publish311(head, &body);
    assert_eq!(got_topic, topic);
    assert_eq!(got_payload, b"retained-live");
    assert!(
        !got_retain,
        "existing v3.1.1 subscriber must receive live retained publish with RETAIN=0"
    );

    // Existing v5 RAP=1 subscriber still receives RETAIN=1.
    let (head_v5, _) = recv(&mut existing_v5_rap).await;
    assert_eq!(head_v5 & 0xF0, 0x30);
    assert_ne!(
        head_v5 & 0x01,
        0,
        "v5 subscriber with RAP=1 must still receive live retained publish with RETAIN=1"
    );

    // New v3.1.1 subscriber MUST receive stored retained message with RETAIN=1.
    let mut late_v4 = dial(kernel.mqtt_port).await;
    send(&mut late_v4, &connect311("df29-late-v4", true, 60)).await;
    assert_eq!(recv(&mut late_v4).await, (0x20, vec![0x00, 0x00]));
    send(&mut late_v4, &subscribe311(3, topic, 1)).await;
    assert_eq!(recv(&mut late_v4).await.0, 0x90);
    let (head, body) = recv(&mut late_v4).await;
    assert_eq!(head & 0xF0, 0x30);
    let (got_topic, _, got_retain, _, got_payload) = parse_publish311(head, &body);
    assert_eq!(got_topic, topic);
    assert_eq!(got_payload, b"retained-live");
    assert!(
        got_retain,
        "new v3.1.1 subscriber must receive stored retained message with RETAIN=1"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn df29_oversized_qos0_retained_publish_clears_previous_retained_message() {
    let kernel = boot_kernel("oversize-qos0-retain").await;
    let resp = reqwest::Client::new()
        .put(format!(
            "http://127.0.0.1:{}/api/v5/mqtt/retainer",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .header("content-type", "application/json")
        .body(r#"{"max_payload_size":"10B"}"#)
        .send()
        .await
        .expect("PUT retainer config");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let topic = "df29/retain/oversize";

    // Store an initial small retained message.
    let mut pub_c = dial(kernel.mqtt_port).await;
    send(&mut pub_c, &connect311("df29-oversize-pub", true, 60)).await;
    assert_eq!(recv(&mut pub_c).await, (0x20, vec![0x00, 0x00]));
    send(&mut pub_c, &publish311(topic, 0, 0, true, b"small")).await;

    // Confirm a subscriber receives the initial retained message.
    let mut check1 = dial(kernel.mqtt_port).await;
    send(&mut check1, &connect311("df29-oversize-sub1", true, 60)).await;
    assert_eq!(recv(&mut check1).await, (0x20, vec![0x00, 0x00]));
    send(&mut check1, &subscribe311(1, topic, 0)).await;
    assert_eq!(recv(&mut check1).await.0, 0x90);
    let (head, body) = recv(&mut check1).await;
    let (_, _, retain, _, payload) = parse_publish311(head, &body);
    assert!(retain);
    assert_eq!(payload, b"small");

    // Publish an oversized QoS 0 retained message (> 10B).
    let oversized = vec![b'X'; 64];
    send(&mut pub_c, &publish311(topic, 0, 0, true, &oversized)).await;
    // Wait for the live delivery to check1 so we know the broker processed it.
    let (head, body) = recv(&mut check1).await;
    let (_, _, live_retain, _, live_payload) = parse_publish311(head, &body);
    assert!(!live_retain);
    assert_eq!(live_payload, oversized);

    // A new subscriber must receive no retained message ([MQTT-3.3.1-11]).
    let mut check2 = dial(kernel.mqtt_port).await;
    send(&mut check2, &connect311("df29-oversize-sub2", true, 60)).await;
    assert_eq!(recv(&mut check2).await, (0x20, vec![0x00, 0x00]));
    send(&mut check2, &subscribe311(2, topic, 0)).await;
    assert_eq!(recv(&mut check2).await.0, 0x90);
    let nothing = tokio::time::timeout(QUIET, read_packet(&mut check2)).await;
    assert!(
        nothing.is_err(),
        "oversized QoS 0 retained publish must clear previously retained message"
    );

    kernel.finish().await;
}
