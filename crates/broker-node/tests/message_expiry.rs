//! MQTT 5.0 Message Expiry Interval integration tests.
//!
//! Boots a kernel subprocess and speaks MQTT 5.0 over real TCP sockets to
//! verify that expired messages are dropped from offline queues, inflight
//! windows, and retained stores, and that `delivery.dropped.expired` is
//! incremented for each drop.

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(500);

const API_KEY: &str = "expiry-test-key-0001";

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
        "expiry-{name}-{}-{}",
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
             id = \"message-expiry\"\n\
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

    // Wait for the kernel to open its MQTT port. A fixed sleep is not
    // enough: the listener can open after the sleep ends.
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

fn connect5(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    session_expiry: Option<u32>,
    props: &[(u8, Vec<u8>)],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    let mut connect_flags: u8 = if clean { 0x02 } else { 0x00 };
    if session_expiry.is_some() {
        connect_flags |= 0x00; // session expiry is in properties
    }
    rest.push(connect_flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());

    // Properties
    let mut prop_bytes = Vec::new();
    if let Some(se) = session_expiry {
        prop_bytes.push(0x11); // session expiry interval
        prop_bytes.extend_from_slice(&se.to_be_bytes());
    }
    for (id, val) in props {
        prop_bytes.push(*id);
        prop_bytes.extend_from_slice(val);
    }
    rest.extend_from_slice(&rl(prop_bytes.len()));
    rest.extend_from_slice(&prop_bytes);

    rest.extend_from_slice(&mqtt_str(client_id));

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn subscribe(packet_id: u16, topic: &str, qos: u8) -> Vec<u8> {
    let mut rest = packet_id.to_be_bytes().to_vec();
    rest.extend_from_slice(&rl(0));
    rest.extend_from_slice(&mqtt_str(topic));
    rest.push(qos);
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn publish(
    dup: bool,
    qos: u8,
    retain: bool,
    packet_id: u16,
    topic: &str,
    payload: &[u8],
    expiry: Option<u32>,
) -> Vec<u8> {
    let mut flags: u8 = 0x30; // PUBLISH
    if dup {
        flags |= 0x08;
    }
    flags |= qos << 1;
    if retain {
        flags |= 0x01;
    }

    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }

    // Properties
    let mut prop_bytes = Vec::new();
    if let Some(e) = expiry {
        prop_bytes.push(0x02); // message expiry interval
        prop_bytes.extend_from_slice(&e.to_be_bytes());
        if e == 0 {
            prop_bytes.push(0x26); // user property to ensure v5 props are encoded
            prop_bytes.extend_from_slice(&mqtt_str("exp"));
            prop_bytes.extend_from_slice(&mqtt_str("0"));
        }
    }
    rest.extend_from_slice(&rl(prop_bytes.len()));
    rest.extend_from_slice(&prop_bytes);

    rest.extend_from_slice(payload);

    let mut packet = vec![flags];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn puback(packet_id: u16) -> Vec<u8> {
    vec![
        0x40,
        0x02,
        packet_id.to_be_bytes()[0],
        packet_id.to_be_bytes()[1],
    ]
}

fn pubrec(packet_id: u16) -> Vec<u8> {
    vec![
        0x50,
        0x02,
        packet_id.to_be_bytes()[0],
        packet_id.to_be_bytes()[1],
    ]
}

fn pubcomp(packet_id: u16) -> Vec<u8> {
    vec![
        0x70,
        0x02,
        packet_id.to_be_bytes()[0],
        packet_id.to_be_bytes()[1],
    ]
}

fn pubrel(packet_id: u16) -> Vec<u8> {
    vec![
        0x62,
        0x02,
        packet_id.to_be_bytes()[0],
        packet_id.to_be_bytes()[1],
    ]
}

fn disconnect() -> Vec<u8> {
    vec![0xE0, 0x00]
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

fn parse_suback(body: &[u8]) -> (u16, u8) {
    let pid = u16::from_be_bytes([body[0], body[1]]);
    // MQTT 5 SUBACK body: [pid_hi, pid_lo, props_len, code1, ...]. MQTT 3.1.1:
    // [pid_hi, pid_lo, code1, ...]. Skip the MQTT 5 properties-length byte.
    let pos = if body.len() > 3 && body[2] == 0x00 {
        3
    } else {
        2
    };
    (pid, body[pos])
}

fn parse_publish(body: &[u8]) -> (u16, String, Vec<u8>, Option<u32>) {
    let mut pos = 0;
    let topic_len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
    pos += 2;
    let topic = String::from_utf8_lossy(&body[pos..pos + topic_len]).to_string();
    pos += topic_len;
    // QoS is determined from the fixed header, not parsed here
    let _qos = 1; // we know it's QoS 1 for this test
    let packet_id = u16::from_be_bytes([body[pos], body[pos + 1]]);
    pos += 2;
    // Properties
    let prop_len = read_varint(body, &mut pos);
    let prop_end = pos + prop_len;
    let mut expiry = None;
    while pos < prop_end {
        let id = body[pos];
        pos += 1;
        match id {
            0x02 => {
                // message expiry interval (4 bytes)
                expiry = Some(u32::from_be_bytes([
                    body[pos],
                    body[pos + 1],
                    body[pos + 2],
                    body[pos + 3],
                ]));
                pos += 4;
            }
            _ => {
                // skip unknown property
            }
        }
    }
    let payload = body[pos..].to_vec();
    (packet_id, topic, payload, expiry)
}

fn read_varint(body: &[u8], pos: &mut usize) -> usize {
    let mut multiplier = 1usize;
    let mut value = 0usize;
    loop {
        let byte = body[*pos];
        *pos += 1;
        value += ((byte & 0x7F) as usize) * multiplier;
        if byte & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    value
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

fn metrics_delivery_dropped_expired(metrics: &serde_json::Value) -> u64 {
    metrics["delivery.dropped.expired"]
        .as_u64()
        .expect("delivery.dropped.expired present")
}

async fn mqtt_connect(
    mqtt_port: u16,
    client_id: &str,
    clean: bool,
    session_expiry: Option<u32>,
) -> tokio::net::TcpStream {
    let addr = format!("127.0.0.1:{mqtt_port}");
    let packet = connect5(client_id, clean, 60, session_expiry, &[]);
    // Retry the CONNECT/CONNACK handshake with a bounded deadline. The
    // broker can briefly close a fresh socket while its bind task is still
    // starting, which surfaces as an early EOF on the CONNACK read.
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

#[tokio::test]
async fn offline_queue_expiry_drops_stale_message() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    // Subscriber connects, subscribes QoS 1, disconnects with session expiry.
    let mut sub = mqtt_connect(mqtt_port, "client-sub", false, Some(3600)).await;
    let sub_packet = subscribe(1, "test/expiry", 1);
    let (cmd, body) = send_recv(&mut sub, &sub_packet).await;
    assert_eq!(cmd, 0x90, "suback cmd: {cmd:02x}");
    let (_pid, qos) = parse_suback(&body);
    assert_eq!(qos, 1, "suback qos: {qos}");

    // Disconnect the subscriber (goes offline). The broker closes the
    // socket after DISCONNECT, so do not read a response.
    send_only(&mut sub, &disconnect()).await;
    drop(sub);

    // Publisher connects and publishes two messages.
    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub", true, None).await;

    // Message 1: 1 second expiry, payload "expired-payload".
    let p1 = publish(
        false,
        1,
        false,
        10,
        "test/expiry",
        b"expired-payload",
        Some(1),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p1).await;
    assert_eq!(cmd, 0x40, "puback for msg1: {cmd:02x}");

    // Message 2: 10 seconds expiry, payload "valid-payload".
    let p2 = publish(
        false,
        1,
        false,
        11,
        "test/expiry",
        b"valid-payload",
        Some(10),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p2).await;
    assert_eq!(cmd, 0x40, "puback for msg2: {cmd:02x}");

    drop(pub_sock);

    // Wait long enough for message 1 to expire (1s) but not message 2 (10s).
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Get baseline metrics.
    let metrics_before = get_metrics(api_port).await;
    let expired_before = metrics_delivery_dropped_expired(&metrics_before);

    // Subscriber reconnects with clean session false.
    let mut sub2 = mqtt_connect(mqtt_port, "client-sub", false, Some(3600)).await;

    // Should receive only message 2 (valid-payload).
    let (cmd, body) = read_packet(&mut sub2).await;
    assert_eq!(cmd, 0x32, "publish cmd: {cmd:02x}");
    let (_pid, topic, payload, expiry) = parse_publish(&body);
    assert_eq!(topic, "test/expiry");
    assert_eq!(payload, b"valid-payload");
    // Expiry should be <= 8 seconds (10 - 2 elapsed).
    assert!(expiry.is_some_and(|e| e <= 8), "expiry: {expiry:?}");
    let puback_packet = puback(packet_id_from_publish(&body));
    send_only(&mut sub2, &puback_packet).await;

    // Should NOT receive message 1 (expired-payload).
    // Wait quietly: no more publish packets should arrive.
    let result = tokio::time::timeout(QUIET, read_packet(&mut sub2)).await;
    assert!(result.is_err(), "expired message should not be delivered");

    send_only(&mut sub2, &disconnect()).await;

    // Verify metrics.
    let metrics_after = get_metrics(api_port).await;
    let expired_after = metrics_delivery_dropped_expired(&metrics_after);
    assert_eq!(
        expired_after,
        expired_before + 1,
        "delivery.dropped.expired should increase by 1"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn retained_message_expiry_drops_stale() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    let metrics_before = get_metrics(api_port).await;
    let expired_before = metrics_delivery_dropped_expired(&metrics_before);

    // Publisher connects and publishes a retained message with 1 second expiry.
    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub2", true, None).await;

    let p = publish(
        false,
        1,
        true,
        20,
        "test/retained/expiry",
        b"retained-expired",
        Some(1),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x40, "puback for retained: {cmd:02x}");

    drop(pub_sock);

    // Wait for the retained message to expire.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // New subscriber subscribes - should receive no retained message.
    let mut sub = mqtt_connect(mqtt_port, "client-sub2", true, None).await;
    let sub_packet = subscribe(2, "test/retained/expiry", 1);
    let (cmd, body) = send_recv(&mut sub, &sub_packet).await;
    assert_eq!(cmd, 0x90, "suback cmd: {cmd:02x}");
    let (_pid, qos) = parse_suback(&body);
    assert_eq!(qos, 1, "suback qos: {qos}");

    // Wait quietly: no retained publish should arrive.
    let result = tokio::time::timeout(QUIET, read_packet(&mut sub)).await;
    assert!(
        result.is_err(),
        "expired retained message should not be delivered"
    );

    send_only(&mut sub, &disconnect()).await;

    // Verify metrics: delivery.dropped.expired should increase by 1.
    let metrics_after = get_metrics(api_port).await;
    let expired_after = metrics_delivery_dropped_expired(&metrics_after);
    assert_eq!(
        expired_after,
        expired_before + 1,
        "delivery.dropped.expired should increase by 1"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn inflight_message_expiry_drops_stale() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    // Subscriber connects with clean session false, subscribes QoS 1.
    let mut sub = mqtt_connect(mqtt_port, "client-sub3", false, Some(3600)).await;
    let sub_packet = subscribe(1, "test/inflight/expiry", 1);
    let (cmd, body) = send_recv(&mut sub, &sub_packet).await;
    assert_eq!(cmd, 0x90, "suback cmd: {cmd:02x}");
    let (_pid, qos) = parse_suback(&body);
    assert_eq!(qos, 1, "suback qos: {qos}");

    // Publisher connects and publishes a QoS 1 message with 1 second expiry.
    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub3", true, None).await;
    let p = publish(
        false,
        1,
        false,
        30,
        "test/inflight/expiry",
        b"inflight-expired",
        Some(1),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x40, "puback for pub: {cmd:02x}");
    drop(pub_sock);

    // Subscriber receives the message, but does not send PUBACK so it stays inflight.
    let (cmd, body) = read_packet(&mut sub).await;
    assert_eq!(cmd, 0x32, "publish cmd: {cmd:02x}");
    let (_pid, topic, payload, _expiry) = parse_publish(&body);
    assert_eq!(topic, "test/inflight/expiry");
    assert_eq!(payload, b"inflight-expired");

    // Disconnect without acknowledging.
    send_only(&mut sub, &disconnect()).await;
    drop(sub);

    // Wait for the inflight message to expire.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Get metrics before reconnect.
    let metrics_before = get_metrics(api_port).await;
    let expired_before = metrics_delivery_dropped_expired(&metrics_before);

    // Reconnect subscriber with clean session false.
    let mut sub2 = mqtt_connect(mqtt_port, "client-sub3", false, Some(3600)).await;

    // The expired inflight message must not be retransmitted.
    let result = tokio::time::timeout(QUIET, read_packet(&mut sub2)).await;
    assert!(
        result.is_err(),
        "expired inflight message should not be retransmitted"
    );

    send_only(&mut sub2, &disconnect()).await;

    // Verify delivery.dropped.expired counter increased by 1.
    let metrics_after = get_metrics(api_port).await;
    let expired_after = metrics_delivery_dropped_expired(&metrics_after);
    assert_eq!(
        expired_after,
        expired_before + 1,
        "delivery.dropped.expired should increase by 1"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn live_inflight_message_expiry_drops_stale() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let api_port = kernel.api_port;

    // Subscriber connects and subscribes QoS 1.
    let mut sub = mqtt_connect(mqtt_port, "client-sub4", true, None).await;
    let sub_packet = subscribe(1, "test/live/expiry", 1);
    let (cmd, body) = send_recv(&mut sub, &sub_packet).await;
    assert_eq!(cmd, 0x90, "suback cmd: {cmd:02x}");
    let (_pid, qos) = parse_suback(&body);
    assert_eq!(qos, 1, "suback qos: {qos}");

    // Publisher connects.
    let mut pub_sock = mqtt_connect(mqtt_port, "client-pub4", true, None).await;

    // Baseline metrics before live publish.
    let metrics_before = get_metrics(api_port).await;
    let expired_before = metrics_delivery_dropped_expired(&metrics_before);

    // Publish message with Message Expiry Interval 0 (expired immediately).
    let p_expired = publish(
        false,
        1,
        false,
        40,
        "test/live/expiry",
        b"live-expired",
        Some(0),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p_expired).await;
    assert_eq!(cmd, 0x40, "puback for live expired: {cmd:02x}");

    // The subscriber must NOT receive the expired message on the live socket.
    let result = tokio::time::timeout(QUIET, read_packet(&mut sub)).await;
    assert!(
        result.is_err(),
        "live expired message should not be delivered"
    );

    // Publish valid message with Message Expiry Interval 10.
    let p_valid = publish(
        false,
        1,
        false,
        41,
        "test/live/expiry",
        b"live-valid",
        Some(10),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p_valid).await;
    assert_eq!(cmd, 0x40, "puback for live valid: {cmd:02x}");

    // The subscriber MUST receive the valid message live on the socket.
    let (cmd, body) = read_packet(&mut sub).await;
    assert_eq!(cmd, 0x32, "publish cmd: {cmd:02x}");
    let (_pid, topic, payload, expiry) = parse_publish(&body);
    assert_eq!(topic, "test/live/expiry");
    assert_eq!(payload, b"live-valid");
    assert!(expiry.is_some_and(|e| e <= 10), "expiry: {expiry:?}");

    // Acknowledge the valid message.
    let puback_packet = puback(packet_id_from_publish(&body));
    send_only(&mut sub, &puback_packet).await;

    send_only(&mut sub, &disconnect()).await;
    drop(pub_sock);

    // Verify delivery.dropped.expired counter increased by 1.
    let metrics_after = get_metrics(api_port).await;
    let expired_after = metrics_delivery_dropped_expired(&metrics_after);
    assert_eq!(
        expired_after,
        expired_before + 1,
        "delivery.dropped.expired should increase by 1"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn qos2_retransmit_dup_decrements_expiry() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let _api_port = kernel.api_port;

    // Subscriber connects with clean=false, subscribes QoS 2.
    let mut sub = mqtt_connect(mqtt_port, "client-qos2-sub", false, Some(3600)).await;
    let sub_packet = subscribe(1, "test/qos2/expiry", 2);
    let (cmd, body) = send_recv(&mut sub, &sub_packet).await;
    assert_eq!(cmd, 0x90, "suback cmd: {cmd:02x}");
    let (_pid, qos) = parse_suback(&body);
    assert_eq!(qos, 2, "suback qos: {qos}");

    // Publisher connects and publishes QoS 2 with MEI=30.
    let mut pub_sock = mqtt_connect(mqtt_port, "client-qos2-pub", true, None).await;
    let p = publish(
        false,
        2,
        false,
        50,
        "test/qos2/expiry",
        b"qos2-expiry-payload",
        Some(30),
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x50, "pubrec for qos2: {cmd:02x}");

    // Complete publisher QoS 2 handshake so broker delivers to subscriber.
    let (cmd, _body) = send_recv(&mut pub_sock, &pubrel(50)).await;
    assert_eq!(cmd, 0x70, "pubcomp for qos2: {cmd:02x}");
    drop(pub_sock);

    // Subscriber receives the initial PUBLISH (QoS 2, DUP=0, MEI=30).
    let (cmd, body) = read_packet(&mut sub).await;
    assert_eq!(cmd, 0x34, "initial publish cmd: {cmd:02x}");
    let (_pid, topic, payload, expiry) = parse_publish(&body);
    assert_eq!(topic, "test/qos2/expiry");
    assert_eq!(payload, b"qos2-expiry-payload");
    assert_eq!(expiry, Some(30), "initial expiry: {expiry:?}");

    // Withhold PUBREC and disconnect.
    send_only(&mut sub, &disconnect()).await;
    drop(sub);

    // Wait long enough for the expiry to decrement.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Reconnect with the same client_id (clean=false).
    let mut sub2 = mqtt_connect(mqtt_port, "client-qos2-sub", false, Some(3600)).await;

    // The broker should retransmit with DUP=1 and decremented MEI.
    let (cmd, body) = read_packet(&mut sub2).await;
    assert_eq!(cmd, 0x3C, "retransmit publish cmd: {cmd:02x}");
    let (_pid, topic, payload, expiry) = parse_publish(&body);
    assert_eq!(topic, "test/qos2/expiry");
    assert_eq!(payload, b"qos2-expiry-payload");
    assert!(
        expiry.is_some_and(|e| e < 30),
        "retransmitted expiry should be < 30, got {expiry:?}"
    );

    // Complete the QoS 2 flow: PUBREC, read PUBREL, send PUBCOMP.
    let pid = packet_id_from_publish(&body);
    send_only(&mut sub2, &pubrec(pid)).await;
    let (cmd, _body) = read_packet(&mut sub2).await;
    assert_eq!(cmd, 0x62, "pubrel cmd: {cmd:02x}");
    send_only(&mut sub2, &pubcomp(pid)).await;

    send_only(&mut sub2, &disconnect()).await;
    kernel.finish().await;
}

#[tokio::test]
async fn omitted_mei_is_forwarded_absent() {
    let kernel = boot().await;
    let mqtt_port = kernel.mqtt_port;
    let _api_port = kernel.api_port;

    // Subscriber connects and subscribes.
    let mut sub = mqtt_connect(mqtt_port, "client-noex-sub", true, None).await;
    let sub_packet = subscribe(1, "test/noexpiry", 1);
    let (cmd, body) = send_recv(&mut sub, &sub_packet).await;
    assert_eq!(cmd, 0x90, "suback cmd: {cmd:02x}");
    let (_pid, qos) = parse_suback(&body);
    assert_eq!(qos, 1, "suback qos: {qos}");

    // Publisher connects and publishes with no Message Expiry Interval.
    let mut pub_sock = mqtt_connect(mqtt_port, "client-noex-pub", true, None).await;
    let p = publish(
        false,
        1,
        false,
        60,
        "test/noexpiry",
        b"no-expiry-payload",
        None,
    );
    let (cmd, _body) = send_recv(&mut pub_sock, &p).await;
    assert_eq!(cmd, 0x40, "puback for no-expiry: {cmd:02x}");

    // Subscriber receives the forwarded PUBLISH with no MEI property.
    let (cmd, body) = read_packet(&mut sub).await;
    assert_eq!(cmd, 0x32, "publish cmd: {cmd:02x}");
    let (_pid, topic, payload, expiry) = parse_publish(&body);
    assert_eq!(topic, "test/noexpiry");
    assert_eq!(payload, b"no-expiry-payload");
    assert!(
        expiry.is_none(),
        "forwarded expiry should be None, got {expiry:?}"
    );

    let puback_packet = puback(packet_id_from_publish(&body));
    send_only(&mut sub, &puback_packet).await;

    send_only(&mut sub, &disconnect()).await;
    drop(pub_sock);
    kernel.finish().await;
}

fn packet_id_from_publish(body: &[u8]) -> u16 {
    let mut pos = 0;
    let topic_len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
    pos += 2 + topic_len;
    u16::from_be_bytes([body[pos], body[pos + 1]])
}
