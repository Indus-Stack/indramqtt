//! Real-broker MQTT 5 TCP socket regression tests for per-queued-message
//! shared-group tracking (Behaviour 4, DF-37).
//!
//! Two scenarios:
//! 1. Mixed-queue sequential subscription-switching: ordinary, $share/g1
//!    and $share/g2 queued deliveries on the same topic never redispatch
//!    to the wrong group on disconnect.
//! 2. Inflight-promotion: a queued $share/g1/t message promoted to inflight
//!    by replay_queued_offline_locked is recorded via record_shared_inflight
//!    and redispatched to the g1 peer (not g2 or ordinary) if client A
//!    disconnects before ACKing it.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(15);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "df37-shared-mqueue-socket-key-0001";

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
}

impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

fn kernel_binary() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return PathBuf::from(built);
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR") {
        let p = PathBuf::from(target).join("debug/indramqtt");
        if p.is_file() {
            return p;
        }
    }
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
        manifest.join("../../../target/debug/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

fn ephemeral_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("tcp probe binds")
        .local_addr()
        .expect("tcp addr")
        .port()
}

async fn boot_kernel(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let tag = format!("{name}-{attempt}");
        let scratch = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");

        let bl_port = ephemeral_tcp_port();
        let mqtt_port = ephemeral_tcp_port();
        let api_port = ephemeral_tcp_port();

        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"df37-smq-{tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
                 \n\
                 [listeners.tcp]\n\
                 bind = \"127.0.0.1:{mqtt_port}\"\n\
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
                 bind = \"127.0.0.1:{api_port}\"\n\
                 \n\
                 [logging]\n\
                 level = \"warn\"\n\
                 \n\
                 [auth]\n\
                 allow_anonymous = true\n",
                scratch.display()
            ),
        )
        .expect("write indra.toml");

        let mut cmd = tokio::process::Command::new(kernel_binary());
        cmd.arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());

        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&config_dir);
                let _ = std::fs::remove_dir_all(&scratch);
                panic!("failed to spawn kernel: {e}");
            }
        };

        let mut kernel = Kernel {
            child,
            mqtt_port,
            scratch,
            config_dir,
        };

        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = tokio::time::Instant::now() + BOOT_TIMEOUT;
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(_status)) = kernel.child.try_wait() {
                break;
            }
            let up = tokio::time::timeout(
                Duration::from_millis(500),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(text) = res.text().await {
                    if text.trim() == "OK"
                        && tokio::net::TcpStream::connect(SocketAddr::from((
                            [127, 0, 0, 1],
                            mqtt_port,
                        )))
                        .await
                        .is_ok()
                    {
                        return kernel;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    panic!("kernel failed to boot within timeout after 3 attempts");
}

fn encode_remaining_len(mut len: usize) -> Vec<u8> {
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

fn encode_connect_v5(client_id: &str, receive_maximum: u16) -> Vec<u8> {
    let mut props = Vec::new();
    // Receive Maximum (property 0x21), 2 bytes
    props.push(0x21);
    props.extend_from_slice(&receive_maximum.to_be_bytes());
    // Session Expiry Interval (property 0x11), 4 bytes
    props.push(0x11);
    props.extend_from_slice(&3600u32.to_be_bytes());

    let mut body = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, // MQTT 5.0
        0x00, // Clean Start = 0
        0x00, 0x3C, // Keep Alive = 60s
    ];
    body.extend_from_slice(&encode_remaining_len(props.len()));
    body.extend_from_slice(&props);
    body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());
    let mut packet = vec![0x10];
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

fn encode_subscribe_v5(packet_id: u16, topic_filter: &str, qos: u8) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    // Subscription properties length = 0
    body.push(0x00);
    body.extend_from_slice(&(topic_filter.len() as u16).to_be_bytes());
    body.extend_from_slice(topic_filter.as_bytes());
    body.push(qos); // QoS + NoLocal + RetainAsPublished + RetainHandling
    let mut packet = vec![0x82]; // SUBSCRIBE, QoS 1
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

fn encode_unsubscribe_v5(packet_id: u16, topic_filter: &str) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    body.push(0x00); // properties length = 0
    body.extend_from_slice(&(topic_filter.len() as u16).to_be_bytes());
    body.extend_from_slice(topic_filter.as_bytes());
    let mut packet = vec![0xA2]; // UNSUBSCRIBE, QoS 1
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

fn encode_publish_qos1_v5(topic: &str, packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = (topic.len() as u16).to_be_bytes().to_vec();
    body.extend_from_slice(topic.as_bytes());
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0x00); // Properties length = 0
    body.extend_from_slice(payload);
    let mut packet = vec![0x32]; // PUBLISH, QoS 1
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

fn encode_puback(packet_id: u16, reason: u8) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    body.push(reason); // reason code
    body.push(0x00); // properties length = 0
    let mut packet = vec![0x40]; // PUBACK, QoS 1
    packet.extend_from_slice(&encode_remaining_len(body.len()));
    packet.extend_from_slice(&body);
    packet
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head)
        .await
        .expect("read packet header");
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte)
            .await
            .expect("read remaining len");
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await.expect("read packet body");
    (head[0], body)
}

async fn read_exact_packet(
    sock: &mut tokio::net::TcpStream,
    expected_head: u8,
    timeout: Duration,
) -> Vec<u8> {
    let (head, body) = tokio::time::timeout(timeout, read_packet(sock))
        .await
        .expect("packet in time");
    assert_eq!(
        head, expected_head,
        "expected packet head 0x{:02x}",
        expected_head
    );
    body
}

async fn read_publish_qos1(sock: &mut tokio::net::TcpStream, timeout: Duration) -> Vec<u8> {
    let (head, body) = tokio::time::timeout(timeout, read_packet(sock))
        .await
        .expect("publish packet in time");
    assert_eq!(
        head & 0xF6,
        0x32,
        "expected QoS 1 PUBLISH packet head, got 0x{:02x}",
        head
    );
    body
}

fn publish_packet_id(body: &[u8]) -> u16 {
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    u16::from_be_bytes([body[2 + topic_len], body[3 + topic_len]])
}

#[tokio::test]
async fn mixed_queue_sequential_subscription_switching() {
    let kernel = boot_kernel("mixed-queue-switch").await;
    let mqtt_port = kernel.mqtt_port;

    // Client A: durable, Receive Maximum = 1, Clean Start = false.
    let mut a = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client A connects");
    a.write_all(&encode_connect_v5("client-a", 1))
        .await
        .expect("client A sends CONNECT");
    read_exact_packet(&mut a, 0x20, STEP_TIMEOUT).await; // CONNACK

    // (a) Subscribe to ordinary t (QoS 1).
    a.write_all(&encode_subscribe_v5(1, "t", 1))
        .await
        .expect("client A subscribes to t");
    read_exact_packet(&mut a, 0x90, STEP_TIMEOUT).await; // SUBACK

    // Separate publisher so PUBACKs do not interleave with client A's deliveries.
    let mut publisher = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("publisher connects");
    publisher
        .write_all(&encode_connect_v5("publisher-1", 10))
        .await
        .expect("publisher sends CONNECT");
    read_exact_packet(&mut publisher, 0x20, STEP_TIMEOUT).await; // CONNACK

    // Publish 2 QoS 1 messages to t without client A ACKing.
    publisher
        .write_all(&encode_publish_qos1_v5("t", 101, b"ordinary-1"))
        .await
        .expect("publish ordinary-1");
    read_exact_packet(&mut publisher, 0x40, STEP_TIMEOUT).await; // PUBACK for pid 101
    let a_ord1 = read_publish_qos1(&mut a, STEP_TIMEOUT).await;
    assert!(
        a_ord1.ends_with(b"ordinary-1"),
        "client A receives ordinary-1"
    );

    publisher
        .write_all(&encode_publish_qos1_v5("t", 102, b"ordinary-2"))
        .await
        .expect("publish ordinary-2");
    read_exact_packet(&mut publisher, 0x40, STEP_TIMEOUT).await; // PUBACK for pid 102

    // (b) Switch A to $share/g1/t.
    a.write_all(&encode_unsubscribe_v5(2, "t"))
        .await
        .expect("client A unsubscribes from t");
    read_exact_packet(&mut a, 0xB0, STEP_TIMEOUT).await; // UNSUBACK
    a.write_all(&encode_subscribe_v5(3, "$share/g1/t", 1))
        .await
        .expect("client A subscribes to $share/g1/t");
    read_exact_packet(&mut a, 0x90, STEP_TIMEOUT).await; // SUBACK

    // Publish g1 QoS 1 to t (queues with shared_group: Some("g1")).
    publisher
        .write_all(&encode_publish_qos1_v5("t", 103, b"g1-msg"))
        .await
        .expect("publish g1-msg");
    read_exact_packet(&mut publisher, 0x40, STEP_TIMEOUT).await; // PUBACK for pid 103

    // (c) Switch A to $share/g2/t.
    a.write_all(&encode_unsubscribe_v5(4, "$share/g1/t"))
        .await
        .expect("client A unsubscribes from $share/g1/t");
    read_exact_packet(&mut a, 0xB0, STEP_TIMEOUT).await; // UNSUBACK
    a.write_all(&encode_subscribe_v5(5, "$share/g2/t", 1))
        .await
        .expect("client A subscribes to $share/g2/t");
    read_exact_packet(&mut a, 0x90, STEP_TIMEOUT).await; // SUBACK

    // Publish g2 QoS 1 to t (queues with shared_group: Some("g2")).
    publisher
        .write_all(&encode_publish_qos1_v5("t", 104, b"g2-msg"))
        .await
        .expect("publish g2-msg");
    read_exact_packet(&mut publisher, 0x40, STEP_TIMEOUT).await; // PUBACK for pid 104

    // Connect g1 and g2 peers.
    let mut g1_peer = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("g1 peer connects");
    g1_peer
        .write_all(&encode_connect_v5("g1-peer", 10))
        .await
        .expect("g1 peer sends CONNECT");
    read_exact_packet(&mut g1_peer, 0x20, STEP_TIMEOUT).await; // CONNACK
    g1_peer
        .write_all(&encode_subscribe_v5(10, "$share/g1/t", 1))
        .await
        .expect("g1 peer subscribes to $share/g1/t");
    read_exact_packet(&mut g1_peer, 0x90, STEP_TIMEOUT).await; // SUBACK

    let mut g2_peer = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("g2 peer connects");
    g2_peer
        .write_all(&encode_connect_v5("g2-peer", 10))
        .await
        .expect("g2 peer sends CONNECT");
    read_exact_packet(&mut g2_peer, 0x20, STEP_TIMEOUT).await; // CONNACK
    g2_peer
        .write_all(&encode_subscribe_v5(20, "$share/g2/t", 1))
        .await
        .expect("g2 peer subscribes to $share/g2/t");
    read_exact_packet(&mut g2_peer, 0x90, STEP_TIMEOUT).await; // SUBACK

    // Disconnect A.
    drop(a);

    // g1 peer receives only g1, g2 peer receives only g2.
    let g1_publish = read_publish_qos1(&mut g1_peer, STEP_TIMEOUT).await;
    assert!(g1_publish.ends_with(b"g1-msg"), "g1 peer receives g1-msg");

    let g2_publish = read_publish_qos1(&mut g2_peer, STEP_TIMEOUT).await;
    assert!(g2_publish.ends_with(b"g2-msg"), "g2 peer receives g2-msg");

    // ACK the published messages so the peers can send more if queued.
    let g1_pid = publish_packet_id(&g1_publish);
    g1_peer
        .write_all(&encode_puback(g1_pid, 0x00))
        .await
        .expect("g1 peer sends PUBACK");
    let g2_pid = publish_packet_id(&g2_publish);
    g2_peer
        .write_all(&encode_puback(g2_pid, 0x00))
        .await
        .expect("g2 peer sends PUBACK");

    // No more messages for either peer (each group had exactly one queued
    // message). Verify by checking the socket does not deliver a second
    // message within a short window.
    let mut buf = [0u8; 1];
    let r1 = tokio::time::timeout(Duration::from_millis(300), g1_peer.read(&mut buf)).await;
    assert!(r1.is_err(), "g1 peer must not receive a second message");
    let r2 = tokio::time::timeout(Duration::from_millis(300), g2_peer.read(&mut buf)).await;
    assert!(r2.is_err(), "g2 peer must not receive a second message");

    // Reconnect A: ordinary deliveries remain for A.
    let mut a2 = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client A reconnects");
    a2.write_all(&encode_connect_v5("client-a", 1))
        .await
        .expect("client A sends CONNECT");
    read_exact_packet(&mut a2, 0x20, STEP_TIMEOUT).await; // CONNACK
    let ord1_re = read_publish_qos1(&mut a2, STEP_TIMEOUT).await;
    assert!(
        ord1_re.ends_with(b"ordinary-1"),
        "client A receives ordinary-1 on reconnect"
    );
    a2.write_all(&encode_puback(publish_packet_id(&ord1_re), 0x00))
        .await
        .expect("client A ACKs ordinary-1");
    let ord2_re = read_publish_qos1(&mut a2, STEP_TIMEOUT).await;
    assert!(
        ord2_re.ends_with(b"ordinary-2"),
        "client A receives ordinary-2 on reconnect"
    );
}

#[tokio::test]
async fn inflight_promotion_record_shared_inflight() {
    let kernel = boot_kernel("inflight-promotion").await;
    let mqtt_port = kernel.mqtt_port;

    // Client A: durable, Receive Maximum = 1, Clean Start = false.
    let mut a = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("client A connects");
    a.write_all(&encode_connect_v5("client-a", 1))
        .await
        .expect("client A sends CONNECT");
    read_exact_packet(&mut a, 0x20, STEP_TIMEOUT).await; // CONNACK

    // Subscribe to $share/g1/t (QoS 1).
    a.write_all(&encode_subscribe_v5(1, "$share/g1/t", 1))
        .await
        .expect("client A subscribes to $share/g1/t");
    read_exact_packet(&mut a, 0x90, STEP_TIMEOUT).await; // SUBACK

    // Separate publisher so PUBACKs do not interleave with client A's deliveries.
    let mut publisher = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("publisher connects");
    publisher
        .write_all(&encode_connect_v5("publisher-2", 10))
        .await
        .expect("publisher sends CONNECT");
    read_exact_packet(&mut publisher, 0x20, STEP_TIMEOUT).await; // CONNACK

    // Publish first message (fills A's Receive Maximum = 1 inflight window).
    publisher
        .write_all(&encode_publish_qos1_v5("t", 201, b"ordinary-first"))
        .await
        .expect("publish ordinary-first");
    read_exact_packet(&mut publisher, 0x40, STEP_TIMEOUT).await; // PUBACK for pid 201
    let first_delivery = read_publish_qos1(&mut a, STEP_TIMEOUT).await;
    assert!(
        first_delivery.ends_with(b"ordinary-first"),
        "client A receives ordinary-first"
    );

    // Publish $share/g1/t message — queued behind Receive Maximum = 1.
    publisher
        .write_all(&encode_publish_qos1_v5("t", 202, b"shared-g1"))
        .await
        .expect("publish shared-g1");
    read_exact_packet(&mut publisher, 0x40, STEP_TIMEOUT).await; // PUBACK for pid 202

    // ACK the first inflight message so replay_queued_offline_locked
    // promotes the $share/g1/t message to inflight.
    a.write_all(&encode_puback(publish_packet_id(&first_delivery), 0x00))
        .await
        .expect("client A ACKs ordinary-first");
    let promoted = read_publish_qos1(&mut a, STEP_TIMEOUT).await;
    assert!(
        promoted.ends_with(b"shared-g1"),
        "client A receives promoted shared-g1"
    );

    // Connect g1 and g2 peers before disconnecting A.
    let mut g1_peer = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("g1 peer connects");
    g1_peer
        .write_all(&encode_connect_v5("g1-peer", 10))
        .await
        .expect("g1 peer sends CONNECT");
    read_exact_packet(&mut g1_peer, 0x20, STEP_TIMEOUT).await; // CONNACK
    g1_peer
        .write_all(&encode_subscribe_v5(30, "$share/g1/t", 1))
        .await
        .expect("g1 peer subscribes to $share/g1/t");
    read_exact_packet(&mut g1_peer, 0x90, STEP_TIMEOUT).await; // SUBACK

    let mut g2_peer = tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
        .await
        .expect("g2 peer connects");
    g2_peer
        .write_all(&encode_connect_v5("g2-peer", 10))
        .await
        .expect("g2 peer sends CONNECT");
    read_exact_packet(&mut g2_peer, 0x20, STEP_TIMEOUT).await; // CONNACK
    g2_peer
        .write_all(&encode_subscribe_v5(40, "$share/g2/t", 1))
        .await
        .expect("g2 peer subscribes to $share/g2/t");
    read_exact_packet(&mut g2_peer, 0x90, STEP_TIMEOUT).await; // SUBACK

    // Disconnect A before ACKing the promoted $share/g1/t message.
    drop(a);

    // The g1 peer receives the promoted message (shared_group ownership
    // survived via record_shared_inflight).
    let g1_publish = read_publish_qos1(&mut g1_peer, STEP_TIMEOUT).await;
    assert!(
        g1_publish.ends_with(b"shared-g1"),
        "g1 peer receives shared-g1"
    );

    let g1_pid = publish_packet_id(&g1_publish);
    g1_peer
        .write_all(&encode_puback(g1_pid, 0x00))
        .await
        .expect("g1 peer sends PUBACK");

    // g2 peer must not receive the g1 message.
    let mut buf = [0u8; 1];
    let r = tokio::time::timeout(Duration::from_millis(300), g2_peer.read(&mut buf)).await;
    assert!(r.is_err(), "g2 peer must not receive g1 message");
}
