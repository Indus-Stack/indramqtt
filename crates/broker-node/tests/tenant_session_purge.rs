//! Real-socket integration tests proving that deleting a tenant namespace
//! removes all of its session state (connected and disconnected), including
//! subscriptions, queued messages, delayed messages, delayed wills, and
//! on-disk persistence, while leaving other tenants intact.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const STEP_TIMEOUT: Duration = Duration::from_secs(10);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "tenant-session-purge-test-key-01";

fn broker_toml(mqtt_port: u16, api_port: u16) -> String {
    format!(
        "[node]\n\
         id = \"purge-test\"\n\
         data_dir = \"{{DATA_DIR}}\"\n\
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
         [auth]\n\
         allow_anonymous = true\n\
         \n\
         [[tenants.rules]]\n\
         attribute = \"tenant\"\n\
         expression = \"${{username}}\"\n"
    )
}

struct Kernel {
    broker: common::TestBroker,
    mqtt_port: u16,
    api_port: u16,
}

impl Drop for Kernel {
    fn drop(&mut self) {
        self.broker.stop();
    }
}

impl Kernel {
    fn start() -> Self {
        let broker = common::BrokerBuilder::new()
            .config_toml(broker_toml(0, 0))
            .allow_anonymous()
            .api_key(API_KEY)
            .boot_timeout(BOOT_TIMEOUT)
            .start();
        let mqtt_port = broker.mqtt_port();
        let api_port = broker.api_port();
        Self {
            broker,
            mqtt_port,
            api_port,
        }
    }

    async fn stop_and_restart_orderly(&mut self) {
        let toml = broker_toml(self.mqtt_port, self.api_port);
        self.broker.restart_with_toml(&toml);
    }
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

fn build_packet(first_byte: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first_byte];
    encode_remaining_len(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

async fn read_remaining_len(sock: &mut TcpStream) -> usize {
    let mut mult = 1usize;
    let mut value = 0usize;
    loop {
        let mut b = [0u8; 1];
        sock.read_exact(&mut b).await.expect("remaining len byte");
        value += usize::from(b[0] & 0x7F) * mult;
        if (b[0] & 0x80) == 0 {
            return value;
        }
        mult *= 128;
        assert!(mult <= 128 * 128 * 128 * 128, "malformed remaining length");
    }
}

async fn read_packet(sock: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut first = [0u8; 1];
    sock.read_exact(&mut first).await.expect("packet header");
    let len = read_remaining_len(sock).await;
    let mut body = vec![0u8; len];
    if len > 0 {
        sock.read_exact(&mut body).await.expect("packet body");
    }
    (first[0], body)
}

async fn connect_v5(
    port: u16,
    client_id: &str,
    username: &str,
    clean_start: bool,
    session_expiry: u32,
    will: Option<(&str, &[u8], u32)>,
) -> (TcpStream, bool) {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let mut sock = tokio::time::timeout(STEP_TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("connect timeout")
        .expect("connect");

    let mut body = Vec::new();
    push_utf8(&mut body, "MQTT");
    body.push(5); // MQTT 5.0
    let mut flags = 0x80u8; // username flag
    if clean_start {
        flags |= 0x02;
    }
    if will.is_some() {
        flags |= 0x04; // will flag (QoS 0, retain=false)
    }
    body.push(flags);
    body.extend_from_slice(&60u16.to_be_bytes()); // keepalive
                                                  // CONNECT properties: Session Expiry Interval (0x11)
    let props = [0x11u8]
        .into_iter()
        .chain(session_expiry.to_be_bytes())
        .collect::<Vec<u8>>();
    encode_remaining_len(props.len(), &mut body);
    body.extend_from_slice(&props);

    push_utf8(&mut body, client_id);
    if let Some((will_topic, will_payload, will_delay)) = will {
        // Will properties: Will Delay Interval (0x18)
        let wprops = [0x18u8]
            .into_iter()
            .chain(will_delay.to_be_bytes())
            .collect::<Vec<u8>>();
        encode_remaining_len(wprops.len(), &mut body);
        body.extend_from_slice(&wprops);
        push_utf8(&mut body, will_topic);
        body.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
        body.extend_from_slice(will_payload);
    }
    push_utf8(&mut body, username);

    sock.write_all(&build_packet(0x10, &body))
        .await
        .expect("write CONNECT");
    let (first, resp) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut sock))
        .await
        .expect("CONNACK timeout");
    assert_eq!(first, 0x20, "expected CONNACK");
    assert!(resp.len() >= 2, "short CONNACK: {resp:?}");
    let session_present = (resp[0] & 0x01) != 0;
    let reason = resp[1];
    assert_eq!(reason, 0x00, "expected CONNACK success, got {reason:#x}");
    (sock, session_present)
}

async fn subscribe_v5(sock: &mut TcpStream, packet_id: u16, filter: &str, qos: u8) {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0); // empty properties
    push_utf8(&mut body, filter);
    body.push(qos);
    sock.write_all(&build_packet(0x82, &body))
        .await
        .expect("write SUBSCRIBE");
    let (first, _resp) = tokio::time::timeout(STEP_TIMEOUT, read_packet(sock))
        .await
        .expect("SUBACK timeout");
    assert_eq!(first, 0x90, "expected SUBACK");
}

async fn publish_v5(sock: &mut TcpStream, packet_id: u16, topic: &str, payload: &[u8], qos: u8) {
    let mut body = Vec::new();
    push_utf8(&mut body, topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.push(0); // empty properties
    body.extend_from_slice(payload);
    let first = 0x30 | ((qos & 0x03) << 1);
    sock.write_all(&build_packet(first, &body))
        .await
        .expect("write PUBLISH");
    if qos == 1 {
        let (pt, _resp) = tokio::time::timeout(STEP_TIMEOUT, read_packet(sock))
            .await
            .expect("PUBACK timeout");
        assert_eq!(pt, 0x40, "expected PUBACK");
    }
}

async fn disconnect_v5(sock: &mut TcpStream, reason: u8) {
    let _ = sock.write_all(&build_packet(0xE0, &[reason, 0])).await;
    let _ = sock.shutdown().await;
}

fn parse_publish(first: u8, body: &[u8]) -> (String, Vec<u8>) {
    assert_eq!(first & 0xF0, 0x30, "expected PUBLISH, got {first:#x}");
    let qos = (first >> 1) & 0x03;
    let tlen = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = String::from_utf8(body[2..2 + tlen].to_vec()).expect("utf8 topic");
    let mut idx = 2 + tlen;
    if qos > 0 {
        idx += 2; // packet id
    }
    // Skip v5 variable-byte property length
    let mut mult = 1usize;
    let mut plen = 0usize;
    loop {
        let b = body[idx];
        idx += 1;
        plen += usize::from(b & 0x7F) * mult;
        if (b & 0x80) == 0 {
            break;
        }
        mult *= 128;
    }
    idx += plen;
    (topic, body[idx..].to_vec())
}

async fn try_recv_publish(sock: &mut TcpStream, wait: Duration) -> Option<(String, Vec<u8>)> {
    match tokio::time::timeout(wait, read_packet(sock)).await {
        Ok((first, body)) if (first & 0xF0) == 0x30 => Some(parse_publish(first, &body)),
        Ok((first, _)) => panic!("unexpected packet type {first:#x}"),
        Err(_) => None,
    }
}

async fn create_ns(http: &reqwest::Client, api_port: u16, ns: &str) {
    let res = http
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

async fn delete_ns(http: &reqwest::Client, api_port: u16, ns: &str) {
    let res = http
        .delete(format!("http://127.0.0.1:{api_port}/api/v1/mt/ns/{ns}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("delete ns");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);
}

async fn bulk_delete_ns(http: &reqwest::Client, api_port: u16, nss: &[&str]) {
    let res = http
        .delete(format!(
            "http://127.0.0.1:{api_port}/api/v1/mt/bulk_delete_ns"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "nss": nss }))
        .send()
        .await
        .expect("bulk delete ns");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);
}

async fn get_ns_metrics(http: &reqwest::Client, api_port: u16, ns: &str) -> serde_json::Value {
    let res = http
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

#[tokio::test]
async fn tenant_delete_and_bulk_delete_purge_all_session_state_across_restart() {
    let mut k = Kernel::start();
    let http = reqwest::Client::new();

    create_ns(&http, k.api_port, "ns-a").await;
    create_ns(&http, k.api_port, "ns-b").await;
    create_ns(&http, k.api_port, "ns-c").await;

    // 1. Tenant A: durable session dev-1 subscribed to t/# with a delayed will.
    let (mut sub_a, sp_a) = connect_v5(
        k.mqtt_port,
        "dev-1",
        "ns-a",
        false,
        3600,
        Some(("t/will-a", b"will-from-deleted-a", 2)),
    )
    .await;
    assert!(
        !sp_a,
        "fresh tenant A session must have session_present=false"
    );
    subscribe_v5(&mut sub_a, 1, "t/#", 1).await;
    // Drop TCP abnormally so the delayed will (2s) is armed.
    drop(sub_a);

    // 2. Tenant B: durable session with the same client id dev-1 subscribed to t/#.
    let (mut sub_b, sp_b) = connect_v5(k.mqtt_port, "dev-1", "ns-b", false, 3600, None).await;
    assert!(
        !sp_b,
        "fresh tenant B session must have session_present=false"
    );
    subscribe_v5(&mut sub_b, 1, "t/#", 1).await;
    disconnect_v5(&mut sub_b, 0x00).await;

    // 3. Tenant C (for bulk_delete_ns): durable session dev-c subscribed to c/#.
    let (mut sub_c, sp_c) = connect_v5(k.mqtt_port, "dev-c", "ns-c", false, 3600, None).await;
    assert!(!sp_c);
    subscribe_v5(&mut sub_c, 1, "c/#", 1).await;
    disconnect_v5(&mut sub_c, 0x00).await;

    tokio::time::sleep(Duration::from_millis(150)).await;

    // 4. Queue offline messages in A, B, C and a delayed message in A.
    let (mut pub_a, _) = connect_v5(k.mqtt_port, "pub-a", "ns-a", true, 0, None).await;
    publish_v5(&mut pub_a, 1, "t/old", b"old-a", 1).await;
    publish_v5(&mut pub_a, 2, "$delayed/2/t/delayed", b"delayed-a", 1).await;
    disconnect_v5(&mut pub_a, 0x00).await;

    let (mut pub_b, _) = connect_v5(k.mqtt_port, "pub-b", "ns-b", true, 0, None).await;
    publish_v5(&mut pub_b, 1, "t/old", b"old-b", 1).await;
    disconnect_v5(&mut pub_b, 0x00).await;

    let (mut pub_c, _) = connect_v5(k.mqtt_port, "pub-c", "ns-c", true, 0, None).await;
    publish_v5(&mut pub_c, 1, "c/old", b"old-c", 1).await;
    disconnect_v5(&mut pub_c, 0x00).await;

    tokio::time::sleep(Duration::from_millis(150)).await;

    // 5. Delete Tenant A via DELETE /api/v1/mt/ns/ns-a and Tenant C via bulk_delete_ns.
    delete_ns(&http, k.api_port, "ns-a").await;
    bulk_delete_ns(&http, k.api_port, &["ns-c"]).await;

    // Wait past the 2s delay for both the delayed message and the delayed will.
    tokio::time::sleep(Duration::from_millis(2500)).await;

    // 6. Recreate Tenant A with the same name and reconnect dev-1.
    create_ns(&http, k.api_port, "ns-a").await;
    let (mut sub_a2, sp_a2) = connect_v5(k.mqtt_port, "dev-1", "ns-a", false, 3600, None).await;
    assert!(
        !sp_a2,
        "recreated tenant A dev-1 must start with session_present=false"
    );
    assert!(
        try_recv_publish(&mut sub_a2, Duration::from_millis(500))
            .await
            .is_none(),
        "recreated tenant A dev-1 must not receive any old, delayed, or will messages"
    );

    // 7. Publish to t/new without re-subscribing: dev-1 must receive nothing.
    let (mut pub_a2, _) = connect_v5(k.mqtt_port, "pub-a2", "ns-a", true, 0, None).await;
    publish_v5(&mut pub_a2, 1, "t/new", b"should-not-arrive", 1).await;
    assert!(
        try_recv_publish(&mut sub_a2, Duration::from_millis(400))
            .await
            .is_none(),
        "recreated tenant A dev-1 must not receive new messages without re-subscribing"
    );

    // 8. Check counters increment accurately after re-subscribing and publishing
    //    (proves no stale OnceLock counter object was kept across delete+recreate).
    let before = get_ns_metrics(&http, k.api_port, "ns-a").await;
    let before_bytes_in = before["bytes.received"].as_u64().unwrap_or(0);
    let before_msgs_in = before["messages.received"].as_u64().unwrap_or(0);

    subscribe_v5(&mut sub_a2, 2, "t/#", 1).await;
    publish_v5(&mut pub_a2, 2, "t/live", b"after-resub-a", 1).await;
    let got_a = try_recv_publish(&mut sub_a2, Duration::from_secs(2))
        .await
        .expect("re-subscribed dev-1 must receive live publish");
    assert_eq!(got_a.0, "t/live");
    assert_eq!(got_a.1, b"after-resub-a");

    let after = get_ns_metrics(&http, k.api_port, "ns-a").await;
    let after_bytes_in = after["bytes.received"].as_u64().unwrap_or(0);
    let after_msgs_in = after["messages.received"].as_u64().unwrap_or(0);
    assert!(
        after_msgs_in > before_msgs_in,
        "tenant A messages_received must increment after recreate (before={before_msgs_in}, after={after_msgs_in})"
    );
    assert!(
        after_bytes_in > before_bytes_in,
        "tenant A bytes_received must increment after recreate (before={before_bytes_in}, after={after_bytes_in})"
    );

    disconnect_v5(&mut sub_a2, 0x00).await;
    disconnect_v5(&mut pub_a2, 0x00).await;

    // 9. Restart broker orderly and verify purge survived on disk AND Tenant B is intact.
    k.stop_and_restart_orderly().await;
    // Drop keep-alive connections pooled against the pre-restart broker process.
    let http = reqwest::Client::new();

    // Recreate Tenant C after restart and verify its purged session did not resurrect.
    create_ns(&http, k.api_port, "ns-c").await;
    let (mut sub_c2, sp_c2) = connect_v5(k.mqtt_port, "dev-c", "ns-c", false, 3600, None).await;
    assert!(
        !sp_c2,
        "bulk-deleted tenant C dev-c must stay purged after restart"
    );
    assert!(
        try_recv_publish(&mut sub_c2, Duration::from_millis(400))
            .await
            .is_none(),
        "bulk-deleted tenant C dev-c must not receive old messages after restart"
    );
    disconnect_v5(&mut sub_c2, 0x00).await;

    // Tenant B must still have its durable session, queued message, and subscription intact.
    let (mut sub_b2, sp_b2) = connect_v5(k.mqtt_port, "dev-1", "ns-b", false, 3600, None).await;
    assert!(
        sp_b2,
        "tenant B durable session must survive tenant A delete and broker restart"
    );
    let got_b_old = try_recv_publish(&mut sub_b2, Duration::from_secs(3))
        .await
        .expect("tenant B must still receive its queued message after restart");
    assert_eq!(got_b_old.0, "t/old");
    assert_eq!(got_b_old.1, b"old-b");

    let (mut pub_b2, _) = connect_v5(k.mqtt_port, "pub-b2", "ns-b", true, 0, None).await;
    publish_v5(&mut pub_b2, 1, "t/live", b"live-b", 1).await;
    let got_b_live = try_recv_publish(&mut sub_b2, Duration::from_secs(2))
        .await
        .expect("tenant B subscription must remain active without re-subscribing");
    assert_eq!(got_b_live.0, "t/live");
    assert_eq!(got_b_live.1, b"live-b");

    disconnect_v5(&mut sub_b2, 0x00).await;
    disconnect_v5(&mut pub_b2, 0x00).await;
}
