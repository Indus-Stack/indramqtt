use super::support::*;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// Replaces the built-in authorization catch-all rules through the v5 API.
async fn set_catch_all_rules(api_port: u16, rules: serde_json::Value) {
    let url = format!(
        "http://127.0.0.1:{api_port}/api/v5/authorization/sources/built_in_database/rules/all"
    );
    let resp = reqwest::Client::new()
        .post(&url)
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "rules": rules }))
        .send()
        .await
        .expect("post catch-all rules");
    assert_eq!(resp.status().as_u16(), 204, "catch-all rules update");
}

/// Replaces global authorization settings through the v5 API.
async fn set_authz_settings(api_port: u16, no_match: &str, deny_action: &str) {
    let url = format!("http://127.0.0.1:{api_port}/api/v5/authorization/settings");
    let resp = reqwest::Client::new()
        .put(&url)
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": no_match,
            "deny_action": deny_action,
        }))
        .send()
        .await
        .expect("put authz settings");
    assert_eq!(resp.status().as_u16(), 200, "authz settings update");
}

/// Replaces topic rewrite rules through the v5 API.
async fn set_topic_rewrites(api_port: u16, rules: serde_json::Value) {
    let url = format!("http://127.0.0.1:{api_port}/api/v5/mqtt/topic_rewrite");
    let resp = reqwest::Client::new()
        .put(&url)
        .bearer_auth(API_KEY)
        .json(&rules)
        .send()
        .await
        .expect("put topic rewrite");
    assert_eq!(resp.status().as_u16(), 200, "topic rewrite update");
}

/// Connects one MQTT 5 client and verifies CONNACK reason 0.
async fn connect_client5(sock: &mut tokio::net::TcpStream, client_id: &str) {
    send(sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK packet type");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0, "CONNECT of {client_id} is accepted");
}

/// Builds an MQTT 3.1.1 CONNECT packet with username and password.
fn connect311_auth(client_id: &str, username: &str, password: &[u8]) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC2];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    rest.extend_from_slice(&(password.len() as u16).to_be_bytes());
    rest.extend_from_slice(password);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Asserts that no MQTT packet arrives on the socket during the quiet window.
async fn assert_no_packet(sock: &mut tokio::net::TcpStream, label: &str) {
    let outcome = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(outcome.is_err(), "{label}");
}

/// Asserts that the remote peer closes the socket within the step bound.
async fn assert_socket_closed(sock: &mut tokio::net::TcpStream, label: &str) {
    let mut buf = [0u8; 64];
    let closed = tokio::time::timeout(STEP, async {
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "{label}");
}

/// Starts a loopback HTTP webhook server that allows auth and stalls publish verdicts.
async fn start_slow_publish_webhook() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let port = listener.local_addr().expect("webhook addr").port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("\"kind\":\"publish\"") && req.contains("hook/timeout") {
                    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
                }
                let body = r#"{"allow":true}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (port, handle)
}

/// Denied MQTT 3.1.1 publish with disconnect action closes the publisher socket.
#[tokio::test]
async fn ta_098_publish_denied_mqtt3_disconnect_closes_connection() {
    let kernel = spawn_kernel("ta-098-pub-deny-v3-disc", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "topic": "secret/#", "permission": "deny", "action": "publish" },
            { "topic": "#", "permission": "allow", "action": "all" }
        ]),
    )
    .await;
    set_authz_settings(kernel.api_port, "deny", "disconnect").await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta098-v3-disc-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("secret/x", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client(&mut pub_sock, "ta098-v3-disc-pub", true, 60).await;
    send(
        &mut pub_sock,
        &publish311("secret/x", 0, 0, false, b"blocked"),
    )
    .await;

    assert_socket_closed(&mut pub_sock, "denied publisher socket closes").await;
    assert_no_packet(&mut sub, "denied publish is not delivered").await;

    kernel.finish().await;
}

/// Denied MQTT 3.1.1 QoS 0 publish drops silently without closing the socket.
#[tokio::test]
async fn ta_098_publish_denied_mqtt3_qos0_drops_silently() {
    let kernel = spawn_kernel("ta-098-pub-deny-v3-qos0", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "topic": "secret/#", "permission": "deny", "action": "publish" },
            { "topic": "#", "permission": "allow", "action": "all" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta098-v3-q0-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("secret/x", 0), ("open/x", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client(&mut pub_sock, "ta098-v3-q0-pub", true, 60).await;
    send(
        &mut pub_sock,
        &publish311("secret/x", 0, 0, false, b"blocked"),
    )
    .await;

    assert_no_packet(&mut pub_sock, "QoS 0 denied publish sends no ack").await;
    assert_no_packet(&mut sub, "QoS 0 denied publish is not delivered").await;

    send(&mut pub_sock, &publish311("open/x", 0, 0, false, b"ok")).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30, "connection stays open after QoS 0 deny");
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "open/x");
    assert_eq!(msg.payload, b"ok");

    kernel.finish().await;
}

/// Denied MQTT 3.1.1 QoS 1 publish returns PUBACK and drops the message.
#[tokio::test]
async fn ta_098_publish_denied_mqtt3_qos1_puback_and_drops() {
    let kernel = spawn_kernel("ta-098-pub-deny-v3-qos1", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "topic": "secret/#", "permission": "deny", "action": "publish" },
            { "topic": "#", "permission": "allow", "action": "all" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta098-v3-q1-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("secret/x", 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client(&mut pub_sock, "ta098-v3-q1-pub", true, 60).await;
    send(
        &mut pub_sock,
        &publish311("secret/x", 7, 1, false, b"blocked"),
    )
    .await;

    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "publisher receives PUBACK");
    assert_eq!(body, vec![0x00, 0x07], "PUBACK carries packet id 7");
    assert_no_packet(&mut sub, "QoS 1 denied publish is not delivered").await;

    kernel.finish().await;
}

/// Denied MQTT 5 QoS 0 publish drops silently without closing the socket.
#[tokio::test]
async fn ta_098_publish_denied_mqtt5_qos0_drops_silently() {
    let kernel = spawn_kernel("ta-098-pub-deny-v5-qos0", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "topic": "secret/#", "permission": "deny", "action": "publish" },
            { "topic": "#", "permission": "allow", "action": "all" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta098-v5-q0-sub").await;
    send(
        &mut sub,
        &subscribe_v5(1, &[("secret/x", 0), ("open/x", 0)], 0),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta098-v5-q0-pub").await;
    send(
        &mut pub_sock,
        &publish5("secret/x", 0, 0, false, None, b"blocked"),
    )
    .await;

    assert_no_packet(&mut pub_sock, "v5 QoS 0 denied publish sends no ack").await;
    assert_no_packet(&mut sub, "v5 QoS 0 denied publish is not delivered").await;

    send(&mut pub_sock, &publish5("open/x", 0, 0, false, None, b"ok")).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head & 0xF0,
        0x30,
        "v5 connection stays open after QoS 0 deny"
    );
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "open/x");
    assert_eq!(msg.payload, b"ok");

    kernel.finish().await;
}

/// Denied MQTT 5 QoS 1 publish returns PUBACK 0x87 and drops the message.
#[tokio::test]
async fn ta_098_publish_denied_mqtt5_qos1_puback_0x87_and_drops() {
    let kernel = spawn_kernel("ta-098-pub-deny-v5-qos1", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "topic": "secret/#", "permission": "deny", "action": "publish" },
            { "topic": "#", "permission": "allow", "action": "all" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta098-v5-q1-sub").await;
    send(&mut sub, &subscribe_v5(1, &[("secret/x", 1)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta098-v5-q1-pub").await;
    send(
        &mut pub_sock,
        &publish5("secret/x", 9, 1, false, None, b"blocked"),
    )
    .await;

    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "publisher receives PUBACK");
    assert_eq!(body, vec![0x00, 0x09, 0x87], "PUBACK carries reason 0x87");
    assert_no_packet(&mut sub, "v5 QoS 1 denied publish is not delivered").await;

    kernel.finish().await;
}

/// Timed-out webhook on MQTT 3.1.1 QoS 1 publish returns PUBACK and drops the message.
#[tokio::test]
async fn ta_098_publish_webhook_timeout_mqtt3_puback_and_drops() {
    let (hook_port, hook_handle) = start_slow_publish_webhook().await;
    let extra = format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ntimeout_ms = 200\n");
    let kernel = boot_kernel("ta-098-hook-to-v3", None, &extra).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311_auth("ta098-hook-sub", "u1", b"p1")).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));
    send(&mut sub, &subscribe(1, &[("hook/+", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect311_auth("ta098-hook-pub", "u2", b"p2"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    // Positive control: webhook-allowed publish delivers to subscriber.
    send(
        &mut pub_sock,
        &publish311("hook/allow", 10, 1, false, b"allowed"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "publisher receives PUBACK for allowed publish");
    assert_eq!(body, vec![0x00, 0x0A], "PUBACK carries packet id 10");
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30, "subscriber receives allowed PUBLISH");
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "hook/allow");
    assert_eq!(msg.payload, b"allowed");

    send(
        &mut pub_sock,
        &publish311("hook/timeout", 11, 1, false, b"timedout"),
    )
    .await;

    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "publisher receives PUBACK on timeout");
    assert_eq!(body, vec![0x00, 0x0B], "PUBACK carries packet id 11");
    assert_no_packet(&mut sub, "timed-out publish is not delivered").await;

    hook_handle.abort();
    kernel.finish().await;
}

/// MQTT 3.1.1 publish topic rewrite delivers only to the rewritten topic subscriber.
#[tokio::test]
async fn ta_098_publish_rewrite_mqtt3_delivers_rewritten_only() {
    let kernel = spawn_kernel("ta-098-pub-rw-v3", None).await;
    set_topic_rewrites(
        kernel.api_port,
        serde_json::json!([{
            "action": "publish",
            "source_topic": "sensors/#",
            "dest_topic": "devices/$1",
            "re": "^sensors/(.*)$"
        }]),
    )
    .await;

    let mut old_sub = dial(kernel.mqtt_port).await;
    connect_client(&mut old_sub, "ta098-rw-v3-old", true, 60).await;
    send(&mut old_sub, &subscribe(1, &[("sensors/temp", 0)])).await;
    assert_eq!(recv(&mut old_sub).await.0, 0x90);

    let mut new_sub = dial(kernel.mqtt_port).await;
    connect_client(&mut new_sub, "ta098-rw-v3-new", true, 60).await;
    send(&mut new_sub, &subscribe(1, &[("devices/temp", 0)])).await;
    assert_eq!(recv(&mut new_sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client(&mut pub_sock, "ta098-rw-v3-pub", true, 60).await;
    send(
        &mut pub_sock,
        &publish311("sensors/temp", 0, 0, false, b"21.5"),
    )
    .await;

    let (head, body) = recv(&mut new_sub).await;
    assert_eq!(head & 0xF0, 0x30, "rewritten subscriber receives PUBLISH");
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "devices/temp");
    assert_eq!(msg.payload, b"21.5");
    assert_no_packet(&mut old_sub, "old topic subscriber receives nothing").await;

    kernel.finish().await;
}

/// MQTT 5 publish topic rewrite delivers only to the rewritten topic subscriber.
#[tokio::test]
async fn ta_098_publish_rewrite_mqtt5_delivers_rewritten_only() {
    let kernel = spawn_kernel("ta-098-pub-rw-v5", None).await;
    set_topic_rewrites(
        kernel.api_port,
        serde_json::json!([{
            "action": "publish",
            "source_topic": "sensors/#",
            "dest_topic": "devices/$1",
            "re": "^sensors/(.*)$"
        }]),
    )
    .await;

    let mut old_sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut old_sub, "ta098-rw-v5-old").await;
    send(&mut old_sub, &subscribe_v5(1, &[("sensors/temp", 0)], 0)).await;
    assert_eq!(recv(&mut old_sub).await.0, 0x90);

    let mut new_sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut new_sub, "ta098-rw-v5-new").await;
    send(&mut new_sub, &subscribe_v5(1, &[("devices/temp", 0)], 0)).await;
    assert_eq!(recv(&mut new_sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta098-rw-v5-pub").await;
    send(
        &mut pub_sock,
        &publish5("sensors/temp", 0, 0, false, None, b"22.5"),
    )
    .await;

    let (head, body) = recv(&mut new_sub).await;
    assert_eq!(
        head & 0xF0,
        0x30,
        "v5 rewritten subscriber receives PUBLISH"
    );
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "devices/temp");
    assert_eq!(msg.payload, b"22.5");
    assert_no_packet(&mut old_sub, "v5 old topic subscriber receives nothing").await;

    kernel.finish().await;
}

/// MQTT 3.1.1 subscribe topic rewrite matches publishes on the rewritten filter only.
#[tokio::test]
async fn ta_098_subscribe_rewrite_mqtt3_matches_rewritten_only() {
    let kernel = spawn_kernel("ta-098-sub-rw-v3", None).await;
    set_topic_rewrites(
        kernel.api_port,
        serde_json::json!([{
            "action": "subscribe",
            "source_topic": "s/#",
            "dest_topic": "sub/$1",
            "re": "^s/(.*)$"
        }]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta098-srw-v3-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("s/a", 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client(&mut pub_sock, "ta098-srw-v3-pub", true, 60).await;
    send(&mut pub_sock, &publish311("s/a", 0, 0, false, b"miss")).await;
    assert_no_packet(&mut sub, "original filter does not match").await;

    send(&mut pub_sock, &publish311("sub/a", 0, 0, false, b"hit")).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30, "rewritten filter matches publish");
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "sub/a");
    assert_eq!(msg.payload, b"hit");

    kernel.finish().await;
}

/// MQTT 5 subscribe topic rewrite matches publishes on the rewritten filter only.
#[tokio::test]
async fn ta_098_subscribe_rewrite_mqtt5_matches_rewritten_only() {
    let kernel = spawn_kernel("ta-098-sub-rw-v5", None).await;
    set_topic_rewrites(
        kernel.api_port,
        serde_json::json!([{
            "action": "subscribe",
            "source_topic": "s/#",
            "dest_topic": "sub/$1",
            "re": "^s/(.*)$"
        }]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta098-srw-v5-sub").await;
    send(&mut sub, &subscribe_v5(1, &[("s/a", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta098-srw-v5-pub").await;
    send(&mut pub_sock, &publish5("s/a", 0, 0, false, None, b"miss")).await;
    assert_no_packet(&mut sub, "v5 original filter does not match").await;

    send(&mut pub_sock, &publish5("sub/a", 0, 0, false, None, b"hit")).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30, "v5 rewritten filter matches publish");
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "sub/a");
    assert_eq!(msg.payload, b"hit");

    kernel.finish().await;
}
