use super::support::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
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

/// Builds an MQTT 3.1.1 CONNECT packet with username, password and last will.
fn connect311_will_auth(
    client_id: &str,
    keepalive: u16,
    username: &str,
    password: &[u8],
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC6];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);
    rest.extend_from_slice(&mqtt_str(username));
    rest.extend_from_slice(&(password.len() as u16).to_be_bytes());
    rest.extend_from_slice(password);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT packet with username and password.
fn connect5_auth(client_id: &str, username: &str, password: &[u8]) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0xC2];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    rest.extend_from_slice(&(password.len() as u16).to_be_bytes());
    rest.extend_from_slice(password);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Parses reason codes from an MQTT 5 SUBACK body.
fn parse_suback5_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("suback props");
    &body[2 + used + prop_len..]
}

/// Asserts that no MQTT packet arrives on the socket during the quiet window.
async fn assert_no_packet(sock: &mut tokio::net::TcpStream, label: &str) {
    let outcome = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(outcome.is_err(), "{label}");
}

/// Starts a loopback webhook server that delays `hook/timeout` publish verdicts.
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

/// Starts a loopback webhook server that returns HTTP 500 when `fail_publish` is true.
async fn start_failing_will_webhook(
    fail_publish: Arc<AtomicBool>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let port = listener.local_addr().expect("webhook addr").port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let fail_flag = Arc::clone(&fail_publish);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let resp = if req.contains("\"kind\":\"publish\"")
                    && fail_flag.load(Ordering::Relaxed)
                {
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                } else {
                    let body = r#"{"allow":true}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                };
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (port, handle)
}

/// Timed-out webhook on MQTT 5 QoS 1 publish returns PUBACK 0x87 and drops the message.
/// Fails at `assert_eq!(body, vec![0x00, 0x0B, 0x87])` if timeout does not fail closed.
#[tokio::test]
async fn ta_103_publish_authorizer_async_timeout_fail_mqtt5() {
    let (hook_port, hook_handle) = start_slow_publish_webhook().await;
    let extra = format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ntimeout_ms = 200\n");
    let kernel = boot_kernel("ta103-pub-to-v5", None, &extra).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_auth("ta103-to-sub", "u1", b"p1")).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("hook/+", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5_auth("ta103-to-pub", "u2", b"p2")).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Positive control: webhook allow delivers to subscriber.
    send(
        &mut pub_sock,
        &publish5("hook/allow", 10, 1, false, None, b"allowed"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "publisher receives PUBACK for allowed publish");
    assert!(
        body == vec![0x00, 0x0A] || body == vec![0x00, 0x0A, 0x00],
        "allowed PUBACK carries packet id 10"
    );
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish5(head, &body).payload, b"allowed");

    // Timed-out publish fails closed with PUBACK 0x87 and no delivery.
    send(
        &mut pub_sock,
        &publish5("hook/timeout", 11, 1, false, None, b"timedout"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "publisher receives PUBACK on timeout");
    assert_eq!(
        body,
        vec![0x00, 0x0B, 0x87],
        "MQTT 5 PUBACK carries reason 0x87 on webhook timeout"
    );
    assert_no_packet(&mut sub, "timed-out publish is not delivered").await;

    hook_handle.abort();
    kernel.finish().await;
}

/// Explicit publish allow rule delivers the message under `no_match = "deny"`.
/// Fails at `assert_eq!(msg.payload, b"ok")` if explicit allow does not apply.
#[tokio::test]
async fn ta_103_publish_authorizer_success_delivers() {
    let kernel = spawn_kernel("ta103-pub-ok", None).await;
    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "subscribe", "permission": "allow", "topic": "ta103/pub/#" },
            { "action": "publish", "permission": "allow", "topic": "ta103/pub/allow" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta103-pub-ok-sub").await;
    send(&mut sub, &subscribe_v5(1, &[("ta103/pub/#", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta103-pub-ok-pub").await;

    // Negative control: unmatched topic is denied under no_match=deny.
    send(
        &mut pub_sock,
        &publish5("ta103/pub/other", 1, 1, false, None, b"no"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 0x01, 0x87]);
    assert_no_packet(&mut sub, "unmatched publish is not delivered").await;

    // Explicit allow rule delivers the publish.
    send(
        &mut pub_sock,
        &publish5("ta103/pub/allow", 2, 1, false, None, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert!(body == vec![0x00, 0x02] || body == vec![0x00, 0x02, 0x00]);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "ta103/pub/allow");
    assert_eq!(msg.payload, b"ok", "explicitly allowed publish delivers");

    kernel.finish().await;
}

/// Undecided publish follows `no_match` when no rule matches its topic.
/// Fails at `assert_eq!(msg.payload, b"first")` or `assert_eq!(body[2], 0x87)` if broken.
#[tokio::test]
async fn ta_103_publish_authorizer_undecided_applies_no_match() {
    let kernel = spawn_kernel("ta103-pub-undec", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "publish", "permission": "deny", "topic": "other/#" }
        ]),
    )
    .await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta103-pub-u-sub").await;
    send(&mut sub, &subscribe_v5(1, &[("ta103/undec/#", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta103-pub-u-pub").await;

    send(
        &mut pub_sock,
        &publish5("ta103/undec/a", 1, 1, false, None, b"first"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert!(body == vec![0x00, 0x01] || body == vec![0x00, 0x01, 0x00]);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish5(head, &body);
    assert_eq!(
        msg.payload, b"first",
        "undecided publish delivers under no_match=allow"
    );

    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    send(
        &mut pub_sock,
        &publish5("ta103/undec/b", 2, 1, false, None, b"second"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body[2], 0x87,
        "undecided publish returns PUBACK 0x87 under no_match=deny"
    );
    assert_no_packet(&mut sub, "undecided publish drops under no_match=deny").await;

    kernel.finish().await;
}

/// Denied MQTT 5 subscribe with `deny_action = "ignore"` returns SUBACK 0x87 and keeps the socket open.
/// Fails at `assert_eq!(reasons, &[0x87])` if SUBACK does not carry 0x87.
#[tokio::test]
async fn ta_103_subscribe_authorizer_fail_ignore_returns_0x87() {
    let kernel = spawn_kernel("ta103-sub-fail", None).await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "subscribe", "permission": "deny", "topic": "ta103/sub/denied" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta103-sub-fail-sub").await;
    send(&mut sub, &subscribe_v5(1, &[("ta103/sub/denied", 0)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(
        parse_suback5_reasons(&body),
        &[0x87],
        "denied subscribe returns SUBACK 0x87 under ignore"
    );

    // Socket stays open and accepts an allowed subscription.
    send(&mut sub, &subscribe_v5(2, &[("ta103/sub/allowed", 0)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(parse_suback5_reasons(&body), &[0x00]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta103-sub-fail-pub").await;
    send(
        &mut pub_sock,
        &publish5("ta103/sub/denied", 0, 0, false, None, b"blocked"),
    )
    .await;
    assert_no_packet(&mut sub, "denied subscription receives nothing").await;

    send(
        &mut pub_sock,
        &publish5("ta103/sub/allowed", 0, 0, false, None, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish5(head, &body).payload, b"ok");

    kernel.finish().await;
}

/// Explicit subscribe allow rule grants SUBACK 0x00 and delivers under `no_match = "deny"`.
/// Fails at `assert_eq!(msg.payload, b"granted")` if explicit allow does not grant.
#[tokio::test]
async fn ta_103_subscribe_authorizer_success_grants_and_delivers() {
    let kernel = spawn_kernel("ta103-sub-ok", None).await;
    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "publish", "permission": "allow", "topic": "ta103/sub/#" },
            { "action": "subscribe", "permission": "allow", "topic": "ta103/sub/ok" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta103-sub-ok-sub").await;

    // Negative control: unmatched filter is denied under no_match=deny.
    send(&mut sub, &subscribe_v5(1, &[("ta103/sub/nope", 0)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(parse_suback5_reasons(&body), &[0x87]);

    // Explicit allow rule grants subscription.
    send(&mut sub, &subscribe_v5(2, &[("ta103/sub/ok", 0)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(parse_suback5_reasons(&body), &[0x00]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client5(&mut pub_sock, "ta103-sub-ok-pub").await;
    send(
        &mut pub_sock,
        &publish5("ta103/sub/ok", 0, 0, false, None, b"granted"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish5(head, &body);
    assert_eq!(
        msg.payload, b"granted",
        "explicitly allowed subscribe receives publish"
    );

    kernel.finish().await;
}

/// Undecided subscribe follows `no_match` when no rule matches its filter.
/// Fails at `assert_eq!(reasons_allow, &[0x00])` or `assert_eq!(reasons_deny, &[0x87])` if broken.
#[tokio::test]
async fn ta_103_subscribe_authorizer_undecided_applies_no_match() {
    let kernel = spawn_kernel("ta103-sub-undec", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "subscribe", "permission": "deny", "topic": "other/#" }
        ]),
    )
    .await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client5(&mut sub, "ta103-sub-u-sub").await;
    send(&mut sub, &subscribe_v5(1, &[("ta103/sub/u1", 0)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(
        parse_suback5_reasons(&body),
        &[0x00],
        "undecided subscribe grants under no_match=allow"
    );

    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    send(&mut sub, &subscribe_v5(2, &[("ta103/sub/u2", 0)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(
        parse_suback5_reasons(&body),
        &[0x87],
        "undecided subscribe returns 0x87 under no_match=deny"
    );

    kernel.finish().await;
}

/// Webhook error during will publish fails closed and suppresses delivery.
/// Fails inside `assert_no_packet` if the will delivers on webhook failure.
#[tokio::test]
async fn ta_103_will_publish_webhook_failure_fails_closed() {
    let fail_publish = Arc::new(AtomicBool::new(false));
    let (hook_port, hook_handle) = start_failing_will_webhook(Arc::clone(&fail_publish)).await;
    let extra =
        format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ncache_ttl_secs = 0\n");
    let kernel = boot_kernel("ta103-will-fail", None, &extra).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311_auth("ta103-wf-sub", "u1", b"p1")).await;
    assert_eq!(parse_connack311(&recv(&mut sub).await.1).1, 0);
    send(&mut sub, &subscribe(1, &[("ta103/will/+", 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    // Positive control: webhook allow delivers the will on drop.
    let mut pub1 = dial(kernel.mqtt_port).await;
    send(
        &mut pub1,
        &connect311_will_auth("ta103-wf-p1", 60, "u1", b"p1", "ta103/will/ok", b"ok"),
    )
    .await;
    assert_eq!(parse_connack311(&recv(&mut pub1).await.1).1, 0);
    drop(pub1);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(
        parse_publish(head, &body).payload,
        b"ok",
        "positive control will delivers"
    );

    // Webhook HTTP 500 fails closed and drops the will on ungraceful disconnect.
    fail_publish.store(true, Ordering::Relaxed);
    let mut pub2 = dial(kernel.mqtt_port).await;
    send(
        &mut pub2,
        &connect311_will_auth("ta103-wf-p2", 60, "u1", b"p1", "ta103/will/err", b"fail"),
    )
    .await;
    assert_eq!(parse_connack311(&recv(&mut pub2).await.1).1, 0);
    drop(pub2);
    assert_no_packet(&mut sub, "webhook error fails closed on will publish").await;

    hook_handle.abort();
    kernel.finish().await;
}

/// Undecided will publish follows `no_match` when no rule matches its topic.
/// Fails at `assert_eq!(msg.payload, b"allowed")` or inside `assert_no_packet` if broken.
#[tokio::test]
async fn ta_103_will_publish_undecided_applies_no_match() {
    let kernel = spawn_kernel("ta103-will-undec", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "publish", "permission": "deny", "topic": "other/#" }
        ]),
    )
    .await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta103-wu-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("ta103/will/u/+", 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub1 = dial(kernel.mqtt_port).await;
    send(
        &mut pub1,
        &connect311_will("ta103-wu-p1", 60, "ta103/will/u/allow", b"allowed"),
    )
    .await;
    assert_eq!(parse_connack311(&recv(&mut pub1).await.1).1, 0);
    drop(pub1);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(
        parse_publish(head, &body).payload,
        b"allowed",
        "undecided will delivers under no_match=allow"
    );

    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    let mut pub2 = dial(kernel.mqtt_port).await;
    send(
        &mut pub2,
        &connect311_will("ta103-wu-p2", 60, "ta103/will/u/deny", b"denied"),
    )
    .await;
    assert_eq!(parse_connack311(&recv(&mut pub2).await.1).1, 0);
    drop(pub2);
    assert_no_packet(&mut sub, "undecided will is dropped under no_match=deny").await;

    kernel.finish().await;
}
