use super::support::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// Encodes an MQTT 3.1.1 CONNECT packet with username, password and last will.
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

/// Encodes an MQTT 3.1.1 CONNECT packet with username and password.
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

/// Replaces global authorization settings through the v5 API.
async fn set_authz_settings(api_port: u16, no_match: &str, deny_action: &str) {
    let url = format!("http://127.0.0.1:{api_port}/api/v5/authorization/settings");
    let resp = tokio::time::timeout(
        BOOT,
        reqwest::Client::new()
            .put(&url)
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "no_match": no_match,
                "deny_action": deny_action,
            }))
            .send(),
    )
    .await
    .expect("put authz settings in time")
    .expect("put authz settings");
    assert_eq!(resp.status().as_u16(), 200, "authz settings update");
}

/// Replaces built-in authorization catch-all rules through the v5 API.
async fn set_catch_all_rules(api_port: u16, rules: serde_json::Value) {
    let url = format!(
        "http://127.0.0.1:{api_port}/api/v5/authorization/sources/built_in_database/rules/all"
    );
    let resp = tokio::time::timeout(
        BOOT,
        reqwest::Client::new()
            .post(&url)
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({ "rules": rules }))
            .send(),
    )
    .await
    .expect("post catch-all rules in time")
    .expect("post catch-all rules");
    assert_eq!(resp.status().as_u16(), 204, "catch-all rules update");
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

/// Reads one HTTP request body from a loopback TCP stream.
async fn read_http_json(stream: &mut tokio::net::TcpStream) -> Option<serde_json::Value> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }
    let headers = String::from_utf8_lossy(&buf[..header_end]);
    let content_len = headers
        .lines()
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                val.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = &buf[header_end..buf.len().min(header_end + content_len)];
    serde_json::from_slice(body).ok()
}

struct WebhookState {
    publish_hits: AtomicUsize,
    expected_creds: Vec<(&'static str, &'static str)>,
    denied_publish_topic: &'static str,
}

/// Starts a loopback HTTP verdict server for credentials and publish topics.
async fn start_verdict_webhook(
    expected_creds: Vec<(&'static str, &'static str)>,
    denied_publish_topic: &'static str,
) -> (u16, Arc<WebhookState>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let port = listener.local_addr().expect("webhook addr").port();
    let state = Arc::new(WebhookState {
        publish_hits: AtomicUsize::new(0),
        expected_creds,
        denied_publish_topic,
    });
    let shared_state = Arc::clone(&state);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&shared_state);
            tokio::spawn(async move {
                let Some(req) = read_http_json(&mut stream).await else {
                    return;
                };
                let kind = req["kind"].as_str().unwrap_or("");
                let allow = match kind {
                    "auth" => {
                        let user = req["username"].as_str().unwrap_or("");
                        let pass_b64 = req["password_b64"].as_str().unwrap_or("");
                        st.expected_creds
                            .iter()
                            .any(|(u, b64)| *u == user && *b64 == pass_b64)
                    }
                    "publish" => {
                        st.publish_hits.fetch_add(1, Ordering::Relaxed);
                        let topic = req["topic"].as_str().unwrap_or("");
                        topic != st.denied_publish_topic
                    }
                    _ => false,
                };
                let body = if allow {
                    r#"{"allow":true}"#
                } else {
                    r#"{"allow":false}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (port, state, handle)
}

/// Will publish evaluates both local ACL and webhook authorizers in order.
/// Fails at `assert_eq!(msg.topic, "ta102/will2/allow")` if broken.
#[tokio::test]
async fn ta_102_will_publish_two_authorizers_evaluated() {
    let (hook_port, hook_state, hook_handle) =
        start_verdict_webhook(vec![("alice", "YWxpY2Vwdw==")], "ta102/will2/hook-deny").await;
    let extra =
        format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ncache_ttl_secs = 0\n");
    let kernel = boot_kernel("ta102-will-2authz", None, &extra).await;

    set_authz_settings(kernel.api_port, "allow", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "publish",
                "permission": "deny",
                "topic": "ta102/will2/local-deny"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect311_auth("ta102-w2-sub", "alice", b"alicepw"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    send(&mut sub, &subscribe(1, &[("ta102/will2/#", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    // Local ACL deny stops before the webhook.
    let mut pub1 = dial(kernel.mqtt_port).await;
    send(
        &mut pub1,
        &connect311_will_auth(
            "ta102-w2-p1",
            60,
            "alice",
            b"alicepw",
            "ta102/will2/local-deny",
            b"no-local",
        ),
    )
    .await;
    let (head, body) = recv(&mut pub1).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    drop(pub1);
    assert_no_packet(&mut sub, "local-denied will is not delivered").await;
    assert_eq!(
        hook_state.publish_hits.load(Ordering::Relaxed),
        0,
        "local deny skips webhook"
    );

    // Local allow delegates to the webhook, which denies hook-deny.
    let mut pub2 = dial(kernel.mqtt_port).await;
    send(
        &mut pub2,
        &connect311_will_auth(
            "ta102-w2-p2",
            60,
            "alice",
            b"alicepw",
            "ta102/will2/hook-deny",
            b"no-hook",
        ),
    )
    .await;
    let (head, body) = recv(&mut pub2).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    drop(pub2);
    assert_no_packet(&mut sub, "webhook-denied will is not delivered").await;
    assert_eq!(hook_state.publish_hits.load(Ordering::Relaxed), 1);

    // Both local ACL and webhook allow delivery.
    let mut pub3 = dial(kernel.mqtt_port).await;
    send(
        &mut pub3,
        &connect311_will_auth(
            "ta102-w2-p3",
            60,
            "alice",
            b"alicepw",
            "ta102/will2/allow",
            b"both-ok",
        ),
    )
    .await;
    let (head, body) = recv(&mut pub3).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    drop(pub3);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "ta102/will2/allow");
    assert_eq!(msg.payload, b"both-ok");
    assert_eq!(hook_state.publish_hits.load(Ordering::Relaxed), 2);

    hook_handle.abort();
    kernel.finish().await;
}

/// Authorized will publish delivers to subscribers on ungraceful disconnect.
/// Fails at `assert_eq!(msg.payload, b"goodbye")` if broken.
#[tokio::test]
async fn ta_102_will_publish_authorized_delivers_on_drop() {
    let kernel = spawn_kernel("ta102-will-ok", None).await;
    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "subscribe",
                "permission": "allow",
                "topic": "ta102/will/allowed"
            },
            {
                "action": "publish",
                "permission": "allow",
                "topic": "ta102/will/allowed"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta102-will-ok-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("ta102/will/allowed", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect311_will("ta102-will-ok-pub", 60, "ta102/will/allowed", b"goodbye"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    drop(pub_sock);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "ta102/will/allowed");
    assert_eq!(msg.payload, b"goodbye");

    kernel.finish().await;
}

/// Denied will publish is not delivered when the client drops ungracefully.
/// Fails inside `assert_no_packet` if a denied will delivers.
#[tokio::test]
async fn ta_102_will_publish_not_authorized_no_will_on_drop() {
    let kernel = spawn_kernel("ta102-will-deny", None).await;
    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "subscribe",
                "permission": "allow",
                "topic": "ta102/will/+"
            },
            {
                "action": "publish",
                "permission": "allow",
                "topic": "ta102/will/control"
            },
            {
                "action": "publish",
                "permission": "deny",
                "topic": "ta102/will/denied"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta102-will-deny-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("ta102/will/+", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    // Positive control: allowed will delivers on drop.
    let mut ctrl = dial(kernel.mqtt_port).await;
    send(
        &mut ctrl,
        &connect311_will("ta102-will-ctrl", 60, "ta102/will/control", b"ctrl"),
    )
    .await;
    let (head, body) = recv(&mut ctrl).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    drop(ctrl);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish(head, &body).payload, b"ctrl");

    // Denied will must not deliver on drop.
    let mut denied = dial(kernel.mqtt_port).await;
    send(
        &mut denied,
        &connect311_will("ta102-will-denied", 60, "ta102/will/denied", b"blocked"),
    )
    .await;
    let (head, body) = recv(&mut denied).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    drop(denied);

    assert_no_packet(&mut sub, "denied will is not delivered on drop").await;
    kernel.finish().await;
}

/// MQTT 3.1 denied publish closes the client socket under `deny_action = "disconnect"`.
/// Fails at `assert_socket_closed` if the socket stays open.
#[tokio::test]
async fn ta_102_publish_denied_mqtt3_disconnect_closes_connection() {
    let kernel = spawn_kernel("ta102-m3-disc", None).await;
    set_authz_settings(kernel.api_port, "allow", "disconnect").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "publish",
                "permission": "deny",
                "topic": "ta102/m3/deny"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta102-m3-disc-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("ta102/m3/#", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect31("ta102-m3-disc-pub", 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    // Positive control: allowed topic delivers.
    send(
        &mut pub_sock,
        &publish311("ta102/m3/allow", 0, 0, false, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish(head, &body).payload, b"ok");

    // Denied topic disconnects MQTT 3.1 client and drops the message.
    send(
        &mut pub_sock,
        &publish311("ta102/m3/deny", 0, 0, false, b"no"),
    )
    .await;
    assert_socket_closed(&mut pub_sock, "MQTT 3.1 denied publish closes socket").await;
    assert_no_packet(&mut sub, "MQTT 3.1 denied publish is not delivered").await;

    kernel.finish().await;
}

/// MQTT 3.1 QoS 1 denied publish returns PUBACK and drops under `deny_action = "ignore"`.
/// Fails inside `assert_no_packet` if the denied publish delivers.
#[tokio::test]
async fn ta_102_publish_denied_mqtt3_qos1_puback_and_drops() {
    let kernel = spawn_kernel("ta102-m3-fail", None).await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "publish",
                "permission": "deny",
                "topic": "ta102/m3/deny"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta102-m3-fail-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("ta102/m3/#", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect31("ta102-m3-fail-pub", 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    // Positive control: allowed QoS 1 delivers.
    send(
        &mut pub_sock,
        &publish311("ta102/m3/allow", 1, 1, false, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 0x01]);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish(head, &body).payload, b"ok");

    // Denied QoS 1 returns PUBACK and drops.
    send(
        &mut pub_sock,
        &publish311("ta102/m3/deny", 2, 1, false, b"no"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 0x02]);
    assert_no_packet(&mut sub, "MQTT 3.1 denied publish is not delivered").await;

    kernel.finish().await;
}

/// MQTT 5 denied publish sends DISCONNECT 0x87 and closes under `deny_action = "disconnect"`.
/// Fails at `assert_eq!(body, vec![0x87])` if DISCONNECT 0x87 is absent.
#[tokio::test]
async fn ta_102_publish_denied_mqtt5_disconnect_sends_0x87() {
    let kernel = spawn_kernel("ta102-m5-disc", None).await;
    set_authz_settings(kernel.api_port, "allow", "disconnect").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "publish",
                "permission": "deny",
                "topic": "ta102/m5/deny"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta102-m5-disc-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta102/m5/#", 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta102-m5-disc-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Positive control: allowed QoS 0 delivers.
    send(
        &mut pub_sock,
        &publish5("ta102/m5/allow", 0, 0, false, None, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish5(head, &body).payload, b"ok");

    // Denied QoS 0 sends DISCONNECT 0x87 and closes.
    send(
        &mut pub_sock,
        &publish5("ta102/m5/deny", 0, 0, false, None, b"no"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0xE0, "MQTT 5 denied publish sends DISCONNECT");
    assert_eq!(body, vec![0x87], "MQTT 5 DISCONNECT carries reason 0x87");
    assert_socket_closed(&mut pub_sock, "MQTT 5 socket closes after DISCONNECT").await;
    assert_no_packet(&mut sub, "MQTT 5 denied publish is not delivered").await;

    kernel.finish().await;
}

/// Unmatched publish with rules present and `no_match = "deny"` returns PUBACK 0x87 and drops.
/// Fails at `assert_eq!(body[2], 0x87)` if unmatched publish is allowed.
#[tokio::test]
async fn ta_102_publish_undecided_no_match_deny_drops() {
    let kernel = spawn_kernel("ta102-nomatch-deny", None).await;
    set_authz_settings(kernel.api_port, "deny", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "subscribe",
                "permission": "allow",
                "topic": "ta102/nm/#"
            },
            {
                "action": "publish",
                "permission": "allow",
                "topic": "ta102/nm/matched"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta102-nm-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta102/nm/#", 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta102-nm-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Positive control: matched rule delivers.
    send(
        &mut pub_sock,
        &publish5("ta102/nm/matched", 1, 1, false, None, b"yes"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, 1u16.to_be_bytes());
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish5(head, &body).payload, b"yes");

    // Unmatched topic under `no_match = "deny"` returns PUBACK 0x87 and drops.
    send(
        &mut pub_sock,
        &publish5("ta102/nm/unmatched", 2, 1, false, None, b"no"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body[2], 0x87,
        "unmatched publish under no_match=deny returns PUBACK 0x87"
    );
    assert_no_packet(&mut sub, "unmatched publish is not delivered").await;

    kernel.finish().await;
}

/// Accepted CONNECT triggers auto-subscribe for the new connection over TCP.
/// Fails at `assert_eq!(msg.payload, b"hello-auto")` if auto-subscribe does not run.
#[tokio::test]
async fn ta_102_connack_success_fires_auto_subscribe() {
    let kernel = spawn_kernel("ta102-auto-ok", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let resp = tokio::time::timeout(
        BOOT,
        http.put(format!("{base}/api/v5/mqtt/auto_subscribe"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                { "topic": "ta102/auto/init", "qos": 1 }
            ]))
            .send(),
    )
    .await
    .expect("put auto_subscribe in time")
    .expect("put auto_subscribe");
    assert_eq!(resp.status().as_u16(), 200);

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta102-auto-sub", true, 60).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    connect_client(&mut pub_sock, "ta102-auto-pub", true, 60).await;
    send(
        &mut pub_sock,
        &publish311("ta102/auto/init", 1, 1, false, b"hello-auto"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "ta102/auto/init");
    assert_eq!(msg.payload, b"hello-auto");

    kernel.finish().await;
}

/// Refused CONNECT skips auto-subscribe and creates no subscription for the client.
/// Fails at `assert!(!has_sub)` if a refused client gets auto-subscribed.
#[tokio::test]
async fn ta_102_connack_refused_skips_auto_subscribe() {
    let kernel = spawn_kernel("ta102-auto-deny", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let resp = tokio::time::timeout(
        BOOT,
        http.put(format!("{base}/api/v5/mqtt/auto_subscribe"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                { "topic": "ta102/auto/refused", "qos": 1 }
            ]))
            .send(),
    )
    .await
    .expect("put auto_subscribe in time")
    .expect("put auto_subscribe");
    assert_eq!(resp.status().as_u16(), 200);

    let ban = tokio::time::timeout(
        BOOT,
        http.post(format!("{base}/api/v5/banned"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "as": "clientid",
                "who": "ta102-refused-client",
                "reason": "ta102-test"
            }))
            .send(),
    )
    .await
    .expect("post ban in time")
    .expect("post ban");
    assert_eq!(ban.status().as_u16(), 200);

    let mut refused = dial(kernel.mqtt_port).await;
    send(&mut refused, &connect311("ta102-refused-client", false, 60)).await;
    let (head, body) = recv(&mut refused).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 5));

    let subs_resp = tokio::time::timeout(
        BOOT,
        http.get(format!("{base}/api/v5/subscriptions"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get subscriptions in time")
    .expect("get subscriptions");
    assert_eq!(subs_resp.status().as_u16(), 200);
    let subs: serde_json::Value = subs_resp.json().await.expect("subscriptions json");
    let has_sub = subs
        .as_array()
        .expect("subscriptions array")
        .iter()
        .any(|entry| entry["clientid"] == "ta102-refused-client");
    assert!(!has_sub, "refused client must not receive auto-subscribe");

    kernel.finish().await;
}
