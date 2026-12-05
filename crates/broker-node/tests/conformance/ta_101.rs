use super::support::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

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

/// Encodes an MQTT 5 CONNECT packet with username and password.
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

/// Replaces global authorization settings through the v5 API.
async fn set_authz_settings(api_port: u16, no_match: &str, deny_action: &str) {
    let url = format!("http://127.0.0.1:{api_port}/api/v5/authorization/settings");
    let resp = tokio::time::timeout(
        STEP,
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
        STEP,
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
    auth_hits: AtomicUsize,
    publish_hits: AtomicUsize,
    expected_creds: Vec<(&'static str, &'static str)>,
    denied_publish_topic: &'static str,
}

/// Starts a loopback HTTP verdict server that checks credentials and publish topics.
async fn start_verdict_webhook(
    expected_creds: Vec<(&'static str, &'static str)>,
    denied_publish_topic: &'static str,
) -> (u16, Arc<WebhookState>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let port = listener.local_addr().expect("webhook addr").port();
    let state = Arc::new(WebhookState {
        auth_hits: AtomicUsize::new(0),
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
                        st.auth_hits.fetch_add(1, Ordering::Relaxed);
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

/// Ensures an authentication chain entry exists through the v5 API.
async fn ensure_authn_entry(http: &reqwest::Client, base: &str, body: serde_json::Value) {
    let resp = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/authentication"))
            .bearer_auth(API_KEY)
            .json(&body)
            .send(),
    )
    .await
    .expect("create authn in time")
    .expect("create authn");
    let status = resp.status().as_u16();
    assert!(
        status == 200 || status == 201 || status == 400 || status == 409,
        "unexpected create authn status {status}"
    );
}

/// Two authenticators decide in chain order on CONNECT over TCP.
/// When the first authenticator denies a known local user, the second does not run.
/// When the chain order flips, the webhook runs first and accepts the credential.
/// Fails at `assert_eq!(code, 0, "webhook first accepts alice webhook password")` if chain order does not apply.
#[tokio::test]
async fn ta_101_auth_connect_multi_chain_order() {
    // Base64 of "webhook-pass" is "d2ViaG9vay1wYXNz"; "bob-pass" is "Ym9iLXBhc3M=".
    let (hook_port, hook_state, hook_handle) = start_verdict_webhook(
        vec![("alice", "d2ViaG9vay1wYXNz"), ("bob", "Ym9iLXBhc3M=")],
        "never/used",
    )
    .await;
    let extra =
        format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ncache_ttl_secs = 0\n");
    let kernel = boot_kernel("ta101-auth-multi", None, &extra).await;
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let http = reqwest::Client::new();

    ensure_authn_entry(
        &http,
        &base,
        serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database",
            "password_hash_algorithm": {"name": "sha256", "salt_position": "suffix"},
            "user_id_type": "username",
        }),
    )
    .await;
    ensure_authn_entry(
        &http,
        &base,
        serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("http://127.0.0.1:{hook_port}"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}", "password": "${password}"},
        }),
    )
    .await;

    let add_user = tokio::time::timeout(
        STEP,
        http.post(format!(
            "{base}/api/v5/authentication/password_based:built_in_database/users"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "user_id": "alice",
            "password": "local-pass",
        }))
        .send(),
    )
    .await
    .expect("create user in time")
    .expect("create user");
    assert_eq!(add_user.status().as_u16(), 201, "local user created");

    let order1 = tokio::time::timeout(
        STEP,
        http.put(format!("{base}/api/v5/authentication/order"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                {"id": "password_based:built_in_database"},
                {"id": "password_based:http"}
            ]))
            .send(),
    )
    .await
    .expect("put order1 in time")
    .expect("put order1");
    assert_eq!(order1.status().as_u16(), 204, "order1 applied");

    // Local user with webhook password fails at built_in_database; webhook sees 0 hits.
    let mut deny_sock = dial(kernel.mqtt_port).await;
    send(
        &mut deny_sock,
        &connect311_auth("ta101-multi-1", "alice", b"webhook-pass"),
    )
    .await;
    let (head, body) = recv(&mut deny_sock).await;
    assert_eq!(head, 0x20);
    let (_, code) = parse_connack311(&body);
    assert_ne!(code, 0, "built-in first rejects webhook password");
    assert_eq!(
        hook_state.auth_hits.load(Ordering::Relaxed),
        0,
        "local deny stops chain before webhook"
    );

    // Unknown user falls through built_in_database to webhook.
    let mut bob_sock = dial(kernel.mqtt_port).await;
    send(
        &mut bob_sock,
        &connect311_auth("ta101-multi-2", "bob", b"bob-pass"),
    )
    .await;
    let (head, body) = recv(&mut bob_sock).await;
    assert_eq!(head, 0x20);
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "unknown local user falls through to webhook");
    assert_eq!(
        hook_state.auth_hits.load(Ordering::Relaxed),
        1,
        "webhook evaluated once for bob"
    );

    // Flip chain order: http runs before built_in_database.
    let order2 = tokio::time::timeout(
        STEP,
        http.put(format!("{base}/api/v5/authentication/order"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                {"id": "password_based:http"},
                {"id": "password_based:built_in_database"}
            ]))
            .send(),
    )
    .await
    .expect("put order2 in time")
    .expect("put order2");
    assert_eq!(order2.status().as_u16(), 204, "order2 applied");

    let mut allow_sock = dial(kernel.mqtt_port).await;
    send(
        &mut allow_sock,
        &connect311_auth("ta101-multi-3", "alice", b"webhook-pass"),
    )
    .await;
    let (head, body) = recv(&mut allow_sock).await;
    assert_eq!(head, 0x20);
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "webhook first accepts alice webhook password");

    hook_handle.abort();
    kernel.finish().await;
}

/// Simple webhook authenticator accepts valid credentials and rejects wrong passwords.
/// Fails at `assert_eq!(code_ok, 0, "valid webhook credentials connect")` if broken.
#[tokio::test]
async fn ta_101_auth_connect_simple_webhook() {
    // Base64 of "alicepw" is "YWxpY2Vwdw==".
    let (hook_port, hook_state, hook_handle) =
        start_verdict_webhook(vec![("alice", "YWxpY2Vwdw==")], "never/used").await;
    let extra =
        format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ncache_ttl_secs = 0\n");
    let kernel = boot_kernel("ta101-auth-simple", None, &extra).await;

    let mut ok_sock = dial(kernel.mqtt_port).await;
    send(
        &mut ok_sock,
        &connect311_auth("ta101-simple-ok", "alice", b"alicepw"),
    )
    .await;
    let (head, body) = recv(&mut ok_sock).await;
    assert_eq!(head, 0x20);
    let (_, code_ok) = parse_connack311(&body);
    assert_eq!(code_ok, 0, "valid webhook credentials connect");

    let mut bad_v3 = dial(kernel.mqtt_port).await;
    send(
        &mut bad_v3,
        &connect311_auth("ta101-simple-bad-v3", "alice", b"wrong"),
    )
    .await;
    let (head, body) = recv(&mut bad_v3).await;
    assert_eq!(head, 0x20);
    let (_, code_bad) = parse_connack311(&body);
    assert_eq!(code_bad, 4, "v3.1.1 wrong password gets CONNACK 4");

    let mut bad_v5 = dial(kernel.mqtt_port).await;
    send(
        &mut bad_v5,
        &connect5_auth("ta101-simple-bad-v5", "alice", b"wrong"),
    )
    .await;
    let (head, body) = recv(&mut bad_v5).await;
    assert_eq!(head, 0x20);
    let (_, reason_bad, _) = parse_connack5(&body);
    assert_eq!(reason_bad, 0x86, "v5 wrong password gets CONNACK 0x86");
    assert_eq!(hook_state.auth_hits.load(Ordering::Relaxed), 3);

    hook_handle.abort();
    kernel.finish().await;
}

/// Two publish authorizers evaluate in sequence over real TCP sockets.
/// Local deny stops before the webhook; local allow delegates to the webhook.
/// Fails at `assert_eq!(body[2], 0x87, "webhook denies publish after local allow")` if broken.
#[tokio::test]
async fn ta_101_publish_two_authorizers_evaluated() {
    let (hook_port, hook_state, hook_handle) =
        start_verdict_webhook(vec![("alice", "YWxpY2Vwdw==")], "ta101/pub2/hook-deny").await;
    let extra =
        format!("\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}\"\ncache_ttl_secs = 0\n");
    let kernel = boot_kernel("ta101-pub-2authz", None, &extra).await;

    set_authz_settings(kernel.api_port, "allow", "ignore").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {
                "action": "publish",
                "permission": "deny",
                "topic": "ta101/pub2/local-deny"
            }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect311_auth("ta101-p2-sub", "alice", b"alicepw"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);
    send(&mut sub, &subscribe(1, &[("ta101/pub2/#", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5_auth("ta101-p2-pub", "alice", b"alicepw"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Local deny stops before webhook.
    send(
        &mut pub_sock,
        &publish5("ta101/pub2/local-deny", 1, 1, false, None, b"no-local"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body[2], 0x87, "local authorizer denies publish with 0x87");
    assert_eq!(
        hook_state.publish_hits.load(Ordering::Relaxed),
        0,
        "local deny skips webhook"
    );

    // Local allow delegates to webhook, which denies hook-deny.
    send(
        &mut pub_sock,
        &publish5("ta101/pub2/hook-deny", 2, 1, false, None, b"no-hook"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body[2], 0x87, "webhook denies publish after local allow");
    assert_eq!(hook_state.publish_hits.load(Ordering::Relaxed), 1);

    // Both local and webhook allow.
    send(
        &mut pub_sock,
        &publish5("ta101/pub2/allow", 3, 1, false, None, b"ok"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body,
        3u16.to_be_bytes(),
        "allowed publish acks packet id 3 with omitted reason 0"
    );
    assert_eq!(hook_state.publish_hits.load(Ordering::Relaxed), 2);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "ta101/pub2/allow");
    assert_eq!(msg.payload, b"ok");

    hook_handle.abort();
    kernel.finish().await;
}

/// Empty built-in rules with `no_match = "allow"` deliver publishes normally.
/// Fails at `assert_eq!(msg.payload, b"hello", "publish delivers with empty rules")` if broken.
#[tokio::test]
async fn ta_101_publish_auth_provider_empty_default_allows() {
    let kernel = spawn_kernel("ta101-pub-empty", None).await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;
    set_catch_all_rules(kernel.api_port, serde_json::json!([])).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta101-pe-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[("ta101/pubempty/topic", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta101-pe-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5("ta101/pubempty/topic", 1, 1, false, None, b"hello"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body,
        1u16.to_be_bytes(),
        "allowed publish acks packet id 1 with omitted reason 0"
    );

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.payload, b"hello", "publish delivers with empty rules");

    kernel.finish().await;
}

/// With no authorizer rules configured, publishes deliver by default.
/// Fails at `assert_eq!(msg.payload, b"hi", "publish delivers without authz rules")` if broken.
#[tokio::test]
async fn ta_101_publish_no_auth_available_delivers() {
    let kernel = spawn_kernel("ta101-pub-noauth", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta101-pna-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[("ta101/pubnoauth/topic", 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta101-pna-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta101/pubnoauth/topic", 1, 1, false, b"hi"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.payload, b"hi", "publish delivers without authz rules");

    kernel.finish().await;
}

/// Publishing QoS 1 to an invalid `#` topic closes the connection.
/// MQTT 5 sends DISCONNECT 0x82 before closing; sibling stays connected.
/// Fails at `assert!(matches!(closed_v3, Ok(Err(_))), "v3.1.1 wildcard publish closes socket")` if broken.
#[tokio::test]
async fn ta_101_publish_invalid_wildcard_topic_closes_client() {
    let kernel = spawn_kernel("ta101-pub-wild", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "ta101-wild-sib", true, 60).await);

    let mut v3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut v3, "ta101-wild-v3", true, 60).await);
    send(&mut v3, &publish311("#", 1, 1, false, b"1234")).await;
    let closed_v3 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v3)).await;
    assert!(
        matches!(closed_v3, Ok(Err(_))),
        "v3.1.1 wildcard publish closes socket"
    );

    let mut v5 = dial(kernel.mqtt_port).await;
    send(&mut v5, &connect5("ta101-wild-v5", true, 60, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut v5, &publish5("#", 2, 1, false, None, b"1234")).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head, 0xE0, "v5 wildcard publish gets DISCONNECT");
    assert_eq!(body, vec![0x82], "v5 DISCONNECT reason is 0x82");
    let closed_v5 = tokio::time::timeout(STEP, read_mqtt_packet(&mut v5)).await;
    assert!(
        matches!(closed_v5, Ok(Err(_))),
        "v5 wildcard publish closes socket after DISCONNECT"
    );

    send(&mut sibling, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sibling).await;
    assert_eq!(head, 0xD0, "sibling stays connected");
    assert!(body.is_empty());

    kernel.finish().await;
}

/// Empty built-in rules with `no_match = "allow"` grant subscriptions by default.
/// Fails at `assert_eq!(reasons, &[0x01], "subscribe granted with empty rules")` if broken.
#[tokio::test]
async fn ta_101_subscribe_auth_provider_empty_default_allows() {
    let kernel = spawn_kernel("ta101-sub-empty", None).await;
    set_authz_settings(kernel.api_port, "allow", "ignore").await;
    set_catch_all_rules(kernel.api_port, serde_json::json!([])).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta101-se-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub, &subscribe_v5(1, &[("ta101/subempty/a", 1)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    let (prop_len, used) = decode_varint(&body[2..]).expect("suback props");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(reasons, &[0x01], "subscribe granted with empty rules");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta101-se-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta101/subempty/a", 0, 0, false, b"sub-ok"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish5(head, &body).payload, b"sub-ok");

    kernel.finish().await;
}

/// With no authorizer rules configured, subscriptions succeed by default.
/// Fails at `assert_eq!(&body[2..], &[0x01], "subscribe granted without authz rules")` if broken.
#[tokio::test]
async fn ta_101_subscribe_no_auth_available_delivers() {
    let kernel = spawn_kernel("ta101-sub-noauth", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta101-sna-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[("ta101/subnoauth/a", 1)])).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[2..], &[0x01], "subscribe granted without authz rules");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta101-sna-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta101/subnoauth/a", 0, 0, false, b"sub-noauth"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish(head, &body).payload, b"sub-noauth");

    kernel.finish().await;
}

/// MQTT 3.1.1 3-topic SUBSCRIBE with one denied topic closes connection under `deny_action = "disconnect"`.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), "v3.1.1 denied subscribe closes socket")` if broken.
#[tokio::test]
async fn ta_101_subscribe_3_topics_denied_disconnects_mqtt3() {
    let kernel = spawn_kernel("ta101-sub3-disc-v3", None).await;
    set_authz_settings(kernel.api_port, "deny", "disconnect").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {"action": "subscribe", "permission": "allow", "topic": "ta101/sub3/v3/a"},
            {"action": "subscribe", "permission": "allow", "topic": "ta101/sub3/v3/c"}
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta101-sub3-v3", true, 60).await);
    send(
        &mut sub,
        &subscribe(
            1,
            &[
                ("ta101/sub3/v3/a", 0),
                ("ta101/sub3/v3/b", 0),
                ("ta101/sub3/v3/c", 0),
            ],
        ),
    )
    .await;

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "v3.1.1 receives SUBACK before close");
    assert_eq!(&body[2..], &[0x00, 0x80, 0x00], "denied topic gets 0x80");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "v3.1.1 denied subscribe closes socket"
    );

    kernel.finish().await;
}

/// MQTT 5 3-topic SUBSCRIBE with one denied topic sends DISCONNECT 0x87 and closes under `deny_action = "disconnect"`.
/// Fails at `assert_eq!(body, vec![0x87], "v5 denied subscribe sends DISCONNECT 0x87")` if broken.
#[tokio::test]
async fn ta_101_subscribe_3_topics_denied_disconnects_mqtt5() {
    let kernel = spawn_kernel("ta101-sub3-disc-v5", None).await;
    set_authz_settings(kernel.api_port, "deny", "disconnect").await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            {"action": "subscribe", "permission": "allow", "topic": "ta101/sub3/v5/a"},
            {"action": "subscribe", "permission": "allow", "topic": "ta101/sub3/v5/c"}
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta101-sub3-v5", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub,
        &subscribe_v5(
            1,
            &[
                ("ta101/sub3/v5/a", 0),
                ("ta101/sub3/v5/b", 0),
                ("ta101/sub3/v5/c", 0),
            ],
            0,
        ),
    )
    .await;

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "v5 receives SUBACK before DISCONNECT");
    let (prop_len, used) = decode_varint(&body[2..]).expect("suback props");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(reasons, &[0x00, 0x87, 0x00], "denied topic gets 0x87");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xE0, "v5 receives DISCONNECT");
    assert_eq!(
        body,
        vec![0x87],
        "v5 denied subscribe sends DISCONNECT 0x87"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "v5 denied subscribe closes socket after DISCONNECT"
    );

    kernel.finish().await;
}
