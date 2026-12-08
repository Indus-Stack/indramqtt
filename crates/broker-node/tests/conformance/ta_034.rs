//! Conformance tests for basic MQTT authentication (part 34).
//!
//! Proves that the broker supports password-undefined rejection,
//! suppression of last will delivery when connection is denied,
//! default anonymous policy fallback when no authentication chain is configured,
//! built-in database username and password verification, and
//! quota-exceeded reason code 0x97 enforcement on MQTT 5
//! over real TCP sockets and management endpoints.

use super::support::*;
use std::time::Duration;

/// Builds an MQTT 3.1.1 CONNECT packet with a username and no password.
fn connect311_user(client_id: &str, clean: bool, keepalive: u16, username: &str) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    let flags = (if clean { 0x02 } else { 0x00 }) | 0x80;
    rest.push(flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5.0 CONNECT packet with a username and no password.
fn connect5_user(client_id: &str, clean: bool, keepalive: u16, username: &str) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    let flags = (if clean { 0x02 } else { 0x00 }) | 0x80;
    rest.push(flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 3.1.1 CONNECT packet with username and password credentials.
fn connect311_user_pass(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    username: &str,
    password: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    let flags = (if clean { 0x02 } else { 0x00 }) | 0x80 | 0x40;
    rest.push(flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    rest.extend_from_slice(&(password.len() as u16).to_be_bytes());
    rest.extend_from_slice(password);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5.0 CONNECT packet with username and password credentials.
fn connect5_user_pass(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    username: &str,
    password: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    let flags = (if clean { 0x02 } else { 0x00 }) | 0x80 | 0x40;
    rest.push(flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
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

/// Builds an MQTT 3.1.1 CONNECT packet with a Last Will, username, and password.
fn connect311_will_user_pass(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
    username: &str,
    password: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    rest.push(0xC6);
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

/// Boots a kernel with custom settings without the command-line anonymous override.
async fn boot_kernel_strict_auth(name: &str, extra_toml: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"lc-{run_tag}\"\n\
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
                 level = \"warn\"\n\
                 {extra_toml}",
                scratch.display(),
            ),
        )
        .expect("write indra.toml");
        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn real kernel");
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
                        && tokio::net::TcpStream::connect(("127.0.0.1", ws_port))
                            .await
                            .is_ok()
                    {
                        return Kernel {
                            child,
                            mqtt_port,
                            ws_port,
                            api_port,
                            scratch,
                            config_dir,
                        };
                    }
                }
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                panic!("kernel never opened API {api_port} and MQTT {mqtt_port}");
            }
            if let Ok(Some(_status)) = child.try_wait() {
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    panic!("kernel failed to boot after 3 attempts");
}

/// When a user has a password in the database, connecting without a password fails with a not-authorized CONNACK.
/// When the broker permits connecting without a password for an existing user,
/// `assert_eq!(code_v4, 4, "v4 connect without password for existing user must be rejected with bad credentials")` is the assertion that fails.
#[tokio::test]
async fn ta_034_password_undefined_rejected() {
    let kernel = spawn_kernel("ta-034-pw-undef", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Seed user with password in the database.
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v1/auth/users"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "username": "ta34-user-1",
                "password": "secret-password-1"
            }))
            .send(),
    )
    .await
    .expect("create user in time")
    .expect("create user send");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // Connect via MQTT 3.1.1 with username but no password.
    let mut sock_v4 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_v4,
        &connect311_user("ta34-cli-v4-nopass", true, 60, "ta34-user-1"),
    )
    .await;
    let (h4, b4) = recv(&mut sock_v4).await;
    assert_eq!(h4, 0x20);
    let (present_v4, code_v4) = parse_connack311(&b4);
    assert!(!present_v4);
    assert_eq!(
        code_v4, 4,
        "v4 connect without password for existing user must be rejected with bad credentials"
    );
    let closed_v4 = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_v4)).await;
    assert!(
        matches!(closed_v4, Ok(Err(_))),
        "socket must close after authentication refusal"
    );

    // Connect via MQTT 5.0 with username but no password.
    let mut sock_v5 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_v5,
        &connect5_user("ta34-cli-v5-nopass", true, 60, "ta34-user-1"),
    )
    .await;
    let (h5, b5) = recv(&mut sock_v5).await;
    assert_eq!(h5, 0x20);
    let (present_v5, reason_v5, _) = parse_connack5(&b5);
    assert!(!present_v5);
    assert_eq!(
        reason_v5, 0x86,
        "v5 connect without password for existing user must be rejected with 0x86"
    );
    let closed_v5 = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_v5)).await;
    assert!(
        matches!(closed_v5, Ok(Err(_))),
        "socket must close after authentication refusal"
    );

    kernel.finish().await;
}

/// When a client connection attempt is denied, the broker does not publish the configured Will message.
/// When the broker publishes a Will message upon connection denial,
/// `assert!(early.is_err(), "will message must not be published when connection was denied")` is the assertion that fails.
#[tokio::test]
async fn ta_034_will_message_not_published_when_connection_denied() {
    let kernel = spawn_kernel("ta-034-will-deny", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Seed subscriber user with valid credentials.
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v1/auth/users"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "username": "ta34-valid-sub",
                "password": "valid-pass-123"
            }))
            .send(),
    )
    .await
    .expect("create user in time")
    .expect("create user send");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // Connect subscriber with valid credentials.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect311_user_pass(
            "ta34-sub-cli",
            true,
            60,
            "ta34-valid-sub",
            b"valid-pass-123",
        ),
    )
    .await;
    let (h_sub, b_sub) = recv(&mut sub_sock).await;
    assert_eq!(h_sub, 0x20);
    let (_, code_sub) = parse_connack311(&b_sub);
    assert_eq!(code_sub, 0, "subscriber connects successfully");

    // Subscribe to will topic.
    send(&mut sub_sock, &subscribe(1, &[("ta34/will/status", 0)])).await;
    let (h_ack, _) = recv(&mut sub_sock).await;
    assert_eq!(h_ack, 0x90, "suback received");

    // Connect publisher with last will, but invalid credentials.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect311_will_user_pass(
            "ta34-pub-denied",
            60,
            "ta34/will/status",
            b"will-should-not-publish",
            "ta34-valid-sub",
            b"wrong-password",
        ),
    )
    .await;
    let (h_pub, b_pub) = recv(&mut pub_sock).await;
    assert_eq!(h_pub, 0x20);
    let (_, code_bad) = parse_connack311(&b_pub);
    assert_eq!(code_bad, 4, "unauthenticated client connection is rejected");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    assert!(matches!(closed, Ok(Err(_))), "rejected socket is closed");

    // Verify subscriber never receives the will message.
    let early = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        early.is_err(),
        "will message must not be published when connection was denied"
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// When no authentication chain is configured, connection handling falls back to the default anonymous access policy.
/// When the broker permits anonymous connection under strict authentication policy,
/// `assert_eq!(code_denied, 5, "anonymous connection is rejected when allow_anonymous is false")` is the assertion that fails.
#[tokio::test]
async fn ta_034_authn_not_configured_missing_chain_anonymous_policy() {
    // 1. Strict anonymous policy: rejected with not authorized.
    let kernel_strict =
        boot_kernel_strict_auth("ta-034-no-anon", "\n[auth]\nallow_anonymous = false\n").await;

    let mut sock_v4 = dial(kernel_strict.mqtt_port).await;
    send(&mut sock_v4, &connect311("ta34-anon-v4-denied", true, 60)).await;
    let (h4, b4) = recv(&mut sock_v4).await;
    assert_eq!(h4, 0x20);
    let (_, code_denied) = parse_connack311(&b4);
    assert_eq!(
        code_denied, 5,
        "anonymous connection is rejected when allow_anonymous is false"
    );

    let mut sock_v5 = dial(kernel_strict.mqtt_port).await;
    send(&mut sock_v5, &connect5("ta34-anon-v5-denied", true, 60, 0)).await;
    let (h5, b5) = recv(&mut sock_v5).await;
    assert_eq!(h5, 0x20);
    let (_, reason_denied, _) = parse_connack5(&b5);
    assert_eq!(
        reason_denied, 0x87,
        "anonymous connection is rejected with 0x87 when allow_anonymous is false"
    );

    kernel_strict.finish().await;

    // 2. Open anonymous policy: accepted.
    let kernel_open = spawn_kernel("ta-034-anon-ok", None).await;

    let mut sock_open_v4 = dial(kernel_open.mqtt_port).await;
    send(&mut sock_open_v4, &connect311("ta34-anon-v4-ok", true, 60)).await;
    let (ho4, bo4) = recv(&mut sock_open_v4).await;
    assert_eq!(ho4, 0x20);
    let (_, code_allowed) = parse_connack311(&bo4);
    assert_eq!(
        code_allowed, 0,
        "anonymous connection is accepted when allow_anonymous is true"
    );

    let mut sock_open_v5 = dial(kernel_open.mqtt_port).await;
    send(&mut sock_open_v5, &connect5("ta34-anon-v5-ok", true, 60, 0)).await;
    let (ho5, bo5) = recv(&mut sock_open_v5).await;
    assert_eq!(ho5, 0x20);
    let (_, reason_allowed, _) = parse_connack5(&bo5);
    assert_eq!(
        reason_allowed, 0,
        "anonymous connection is accepted on v5 when allow_anonymous is true"
    );

    send(&mut sock_open_v4, &[0xE0, 0x00]).await;
    send(&mut sock_open_v5, &[0xE0, 0x00]).await;
    kernel_open.finish().await;
}

/// The built-in database authenticator verifies username and password credentials to accept or reject the client connection.
/// When the broker fails to accept valid credentials,
/// `assert_eq!(code_ok, 0, "valid credentials accept connection")` is the assertion that fails.
#[tokio::test]
async fn ta_034_builtin_database_authentication() {
    let kernel = spawn_kernel("ta-034-db-auth", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Create user via management API.
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v1/auth/users"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "username": "ta34-db-alice",
                "password": "alice-good-pass"
            }))
            .send(),
    )
    .await
    .expect("create user in time")
    .expect("create user send");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // 1. Valid credentials connect on v4 and v5.
    let mut sock_ok_v4 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_ok_v4,
        &connect311_user_pass("ta34-db-ok4", true, 60, "ta34-db-alice", b"alice-good-pass"),
    )
    .await;
    let (hok4, bok4) = recv(&mut sock_ok_v4).await;
    assert_eq!(hok4, 0x20);
    let (_, code_ok) = parse_connack311(&bok4);
    assert_eq!(code_ok, 0, "valid credentials accept connection");
    send(&mut sock_ok_v4, &[0xE0, 0x00]).await;

    let mut sock_ok_v5 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_ok_v5,
        &connect5_user_pass("ta34-db-ok5", true, 60, "ta34-db-alice", b"alice-good-pass"),
    )
    .await;
    let (hok5, bok5) = recv(&mut sock_ok_v5).await;
    assert_eq!(hok5, 0x20);
    let (_, reason_ok, _) = parse_connack5(&bok5);
    assert_eq!(reason_ok, 0, "valid credentials accept connection on v5");
    send(&mut sock_ok_v5, &[0xE0, 0x00]).await;

    // 2. Invalid password rejects on v4 with 4 and v5 with 0x86.
    let mut sock_bad_v4 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_bad_v4,
        &connect311_user_pass("ta34-db-bad4", true, 60, "ta34-db-alice", b"wrong-pass"),
    )
    .await;
    let (hbad4, bbad4) = recv(&mut sock_bad_v4).await;
    assert_eq!(hbad4, 0x20);
    let (_, code_bad) = parse_connack311(&bbad4);
    assert_eq!(code_bad, 4, "invalid password rejects connection on v4");
    let closed_bad4 = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_bad_v4)).await;
    assert!(
        matches!(closed_bad4, Ok(Err(_))),
        "rejected socket is closed"
    );

    let mut sock_bad_v5 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_bad_v5,
        &connect5_user_pass("ta34-db-bad5", true, 60, "ta34-db-alice", b"wrong-pass"),
    )
    .await;
    let (hbad5, bbad5) = recv(&mut sock_bad_v5).await;
    assert_eq!(hbad5, 0x20);
    let (_, reason_bad, _) = parse_connack5(&bbad5);
    assert_eq!(
        reason_bad, 0x86,
        "invalid password rejects connection on v5"
    );
    let closed_bad5 = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_bad_v5)).await;
    assert!(
        matches!(closed_bad5, Ok(Err(_))),
        "rejected socket is closed"
    );

    // 3. Unknown user rejects on v4 and v5.
    let mut sock_unk_v4 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_unk_v4,
        &connect311_user_pass("ta34-db-unk4", true, 60, "unknown-user", b"some-pass"),
    )
    .await;
    let (hunk4, bunk4) = recv(&mut sock_unk_v4).await;
    assert_eq!(hunk4, 0x20);
    let (_, code_unk) = parse_connack311(&bunk4);
    assert_eq!(code_unk, 4, "unknown user rejects connection on v4");

    let mut sock_unk_v5 = dial(kernel.mqtt_port).await;
    send(
        &mut sock_unk_v5,
        &connect5_user_pass("ta34-db-unk5", true, 60, "unknown-user", b"some-pass"),
    )
    .await;
    let (hunk5, bunk5) = recv(&mut sock_unk_v5).await;
    assert_eq!(hunk5, 0x20);
    let (_, reason_unk, _) = parse_connack5(&bunk5);
    assert_eq!(reason_unk, 0x86, "unknown user rejects connection on v5");

    kernel.finish().await;
}

/// When authentication returns quota exceeded, an MQTT 5 connection fails with reason code 0x97.
/// When the broker permits a connection that exceeds max_connections quota,
/// `assert_eq!(reason2, 0x97, "connection exceeding max_connections quota fails with 0x97")` is the assertion that fails.
#[tokio::test]
async fn ta_034_quota_exceeded_returns_0x8b() {
    let kernel = spawn_kernel("ta-034-quota-8b", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Create user with max_connections = 1.
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v1/auth/users"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "username": "ta34-capped-user",
                "password": "capped-pass-1",
                "quotas": {
                    "max_connections": 1
                }
            }))
            .send(),
    )
    .await
    .expect("create user in time")
    .expect("create user send");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // First connection occupies the 1 available slot.
    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_user_pass(
            "ta34-quota-c1",
            true,
            60,
            "ta34-capped-user",
            b"capped-pass-1",
        ),
    )
    .await;
    let (h1, b1) = recv(&mut sock1).await;
    assert_eq!(h1, 0x20);
    let (_, reason1, _) = parse_connack5(&b1);
    assert_eq!(reason1, 0, "first connection within quota succeeds");

    // Second connection with different client id exceeds quota and fails with 0x97.
    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_user_pass(
            "ta34-quota-c2",
            true,
            60,
            "ta34-capped-user",
            b"capped-pass-1",
        ),
    )
    .await;
    let (h2, b2) = recv(&mut sock2).await;
    assert_eq!(h2, 0x20);
    let (_, reason2, _) = parse_connack5(&b2);
    assert_eq!(
        reason2, 0x97,
        "connection exceeding max_connections quota fails with 0x97"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock2)).await;
    assert!(matches!(closed, Ok(Err(_))), "rejected socket is closed");

    send(&mut sock1, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Starts a lightweight loopback HTTP server for webhook conformance tests.
async fn start_ta34_webhook<F, Fut>(handler: F) -> (tokio::task::JoinHandle<()>, String)
where
    F: Fn(axum::http::Request<axum::body::Body>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = (axum::http::StatusCode, String)> + Send + 'static,
{
    let handler = std::sync::Arc::new(handler);
    let app = axum::Router::new().fallback(move |req: axum::http::Request<axum::body::Body>| {
        let h = handler.clone();
        async move {
            let (status, body) = h(req).await;
            (
                status,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                body,
            )
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let url = format!(
        "http://{}",
        listener.local_addr().expect("webhook local addr")
    );
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (handle, url)
}

/// MQTT CONNECT succeeds (CONNACK 0x00) on a chain without a built-in DB authenticator.
/// On pre-fix trunk, `assert_eq!(reason, 0, "chain without built_in_database must allow valid CONNECT")` fails with 0x86.
#[tokio::test]
async fn ta_034_listener_scoped_chain_without_builtin_db() {
    let (hook_handle, hook_url) = start_ta34_webhook(|_req| async {
        (
            axum::http::StatusCode::OK,
            r#"{"result":"allow"}"#.to_string(),
        )
    })
    .await;

    let kernel = spawn_kernel("ta-034-no-builtin-chain", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("{hook_url}/auth"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}", "password": "${password}"}
        }))
        .send()
        .await
        .expect("register http authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_user_pass("ta34-nobdb-c1", true, 60, "alice", b"secret"),
    )
    .await;
    let (h, b) = recv(&mut sock).await;
    assert_eq!(h, 0x20);
    let (_, reason, _) = parse_connack5(&b);
    assert_eq!(
        reason, 0,
        "chain without built_in_database must allow valid CONNECT"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
    hook_handle.abort();
}

/// With ignore_backend_failures = true, MQTT CONNECT falls through a failing backend to the next authenticator or anonymous policy instead of 0x86.
/// On pre-fix trunk, `assert_eq!(reason, 0, "CONNECT must fall through failing backend when ignore_backend_failures is true")` fails with 0x86.
#[tokio::test]
async fn ta_034_authn_backend_failure_setting() {
    let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral");
    let dead_addr = dead_listener.local_addr().expect("dead addr");
    drop(dead_listener);

    let kernel = spawn_kernel("ta-034-authn-fail-setting", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("http://{dead_addr}/auth"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}"}
        }))
        .send()
        .await
        .expect("register unreachable http authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // Default ignore_backend_failures = false fails closed.
    let mut sock_fail = dial(kernel.mqtt_port).await;
    send(
        &mut sock_fail,
        &connect5_user_pass("ta34-bf-closed", true, 60, "alice", b"pw"),
    )
    .await;
    let (hf, bf) = recv(&mut sock_fail).await;
    assert_eq!(hf, 0x20);
    let (_, reason_fail, _) = parse_connack5(&bf);
    assert_ne!(
        reason_fail, 0,
        "default ignore_backend_failures=false refuses"
    );

    // Enable ignore_backend_failures = true via API -> falls through to anonymous policy (allow_anonymous = true).
    let res = http
        .put(format!("{base}/api/v5/authentication/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "ignore_backend_failures": true }))
        .send()
        .await
        .expect("enable ignore_backend_failures");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    let mut sock_ok = dial(kernel.mqtt_port).await;
    send(
        &mut sock_ok,
        &connect5_user_pass("ta34-bf-open", true, 60, "alice", b"pw"),
    )
    .await;
    let (ho, bo) = recv(&mut sock_ok).await;
    assert_eq!(ho, 0x20);
    let (_, reason, _) = parse_connack5(&bo);
    assert_eq!(
        reason, 0,
        "CONNECT must fall through failing backend when ignore_backend_failures is true"
    );

    send(&mut sock_ok, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// With all chain authenticators disabled, MQTT CONNECT applies allow_anonymous (0x00 when true, 0x87 when false).
/// On pre-fix trunk, `assert_eq!(reason_open, 0, "all-disabled chain with allow_anonymous=true must accept CONNECT")` fails with 0x86.
#[tokio::test]
async fn ta_034_authn_not_configured_empty_chain() {
    let http = reqwest::Client::new();

    // 1. allow_anonymous = true with disabled authenticator.
    let kernel_open = spawn_kernel("ta-034-empty-chain-open", None).await;
    let base_open = format!("http://127.0.0.1:{}", kernel_open.api_port);
    let res = http
        .post(format!("{base_open}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database",
            "enable": false
        }))
        .send()
        .await
        .expect("create disabled authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut sock_open = dial(kernel_open.mqtt_port).await;
    send(&mut sock_open, &connect5("ta34-ec-open", true, 60, 0)).await;
    let (ho, bo) = recv(&mut sock_open).await;
    assert_eq!(ho, 0x20);
    let (_, reason_open, _) = parse_connack5(&bo);
    assert_eq!(
        reason_open, 0,
        "all-disabled chain with allow_anonymous=true must accept CONNECT"
    );
    send(&mut sock_open, &[0xE0, 0x00]).await;
    kernel_open.finish().await;

    // 2. allow_anonymous = false with disabled authenticator -> 0x87.
    let kernel_strict = boot_kernel_strict_auth(
        "ta-034-empty-chain-strict",
        "\n[auth]\nallow_anonymous = false\n",
    )
    .await;
    let base_strict = format!("http://127.0.0.1:{}", kernel_strict.api_port);
    let res = http
        .post(format!("{base_strict}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database",
            "enable": false
        }))
        .send()
        .await
        .expect("create disabled authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut sock_strict = dial(kernel_strict.mqtt_port).await;
    send(&mut sock_strict, &connect5("ta34-ec-strict", true, 60, 0)).await;
    let (hs, bs) = recv(&mut sock_strict).await;
    assert_eq!(hs, 0x20);
    let (_, reason_strict, _) = parse_connack5(&bs);
    assert_eq!(
        reason_strict, 0x87,
        "all-disabled chain with allow_anonymous=false must reject with 0x87"
    );
    kernel_strict.finish().await;
}

/// MQTT CONNECT sends rendered URL/query (%u, %c) and custom headers to the HTTP webhook and accepts CONNACK 0x00.
/// On pre-fix trunk, `assert_eq!(reason, 0, "HTTP webhook with URL/query/header templating must allow valid CONNECT")` fails with 0x86.
#[tokio::test]
async fn ta_034_http_webhook_templating() {
    let seen_uri = std::sync::Arc::new(parking_lot::Mutex::new(String::new()));
    let seen_user_hdr = std::sync::Arc::new(parking_lot::Mutex::new(String::new()));
    let seen_client_hdr = std::sync::Arc::new(parking_lot::Mutex::new(String::new()));

    let u_uri = seen_uri.clone();
    let u_hdr = seen_user_hdr.clone();
    let c_hdr = seen_client_hdr.clone();

    let (hook_handle, hook_url) = start_ta34_webhook(move |req| {
        let u_uri = u_uri.clone();
        let u_hdr = u_hdr.clone();
        let c_hdr = c_hdr.clone();
        async move {
            *u_uri.lock() = req.uri().to_string();
            if let Some(v) = req
                .headers()
                .get("x-mqtt-user")
                .and_then(|v| v.to_str().ok())
            {
                *u_hdr.lock() = v.to_string();
            }
            if let Some(v) = req
                .headers()
                .get("x-mqtt-client")
                .and_then(|v| v.to_str().ok())
            {
                *c_hdr.lock() = v.to_string();
            }
            (
                axum::http::StatusCode::OK,
                r#"{"result":"allow"}"#.to_string(),
            )
        }
    })
    .await;

    let kernel = spawn_kernel("ta-034-webhook-tmpl", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("{hook_url}/check?user=%u&client=%c"),
            "headers": {
                "content-type": "application/json",
                "x-mqtt-user": "%u",
                "x-mqtt-client": "%c"
            },
            "body": {"username": "${username}", "password": "${password}"}
        }))
        .send()
        .await
        .expect("register templated webhook");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_user_pass("ta34-tmpl-cid", true, 60, "ta34-tmpl-user", b"pw123"),
    )
    .await;
    let (h, b) = recv(&mut sock).await;
    assert_eq!(h, 0x20);
    let (_, reason, _) = parse_connack5(&b);
    assert_eq!(
        reason, 0,
        "HTTP webhook with URL/query/header templating must allow valid CONNECT"
    );
    assert_eq!(
        seen_uri.lock().as_str(),
        "/check?user=ta34-tmpl-user&client=ta34-tmpl-cid"
    );
    assert_eq!(seen_user_hdr.lock().as_str(), "ta34-tmpl-user");
    assert_eq!(seen_client_hdr.lock().as_str(), "ta34-tmpl-cid");

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
    hook_handle.abort();
}

/// When the HTTP webhook is unreachable, MQTT CONNECT obeys the configured backend_failure / ignore_backend_failures policy.
/// On pre-fix trunk, `assert_eq!(reason, 0, "unreachable HTTP webhook with backend_failure=ignore must fall through")` fails with 0x86.
#[tokio::test]
async fn ta_034_http_backend_failure_policy() {
    let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral");
    let dead_addr = dead_listener.local_addr().expect("dead addr");
    drop(dead_listener);

    let kernel = spawn_kernel("ta-034-hook-bf", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("http://{dead_addr}/auth"),
            "backend_failure": "ignore",
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}"}
        }))
        .send()
        .await
        .expect("register webhook with backend_failure=ignore");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // Also add built_in_database behind it to prove fallthrough works.
    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database"
        }))
        .send()
        .await
        .expect("register built_in_database");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!("{base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "username": "ta34-bf-user",
            "password": "bf-password"
        }))
        .send()
        .await
        .expect("create user");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_user_pass("ta34-bf-c1", true, 60, "ta34-bf-user", b"bf-password"),
    )
    .await;
    let (h, b) = recv(&mut sock).await;
    assert_eq!(h, 0x20);
    let (_, reason, _) = parse_connack5(&b);
    assert_eq!(
        reason, 0,
        "unreachable HTTP webhook with backend_failure=ignore must fall through"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// MQTT v5/v4 CONNECT receives 0x87/5 for webhook deny and 0x86/4 for deny_bad_credentials.
/// On pre-fix trunk, `assert_eq!(reason_deny, 0x87, "v5 deny verdict must return 0x87")` fails with 0x86.
#[tokio::test]
async fn ta_034_deny_connack_reason_code() {
    let (hook_handle, hook_url) = start_ta34_webhook(|req| async move {
        let query = req.uri().query().unwrap_or("");
        if query.contains("badcred") {
            (
                axum::http::StatusCode::OK,
                r#"{"result":"deny_bad_credentials"}"#.to_string(),
            )
        } else {
            (
                axum::http::StatusCode::OK,
                r#"{"result":"deny"}"#.to_string(),
            )
        }
    })
    .await;

    let kernel = spawn_kernel("ta-034-deny-rc", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("{hook_url}/auth?user=%u"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}"}
        }))
        .send()
        .await
        .expect("register http authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // 1. result=deny -> v5 0x87, v4 5
    let mut s5_deny = dial(kernel.mqtt_port).await;
    send(
        &mut s5_deny,
        &connect5_user_pass("ta34-d5", true, 60, "denied_user", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s5_deny).await;
    assert_eq!(h, 0x20);
    let (_, reason_deny, _) = parse_connack5(&b);
    assert_eq!(reason_deny, 0x87, "v5 deny verdict must return 0x87");

    let mut s4_deny = dial(kernel.mqtt_port).await;
    send(
        &mut s4_deny,
        &connect311_user_pass("ta34-d4", true, 60, "denied_user", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s4_deny).await;
    assert_eq!(h, 0x20);
    let (_, code_deny) = parse_connack311(&b);
    assert_eq!(code_deny, 5, "v4 deny verdict must return 5");

    // 2. result=deny_bad_credentials -> v5 0x86, v4 4
    let mut s5_bad = dial(kernel.mqtt_port).await;
    send(
        &mut s5_bad,
        &connect5_user_pass("ta34-bc5", true, 60, "badcred_user", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s5_bad).await;
    assert_eq!(h, 0x20);
    let (_, reason_bad, _) = parse_connack5(&b);
    assert_eq!(
        reason_bad, 0x86,
        "v5 deny_bad_credentials verdict must return 0x86"
    );

    let mut s4_bad = dial(kernel.mqtt_port).await;
    send(
        &mut s4_bad,
        &connect311_user_pass("ta34-bc4", true, 60, "badcred_user", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s4_bad).await;
    assert_eq!(h, 0x20);
    let (_, code_bad) = parse_connack311(&b);
    assert_eq!(code_bad, 4, "v4 deny_bad_credentials verdict must return 4");

    kernel.finish().await;
    hook_handle.abort();
}

/// MQTT CONNECT evaluates webhook {"result":"ignore"} by falling through to the next authenticator in the chain.
/// On pre-fix trunk, `assert_eq!(reason, 0, "webhook ignore verdict must fall through to built_in_database")` fails with 0x86.
#[tokio::test]
async fn ta_034_ignore_allow_deny() {
    let (hook_handle, hook_url) = start_ta34_webhook(|_req| async {
        (
            axum::http::StatusCode::OK,
            r#"{"result":"ignore"}"#.to_string(),
        )
    })
    .await;

    let kernel = spawn_kernel("ta-034-ignore-fallthrough", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("{hook_url}/auth"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}"}
        }))
        .send()
        .await
        .expect("register http authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "built_in_database"
        }))
        .send()
        .await
        .expect("register built_in_database");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!("{base}/api/v1/auth/users"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "username": "ta34-ign-user",
            "password": "ign-password"
        }))
        .send()
        .await
        .expect("create user");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_user_pass("ta34-ign-c1", true, 60, "ta34-ign-user", b"ign-password"),
    )
    .await;
    let (h, b) = recv(&mut sock).await;
    assert_eq!(h, 0x20);
    let (_, reason, _) = parse_connack5(&b);
    assert_eq!(
        reason, 0,
        "webhook ignore verdict must fall through to built_in_database"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
    hook_handle.abort();
}

/// MQTT client authenticated with webhook {"result":"allow","is_superuser":true} publishes and subscribes past deny ACL rules.
/// On pre-fix trunk, `assert_eq!(sub_code, 0, "superuser must bypass deny subscribe ACL")` fails with 0x87.
#[tokio::test]
async fn ta_034_is_superuser() {
    let (hook_handle, hook_url) = start_ta34_webhook(|req| async move {
        let query = req.uri().query().unwrap_or("");
        if query.contains("super") {
            (
                axum::http::StatusCode::OK,
                r#"{"result":"allow","is_superuser":true}"#.to_string(),
            )
        } else {
            (
                axum::http::StatusCode::OK,
                r#"{"result":"allow","is_superuser":false}"#.to_string(),
            )
        }
    })
    .await;

    let kernel = spawn_kernel("ta-034-superuser", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("{hook_url}/auth?user=%u"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}"}
        }))
        .send()
        .await
        .expect("register http authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules/all"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                { "action": "all", "permission": "deny", "topic": "ta34/restricted/#" }
            ]
        }))
        .send()
        .await
        .expect("add deny all rule");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    // Superuser connects, subscribes, and publishes to denied topic.
    let mut su_sock = dial(kernel.mqtt_port).await;
    send(
        &mut su_sock,
        &connect5_user_pass("ta34-su-c1", true, 60, "super_admin", b"pw"),
    )
    .await;
    let (hc, bc) = recv(&mut su_sock).await;
    assert_eq!(hc, 0x20);
    assert_eq!(parse_connack5(&bc).1, 0);

    send(
        &mut su_sock,
        &subscribe_v5(1, &[("ta34/restricted/topic", 1)], 0),
    )
    .await;
    let (hs, bs) = recv(&mut su_sock).await;
    assert_eq!(hs, 0x90);
    let sub_code = *bs.last().expect("suback code");
    assert_eq!(sub_code, 1, "superuser must bypass deny subscribe ACL");

    send(
        &mut su_sock,
        &publish5("ta34/restricted/topic", 2, 1, false, None, b"su-msg"),
    )
    .await;
    let (ha, ba) = recv(&mut su_sock).await;
    assert_eq!(ha, 0x40, "superuser QoS 1 publish receives PUBACK");
    assert!(ba.len() < 3 || ba[2] == 0x00, "superuser publish succeeds");

    // Non-superuser is denied.
    let mut reg_sock = dial(kernel.mqtt_port).await;
    send(
        &mut reg_sock,
        &connect5_user_pass("ta34-reg-c1", true, 60, "regular_user", b"pw"),
    )
    .await;
    let (hr, br) = recv(&mut reg_sock).await;
    assert_eq!(hr, 0x20);
    assert_eq!(parse_connack5(&br).1, 0);

    send(
        &mut reg_sock,
        &subscribe_v5(1, &[("ta34/restricted/topic", 1)], 0),
    )
    .await;
    let (hsr, bsr) = recv(&mut reg_sock).await;
    assert_eq!(hsr, 0x90);
    assert_ne!(
        *bsr.last().expect("suback code"),
        1,
        "non-superuser subscribe must be denied"
    );

    send(&mut su_sock, &[0xE0, 0x00]).await;
    send(&mut reg_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
    hook_handle.abort();
}

/// MQTT v5/v4 CONNECT receives 0x87/5 when the webhook returns malformed JSON or HTTP 5xx and ignore_backend_failures is false.
/// On pre-fix trunk, `assert_eq!(reason_5xx, 0x87, "v5 HTTP 5xx response must fail closed with 0x87")` fails with 0x86.
#[tokio::test]
async fn ta_034_malformed_response() {
    let (hook_handle, hook_url) = start_ta34_webhook(|req| async move {
        let query = req.uri().query().unwrap_or("");
        if query.contains("err500") {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        } else {
            (axum::http::StatusCode::OK, "{not valid json".to_string())
        }
    })
    .await;

    let kernel = spawn_kernel("ta-034-malformed", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .post(format!("{base}/api/v5/authentication"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "mechanism": "password_based",
            "backend": "http",
            "method": "post",
            "url": format!("{hook_url}/auth?mode=%u"),
            "headers": {"content-type": "application/json"},
            "body": {"username": "${username}"}
        }))
        .send()
        .await
        .expect("register http authenticator");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // 1. Malformed JSON -> v5 0x87, v4 5
    let mut s5_bad = dial(kernel.mqtt_port).await;
    send(
        &mut s5_bad,
        &connect5_user_pass("ta34-mj5", true, 60, "badjson", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s5_bad).await;
    assert_eq!(h, 0x20);
    assert_eq!(
        parse_connack5(&b).1,
        0x87,
        "v5 malformed JSON response must fail closed with 0x87"
    );

    let mut s4_bad = dial(kernel.mqtt_port).await;
    send(
        &mut s4_bad,
        &connect311_user_pass("ta34-mj4", true, 60, "badjson", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s4_bad).await;
    assert_eq!(h, 0x20);
    assert_eq!(
        parse_connack311(&b).1,
        5,
        "v4 malformed JSON response must fail closed with 5"
    );

    // 2. HTTP 5xx -> v5 0x87, v4 5
    let mut s5_500 = dial(kernel.mqtt_port).await;
    send(
        &mut s5_500,
        &connect5_user_pass("ta34-5xx5", true, 60, "err500", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s5_500).await;
    assert_eq!(h, 0x20);
    let (_, reason_5xx, _) = parse_connack5(&b);
    assert_eq!(
        reason_5xx, 0x87,
        "v5 HTTP 5xx response must fail closed with 0x87"
    );

    let mut s4_500 = dial(kernel.mqtt_port).await;
    send(
        &mut s4_500,
        &connect311_user_pass("ta34-5xx4", true, 60, "err500", b"pw"),
    )
    .await;
    let (h, b) = recv(&mut s4_500).await;
    assert_eq!(h, 0x20);
    assert_eq!(
        parse_connack311(&b).1,
        5,
        "v4 HTTP 5xx response must fail closed with 5"
    );

    kernel.finish().await;
    hook_handle.abort();
}

/// PUT /api/v5/authorization/settings with ignore_backend_failures=true returns 200 and allows MQTT SUBSCRIBE/PUBLISH to fall through a failing authorizer.
/// On pre-fix trunk, `assert_eq!(sub_code, 1, "SUBSCRIBE must fall through failing authorizer when ignore_backend_failures is true")` fails with 0x87.
#[tokio::test]
async fn ta_034_authz_backend_failure_setting() {
    let kernel = spawn_kernel("ta-034-authz-bf", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Disable built_in_database authorizer so no active authorizer can evaluate.
    let res = http
        .post(format!("{base}/api/v5/authorization/sources"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "type": "built_in_database",
            "enable": false
        }))
        .send()
        .await
        .expect("disable built_in_database authorizer");
    if matches!(
        res.status(),
        reqwest::StatusCode::CONFLICT | reqwest::StatusCode::BAD_REQUEST
    ) {
        let put_res = http
            .put(format!(
                "{base}/api/v5/authorization/sources/built_in_database"
            ))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "type": "built_in_database",
                "enable": false
            }))
            .send()
            .await
            .expect("put built_in_database authorizer");
        assert!(
            put_res.status().is_success(),
            "put built_in_database authorizer status: {}",
            put_res.status()
        );
    } else {
        assert!(
            res.status().is_success(),
            "disable built_in_database authorizer status: {}",
            res.status()
        );
    }

    // Set no_match=allow, ignore_backend_failures=false first -> denied.
    let res = http
        .put(format!("{base}/api/v5/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "allow",
            "deny_action": "ignore",
            "ignore_backend_failures": false
        }))
        .send()
        .await
        .expect("update authz settings false");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta34-az-bf", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0, 0x20);

    send(&mut sock, &subscribe_v5(1, &[("ta34/az/test", 1)], 0)).await;
    let (hs1, bs1) = recv(&mut sock).await;
    assert_eq!(hs1, 0x90);
    assert_ne!(
        *bs1.last().expect("suback code"),
        1,
        "failing authorizer with ignore_backend_failures=false denies"
    );

    // Enable ignore_backend_failures=true -> falls through to no_match=allow.
    let res = http
        .put(format!("{base}/api/v5/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "allow",
            "deny_action": "ignore",
            "ignore_backend_failures": true
        }))
        .send()
        .await
        .expect("update authz settings true");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    send(&mut sock, &subscribe_v5(2, &[("ta34/az/test", 1)], 0)).await;
    let (hs2, bs2) = recv(&mut sock).await;
    assert_eq!(hs2, 0x90);
    let sub_code = *bs2.last().expect("suback code");
    assert_eq!(
        sub_code, 1,
        "SUBSCRIBE must fall through failing authorizer when ignore_backend_failures is true"
    );

    send(
        &mut sock,
        &publish5("ta34/az/test", 3, 1, false, None, b"allowed-fallthrough"),
    )
    .await;
    let (hp, bp) = recv(&mut sock).await;
    assert_eq!(hp, 0x40);
    assert!(
        bp.len() < 3 || bp[2] == 0x00,
        "PUBLISH must also fall through"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
