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
