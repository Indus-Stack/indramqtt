//! Integration tests for MN-17 items 1-6 over real MQTT sockets and the
//! HTTP management API. Each test boots a real kernel subprocess.

#![allow(dead_code)]

#[path = "../../broker-auth/src/jwks_test_support.rs"]
mod jwks_test_support;

#[path = "reauth/reauth_harness.rs"]
mod reauth_harness;

use reauth_harness::*;
use std::time::Duration;

const SHORT_QUIET: Duration = Duration::from_millis(300);

/// Custom kernel boot that sets the REAUTH_TIMEOUT_SECS environment
/// variable so item 4's timeout test completes in under 3 seconds.
async fn boot_with_short_reauth(name: &str, extra_toml: &str, timeout_secs: u64) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        let bl_port = ephemeral_port();
        let mqtt_port = ephemeral_port();
        let api_port = ephemeral_port();
        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"pv14-{run_tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
                 \n\
                 [listeners.tcp]\n\
                 bind = \"127.0.0.1:{mqtt_port}\"\n\
                 native = true\n\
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
                 {extra_toml}",
                scratch.display(),
            ),
        )
        .expect("write indra.toml");
        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .env("REAUTH_TIMEOUT_SECS", timeout_secs.to_string())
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
                HEALTH_POLL_TIMEOUT,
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
            if std::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                panic!("kernel never opened API {api_port} and MQTT {mqtt_port}");
            }
            if let Ok(Some(status)) = child.try_wait() {
                let _ = child.kill().await;
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                if attempt >= 3 {
                    panic!("kernel exited during boot: {status}");
                }
                break;
            }
            tokio::time::sleep(BOOT_POLL_INTERVAL).await;
        }
    }
    panic!("kernel never started after retries");
}

/// Subject that `TestSigningKey::mint` puts in every CONNECT token, so a
/// re-auth token with the same subject passes the owner check.
const CONNECT_SUBJECT: &str = "device-1";

/// Mint a JWT with a `client_id` claim but no `exp` claim. The `sub` claim
/// carries the CONNECT token's subject; the `client_id` claim carries the
/// connection's client id.
fn mint_jwt_no_exp_client_id(
    signing: &jwks_test_support::TestSigningKey,
    issuer: &str,
    audience: &str,
    subject: &str,
    client_id: &str,
) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock reads")
        .as_secs() as i64;
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(signing.kid.clone());
    let key = jsonwebtoken::EncodingKey::from_rsa_der(&signing.private_der);
    let claims = serde_json::json!({
        "sub": subject,
        "client_id": client_id,
        "iss": issuer,
        "aud": audience,
        "iat": now,
    });
    jsonwebtoken::encode(&header, &claims, &key).expect("token mints")
}

/// Mint a JWT with a `client_id` claim and a short `exp`.
fn mint_jwt_short_exp_client_id(
    signing: &jwks_test_support::TestSigningKey,
    issuer: &str,
    audience: &str,
    client_id: &str,
    exp_offset_secs: i64,
) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock reads")
        .as_secs() as i64;
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(signing.kid.clone());
    let key = jsonwebtoken::EncodingKey::from_rsa_der(&signing.private_der);
    let claims = serde_json::json!({
        "sub": client_id,
        "client_id": client_id,
        "iss": issuer,
        "aud": audience,
        "iat": now,
        "exp": now + exp_offset_secs,
    });
    jsonwebtoken::encode(&header, &claims, &key).expect("token mints")
}

fn jwks_extra_toml(jwks_url: &str, cert_path: &std::path::Path) -> String {
    format!(
        "\n[jwks]\n\
         url = \"{}\"\n\
         issuer = \"https://issuer.example\"\n\
         audience = \"indra-mqtt\"\n\
         ca_cert = \"{}\"\n",
        jwks_url,
        cert_path.display()
    )
}

async fn get_client_json(api_port: u16, client_id: &str) -> serde_json::Value {
    let base = format!("http://127.0.0.1:{api_port}");
    let resp = reqwest::Client::new()
        .get(format!("{base}/api/v5/clients/{client_id}"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("client GET sends");
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::OK,
        "client GET status for {client_id}"
    );
    resp.json().await.expect("client GET json")
}

#[tokio::test]
async fn item1_second_auth_0x19_during_scram_reauth_disconnects_0x82() {
    let kernel = boot_kernel("item1", "\n[auth]\nallow_anonymous = true\n").await;
    let mut sock = connect_scram_ok(kernel.mqtt_port, "client-item1", SCRAM_PASSWORD, None).await;

    // Start SCRAM re-authentication.
    let client_nonce = "rOprNGfwEbeRWgbNEkqO";
    let client_first = format!("n={SCRAM_USER},r={client_nonce}");
    send(
        &mut sock,
        &auth_packet(0x19, Some("SCRAM-SHA-256"), Some(client_first.as_bytes())),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0xF0, "server continue on re-auth start");
    let (reason, _, data) = parse_auth(&body);
    assert_eq!(reason, 0x18, "server-first uses continue");
    let server_first = String::from_utf8(data.expect("server-first data")).expect("UTF-8");

    // Send a second AUTH 0x19 while the SCRAM exchange is open.
    send(
        &mut sock,
        &auth_packet(0x19, Some("SCRAM-SHA-256"), Some(client_first.as_bytes())),
    )
    .await;
    expect_disconnect(&mut sock, 0x82).await;

    // The client-first nonce is not reused; drop the server-first value.
    let _ = server_first;
    kernel.finish().await;
}

#[tokio::test]
async fn item2_jwt_reauth_short_exp_reschedules_timer() {
    let signing = jwks_test_support::TestSigningKey::generate("item2-short");
    let jwks = jwks_test_support::TestJwksServer::start(vec![signing.jwk_json()]).await;
    let cert_path = std::env::temp_dir().join(format!(
        "item2-short-{}-{}.pem",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock reads")
            .as_nanos()
    ));
    std::fs::write(&cert_path, jwks_test_support::TEST_CERT_PEM).expect("cert writes");
    let extra = jwks_extra_toml(&jwks.url(), &cert_path);
    let kernel = boot_kernel("item2-short", &extra).await;

    // Connect with a long-lived JWT.
    let token = signing.mint("https://issuer.example", "indra-mqtt", 3600, false);
    let mut sock = connect_jwt_ok(kernel.mqtt_port, "client-item2-short", &token, None).await;

    // Re-authenticate with a JWT that expires in 2 seconds.
    let short_token = signing.mint("https://issuer.example", "indra-mqtt", 2, false);
    send(
        &mut sock,
        &auth_packet(0x19, Some("JWT"), Some(short_token.as_bytes())),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0xF0, "kernel answers with AUTH on re-auth");
    assert_eq!(parse_auth(&body).0, 0x00, "re-authentication succeeds");

    // Wait past the 2-second deadline; the broker must disconnect at the new deadline.
    tokio::time::sleep(Duration::from_secs(3)).await;
    expect_disconnect(&mut sock, 0x87).await;

    kernel.finish().await;
}

#[tokio::test]
async fn item2b_jwt_reauth_no_exp_cancels_timer() {
    let signing = jwks_test_support::TestSigningKey::generate("item2b-noexp");
    let jwks = jwks_test_support::TestJwksServer::start(vec![signing.jwk_json()]).await;
    let cert_path = std::env::temp_dir().join(format!(
        "item2b-noexp-{}-{}.pem",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock reads")
            .as_nanos()
    ));
    std::fs::write(&cert_path, jwks_test_support::TEST_CERT_PEM).expect("cert writes");
    let extra = jwks_extra_toml(&jwks.url(), &cert_path);
    let kernel = boot_kernel("item2b-noexp", &extra).await;

    // Connect with a JWT that expires in 5 seconds (timer is active).
    let short_token = signing.mint("https://issuer.example", "indra-mqtt", 5, false);
    let mut sock = connect_jwt_ok(kernel.mqtt_port, "client-item2b", &short_token, None).await;

    // Re-authenticate with a JWT carrying no exp claim: the active timer is cancelled.
    let no_exp_token = mint_jwt_no_exp_client_id(
        &signing,
        "https://issuer.example",
        "indra-mqtt",
        CONNECT_SUBJECT,
        "client-item2b",
    );
    send(
        &mut sock,
        &auth_packet(0x19, Some("JWT"), Some(no_exp_token.as_bytes())),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0xF0, "kernel answers with AUTH on re-auth");
    assert_eq!(parse_auth(&body).0, 0x00, "re-authentication succeeds");

    // Wait past the original 5-second deadline; the connection must stay open.
    tokio::time::sleep(Duration::from_secs(6)).await;

    // Prove the connection is still alive with a PINGREQ/PINGRESP round trip.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head & 0xF0,
        0xD0,
        "PINGRESP expected on still-open connection after no-exp re-auth"
    );
    assert_eq!(body.len(), 0, "PINGRESP has empty body");

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

#[tokio::test]
async fn item3_jwt_reauth_different_client_id_disconnects_0x87() {
    let signing = jwks_test_support::TestSigningKey::generate("item3-cid");
    let jwks = jwks_test_support::TestJwksServer::start(vec![signing.jwk_json()]).await;
    let cert_path = std::env::temp_dir().join(format!(
        "item3-cid-{}-{}.pem",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock reads")
            .as_nanos()
    ));
    std::fs::write(&cert_path, jwks_test_support::TEST_CERT_PEM).expect("cert writes");
    let extra = jwks_extra_toml(&jwks.url(), &cert_path);
    let kernel = boot_kernel("item3-cid", &extra).await;

    // Connect with JWT carrying client_id = "client-item3".
    let token = signing.mint("https://issuer.example", "indra-mqtt", 3600, false);
    let mut sock = connect_jwt_ok(kernel.mqtt_port, "client-item3", &token, None).await;

    // Re-authenticate with a JWT carrying a different client_id claim.
    let wrong_cid_token = mint_jwt_short_exp_client_id(
        &signing,
        "https://issuer.example",
        "indra-mqtt",
        "different-cid",
        3600,
    );
    send(
        &mut sock,
        &auth_packet(0x19, Some("JWT"), Some(wrong_cid_token.as_bytes())),
    )
    .await;
    expect_disconnect(&mut sock, 0x87).await;

    kernel.finish().await;
}

#[tokio::test]
async fn item3b_jwt_reauth_preserves_connect_attributes() {
    let signing = jwks_test_support::TestSigningKey::generate("item3b-attrs");
    let jwks = jwks_test_support::TestJwksServer::start(vec![signing.jwk_json()]).await;
    let cert_path = std::env::temp_dir().join(format!(
        "item3b-attrs-{}-{}.pem",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock reads")
            .as_nanos()
    ));
    std::fs::write(&cert_path, jwks_test_support::TEST_CERT_PEM).expect("cert writes");
    let extra = jwks_extra_toml(&jwks.url(), &cert_path);
    let kernel = boot_kernel("item3b-attrs", &extra).await;
    let api_port = kernel.api_port;

    // Connect with JWT: keepalive=60, clean_start=true, username="item3b-user".
    let token = signing.mint("https://issuer.example", "indra-mqtt", 3600, false);
    let mut sock = connect_jwt_ok(kernel.mqtt_port, "client-item3b", &token, None).await;

    // Read CONNECT attributes before re-auth.
    let before = get_client_json(api_port, "client-item3b").await;
    let before_keepalive = before["keepalive"].clone();
    let before_clean_start = before["clean_start"].clone();
    let before_proto_ver = before["proto_ver"].clone();
    let before_username = before["username"].clone();

    // Re-authenticate with a fresh JWT (same client_id).
    let renewed = signing.mint("https://issuer.example", "indra-mqtt", 7200, false);
    send(
        &mut sock,
        &auth_packet(0x19, Some("JWT"), Some(renewed.as_bytes())),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0xF0, "kernel answers with AUTH on re-auth");
    assert_eq!(parse_auth(&body).0, 0x00, "re-authentication succeeds");

    // Read CONNECT attributes after re-auth; they must be unchanged.
    let after = get_client_json(api_port, "client-item3b").await;
    assert_eq!(
        after["keepalive"], before_keepalive,
        "keepalive unchanged after re-auth"
    );
    assert_eq!(
        after["clean_start"], before_clean_start,
        "clean_start unchanged after re-auth"
    );
    assert_eq!(
        after["proto_ver"], before_proto_ver,
        "proto_ver unchanged after re-auth"
    );
    assert_eq!(
        after["username"], before_username,
        "username unchanged after re-auth"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn item4_reauth_timeout_disconnects_0x87() {
    // Boot with REAUTH_TIMEOUT_SECS=2 so the timeout fires quickly.
    let kernel = boot_with_short_reauth("item4", "\n[auth]\nallow_anonymous = true\n", 2).await;

    let mut sock = connect_scram_ok(kernel.mqtt_port, "client-item4", SCRAM_PASSWORD, None).await;

    // Start SCRAM re-authentication but never complete it.
    let client_nonce = "rOprNGfwEbeRWgbNEkqO";
    let client_first = format!("n={SCRAM_USER},r={client_nonce}");
    send(
        &mut sock,
        &auth_packet(0x19, Some("SCRAM-SHA-256"), Some(client_first.as_bytes())),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0xF0, "server continue on re-auth start");

    // Wait past the 2-second re-auth timeout.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // The broker must disconnect with reason code 0x87 and close.
    expect_disconnect(&mut sock, 0x87).await;

    kernel.finish().await;
}

#[tokio::test]
async fn item5_will_published_once_on_broker_discard_during_reauth() {
    let kernel = boot_kernel("item5", "\n[auth]\nallow_anonymous = true\n").await;

    let mut watcher =
        connect_scram_ok(kernel.mqtt_port, "item5-watcher", SCRAM_PASSWORD, None).await;
    send(&mut watcher, &subscribe_v5(1, "item5/will/#")).await;
    let (head, _) = recv(&mut watcher).await;
    assert_eq!(head & 0xF0, 0x90, "watcher subscribed");

    // Connect a client with a will, then start SCRAM re-auth.
    let mut close_sock = connect_scram_ok(
        kernel.mqtt_port,
        "item5-client",
        SCRAM_PASSWORD,
        Some(("item5/will/discard", b"will-discard-payload", 0)),
    )
    .await;
    let client_nonce = "rOprNGfwEbeRWgbNEkqO";
    let client_first = format!("n={SCRAM_USER},r={client_nonce}");
    send(
        &mut close_sock,
        &auth_packet(0x19, Some("SCRAM-SHA-256"), Some(client_first.as_bytes())),
    )
    .await;
    let (head, _) = recv(&mut close_sock).await;
    assert_eq!(head & 0xF0, 0xF0, "server continue");

    // Broker discards the connection (drop the socket without completing re-auth).
    drop(close_sock);

    // The watcher must receive the will exactly once.
    let (w_head, w_body) = recv(&mut watcher).await;
    assert_eq!(
        parse_publish_payload(w_head, &w_body),
        b"will-discard-payload"
    );

    // Quiet check: no second will publication.
    let quiet = tokio::time::timeout(SHORT_QUIET, recv(&mut watcher)).await;
    assert!(quiet.is_err(), "no second will published");

    send(&mut watcher, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

#[tokio::test]
async fn item6_will_published_once_on_takeover_with_sei_zero() {
    let kernel = boot_kernel("item6", "\n[auth]\nallow_anonymous = true\n").await;

    let mut watcher =
        connect_scram_ok(kernel.mqtt_port, "item6-watcher", SCRAM_PASSWORD, None).await;
    send(&mut watcher, &subscribe_v5(1, "item6/will/#")).await;
    let (head, _) = recv(&mut watcher).await;
    assert_eq!(head & 0xF0, 0x90, "watcher subscribed");

    // Connect a client with a will and SEI=0 (clean_start=true), start re-auth.
    let mut takeover_sock = connect_scram_ok(
        kernel.mqtt_port,
        "item6-client",
        SCRAM_PASSWORD,
        Some(("item6/will/takeover", b"will-takeover-payload", 0)),
    )
    .await;
    let client_nonce = "rOprNGfwEbeRWgbNEkqO";
    let client_first = format!("n={SCRAM_USER},r={client_nonce}");
    send(
        &mut takeover_sock,
        &auth_packet(0x19, Some("SCRAM-SHA-256"), Some(client_first.as_bytes())),
    )
    .await;
    let (head, _) = recv(&mut takeover_sock).await;
    assert_eq!(head & 0xF0, 0xF0, "server continue");

    // A new connection takes over the same client_id (clean session / SEI=0).
    let _new_sock = connect_scram_ok(kernel.mqtt_port, "item6-client", SCRAM_PASSWORD, None).await;

    // The previous client's will must be published once.
    let (w_head, w_body) = recv(&mut watcher).await;
    assert_eq!(
        parse_publish_payload(w_head, &w_body),
        b"will-takeover-payload"
    );

    // Quiet check: no second will publication.
    let quiet = tokio::time::timeout(SHORT_QUIET, recv(&mut watcher)).await;
    assert!(quiet.is_err(), "no second will published on takeover");

    send(&mut watcher, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
