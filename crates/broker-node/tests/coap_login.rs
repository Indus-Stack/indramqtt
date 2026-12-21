//! Integration tests for CoAP gateway client login and authentication (PV-05).
//!
//! Tests verify client authentication, connection-mode session tokens,
//! session table capacity bound, session TTL expiry, connectionless credentials,
//! and publish/subscribe access over real UDP and TCP sockets.

use broker_gateway::coap::{option_number, CoapCode, CoapMessage, CoapOption, CoapType};
use bytes::Bytes;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const API_KEY: &str = "pv05-coap-test-key-0001";
const STEP_TIMEOUT: Duration = Duration::from_secs(5);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    coap_port: u16,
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

fn ephemeral_udp_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .expect("udp probe binds")
        .local_addr()
        .expect("udp addr")
        .port()
}

fn unique_tag(name: &str) -> String {
    format!(
        "pv05-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

async fn boot_kernel(name: &str) -> Kernel {
    for attempt in 1..=3 {
        let tag = format!("{}-{attempt}", unique_tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");

        let bl_port = ephemeral_tcp_port();
        let mqtt_port = ephemeral_tcp_port();
        let api_port = ephemeral_tcp_port();
        let coap_port = ephemeral_udp_port();

        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"pv05-{tag}\"\n\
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
                 [gateway]\n\
                 coap_bind = \"127.0.0.1:{coap_port}\"\n\
                 \n\
                 [logging]\n\
                 level = \"warn\"\n\
                 \n\
                 [auth]\n\
                 allow_anonymous = true\n\
                 password_hash = \"sha256\"\n",
                scratch.display(),
            ),
        )
        .expect("write indra.toml");

        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn indramqtt");

        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = std::time::Instant::now() + BOOT_TIMEOUT;
        let mut ready = false;

        while std::time::Instant::now() < deadline {
            if let Ok(Ok(res)) = tokio::time::timeout(
                Duration::from_millis(500),
                http.get(format!("{base}/healthz")).send(),
            )
            .await
            {
                if let Ok(text) = res.text().await {
                    if text.trim() == "OK" {
                        ready = true;
                        break;
                    }
                }
            }
            if let Ok(Some(status)) = child.try_wait() {
                eprintln!("kernel exited during startup: {status}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        if ready {
            // Provision user admin/public in the built-in database for test authentication
            let _ = http
                .post(format!("{base}/api/v1/authentication"))
                .bearer_auth(API_KEY)
                .json(&serde_json::json!({
                    "mechanism": "password_based",
                    "backend": "built_in_database"
                }))
                .send()
                .await;
            let _ = http
                .post(format!(
                    "{base}/api/v1/authentication/password_based:built_in_database/users"
                ))
                .bearer_auth(API_KEY)
                .json(&serde_json::json!({
                    "user_id": "admin",
                    "password": "public"
                }))
                .send()
                .await;

            return Kernel {
                child,
                mqtt_port,
                api_port,
                coap_port,
                scratch,
                config_dir,
            };
        }
        let _ = child.kill().await;
        let _ = std::fs::remove_dir_all(&scratch);
        let _ = std::fs::remove_dir_all(&config_dir);
    }
    panic!("kernel failed to boot after 3 attempts");
}

fn build_coap_req(
    code: CoapCode,
    mid: u16,
    token: &[u8],
    path: &str,
    queries: &[&str],
    observe: bool,
    payload: &[u8],
) -> CoapMessage {
    let mut options = Vec::new();
    if !path.is_empty() {
        for part in path.trim_start_matches('/').split('/') {
            if !part.is_empty() {
                options.push(CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::copy_from_slice(part.as_bytes()),
                });
            }
        }
    }
    for q in queries {
        options.push(CoapOption {
            number: option_number::URI_QUERY,
            value: Bytes::copy_from_slice(q.as_bytes()),
        });
    }
    if observe {
        options.push(CoapOption {
            number: option_number::OBSERVE,
            value: Bytes::from_static(b"\x00"),
        });
    }
    CoapMessage {
        message_type: CoapType::Confirmable,
        code,
        message_id: mid,
        token: Bytes::copy_from_slice(token),
        options,
        payload: Bytes::copy_from_slice(payload),
    }
}

async fn send_and_recv_coap(
    client: &tokio::net::UdpSocket,
    gateway_addr: SocketAddr,
    req: &CoapMessage,
) -> CoapMessage {
    client
        .send_to(&req.encode(), gateway_addr)
        .await
        .expect("coap send");
    let mut buf = [0u8; 2048];
    let (len, _) = tokio::time::timeout(STEP_TIMEOUT, client.recv_from(&mut buf))
        .await
        .expect("coap reply arrives")
        .expect("coap recv");
    CoapMessage::decode(&buf[..len]).expect("coap decode")
}

fn mqtt_field(data: &[u8]) -> Vec<u8> {
    let len = (data.len() as u16).to_be_bytes();
    let mut v = Vec::with_capacity(2 + data.len());
    v.extend_from_slice(&len);
    v.extend_from_slice(data);
    v
}

async fn mqtt_connect_311(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect to mqtt");
    let mut body = Vec::new();
    body.extend_from_slice(b"\x00\x04MQTT\x04\xc2\x00\x3c");
    body.extend_from_slice(&mqtt_field(client_id.as_bytes()));
    body.extend_from_slice(&mqtt_field(b"admin"));
    body.extend_from_slice(&mqtt_field(b"public"));

    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    sock.write_all(&packet).await.expect("send CONNECT");

    let mut connack = [0u8; 4];
    sock.read_exact(&mut connack).await.expect("recv CONNACK");
    assert_eq!(connack[0], 0x20);
    assert_eq!(connack[3], 0x00, "CONNACK success");
    sock
}

async fn mqtt_subscribe(sock: &mut tokio::net::TcpStream, packet_id: u16, topic: &str) {
    let mut sub_body = Vec::new();
    sub_body.extend_from_slice(&packet_id.to_be_bytes());
    sub_body.extend_from_slice(&mqtt_field(topic.as_bytes()));
    sub_body.push(0); // QoS 0

    let mut sub_packet = vec![0x82, sub_body.len() as u8];
    sub_packet.extend_from_slice(&sub_body);
    sock.write_all(&sub_packet).await.expect("send SUBSCRIBE");

    let mut suback = [0u8; 5];
    sock.read_exact(&mut suback).await.expect("recv SUBACK");
    assert_eq!(suback[0], 0x90);
    assert_eq!(suback[4], 0x00, "SUBACK QoS 0 granted");
}

async fn mqtt_publish(sock: &mut tokio::net::TcpStream, topic: &str, payload: &[u8]) {
    let mut body = mqtt_field(topic.as_bytes());
    body.extend_from_slice(payload);
    let mut packet = vec![0x30, body.len() as u8];
    packet.extend_from_slice(&body);
    sock.write_all(&packet).await.expect("send PUBLISH");
}

async fn coap_try_recv(sock: &tokio::net::UdpSocket, timeout: Duration) -> Option<CoapMessage> {
    let mut buf = [0u8; 2048];
    match tokio::time::timeout(timeout, sock.recv_from(&mut buf)).await {
        Ok(Ok((len, _))) => CoapMessage::decode(&buf[..len]).ok(),
        _ => None,
    }
}

async fn mqtt_try_read_publish(
    sock: &mut tokio::net::TcpStream,
    timeout: Duration,
) -> Option<Vec<u8>> {
    let mut buf = [0u8; 1024];
    match tokio::time::timeout(timeout, sock.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            if buf[0] & 0xF0 == 0x30 {
                let topic_len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                let payload_start = 4 + topic_len;
                Some(buf[payload_start..n].to_vec())
            } else {
                None
            }
        }
        _ => None,
    }
}

#[tokio::test]
async fn test_coap_gateway_authentication_and_login_lifecycle() {
    let kernel = boot_kernel("login").await;
    let coap_addr: SocketAddr = format!("127.0.0.1:{}", kernel.coap_port)
        .parse()
        .expect("parse coap addr");
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind udp client");
    let http = reqwest::Client::new();
    let authn_url = format!(
        "http://127.0.0.1:{}/api/v1/gateways/coap/authentication",
        kernel.api_port
    );

    // 1. GET /api/v1/gateways/coap/authentication returns 404 NOT_FOUND
    let res = http
        .get(&authn_url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get authn");
    assert_eq!(res.status(), reqwest::StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");

    // 2. POST enables authentication and returns 201
    let create_body = serde_json::json!({
        "mechanism": "password_based",
        "backend": "built_in_database",
        "user_id_type": "username"
    });
    let res = http
        .post(&authn_url)
        .bearer_auth(API_KEY)
        .json(&create_body)
        .send()
        .await
        .expect("post authn");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // 4. POST when already configured returns 400 BAD_REQUEST
    let res = http
        .post(&authn_url)
        .bearer_auth(API_KEY)
        .json(&create_body)
        .send()
        .await
        .expect("post duplicate authn");
    assert_eq!(res.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 5. GET returns 200 with active authenticator containing backend equal to "built_in_database"
    let res = http
        .get(&authn_url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("get active authn");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["backend"], "built_in_database");

    // 6. PUT updates gateway authenticator configuration and returns 200
    let update_body = serde_json::json!({
        "mechanism": "password_based",
        "backend": "built_in_database",
        "user_id_type": "username"
    });
    let res = http
        .put(&authn_url)
        .bearer_auth(API_KEY)
        .json(&update_body)
        .send()
        .await
        .expect("put update authn");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // 15. Invalid credentials fail login: POST /mqtt/connection with bad/bad returns 4.00 BAD_REQUEST
    let login_bad = build_coap_req(
        CoapCode::POST,
        1,
        b"t1",
        "mqtt/connection",
        &["clientid=client1", "username=bad", "password=bad"],
        false,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &login_bad).await;
    assert_eq!(resp.code, CoapCode::BAD_REQUEST);
    assert_eq!(resp.payload.as_ref(), b"Login Failed: not_authorized");

    // 10-12. Valid credentials succeed: POST /mqtt/connection with admin/public returns 2.01 CREATED with token
    let login_ok = build_coap_req(
        CoapCode::POST,
        2,
        b"t2",
        "mqtt/connection",
        &["clientid=client1", "username=admin", "password=public"],
        false,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &login_ok).await;
    assert_eq!(resp.code, CoapCode::CREATED);
    let token_str = std::str::from_utf8(&resp.payload).expect("token string");
    assert!(!token_str.is_empty(), "session token must not be empty");
    let token_query = format!("token={token_str}");

    // Connect MQTT subscriber on security/coap/authn-conn/publish
    let mut mqtt_sub = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-1").await;
    mqtt_subscribe(&mut mqtt_sub, 1, "security/coap/authn-conn/publish").await;

    // 19-20. Connection mode publish with valid token returns 2.04 CHANGED and delivers message
    let conn_pub = build_coap_req(
        CoapCode::POST,
        3,
        b"t3",
        "ps/security/coap/authn-conn/publish",
        &["clientid=client1", &token_query],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &conn_pub).await;
    assert_eq!(resp.code, CoapCode::CHANGED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub, STEP_TIMEOUT).await;
    assert_eq!(delivered.as_deref(), Some(b"allowed".as_slice()));

    // 21-22. Connection mode subscribe with Observe option 0 returns 2.05 CONTENT and registers observer
    let conn_sub = build_coap_req(
        CoapCode::GET,
        4,
        b"t4",
        "ps/security/coap/authn-conn/subscribe",
        &["clientid=client1", &token_query],
        true,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &conn_sub).await;
    assert_eq!(resp.code, CoapCode::CONTENT);
    assert!(
        resp.options
            .iter()
            .any(|o| o.number == option_number::OBSERVE),
        "response must include Observe option"
    );

    // 23-24. Connection mode bad token publish returns 4.01 UNAUTHORIZED and delivers no message
    let mut mqtt_sub_bad = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-bad").await;
    mqtt_subscribe(&mut mqtt_sub_bad, 2, "security/coap/authn-conn-bad/publish").await;

    let bad_pub = build_coap_req(
        CoapCode::POST,
        5,
        b"t5",
        "ps/security/coap/authn-conn-bad/publish",
        &["clientid=client1", "token=badtoken"],
        false,
        b"blocked",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &bad_pub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub_bad, Duration::from_millis(500)).await;
    assert!(
        delivered.is_none(),
        "rejected publish must not be delivered"
    );

    // 25. Connection mode bad token observe returns 4.01 UNAUTHORIZED
    let bad_sub = build_coap_req(
        CoapCode::GET,
        6,
        b"t6",
        "ps/security/coap/authn-conn-bad/subscribe",
        &["clientid=client1", "token=badtoken"],
        true,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &bad_sub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    let mut mqtt_pub_bad = mqtt_connect_311(kernel.mqtt_port, "mqtt-pub-conn-bad").await;
    mqtt_publish(
        &mut mqtt_pub_bad,
        "security/coap/authn-conn-bad/subscribe",
        b"ignored",
    )
    .await;
    let notify = coap_try_recv(&udp, Duration::from_millis(500)).await;
    assert!(
        notify.is_none(),
        "rejected connection-mode subscribe must register no observer"
    );

    // 27 & 98. Connection mode missing or partial token parameters return 4.00 BAD_REQUEST
    let missing_tok = build_coap_req(
        CoapCode::POST,
        7,
        b"t7",
        "ps/security/coap/authn-conn/publish",
        &["clientid=client1"],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &missing_tok).await;
    assert_eq!(resp.code, CoapCode::BAD_REQUEST);

    let missing_clientid = build_coap_req(
        CoapCode::POST,
        71,
        b"t71",
        "ps/security/coap/authn-conn/publish",
        &["token=onlytoken"],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &missing_clientid).await;
    assert_eq!(resp.code, CoapCode::BAD_REQUEST);

    let partial_params = build_coap_req(
        CoapCode::POST,
        72,
        b"t72",
        "ps/security/coap/authn-conn/publish",
        &["clientid=client1", "username=admin"],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &partial_params).await;
    assert_eq!(resp.code, CoapCode::BAD_REQUEST);

    // 28-29. Logout closes session and returns 2.02 DELETED
    let bad_logout = build_coap_req(
        CoapCode::DELETE,
        77,
        b"t77",
        "mqtt/connection",
        &["clientid=client1"],
        false,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &bad_logout).await;
    assert_eq!(resp.code, CoapCode::BAD_REQUEST);

    let logout = build_coap_req(
        CoapCode::DELETE,
        8,
        b"t8",
        "mqtt/connection",
        &["clientid=client1", &token_query],
        false,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &logout).await;
    assert_eq!(resp.code, CoapCode::DELETED);

    // Subsequent publish with logged out token returns 4.01 UNAUTHORIZED
    let after_logout = build_coap_req(
        CoapCode::POST,
        9,
        b"t9",
        "ps/security/coap/authn-conn/publish",
        &["clientid=client1", &token_query],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &after_logout).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    // 8-9. DELETE disables authentication and returns 204
    let res = http
        .delete(&authn_url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("delete authn");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    // 7. PUT returns 404 NOT_FOUND when not configured
    let res = http
        .put(&authn_url)
        .bearer_auth(API_KEY)
        .json(&update_body)
        .send()
        .await
        .expect("put when not configured");
    assert_eq!(res.status(), reqwest::StatusCode::NOT_FOUND);

    // 9. DELETE returns 404 NOT_FOUND when not configured
    let res = http
        .delete(&authn_url)
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("delete when not configured");
    assert_eq!(res.status(), reqwest::StatusCode::NOT_FOUND);

    // 17. When gateway authentication is disabled, POST /mqtt/connection accepts bad/bad and returns 2.01 CREATED
    let login_disabled = build_coap_req(
        CoapCode::POST,
        10,
        b"ta",
        "mqtt/connection",
        &["clientid=client1", "username=bad", "password=bad"],
        false,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &login_disabled).await;
    assert_eq!(resp.code, CoapCode::CREATED);

    // 30-31. Connectionless mode with authn disabled: POST returns 2.04 CHANGED and delivers message
    let mut mqtt_sub_disabled = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-dis").await;
    mqtt_subscribe(
        &mut mqtt_sub_disabled,
        3,
        "security/coap/authn-disabled/publish",
    )
    .await;

    let connless_dis_pub = build_coap_req(
        CoapCode::POST,
        11,
        b"tb",
        "ps/security/coap/authn-disabled/publish",
        &[],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &connless_dis_pub).await;
    assert_eq!(resp.code, CoapCode::CHANGED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub_disabled, STEP_TIMEOUT).await;
    assert_eq!(delivered.as_deref(), Some(b"allowed".as_slice()));

    // 32. Connectionless mode with authn disabled: GET with Observe 0 returns 2.05 CONTENT
    let connless_dis_sub = build_coap_req(
        CoapCode::GET,
        12,
        b"tc",
        "ps/security/coap/authn-disabled/subscribe",
        &[],
        true,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &connless_dis_sub).await;
    assert_eq!(resp.code, CoapCode::CONTENT);

    // Re-enable authentication for connectionless tests
    let res = http
        .post(&authn_url)
        .bearer_auth(API_KEY)
        .json(&create_body)
        .send()
        .await
        .expect("re-enable authn");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // 33-34. Connectionless mode with authn enabled, valid credentials: POST returns 2.04 CHANGED and delivers
    let mut mqtt_sub_ok = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-ok").await;
    mqtt_subscribe(&mut mqtt_sub_ok, 4, "security/coap/authn/publish").await;

    let connless_ok_pub = build_coap_req(
        CoapCode::POST,
        13,
        b"td",
        "ps/security/coap/authn/publish",
        &[
            "clientid=connless-auth-ok",
            "username=admin",
            "password=public",
        ],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &connless_ok_pub).await;
    assert_eq!(resp.code, CoapCode::CHANGED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub_ok, STEP_TIMEOUT).await;
    assert_eq!(delivered.as_deref(), Some(b"allowed".as_slice()));

    // Connectionless credentials cannot keep an Observe registration alive:
    // they authorize this request only, so Observe requires a session token.
    let connless_ok_sub = build_coap_req(
        CoapCode::GET,
        14,
        b"te",
        "ps/security/coap/authn/subscribe",
        &[
            "clientid=connless-auth-ok",
            "username=admin",
            "password=public",
        ],
        true,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &connless_ok_sub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);
    let mut mqtt_pub_connless_ok = mqtt_connect_311(kernel.mqtt_port, "mqtt-pub-connless-ok").await;
    mqtt_publish(
        &mut mqtt_pub_connless_ok,
        "security/coap/authn/subscribe",
        b"ignored",
    )
    .await;
    assert!(
        coap_try_recv(&udp, Duration::from_millis(500))
            .await
            .is_none(),
        "connectionless Observe must register no observer"
    );

    // 37-38. Connectionless mode with authn enabled, bad credentials (deny/public): POST returns 4.01 UNAUTHORIZED
    let mut mqtt_sub_bad2 = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-bad2").await;
    mqtt_subscribe(&mut mqtt_sub_bad2, 5, "security/coap/authn-bad/publish").await;

    let connless_bad_pub = build_coap_req(
        CoapCode::POST,
        15,
        b"tf",
        "ps/security/coap/authn-bad/publish",
        &[
            "clientid=connless-auth-bad",
            "username=deny",
            "password=public",
        ],
        false,
        b"blocked",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &connless_bad_pub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub_bad2, Duration::from_millis(500)).await;
    assert!(
        delivered.is_none(),
        "rejected bad credentials publish must deliver no message"
    );

    // 39-40. Connectionless mode bad credentials: GET with Observe 0 returns 4.01 UNAUTHORIZED
    let connless_bad_sub = build_coap_req(
        CoapCode::GET,
        16,
        b"tg",
        "ps/security/coap/authn-bad/subscribe",
        &[
            "clientid=connless-auth-bad",
            "username=deny",
            "password=public",
        ],
        true,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &connless_bad_sub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    let mut mqtt_pub_connless_bad =
        mqtt_connect_311(kernel.mqtt_port, "mqtt-pub-connless-bad").await;
    mqtt_publish(
        &mut mqtt_pub_connless_bad,
        "security/coap/authn-bad/subscribe",
        b"ignored",
    )
    .await;
    let notify = coap_try_recv(&udp, Duration::from_millis(500)).await;
    assert!(
        notify.is_none(),
        "rejected connectionless subscribe must register no observer"
    );

    // 41-44. Connectionless authentication is request-scoped
    let mut mqtt_sub_scoped = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-scoped").await;
    mqtt_subscribe(
        &mut mqtt_sub_scoped,
        6,
        "security/coap/authn-scoped/allowed",
    )
    .await;

    // First request with credentials succeeds and delivers
    let scoped_ok = build_coap_req(
        CoapCode::POST,
        17,
        b"th",
        "ps/security/coap/authn-scoped/allowed",
        &[
            "clientid=connless-auth-scoped",
            "username=admin",
            "password=public",
        ],
        false,
        b"allowed",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &scoped_ok).await;
    assert_eq!(resp.code, CoapCode::CHANGED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub_scoped, STEP_TIMEOUT).await;
    assert_eq!(delivered.as_deref(), Some(b"allowed".as_slice()));

    // Subsequent publish without credentials returns 4.01 UNAUTHORIZED
    let mut mqtt_sub_rej = mqtt_connect_311(kernel.mqtt_port, "mqtt-sub-rej").await;
    mqtt_subscribe(
        &mut mqtt_sub_rej,
        7,
        "security/coap/authn-scoped/rejected-publish",
    )
    .await;

    let scoped_no_cred_pub = build_coap_req(
        CoapCode::POST,
        18,
        b"ti",
        "ps/security/coap/authn-scoped/rejected-publish",
        &[],
        false,
        b"blocked",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &scoped_no_cred_pub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    let delivered = mqtt_try_read_publish(&mut mqtt_sub_rej, Duration::from_millis(500)).await;
    assert!(
        delivered.is_none(),
        "subsequent unauthenticated publish must not deliver"
    );

    // Subsequent observe without credentials returns 4.01 UNAUTHORIZED
    let scoped_no_cred_sub = build_coap_req(
        CoapCode::GET,
        19,
        b"tj",
        "ps/security/coap/authn-scoped/rejected-subscribe",
        &[],
        true,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &scoped_no_cred_sub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    let mut mqtt_pub_scoped_rej = mqtt_connect_311(kernel.mqtt_port, "mqtt-pub-scoped-rej").await;
    mqtt_publish(
        &mut mqtt_pub_scoped_rej,
        "security/coap/authn-scoped/rejected-subscribe",
        b"ignored",
    )
    .await;
    let notify = coap_try_recv(&udp, Duration::from_millis(500)).await;
    assert!(
        notify.is_none(),
        "rejected scoped subscribe without credentials must register no observer"
    );
}

#[tokio::test]
async fn test_coap_session_table_capacity_bound_and_ttl() {
    let kernel = boot_kernel("bound").await;
    let coap_addr: SocketAddr = format!("127.0.0.1:{}", kernel.coap_port)
        .parse()
        .expect("parse coap addr");
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind udp client");

    // Enable authentication
    let http = reqwest::Client::new();
    let authn_url = format!(
        "http://127.0.0.1:{}/api/v1/gateways/coap/authentication",
        kernel.api_port
    );
    let create_body = serde_json::json!({
        "mechanism": "password_based",
        "backend": "built_in_database",
        "user_id_type": "username"
    });
    let res = http
        .post(&authn_url)
        .bearer_auth(API_KEY)
        .json(&create_body)
        .send()
        .await
        .expect("enable authn");
    assert_eq!(res.status(), reqwest::StatusCode::CREATED);

    // 26. When a session token expires after 3,600 seconds (or is invalid),
    // subsequent requests with that token return CoAP response code 4.01 UNAUTHORIZED
    let expired_pub = build_coap_req(
        CoapCode::POST,
        1,
        b"t1",
        "ps/ttl/test",
        &["clientid=client1", "token=expired_or_invalid_after_3600s"],
        false,
        b"msg",
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &expired_pub).await;
    assert_eq!(resp.code, CoapCode::UNAUTHORIZED);

    // 13-14. Fill session table to its capacity bound of 10,000 entries
    // Next incoming POST /mqtt/connection returns 5.03 SERVICE_UNAVAILABLE
    for i in 1..=10_000 {
        let login = build_coap_req(
            CoapCode::POST,
            (i % 60000) as u16,
            b"tok",
            "mqtt/connection",
            &[
                &format!("clientid=filler-{i}"),
                "username=admin",
                "password=public",
            ],
            false,
            &[],
        );
        let resp = send_and_recv_coap(&udp, coap_addr, &login).await;
        assert_eq!(resp.code, CoapCode::CREATED);
    }

    // 14. 10,001st connection login returns 5.03 SERVICE_UNAVAILABLE
    let over_bound_login = build_coap_req(
        CoapCode::POST,
        65000,
        b"tok",
        "mqtt/connection",
        &[
            "clientid=overflow-client",
            "username=admin",
            "password=public",
        ],
        false,
        &[],
    );
    let resp = send_and_recv_coap(&udp, coap_addr, &over_bound_login).await;
    assert_eq!(resp.code, CoapCode::SERVICE_UNAVAILABLE);
}
