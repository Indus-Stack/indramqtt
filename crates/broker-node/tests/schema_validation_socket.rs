//! Integration tests for schema validation through real MQTT sockets and HTTP API.
//!
//! Proves:
//! 1. Schema registration and validation creation via management HTTP API.
//! 2. Message routing when publish payload matches schema.
//! 3. Message dropping and metrics recording when publish payload violates schema.
//! 4. Publisher connection disconnect with reason code 0x83 when failure action is disconnect.
//! 5. Validation deletion via management HTTP API.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(30);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "pv08-socket-test-key-0001";

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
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

fn unique_tag(name: &str) -> String {
    format!(
        "pv08-{name}-{}-{}",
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

        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"pv08-{tag}\"\n\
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
            api_port,
            scratch,
            config_dir,
        };

        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = tokio::time::Instant::now() + BOOT_TIMEOUT;
        let mut ready = false;
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(status)) = kernel.child.try_wait() {
                tracing::warn!(
                    ?status,
                    attempt,
                    "kernel exited early during boot, retrying"
                );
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
                        ready = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        if ready {
            return kernel;
        }
    }
    panic!("kernel failed to boot within timeout after 3 attempts");
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await.expect("read head");
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await.expect("read len");
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await.expect("read body");
    (head[0], body)
}

#[tokio::test]
async fn test_schema_validation_socket_flow() {
    let kernel = boot_kernel("sv-socket").await;
    let client = reqwest::Client::new();
    let token = API_KEY;
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // 1. Management client registers JSON schema "sensor-schema" via POST /api/v1/schema_registry
    let schema_json = serde_json::json!({
        "type": "object",
        "properties": {
            "temperature": { "type": "number" }
        },
        "required": ["temperature"]
    });
    let reg_resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .post(format!("{base}/api/v1/schema_registry"))
            .bearer_auth(token)
            .json(&serde_json::json!({
                "name": "sensor-schema",
                "type": "json",
                "schema": schema_json.to_string(),
                "description": "Temperature schema"
            }))
            .send(),
    )
    .await
    .expect("schema registry request timeout")
    .expect("schema registry request send");
    assert_eq!(reg_resp.status(), reqwest::StatusCode::CREATED);

    // 2. Management client sends POST /api/v1/schema_validations
    let val_resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .post(format!("{base}/api/v1/schema_validations"))
            .bearer_auth(token)
            .json(&serde_json::json!({
                "name": "val-temp",
                "topics": ["sensors/+"],
                "checks": [
                    {
                        "type": "json",
                        "schema": "sensor-schema"
                    }
                ],
                "strategy": "all_pass",
                "failure_action": "drop"
            }))
            .send(),
    )
    .await
    .expect("validation create timeout")
    .expect("validation create send");
    assert_eq!(val_resp.status(), reqwest::StatusCode::CREATED);

    // 3. GET /api/v1/schema_validations/validation/val-temp returns 200 with JSON array
    let get_resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .get(format!(
                "{base}/api/v1/schema_validations/validation/val-temp"
            ))
            .bearer_auth(token)
            .send(),
    )
    .await
    .expect("validation get timeout")
    .expect("validation get send");
    assert_eq!(get_resp.status(), reqwest::StatusCode::OK);
    let val_array: serde_json::Value = get_resp.json().await.expect("parse json");
    assert!(val_array.is_array());
    assert_eq!(val_array[0]["name"], "val-temp");

    // 4. Subscriber connects via MQTT socket and subscribes to sensors/+ with QoS 1
    let mut mqtt_sub =
        tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], kernel.mqtt_port)))
            .await
            .expect("mqtt sub connects");

    let sub_connect = [
        0x10, 0x14, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3c, 0x00, 0x08, b't',
        b'e', b's', b't', b'-', b's', b'u', b'b',
    ];
    mqtt_sub
        .write_all(&sub_connect)
        .await
        .expect("send sub connect");
    let mut connack = [0u8; 4];
    mqtt_sub
        .read_exact(&mut connack)
        .await
        .expect("read sub connack");
    assert_eq!(connack[0], 0x20);
    assert_eq!(connack[3], 0x00);

    let sub_topic = b"sensors/+";
    let mut sub_packet = Vec::new();
    sub_packet.push(0x82);
    sub_packet.push((2 + 2 + sub_topic.len() + 1) as u8);
    sub_packet.extend_from_slice(&[0x00, 0x01]);
    sub_packet.extend_from_slice(&(sub_topic.len() as u16).to_be_bytes());
    sub_packet.extend_from_slice(sub_topic);
    sub_packet.push(0x01); // QoS 1
    mqtt_sub
        .write_all(&sub_packet)
        .await
        .expect("send subscribe");
    let mut suback = [0u8; 5];
    mqtt_sub.read_exact(&mut suback).await.expect("read suback");
    assert_eq!(suback[0], 0x90);

    // 5. Publisher connects and publishes valid JSON {"temperature": 25} to sensors/1 with QoS 1
    let mut mqtt_pub =
        tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], kernel.mqtt_port)))
            .await
            .expect("mqtt pub connects");

    let pub_connect = [
        0x10, 0x14, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3c, 0x00, 0x08, b't',
        b'e', b's', b't', b'-', b'p', b'u', b'b',
    ];
    mqtt_pub
        .write_all(&pub_connect)
        .await
        .expect("send pub connect");
    let mut pub_connack = [0u8; 4];
    mqtt_pub
        .read_exact(&mut pub_connack)
        .await
        .expect("read pub connack");
    assert_eq!(pub_connack[0], 0x20);

    let valid_payload = b"{\"temperature\": 25}";
    let pub_topic = b"sensors/1";
    let mut pub_packet = Vec::new();
    pub_packet.push(0x32); // QoS 1
    let rem_len = 2 + pub_topic.len() + 2 + valid_payload.len();
    pub_packet.push(rem_len as u8);
    pub_packet.extend_from_slice(&(pub_topic.len() as u16).to_be_bytes());
    pub_packet.extend_from_slice(pub_topic);
    pub_packet.extend_from_slice(&[0x00, 0x0A]); // Packet ID 10
    pub_packet.extend_from_slice(valid_payload);

    mqtt_pub
        .write_all(&pub_packet)
        .await
        .expect("send valid publish");
    let mut puback = [0u8; 4];
    mqtt_pub.read_exact(&mut puback).await.expect("read puback");
    assert_eq!(puback[0], 0x40);

    // 6. Subscriber receives valid message with payload {"temperature": 25}
    let mut sub_buf = [0u8; 256];
    let n = tokio::time::timeout(STEP_TIMEOUT, mqtt_sub.read(&mut sub_buf))
        .await
        .expect("read sub timeout")
        .expect("read sub message");
    let received_str = String::from_utf8_lossy(&sub_buf[..n]);
    assert!(received_str.contains("temperature"));
    assert!(received_str.contains("25"));

    // 7. Publisher publishes invalid JSON {"temperature": "cold"} to sensors/1 with QoS 1
    let invalid_payload = b"{\"temperature\": \"cold\"}";
    let mut bad_packet = Vec::new();
    bad_packet.push(0x32); // QoS 1
    let rem_len_bad = 2 + pub_topic.len() + 2 + invalid_payload.len();
    bad_packet.push(rem_len_bad as u8);
    bad_packet.extend_from_slice(&(pub_topic.len() as u16).to_be_bytes());
    bad_packet.extend_from_slice(pub_topic);
    bad_packet.extend_from_slice(&[0x00, 0x0B]); // Packet ID 11
    bad_packet.extend_from_slice(invalid_payload);

    mqtt_pub
        .write_all(&bad_packet)
        .await
        .expect("send invalid publish");
    let mut bad_puback = [0u8; 4];
    mqtt_pub
        .read_exact(&mut bad_puback)
        .await
        .expect("read bad puback");
    assert_eq!(bad_puback[0], 0x40); // Dropped publish still returns PUBACK for QoS 1

    // 8. Subscriber does NOT receive the invalid message
    let read_result =
        tokio::time::timeout(Duration::from_millis(600), mqtt_sub.read(&mut sub_buf)).await;
    assert!(
        read_result.is_err(),
        "subscriber must not receive invalid payload"
    );

    // 9. Check metrics on validation: matched=2, succeeded=1, failed=1
    let metrics_resp = client
        .get(format!(
            "{base}/api/v1/schema_validations/validation/val-temp/metrics"
        ))
        .bearer_auth(token)
        .send()
        .await
        .expect("metrics send");
    assert_eq!(metrics_resp.status(), reqwest::StatusCode::OK);
    let metrics_json: serde_json::Value = metrics_resp.json().await.expect("metrics json");
    assert_eq!(metrics_json["metrics"]["matched"], 2);
    assert_eq!(metrics_json["metrics"]["succeeded"], 1);
    assert_eq!(metrics_json["metrics"]["failed"], 1);

    // 10. Check global metrics: messages.validation_succeeded and validation_failed increased by 1
    let global_m = client
        .get(format!("{base}/api/v1/metrics"))
        .bearer_auth(token)
        .send()
        .await
        .expect("global metrics send");
    let global_json: serde_json::Value = global_m.json().await.expect("global metrics json");
    assert!(
        global_json["messages.validation_succeeded"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    assert!(
        global_json["messages.validation_failed"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );

    // 11. PUT /api/v1/schema_validations with failure_action: "disconnect"
    let put_resp = client
        .put(format!("{base}/api/v1/schema_validations"))
        .bearer_auth(token)
        .json(&serde_json::json!({
            "name": "val-temp",
            "topics": ["sensors/+"],
            "checks": [
                {
                    "type": "json",
                    "schema": "sensor-schema"
                }
            ],
            "strategy": "all_pass",
            "failure_action": "disconnect"
        }))
        .send()
        .await
        .expect("put validation");
    assert_eq!(put_resp.status(), reqwest::StatusCode::OK);

    // 12. Publisher connects via MQTT 5.0 and publishes invalid message
    let mut mqtt_pub_v5 =
        tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], kernel.mqtt_port)))
            .await
            .expect("mqtt v5 pub connects");

    // MQTT 5.0 CONNECT packet
    let v5_connect = [
        0x10, 0x15, // Header + remaining length 21
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, // Protocol level 5
        0x02, // Clean start
        0x00, 0x3c, // Keep alive 60
        0x00, // Properties length 0
        0x00, 0x08, b't', b'e', b's', b't', b'-', b'v', b'5', b'p',
    ];
    mqtt_pub_v5
        .write_all(&v5_connect)
        .await
        .expect("send v5 connect");
    let (connack_head, _connack_body) = read_packet(&mut mqtt_pub_v5).await;
    assert_eq!(connack_head, 0x20);

    // Publish invalid payload via MQTT 5
    let mut v5_pub_packet = Vec::new();
    v5_pub_packet.push(0x32); // QoS 1
    let rem_len_v5 = 2 + pub_topic.len() + 2 + 1 + invalid_payload.len();
    v5_pub_packet.push(rem_len_v5 as u8);
    v5_pub_packet.extend_from_slice(&(pub_topic.len() as u16).to_be_bytes());
    v5_pub_packet.extend_from_slice(pub_topic);
    v5_pub_packet.extend_from_slice(&[0x00, 0x0C]); // Packet ID 12
    v5_pub_packet.push(0x00); // MQTT 5 Properties length 0
    v5_pub_packet.extend_from_slice(invalid_payload);

    mqtt_pub_v5
        .write_all(&v5_pub_packet)
        .await
        .expect("send v5 invalid publish");

    // Broker closes publisher connection with DISCONNECT reason code 0x83
    let (disc_head, disc_body) = tokio::time::timeout(STEP_TIMEOUT, read_packet(&mut mqtt_pub_v5))
        .await
        .expect("read disconnect timeout");
    assert_eq!(disc_head, 0xE0); // DISCONNECT packet
    assert!(
        !disc_body.is_empty(),
        "disconnect body must have reason code"
    );
    assert_eq!(disc_body[0], 0x83); // Reason code 0x83 Implementation Specific Error

    // Subsequent read returns 0 (EOF - connection closed)
    let mut disc_buf = [0u8; 16];
    let n_after = mqtt_pub_v5
        .read(&mut disc_buf)
        .await
        .expect("read after disconnect");
    assert_eq!(n_after, 0, "socket must be closed");

    // 13. DELETE /api/v1/schema_validations/validation/val-temp returns 204
    let del_resp = client
        .delete(format!(
            "{base}/api/v1/schema_validations/validation/val-temp"
        ))
        .bearer_auth(token)
        .send()
        .await
        .expect("delete validation");
    assert_eq!(del_resp.status(), reqwest::StatusCode::NO_CONTENT);
}
