//! End-to-end integration tests for the Schema Registry and SQL codec built-ins (PV-07).
//!
//! Covers:
//! 1. Schema lifecycle: POST, GET, PUT, DELETE via management HTTP API.
//! 2. Protobuf bundle upload via multipart/form-data.
//! 3. SQL rule evaluation: `schema_decode('sensor_avro', payload)` over MQTT publish.
//! 4. Rule failure accounting on invalid binary payload.
//! 5. Rollback on deletion.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP_TIMEOUT: Duration = Duration::from_secs(15);
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const API_KEY: &str = "sr-conformance-test-key-0001";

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
        "pv07-{name}-{}-{}",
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
                 id = \"pv07-{tag}\"\n\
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

async fn get_admin_token(_api_port: u16) -> String {
    API_KEY.to_string()
}

#[tokio::test]
async fn test_schema_registry_lifecycle_and_sql_rule() {
    let kernel = boot_kernel("sr-lifecycle").await;
    let token = get_admin_token(kernel.api_port).await;
    let client = reqwest::Client::new();

    // 1. POST /api/v5/schema_registry: register "sensor_avro"
    let avro_schema = serde_json::json!({
        "type": "record",
        "name": "SensorReading",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "temp", "type": "double"}
        ]
    });
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .post(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .json(&serde_json::json!({
                "name": "sensor_avro",
                "type": "avro",
                "description": "Avro schema for sensor telemetry",
                "schema": avro_schema
            }))
            .send(),
    )
    .await
    .expect("create schema timeout")
    .expect("create schema send");

    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);

    // 2. GET /api/v5/schema_registry/sensor_avro
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .get(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry/sensor_avro",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("get schema timeout")
    .expect("get schema send");

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("schema json");
    assert_eq!(body["name"], "sensor_avro");

    // 3. PUT /api/v5/schema_registry/sensor_avro: update description
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .put(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry/sensor_avro",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .json(&serde_json::json!({
                "name": "sensor_avro",
                "type": "avro",
                "description": "Updated avro description",
                "schema": avro_schema
            }))
            .send(),
    )
    .await
    .expect("put schema timeout")
    .expect("put schema send");

    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // 4. Create SQL rule using schema_decode
    let rule_sql =
        "SELECT schema_decode('sensor_avro', payload) as decoded FROM \"test/sensors/raw\"";
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .post(format!("http://127.0.0.1:{}/api/v5/rules", kernel.api_port))
            .header("Authorization", format!("Bearer {token}"))
            .json(&serde_json::json!({
                "id": "rule_decode_avro",
                "sql": rule_sql,
                "actions": [
                    {
                        "function": "republish",
                        "args": {
                            "topic": "test/sensors/decoded",
                            "payload": "${decoded}"
                        }
                    }
                ]
            }))
            .send(),
    )
    .await
    .expect("create rule timeout")
    .expect("create rule send");

    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);

    // 5. Connect MQTT client, subscribe to test/sensors/decoded
    let mut mqtt_sub =
        tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], kernel.mqtt_port)))
            .await
            .expect("mqtt sub connects");

    // CONNECT packet (clean session, client_id = "test-sub")
    let connect_packet = [
        0x10, 0x14, // Header + length (20)
        0x00, 0x04, b'M', b'Q', b'T', b'T', // Protocol name
        0x04, // Protocol level 4 (3.1.1)
        0x02, // Connect flags (clean session)
        0x00, 0x3c, // Keep alive 60
        0x00, 0x08, b't', b'e', b's', b't', b'-', b's', b'u', b'b', // Client ID
    ];
    mqtt_sub
        .write_all(&connect_packet)
        .await
        .expect("send connect");
    let mut connack = [0u8; 4];
    mqtt_sub
        .read_exact(&mut connack)
        .await
        .expect("read connack");
    assert_eq!(connack[0], 0x20); // CONNACK
    assert_eq!(connack[3], 0x00); // Accepted

    // SUBSCRIBE packet: packet_id 1, topic "test/sensors/decoded", QoS 0
    let sub_topic = b"test/sensors/decoded";
    let mut sub_packet = Vec::new();
    sub_packet.push(0x82); // SUBSCRIBE QoS 1
    sub_packet.push((2 + 2 + sub_topic.len() + 1) as u8);
    sub_packet.extend_from_slice(&[0x00, 0x01]); // Packet ID 1
    sub_packet.extend_from_slice(&(sub_topic.len() as u16).to_be_bytes());
    sub_packet.extend_from_slice(sub_topic);
    sub_packet.push(0x00); // Requested QoS 0
    mqtt_sub
        .write_all(&sub_packet)
        .await
        .expect("send subscribe");
    let mut suback = [0u8; 5];
    mqtt_sub.read_exact(&mut suback).await.expect("read suback");
    assert_eq!(suback[0], 0x90); // SUBACK

    // 6. Connect MQTT publisher, publish valid Avro payload to "test/sensors/raw"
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

    // Encode valid Avro payload: id="dev1", temp=25.5
    // Apache Avro binary encoding for string "dev1": zig-zag len 4 -> 8 (0x08), "dev1"
    // double 25.5: 8 bytes IEEE 754 little-endian
    let mut avro_binary = Vec::new();
    avro_binary.push(0x08); // zig-zag encoded len 4
    avro_binary.extend_from_slice(b"dev1");
    avro_binary.extend_from_slice(&25.5f64.to_le_bytes());

    let raw_topic = b"test/sensors/raw";
    let mut pub_packet = Vec::new();
    pub_packet.push(0x30); // PUBLISH QoS 0
    let rem_len = 2 + raw_topic.len() + avro_binary.len();
    pub_packet.push(rem_len as u8);
    pub_packet.extend_from_slice(&(raw_topic.len() as u16).to_be_bytes());
    pub_packet.extend_from_slice(raw_topic);
    pub_packet.extend_from_slice(&avro_binary);

    mqtt_pub
        .write_all(&pub_packet)
        .await
        .expect("send publish valid");

    // 7. Read decoded publication from subscriber
    let mut sub_buf = [0u8; 256];
    let n = tokio::time::timeout(STEP_TIMEOUT, mqtt_sub.read(&mut sub_buf))
        .await
        .expect("read decoded publication timeout")
        .expect("read decoded publication");
    assert!(n > 0, "must receive publication on test/sensors/decoded");
    let sub_msg = String::from_utf8_lossy(&sub_buf[..n]);
    assert!(
        sub_msg.contains("dev1"),
        "decoded publication must contain id dev1"
    );

    // 8. Publish invalid binary data and verify rule failure counter increments
    let invalid_binary = b"not-valid-avro-data";
    let mut bad_pub_packet = Vec::new();
    bad_pub_packet.push(0x30);
    let rem_len = 2 + raw_topic.len() + invalid_binary.len();
    bad_pub_packet.push(rem_len as u8);
    bad_pub_packet.extend_from_slice(&(raw_topic.len() as u16).to_be_bytes());
    bad_pub_packet.extend_from_slice(raw_topic);
    bad_pub_packet.extend_from_slice(invalid_binary);

    mqtt_pub
        .write_all(&bad_pub_packet)
        .await
        .expect("send publish invalid");

    // Wait slightly and fetch rule metrics
    tokio::time::sleep(Duration::from_millis(500)).await;
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .get(format!(
                "http://127.0.0.1:{}/api/v5/rules/rule_decode_avro/metrics",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("get rule timeout")
    .expect("get rule send");

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let rule_json: serde_json::Value = resp.json().await.expect("rule metrics json");
    let metrics = &rule_json["metrics"];
    let failed = metrics["failed"].as_u64().unwrap_or(0);
    assert!(
        failed >= 1,
        "rule failed metric must be incremented on invalid payload"
    );

    // 9. DELETE schema and verify 404
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .delete(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry/sensor_avro",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("delete schema timeout")
    .expect("delete schema send");

    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .get(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry/sensor_avro",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("get deleted schema timeout")
    .expect("get deleted schema send");

    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
}

fn create_tar_gz(files: &[(&str, &[u8])]) -> Vec<u8> {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    let mut tar_bytes = Vec::new();
    for (name, data) in files {
        let mut header = [0u8; 512];
        let name_bytes = name.as_bytes();
        header[..name_bytes.len().min(100)]
            .copy_from_slice(&name_bytes[..name_bytes.len().min(100)]);
        header[100..108].copy_from_slice(b"0000644\0");
        header[108..116].copy_from_slice(b"0000000\0");
        header[116..124].copy_from_slice(b"0000000\0");
        let size_str = format!("{:011o}\0", data.len());
        header[124..136].copy_from_slice(size_str.as_bytes());
        header[136..148].copy_from_slice(b"00000000000\0");
        header[148..156].copy_from_slice(b"        ");
        header[156] = b'0';
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");

        let sum: u32 = header.iter().map(|&b| b as u32).sum();
        let chk_str = format!("{:06o}\0 ", sum);
        header[148..156].copy_from_slice(chk_str.as_bytes());

        tar_bytes.extend_from_slice(&header);
        tar_bytes.extend_from_slice(data);
        let rem = data.len() % 512;
        if rem > 0 {
            tar_bytes.resize(tar_bytes.len() + 512 - rem, 0);
        }
    }
    tar_bytes.resize(tar_bytes.len() + 1024, 0);

    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&tar_bytes).expect("write tar to gzip");
    gz.finish().expect("finish gzip")
}

async fn post_multipart(
    api_port: u16,
    method: &str,
    path: &str,
    token: &str,
    fields: &[(&str, &str)],
    files: &[(&str, &str, &[u8])],
) -> (reqwest::StatusCode, serde_json::Value) {
    let boundary = "------------------------boundarynode987654";
    let mut body = Vec::new();
    for (name, val) in fields {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{val}\r\n"
            )
            .as_bytes(),
        );
    }
    for (name, filename, data) in files {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

    let client = reqwest::Client::new();
    let resp = client
        .request(
            match method {
                "POST" => reqwest::Method::POST,
                "PUT" => reqwest::Method::PUT,
                _ => reqwest::Method::GET,
            },
            format!("http://127.0.0.1:{api_port}{path}"),
        )
        .header("Authorization", format!("Bearer {token}"))
        .header(
            "Content-Type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(body)
        .send()
        .await
        .expect("send multipart request");

    let status = resp.status();
    let body_val: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
    (status, body_val)
}

#[tokio::test]
async fn test_schema_registry_protobuf_bundle_and_sql_rule() {
    let kernel = boot_kernel("sr-proto-bundle").await;
    let token = get_admin_token(kernel.api_port).await;
    let client = reqwest::Client::new();

    let proto_text =
        b"syntax = \"proto3\";\nmessage SensorReading {\n  string id = 1;\n  int32 temp = 2;\n}\n";
    let bundle_gz = create_tar_gz(&[("sensor.proto", proto_text)]);

    // 1. POST with path traversal in file path returns 400 with BAD_FORM_DATA
    let bad_gz = create_tar_gz(&[("../bad.proto", proto_text)]);
    let (status, err_json) = post_multipart(
        kernel.api_port,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[("name", "bad_proto"), ("root_proto_file", "../bad.proto")],
        &[("bundle", "bundle.tar.gz", &bad_gz)],
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(err_json["code"], "BAD_FORM_DATA");

    // 2. POST valid protobuf bundle for "sensor_proto"
    let (status, res_json) = post_multipart(
        kernel.api_port,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "sensor_proto"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &bundle_gz)],
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::CREATED);
    assert_eq!(res_json["name"], "sensor_proto");

    // 3. Create SQL rule using schema_decode with protobuf bundle
    let rule_sql =
        "SELECT schema_decode('sensor_proto', payload, 'SensorReading') as decoded FROM \"test/proto/raw\"";
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .post(format!("http://127.0.0.1:{}/api/v5/rules", kernel.api_port))
            .header("Authorization", format!("Bearer {token}"))
            .json(&serde_json::json!({
                "id": "rule_decode_proto",
                "sql": rule_sql,
                "actions": [
                    {
                        "function": "republish",
                        "args": {
                            "topic": "test/proto/decoded",
                            "payload": "${decoded}"
                        }
                    }
                ]
            }))
            .send(),
    )
    .await
    .expect("create rule timeout")
    .expect("create rule send");
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);

    // 4. Connect MQTT subscriber to test/proto/decoded
    let mut mqtt_sub =
        tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], kernel.mqtt_port)))
            .await
            .expect("mqtt sub connects");

    let connect_packet = [
        0x10, 0x18, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3c, 0x00, 0x0c, b'p',
        b'r', b'o', b't', b'o', b'-', b's', b'u', b'b', b'-', b'0', b'1',
    ];
    mqtt_sub
        .write_all(&connect_packet)
        .await
        .expect("send connect");
    let mut connack = [0u8; 4];
    mqtt_sub
        .read_exact(&mut connack)
        .await
        .expect("read connack");
    assert_eq!(connack[0], 0x20);
    assert_eq!(connack[3], 0x00);

    let sub_topic = b"test/proto/decoded";
    let mut sub_packet = Vec::new();
    sub_packet.push(0x82);
    sub_packet.push((2 + 2 + sub_topic.len() + 1) as u8);
    sub_packet.extend_from_slice(&[0x00, 0x01]);
    sub_packet.extend_from_slice(&(sub_topic.len() as u16).to_be_bytes());
    sub_packet.extend_from_slice(sub_topic);
    sub_packet.push(0x00);
    mqtt_sub
        .write_all(&sub_packet)
        .await
        .expect("send subscribe");
    let mut suback = [0u8; 5];
    mqtt_sub.read_exact(&mut suback).await.expect("read suback");
    assert_eq!(suback[0], 0x90);

    // 5. Connect MQTT publisher and publish encoded Protobuf message
    let mut mqtt_pub =
        tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], kernel.mqtt_port)))
            .await
            .expect("mqtt pub connects");

    let pub_connect = [
        0x10, 0x18, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3c, 0x00, 0x0c, b'p',
        b'r', b'o', b't', b'o', b'-', b'p', b'u', b'b', b'-', b'0', b'1',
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

    // Encoded message: id="dev1" (tag 1 wire 2 -> 0x0a 0x04 "dev1"), temp=25 (tag 2 wire 0 -> 0x10 0x19)
    let proto_payload = [0x0a, 0x04, b'd', b'e', b'v', b'1', 0x10, 0x19];
    let raw_topic = b"test/proto/raw";
    let mut pub_packet = Vec::new();
    pub_packet.push(0x30);
    let rem_len = 2 + raw_topic.len() + proto_payload.len();
    pub_packet.push(rem_len as u8);
    pub_packet.extend_from_slice(&(raw_topic.len() as u16).to_be_bytes());
    pub_packet.extend_from_slice(raw_topic);
    pub_packet.extend_from_slice(&proto_payload);

    mqtt_pub
        .write_all(&pub_packet)
        .await
        .expect("send publish valid proto");

    // 6. Verify decoded message received by subscriber
    let mut sub_buf = [0u8; 256];
    let n = tokio::time::timeout(STEP_TIMEOUT, mqtt_sub.read(&mut sub_buf))
        .await
        .expect("read decoded publication timeout")
        .expect("read decoded publication");
    assert!(n > 0);
    let sub_msg = String::from_utf8_lossy(&sub_buf[..n]);
    assert!(
        sub_msg.contains("dev1"),
        "decoded publication must contain id dev1"
    );

    // 7. Publish invalid binary and verify rule failure counter increments
    let invalid_payload = b"not-valid-proto";
    let mut bad_packet = Vec::new();
    bad_packet.push(0x30);
    let rem_len = 2 + raw_topic.len() + invalid_payload.len();
    bad_packet.push(rem_len as u8);
    bad_packet.extend_from_slice(&(raw_topic.len() as u16).to_be_bytes());
    bad_packet.extend_from_slice(raw_topic);
    bad_packet.extend_from_slice(invalid_payload);

    mqtt_pub
        .write_all(&bad_packet)
        .await
        .expect("send bad publish");

    tokio::time::sleep(Duration::from_millis(500)).await;
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .get(format!(
                "http://127.0.0.1:{}/api/v5/rules/rule_decode_proto/metrics",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("get rule metrics timeout")
    .expect("get rule metrics send");

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let rule_json: serde_json::Value = resp.json().await.expect("rule metrics json");
    let failed = rule_json["metrics"]["failed"].as_u64().unwrap_or(0);
    assert!(failed >= 1);

    // 8. DELETE schema and verify 404
    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .delete(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry/sensor_proto",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("delete schema timeout")
    .expect("delete schema send");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    let resp = tokio::time::timeout(
        STEP_TIMEOUT,
        client
            .get(format!(
                "http://127.0.0.1:{}/api/v5/schema_registry/sensor_proto",
                kernel.api_port
            ))
            .header("Authorization", format!("Bearer {token}"))
            .send(),
    )
    .await
    .expect("get deleted schema timeout")
    .expect("get deleted schema send");
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
}
