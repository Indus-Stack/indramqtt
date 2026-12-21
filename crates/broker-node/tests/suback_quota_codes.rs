//! SUBACK quota denial reason codes over MQTT sockets.
//!
//! Boots a real kernel subprocess, fills the subscription table to
//! [`broker_router::MAX_SUBSCRIPTIONS`] over an MQTT socket, and verifies that
//! a subsequent SUBSCRIBE for a new filter receives `0x80` on MQTT 3.1.1 and
//! `0x97` (Quota Exceeded) on MQTT 5.0.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Per-packet timeout for subprocess broker tests under parallel suite load;
// matches boot_deadline (30s) and conformance/support.rs STEP (30s).
const STEP: Duration = Duration::from_secs(30);
const BATCH_SIZE: usize = 1000;

fn kernel_binary() -> std::path::PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return std::path::PathBuf::from(built);
    }
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

fn ephemeral_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("probe binds")
        .local_addr()
        .expect("probe addr")
        .port()
}

fn tag(name: &str) -> String {
    format!(
        "suback-quota-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    api_port: u16,
    scratch: std::path::PathBuf,
    config_dir: std::path::PathBuf,
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

async fn boot() -> Kernel {
    boot_with_extra("").await
}

async fn boot_with_extra(extra_toml: &str) -> Kernel {
    let scratch = std::env::temp_dir().join(tag("scratch"));
    let config_dir = std::env::temp_dir().join(tag("config"));
    std::fs::create_dir_all(&scratch).expect("create scratch");
    std::fs::create_dir_all(&config_dir).expect("create config dir");

    let mqtt_port = ephemeral_port();
    let api_port = ephemeral_port();

    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"suback-quota-test\"\n\
             data_dir = \"{}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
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
             [auth]\n\
             allow_anonymous = true\n\
             \n\
             [session]\n\
             max_subscriptions = 0\n\
             {extra_toml}",
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let mut child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .kill_on_drop(true)
        .env("INDRA_API_KEYS", "suback-quota-test-key")
        .spawn()
        .expect("spawn kernel");

    let boot_deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
            .await
            .is_ok()
        {
            break;
        }
        if std::time::Instant::now() >= boot_deadline {
            let _ = child.kill().await;
            panic!("kernel never opened MQTT port {mqtt_port}");
        }
        if let Ok(Some(status)) = child.try_wait() {
            let _ = child.kill().await;
            panic!("kernel exited during boot: {status}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    Kernel {
        child,
        mqtt_port,
        api_port,
        scratch,
        config_dir,
    }
}

fn rl(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
    out
}

fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

fn encode_connect(client_id: &str, proto_level: u8) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04];
    rest.extend_from_slice(b"MQTT");
    rest.push(proto_level);
    rest.push(0x02); // clean session / clean start
    rest.extend_from_slice(&60u16.to_be_bytes());
    if proto_level == 5 {
        rest.push(0x00); // empty properties
    }
    rest.extend_from_slice(&mqtt_str(client_id));

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn encode_subscribe(packet_id: u16, proto_level: u8, filters: &[String]) -> Vec<u8> {
    let mut rest = Vec::with_capacity(4 + filters.len() * 14);
    rest.extend_from_slice(&packet_id.to_be_bytes());
    if proto_level == 5 {
        rest.push(0x00); // empty properties
    }
    for filter in filters {
        rest.extend_from_slice(&mqtt_str(filter));
        rest.push(0x00); // QoS 0
    }
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 1];
    tokio::time::timeout(STEP, sock.read_exact(&mut head))
        .await
        .expect("read head timeout")
        .expect("read head");
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(STEP, sock.read_exact(&mut byte))
            .await
            .expect("read len timeout")
            .expect("read len byte");
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining];
    tokio::time::timeout(STEP, sock.read_exact(&mut body))
        .await
        .expect("read body timeout")
        .expect("read body");
    (head[0], body)
}

async fn send_recv(sock: &mut tokio::net::TcpStream, data: &[u8]) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, sock.write_all(data))
        .await
        .expect("send timeout")
        .expect("send failed");
    read_packet(sock).await
}

async fn connect_client(port: u16, client_id: &str, proto_level: u8) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect tcp");
    let (head, body) = send_recv(&mut sock, &encode_connect(client_id, proto_level)).await;
    assert_eq!(head, 0x20, "expected CONNACK for {client_id}");
    assert!(
        body.len() >= 2 && body[1] == 0x00,
        "expected CONNACK success for {client_id}, got {body:?}"
    );
    sock
}

#[tokio::test]
async fn suback_quota_codes_v311_and_v5() {
    let kernel = boot().await;
    let mut filler = connect_client(kernel.mqtt_port, "suback-quota-filler", 4).await;

    let mut filled = 0usize;
    let mut packet_id: u16 = 1;
    while filled < broker_router::MAX_SUBSCRIPTIONS {
        let count = (broker_router::MAX_SUBSCRIPTIONS - filled).min(BATCH_SIZE);
        let filters: Vec<String> = (filled..filled + count)
            .map(|i| format!("q/{}/{}/{}", i / 10_000, (i / 100) % 100, i % 100))
            .collect();
        let (head, body) = send_recv(&mut filler, &encode_subscribe(packet_id, 4, &filters)).await;
        assert_eq!(head, 0x90, "expected SUBACK while filling table");
        assert_eq!(
            body.len(),
            2 + count,
            "unexpected SUBACK body length at filled={filled}"
        );
        assert!(
            body[2..].iter().all(|&rc| rc == 0x00),
            "expected all granted QoS 0 while filling table at filled={filled}"
        );
        filled += count;
        packet_id = if packet_id == u16::MAX {
            1
        } else {
            packet_id + 1
        };
    }

    // v3.1.1 client subscribing past MAX_SUBSCRIPTIONS must get 0x80.
    let mut v311 = connect_client(kernel.mqtt_port, "suback-quota-v311", 4).await;
    let (head, body) = send_recv(
        &mut v311,
        &encode_subscribe(1, 4, &[String::from("overflow/v311")]),
    )
    .await;
    assert_eq!(head, 0x90, "expected SUBACK for v3.1.1 client");
    assert_eq!(
        body,
        vec![0x00, 0x01, 0x80],
        "v3.1.1 client must receive 0x80 when subscription table is full"
    );

    // v5 client subscribing past MAX_SUBSCRIPTIONS must get 0x97.
    let mut v5 = connect_client(kernel.mqtt_port, "suback-quota-v5", 5).await;
    let (head, body) = send_recv(
        &mut v5,
        &encode_subscribe(2, 5, &[String::from("overflow/v5")]),
    )
    .await;
    assert_eq!(head, 0x90, "expected SUBACK for v5 client");
    assert_eq!(
        body,
        vec![0x00, 0x02, 0x00, 0x97],
        "v5 client must receive 0x97 when subscription table is full"
    );

    let _ = v5.write_all(&[0xE0, 0x00]).await;
    let _ = v311.write_all(&[0xE0, 0x00]).await;
    let _ = filler.write_all(&[0xE0, 0x00]).await;
    kernel.finish().await;
}

fn encode_connect_auth(
    client_id: &str,
    proto_level: u8,
    username: Option<&str>,
    password: Option<&[u8]>,
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04];
    rest.extend_from_slice(b"MQTT");
    rest.push(proto_level);
    let mut flags = 0x02u8; // clean start / clean session
    if username.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    rest.push(flags);
    rest.extend_from_slice(&60u16.to_be_bytes());
    if proto_level == 5 {
        rest.push(0x00); // empty properties
    }
    rest.extend_from_slice(&mqtt_str(client_id));
    if let Some(user) = username {
        rest.extend_from_slice(&mqtt_str(user));
    }
    if let Some(pass) = password {
        rest.extend_from_slice(&(pass.len() as u16).to_be_bytes());
        rest.extend_from_slice(pass);
    }
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn encode_publish(
    topic: &str,
    qos: u8,
    packet_id: u16,
    proto_level: u8,
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    if proto_level == 5 {
        rest.push(0x00); // empty properties
    }
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30 | ((qos & 0x03) << 1)];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

async fn connect_auth(
    port: u16,
    client_id: &str,
    proto_level: u8,
    username: Option<&str>,
    password: Option<&[u8]>,
) -> Result<(tokio::net::TcpStream, Vec<u8>), (u8, Vec<u8>)> {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect tcp");
    let (head, body) = send_recv(
        &mut sock,
        &encode_connect_auth(client_id, proto_level, username, password),
    )
    .await;
    assert_eq!(head, 0x20, "expected CONNACK for {client_id}");
    if body.len() >= 2 && body[1] == 0x00 {
        Ok((sock, body))
    } else {
        Err((body.get(1).copied().unwrap_or(0xFF), body))
    }
}

fn v5_connack_receive_maximum(body: &[u8]) -> Option<u16> {
    if body.len() < 3 {
        return None;
    }
    let prop_len = body[2] as usize;
    let props = body.get(3..3 + prop_len)?;
    let mut i = 0usize;
    while i < props.len() {
        let id = props[i];
        i += 1;
        match id {
            0x21 => {
                let hi = *props.get(i)?;
                let lo = *props.get(i + 1)?;
                return Some(u16::from_be_bytes([hi, lo]));
            }
            0x11 | 0x27 => i += 4,
            0x22 => i += 2,
            0x24 | 0x25 | 0x28 | 0x29 | 0x2A => i += 1,
            0x12 | 0x1A | 0x1C | 0x1F => {
                let len = u16::from_be_bytes([*props.get(i)?, *props.get(i + 1)?]) as usize;
                i += 2 + len;
            }
            0x26 => {
                let klen = u16::from_be_bytes([*props.get(i)?, *props.get(i + 1)?]) as usize;
                i += 2 + klen;
                let vlen = u16::from_be_bytes([*props.get(i)?, *props.get(i + 1)?]) as usize;
                i += 2 + vlen;
            }
            _ => return None,
        }
    }
    None
}

#[tokio::test]
async fn df16_default_connection_and_publish_quotas_enforce_live() {
    let kernel = boot_with_extra(
        "\n[quotas]\ndefault_max_connections = 1\ndefault_max_publish_rate = 1\nburst_multiplier = 2.0\n",
    )
    .await;
    let http = reqwest::Client::new();
    let api_base = format!("http://127.0.0.1:{}", kernel.api_port);

    // 1. Anonymous client: slot is acquired, released on disconnect, and publish rate is policed.
    let (mut anon1, _) = connect_auth(kernel.mqtt_port, "anon-df16", 5, None, None)
        .await
        .expect("first anon connects");
    let _ = anon1.write_all(&[0xE0, 0x00]).await;
    drop(anon1);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (mut anon1, _) = connect_auth(kernel.mqtt_port, "anon-df16", 5, None, None)
        .await
        .expect("anon reconnects after slot release");
    let (mut sub_sock, _) = connect_auth(kernel.mqtt_port, "anon-sub", 5, None, None)
        .await
        .expect("distinct anon client_id connects");
    let (head, _) = send_recv(
        &mut sub_sock,
        &encode_subscribe(1, 5, &[String::from("df16/q0")]),
    )
    .await;
    assert_eq!(head, 0x90);

    // Burst = ceil(1 * 2.0) = 2: first two QoS 1 publishes succeed, third returns 0x97.
    for pid in 1..=2u16 {
        let (head, body) =
            send_recv(&mut anon1, &encode_publish("df16/q1", 1, pid, 5, b"ok")).await;
        assert_eq!(head, 0x40);
        assert!(body.len() >= 2, "PUBACK must carry packet identifier");
        assert_eq!(
            body.get(2).copied().unwrap_or(0x00),
            0x00,
            "burst publish {pid} must succeed"
        );
    }
    let (head, body) = send_recv(&mut anon1, &encode_publish("df16/q1", 1, 3, 5, b"drop")).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body.get(2).copied(),
        Some(0x97),
        "excess QoS 1 publish must return 0x97"
    );

    // Excess QoS 2 publish on MQTT 5.0 must return PUBREC with reason code 0x97.
    let (head_q2, body_q2) =
        send_recv(&mut anon1, &encode_publish("df16/q2", 2, 4, 5, b"q2-drop")).await;
    assert_eq!(head_q2, 0x50, "excess QoS 2 publish must return PUBREC");
    assert_eq!(
        body_q2.get(0..2),
        Some(&4u16.to_be_bytes()[..]),
        "PUBREC must echo packet id"
    );
    assert_eq!(
        body_q2.get(2).copied(),
        Some(0x97),
        "excess QoS 2 publish must return 0x97"
    );

    // Excess QoS 0 publish must be dropped without delivering.
    anon1
        .write_all(&encode_publish("df16/q0", 0, 0, 5, b"q0-drop"))
        .await
        .expect("write qos0");
    let res = tokio::time::timeout(Duration::from_millis(150), read_packet(&mut sub_sock)).await;
    assert!(res.is_err(), "excess QoS 0 publish must not be delivered");

    // 2. Local DB user without custom quotas inherits default_max_connections and default_max_publish_rate.
    let resp = http
        .post(format!("{api_base}/api/v1/auth/users"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .json(&serde_json::json!({"username": "u_noquota", "password": "pw"}))
        .send()
        .await
        .expect("create user");
    assert_eq!(resp.status().as_u16(), 201);

    let (mut u1, _) = connect_auth(kernel.mqtt_port, "u1-c1", 5, Some("u_noquota"), Some(b"pw"))
        .await
        .expect("first u_noquota connects");
    let err_v5 = connect_auth(kernel.mqtt_port, "u1-c2", 5, Some("u_noquota"), Some(b"pw"))
        .await
        .expect_err("second v5 u_noquota must fail");
    assert_eq!(err_v5.0, 0x97, "v5 excess CONNECT must return 0x97");

    let err_v3 = connect_auth(kernel.mqtt_port, "u1-c3", 4, Some("u_noquota"), Some(b"pw"))
        .await
        .expect_err("second v3.1.1 u_noquota must fail");
    assert_eq!(err_v3.0, 0x03, "v3.1.1 excess CONNECT must return 0x03");

    for pid in 1..=2u16 {
        let (head, body) = send_recv(&mut u1, &encode_publish("df16/u1", 1, pid, 5, b"ok")).await;
        assert_eq!(head, 0x40);
        assert!(body.len() >= 2);
        assert_eq!(body.get(2).copied().unwrap_or(0x00), 0x00);
    }
    let (head, body) = send_recv(&mut u1, &encode_publish("df16/u1", 1, 3, 5, b"drop")).await;
    assert_eq!(head, 0x40);
    assert_eq!(
        body.get(2).copied(),
        Some(0x97),
        "u_noquota excess publish must return 0x97"
    );

    // 3. Partial override: max_connections=2 only, falls back to default_max_publish_rate=1 (burst=2) shared by username.
    let resp = http
        .post(format!("{api_base}/api/v1/auth/users"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .json(&serde_json::json!({
            "username": "u_partial",
            "password": "pw",
            "quotas": {"max_connections": 2}
        }))
        .send()
        .await
        .expect("create partial user");
    assert_eq!(resp.status().as_u16(), 201);

    let (mut p1, _) = connect_auth(kernel.mqtt_port, "p-c1", 5, Some("u_partial"), Some(b"pw"))
        .await
        .expect("partial conn 1");
    let (mut p2, _) = connect_auth(kernel.mqtt_port, "p-c2", 5, Some("u_partial"), Some(b"pw"))
        .await
        .expect("partial conn 2");
    let err_p3 = connect_auth(kernel.mqtt_port, "p-c3", 5, Some("u_partial"), Some(b"pw"))
        .await
        .expect_err("partial conn 3 must fail");
    assert_eq!(err_p3.0, 0x97);

    let (h1, b1) = send_recv(&mut p1, &encode_publish("df16/p", 1, 1, 5, b"1")).await;
    assert_eq!((h1, b1.get(2).copied().unwrap_or(0x00)), (0x40, 0x00));
    let (h2, b2) = send_recv(&mut p2, &encode_publish("df16/p", 1, 2, 5, b"2")).await;
    assert_eq!((h2, b2.get(2).copied().unwrap_or(0x00)), (0x40, 0x00));
    let (h3, b3) = send_recv(&mut p2, &encode_publish("df16/p", 1, 3, 5, b"3")).await;
    assert_eq!(
        (h3, b3.get(2).copied()),
        (0x40, Some(0x97)),
        "shared username bucket must reject 3rd publish"
    );

    // 4. Reverse partial override: max_publish_rate=2 with max_publish_burst=None
    // derives burst = ceil(2 * 2.0) = 4 while max_connections falls back to default (1).
    let resp = http
        .post(format!("{api_base}/api/v1/auth/users"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .json(&serde_json::json!({
            "username": "u_rate_only",
            "password": "pw",
            "quotas": {"max_publish_rate": 2}
        }))
        .send()
        .await
        .expect("create rate-only user");
    assert_eq!(resp.status().as_u16(), 201);

    let (mut r1, _) = connect_auth(
        kernel.mqtt_port,
        "r-c1",
        5,
        Some("u_rate_only"),
        Some(b"pw"),
    )
    .await
    .expect("rate-only conn 1");
    let err_r2 = connect_auth(
        kernel.mqtt_port,
        "r-c2",
        5,
        Some("u_rate_only"),
        Some(b"pw"),
    )
    .await
    .expect_err("rate-only conn 2 must fail under default_max_connections=1");
    assert_eq!(err_r2.0, 0x97);

    for pid in 1..=4u16 {
        let (hr, br) = send_recv(&mut r1, &encode_publish("df16/r", 1, pid, 5, b"ok")).await;
        assert_eq!(
            (hr, br.get(2).copied().unwrap_or(0x00)),
            (0x40, 0x00),
            "burst publish {pid} must succeed under ceil(2 * 2.0) = 4"
        );
    }
    let (hr5, br5) = send_recv(&mut r1, &encode_publish("df16/r", 1, 5, 5, b"drop")).await;
    assert_eq!(
        (hr5, br5.get(2).copied()),
        (0x40, Some(0x97)),
        "5th immediate publish must exceed derived burst of 4"
    );

    // 5. Management kick via DELETE /api/v1/clients/{id} must release the quota slot.
    let kick = http
        .delete(format!("{api_base}/api/v1/clients/u1-c1"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .send()
        .await
        .expect("kick u1-c1");
    assert_eq!(kick.status().as_u16(), 204);
    let (mut u1_re, _) = connect_auth(
        kernel.mqtt_port,
        "u1-after-kick",
        5,
        Some("u_noquota"),
        Some(b"pw"),
    )
    .await
    .expect("u_noquota must connect after management kick releases slot");

    let _ = u1_re.write_all(&[0xE0, 0x00]).await;
    let _ = r1.write_all(&[0xE0, 0x00]).await;
    let _ = p2.write_all(&[0xE0, 0x00]).await;
    let _ = p1.write_all(&[0xE0, 0x00]).await;
    let _ = u1.write_all(&[0xE0, 0x00]).await;
    let _ = sub_sock.write_all(&[0xE0, 0x00]).await;
    let _ = anon1.write_all(&[0xE0, 0x00]).await;
    kernel.finish().await;
}

#[tokio::test]
async fn df16_external_auth_webhook_enforces_default_quotas() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook");
    let hook_port = listener.local_addr().expect("hook addr").port();
    let hook_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let body = r#"{"result":"allow"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let extra = format!(
        "\n[quotas]\ndefault_max_connections = 1\ndefault_max_publish_rate = 1\nburst_multiplier = 1.0\n\n[webhook]\nurl = \"http://127.0.0.1:{hook_port}/auth\"\n"
    );
    let kernel = boot_with_extra(&extra).await;

    let (mut w1, _) = connect_auth(
        kernel.mqtt_port,
        "wh-c1",
        5,
        Some("ext-alice"),
        Some(b"tok"),
    )
    .await
    .expect("first webhook user connects");
    let err = connect_auth(
        kernel.mqtt_port,
        "wh-c2",
        5,
        Some("ext-alice"),
        Some(b"tok"),
    )
    .await
    .expect_err("second webhook user must fail");
    assert_eq!(err.0, 0x97);

    let (h1, b1) = send_recv(&mut w1, &encode_publish("df16/wh", 1, 1, 5, b"1")).await;
    assert_eq!((h1, b1.get(2).copied().unwrap_or(0x00)), (0x40, 0x00));
    let (h2, b2) = send_recv(&mut w1, &encode_publish("df16/wh", 1, 2, 5, b"2")).await;
    assert_eq!((h2, b2.get(2).copied()), (0x40, Some(0x97)));

    let _ = w1.write_all(&[0xE0, 0x00]).await;
    kernel.finish().await;
    hook_task.abort();
}

fn encode_connect_v5_durable(client_id: &str, session_expiry_secs: u32) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04];
    rest.extend_from_slice(b"MQTT");
    rest.push(5); // MQTT 5.0
    rest.push(0x00); // clean_start = false
    rest.extend_from_slice(&60u16.to_be_bytes());
    // Properties: 5 bytes -> Session Expiry Interval (0x11) + u32 BE.
    rest.push(5);
    rest.push(0x11);
    rest.extend_from_slice(&session_expiry_secs.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn encode_publish_retained(
    topic: &str,
    qos: u8,
    packet_id: u16,
    proto_level: u8,
    payload: &[u8],
) -> Vec<u8> {
    let mut pkt = encode_publish(topic, qos, packet_id, proto_level, payload);
    pkt[0] |= 0x01; // retain flag
    pkt
}

#[tokio::test]
async fn df16_default_tenant_quotas_and_receive_maximum_enforce_live() {
    // Part 1: max_connections_per_tenant = 1 and Receive-Maximum on accepted and refused CONNACK.
    let kernel = boot_with_extra(
        "\nmax_inflight_messages = 17\n[quotas]\nmax_connections_per_tenant = 1\nmax_sessions_per_tenant = 10\nmax_retained_per_tenant = 10\n",
    )
    .await;

    let (mut c1, body) = connect_auth(kernel.mqtt_port, "df16-t1", 5, None, None)
        .await
        .expect("first default-tenant client connects");
    assert_eq!(
        v5_connack_receive_maximum(&body),
        Some(17),
        "accepted CONNACK Receive-Maximum must reflect session.max_inflight_messages"
    );

    let err = connect_auth(kernel.mqtt_port, "df16-t2", 5, None, None)
        .await
        .expect_err("second default-tenant client must be refused by max_connections_per_tenant");
    assert_eq!(err.0, 0x97);
    assert_eq!(
        v5_connack_receive_maximum(&err.1),
        Some(17),
        "refused CONNACK Receive-Maximum must reflect session.max_inflight_messages"
    );

    let _ = c1.write_all(&[0xE0, 0x00]).await;
    kernel.finish().await;

    // Part 2: max_sessions_per_tenant = 1 and max_retained_per_tenant = 1 on "default" tenant.
    let kernel = boot_with_extra(
        "\n[quotas]\nmax_connections_per_tenant = 10\nmax_sessions_per_tenant = 1\nmax_retained_per_tenant = 1\n",
    )
    .await;

    let mut dur = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect dur1");
    let (h, b) = send_recv(&mut dur, &encode_connect_v5_durable("df16-dur1", 60)).await;
    assert_eq!((h, b.get(1).copied()), (0x20, Some(0x00)));
    // Clean disconnect keeps the durable session stored while live connections drop to 0.
    dur.write_all(&[0xE0, 0x00]).await.expect("disconnect dur1");
    drop(dur);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // A second client cannot create a second session in "default" even with 0 live connections.
    let err_sess = connect_auth(kernel.mqtt_port, "df16-dur2", 5, None, None)
        .await
        .expect_err("second default-tenant session must be refused by max_sessions_per_tenant");
    assert_eq!(err_sess.0, 0x97);

    // Resuming the existing durable session succeeds and exercises max_retained_per_tenant = 1.
    let mut dur = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("reconnect dur1");
    let (h, b) = send_recv(&mut dur, &encode_connect_v5_durable("df16-dur1", 60)).await;
    assert_eq!((h, b.get(1).copied()), (0x20, Some(0x00)));

    let (hp1, bp1) = send_recv(
        &mut dur,
        &encode_publish_retained("df16/ret/1", 1, 1, 5, b"keep"),
    )
    .await;
    assert_eq!((hp1, bp1.get(2).copied().unwrap_or(0x00)), (0x40, 0x00));
    let (hp2, bp2) = send_recv(
        &mut dur,
        &encode_publish_retained("df16/ret/2", 1, 2, 5, b"drop"),
    )
    .await;
    assert_eq!((hp2, bp2.get(2).copied().unwrap_or(0x00)), (0x40, 0x00));

    // Topic 1 was retained; topic 2 was dropped by max_retained_per_tenant = 1.
    let (hs1, _) = send_recv(
        &mut dur,
        &encode_subscribe(10, 5, &[String::from("df16/ret/1")]),
    )
    .await;
    assert_eq!(hs1, 0x90);
    let (hr1, br1) = read_packet(&mut dur).await;
    assert_eq!(hr1 & 0xF0, 0x30, "first retained topic must be delivered");
    assert!(
        br1.windows(4).any(|w| w == b"keep"),
        "retained payload for df16/ret/1 must match"
    );

    let (hs2, _) = send_recv(
        &mut dur,
        &encode_subscribe(11, 5, &[String::from("df16/ret/2")]),
    )
    .await;
    assert_eq!(hs2, 0x90);
    let no_ret2 = tokio::time::timeout(Duration::from_millis(200), read_packet(&mut dur)).await;
    assert!(
        no_ret2.is_err(),
        "second retained topic must not be stored past max_retained_per_tenant=1"
    );

    let _ = dur.write_all(&[0xE0, 0x00]).await;
    kernel.finish().await;
}

#[tokio::test]
async fn df16_finite_bounds_reject_invalid_global_zone_and_actions() {
    let kernel = boot().await;
    let http = reqwest::Client::new();
    let api_base = format!("http://127.0.0.1:{}", kernel.api_port);

    for bad_zone in [
        serde_json::json!({"mqtt": {"max_mqueue_len": "infinity"}}),
        serde_json::json!({"mqtt": {"max_mqueue_len": 0}}),
        serde_json::json!({"mqtt": {"max_mqueue_len": "0"}}),
        serde_json::json!({"mqtt": {"max_mqueue_len": null}}),
        serde_json::json!({"mqtt": {"max_mqueue_len": 1_000_001}}),
        serde_json::json!({"mqtt": {"await_rel_timeout": 0}}),
        serde_json::json!({"mqtt": {"await_rel_timeout": 86_401}}),
    ] {
        let resp = http
            .put(format!("{api_base}/api/v1/configs/global_zone"))
            .header("Authorization", "Bearer suback-quota-test-key")
            .json(&bad_zone)
            .send()
            .await
            .expect("put global_zone");
        assert_eq!(resp.status().as_u16(), 400, "bad_zone={bad_zone}");
        let body: serde_json::Value = resp.json().await.expect("json");
        assert_eq!(body["code"], "UPDATE_FAILED", "bad_zone={bad_zone}");
    }

    let resp = http
        .post(format!("{api_base}/api/v1/connectors"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .json(&serde_json::json!({
            "type": "console",
            "name": "df16_conn",
            "enable": true
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(resp.status().as_u16(), 201);

    for (field, val) in [
        ("batch_size", 0u64),
        ("batch_size", 10_001),
        ("batch_size", usize::MAX as u64),
        ("inflight_window", 0),
        ("inflight_window", 65_536),
        ("inflight_window", usize::MAX as u64),
    ] {
        let resp = http
            .post(format!("{api_base}/api/v1/actions"))
            .header("Authorization", "Bearer suback-quota-test-key")
            .json(&serde_json::json!({
                "type": "console",
                "name": "df16_bad_act",
                "connector": "df16_conn",
                "resource_opts": { field: val }
            }))
            .send()
            .await
            .expect("post bad action");
        assert_eq!(resp.status().as_u16(), 400, "post {field}={val}");
        let body: serde_json::Value = resp.json().await.expect("json");
        assert_eq!(body["code"], "BAD_REQUEST", "post {field}={val}");
    }

    let resp = http
        .post(format!("{api_base}/api/v1/actions"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .json(&serde_json::json!({
            "type": "console",
            "name": "df16_good_act",
            "connector": "df16_conn",
            "resource_opts": { "batch_size": 10, "inflight_window": 10 }
        }))
        .send()
        .await
        .expect("post good action");
    assert_eq!(resp.status().as_u16(), 201);

    for (field, val) in [
        ("batch_size", 0u64),
        ("batch_size", 10_001),
        ("batch_size", usize::MAX as u64),
        ("inflight_window", 0),
        ("inflight_window", 65_536),
        ("inflight_window", usize::MAX as u64),
    ] {
        let resp = http
            .put(format!("{api_base}/api/v1/actions/console:df16_good_act"))
            .header("Authorization", "Bearer suback-quota-test-key")
            .json(&serde_json::json!({
                "type": "console",
                "name": "df16_good_act",
                "connector": "df16_conn",
                "resource_opts": { field: val }
            }))
            .send()
            .await
            .expect("put bad action");
        assert_eq!(resp.status().as_u16(), 400, "put {field}={val}");
        let body: serde_json::Value = resp.json().await.expect("json");
        assert_eq!(body["code"], "BAD_REQUEST", "put {field}={val}");
    }

    kernel.finish().await;
}

#[tokio::test]
async fn df16_v311_excess_publish_qos1_and_qos2_denied_without_success_ack() {
    let kernel = boot_with_extra(
        "\n[quotas]\ndefault_max_connections = 10\ndefault_max_publish_rate = 1\nburst_multiplier = 1.0\n",
    )
    .await;

    let mut sub = connect_client(kernel.mqtt_port, "v3-sub", 4).await;
    let (hs, _) = send_recv(
        &mut sub,
        &encode_subscribe(1, 4, &[String::from("df16/v3/#")]),
    )
    .await;
    assert_eq!(hs, 0x90);

    // QoS 1 over-quota on MQTT 3.1.1: first succeeds, second drops and closes without PUBACK.
    let mut pub_q1 = connect_client(kernel.mqtt_port, "v3-q1", 4).await;
    let (h1, b1) = send_recv(&mut pub_q1, &encode_publish("df16/v3/q1", 1, 1, 4, b"ok1")).await;
    assert_eq!((h1, b1), (0x40, vec![0x00, 0x01]));
    let (hd1, bd1) = read_packet(&mut sub).await;
    assert_eq!(hd1 & 0xF0, 0x30);
    assert!(bd1.windows(3).any(|w| w == b"ok1"));

    pub_q1
        .write_all(&encode_publish("df16/v3/q1", 1, 2, 4, b"drop1"))
        .await
        .expect("write excess v3 qos1");
    let mut eof_buf = [0u8; 4];
    let n = tokio::time::timeout(STEP, pub_q1.read(&mut eof_buf))
        .await
        .expect("v3 qos1 close timeout")
        .expect("v3 qos1 read");
    assert_eq!(
        n, 0,
        "MQTT 3.1.1 excess QoS 1 publish must close connection without sending a success PUBACK"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), read_packet(&mut sub))
            .await
            .is_err(),
        "dropped MQTT 3.1.1 QoS 1 publish must not be delivered"
    );

    // QoS 2 over-quota on MQTT 3.1.1: first succeeds, second drops and closes without PUBREC.
    let mut pub_q2 = connect_client(kernel.mqtt_port, "v3-q2", 4).await;
    let (h2, b2) = send_recv(&mut pub_q2, &encode_publish("df16/v3/q2", 2, 1, 4, b"ok2")).await;
    assert_eq!((h2, b2), (0x50, vec![0x00, 0x01]));
    let (hc, bc) = send_recv(&mut pub_q2, &[0x62, 0x02, 0x00, 0x01]).await;
    assert_eq!((hc, bc), (0x70, vec![0x00, 0x01]));
    let (hd2, bd2) = read_packet(&mut sub).await;
    assert_eq!(hd2 & 0xF0, 0x30);
    assert!(bd2.windows(3).any(|w| w == b"ok2"));

    pub_q2
        .write_all(&encode_publish("df16/v3/q2", 2, 2, 4, b"drop2"))
        .await
        .expect("write excess v3 qos2");
    let n2 = tokio::time::timeout(STEP, pub_q2.read(&mut eof_buf))
        .await
        .expect("v3 qos2 close timeout")
        .expect("v3 qos2 read");
    assert_eq!(
        n2, 0,
        "MQTT 3.1.1 excess QoS 2 publish must close connection without sending a success PUBREC"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(150), read_packet(&mut sub))
            .await
            .is_err(),
        "dropped MQTT 3.1.1 QoS 2 publish must not be delivered"
    );

    let _ = sub.write_all(&[0xE0, 0x00]).await;
    kernel.finish().await;
}

async fn ws_upgrade(api_port: u16) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", api_port))
        .await
        .expect("connect api ws");
    let req = format!(
        "GET /ws/mqtt HTTP/1.1\r\nHost: 127.0.0.1:{api_port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    sock.write_all(req.as_bytes()).await.expect("write upgrade");
    let mut resp = Vec::new();
    let mut byte = [0u8; 1];
    while !resp.ends_with(b"\r\n\r\n") {
        tokio::time::timeout(STEP, sock.read_exact(&mut byte))
            .await
            .expect("upgrade read timeout")
            .expect("upgrade read");
        resp.push(byte[0]);
    }
    let header = String::from_utf8_lossy(&resp);
    assert!(
        header.starts_with("HTTP/1.1 101 "),
        "upgrade failed: {header}"
    );
    sock
}

async fn ws_send_bin(sock: &mut tokio::net::TcpStream, payload: &[u8]) {
    assert!(payload.len() < 126, "test helper supports short frames");
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut frame = Vec::with_capacity(6 + payload.len());
    frame.push(0x82); // FIN + Binary
    frame.push(0x80 | (payload.len() as u8));
    frame.extend_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i % 4]);
    }
    sock.write_all(&frame).await.expect("ws write");
}

async fn ws_recv_bin(sock: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut hdr = [0u8; 2];
    tokio::time::timeout(STEP, sock.read_exact(&mut hdr))
        .await
        .expect("ws hdr timeout")
        .expect("ws hdr");
    let len_code = hdr[1] & 0x7F;
    let len = if len_code == 126 {
        let mut ext = [0u8; 2];
        sock.read_exact(&mut ext).await.expect("ws ext len");
        u16::from_be_bytes(ext) as usize
    } else {
        len_code as usize
    };
    let mut data = vec![0u8; len];
    tokio::time::timeout(STEP, sock.read_exact(&mut data))
        .await
        .expect("ws payload timeout")
        .expect("ws payload");
    data
}

#[tokio::test]
async fn df16_ws_mqtt_enforces_default_quotas_and_shares_slots() {
    let kernel = boot_with_extra(
        "\n[quotas]\ndefault_max_connections = 1\ndefault_max_publish_rate = 1\nburst_multiplier = 1.0\n",
    )
    .await;
    let http = reqwest::Client::new();
    let api_base = format!("http://127.0.0.1:{}", kernel.api_port);

    // 1. Anonymous /ws/mqtt enforces default publish rate.
    let mut ws_anon = ws_upgrade(kernel.api_port).await;
    ws_send_bin(&mut ws_anon, &encode_connect_auth("ws-anon", 5, None, None)).await;
    let ack = ws_recv_bin(&mut ws_anon).await;
    assert_eq!(ack[0], 0x20);
    assert_eq!(ack[3], 0x00);

    ws_send_bin(&mut ws_anon, &encode_publish("df16/ws", 1, 1, 5, b"ok")).await;
    let pub1 = ws_recv_bin(&mut ws_anon).await;
    assert_eq!(pub1[0], 0x40);
    assert_eq!(pub1.get(4).copied().unwrap_or(0x00), 0x00);

    ws_send_bin(&mut ws_anon, &encode_publish("df16/ws", 1, 2, 5, b"drop")).await;
    let pub2 = ws_recv_bin(&mut ws_anon).await;
    assert_eq!(pub2[0], 0x40);
    assert_eq!(
        pub2.get(4).copied(),
        Some(0x97),
        "anonymous /ws/mqtt excess publish must return PUBACK 0x97"
    );
    drop(ws_anon);

    // 2. Local user shares connection slot between native TCP and /ws/mqtt.
    let resp = http
        .post(format!("{api_base}/api/v1/auth/users"))
        .header("Authorization", "Bearer suback-quota-test-key")
        .json(&serde_json::json!({"username": "ws_shared", "password": "pw"}))
        .send()
        .await
        .expect("create ws_shared");
    assert_eq!(resp.status().as_u16(), 201);

    let (mut tcp_sock, _) = connect_auth(
        kernel.mqtt_port,
        "tcp-shared",
        5,
        Some("ws_shared"),
        Some(b"pw"),
    )
    .await
    .expect("tcp client takes the 1 slot");

    let mut ws_denied = ws_upgrade(kernel.api_port).await;
    ws_send_bin(
        &mut ws_denied,
        &encode_connect_auth("ws-shared-2", 5, Some("ws_shared"), Some(b"pw")),
    )
    .await;
    let deny_ack = ws_recv_bin(&mut ws_denied).await;
    assert_eq!(deny_ack[0], 0x20);
    assert_eq!(
        deny_ack[3], 0x97,
        "/ws/mqtt must share connection quota slots with native TCP binds"
    );

    let _ = tcp_sock.write_all(&[0xE0, 0x00]).await;
    drop(tcp_sock);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut ws_ok = ws_upgrade(kernel.api_port).await;
    ws_send_bin(
        &mut ws_ok,
        &encode_connect_auth("ws-shared-2", 5, Some("ws_shared"), Some(b"pw")),
    )
    .await;
    let ok_ack = ws_recv_bin(&mut ws_ok).await;
    assert_eq!(ok_ack[0], 0x20);
    assert_eq!(
        ok_ack[3], 0x00,
        "/ws/mqtt must succeed after TCP client releases shared slot"
    );

    kernel.finish().await;
}
