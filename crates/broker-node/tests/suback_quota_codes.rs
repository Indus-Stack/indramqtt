//! SUBACK quota denial reason codes over MQTT sockets.
//!
//! Boots a real kernel subprocess, fills the subscription table to
//! [`broker_router::MAX_SUBSCRIPTIONS`] over an MQTT socket, and verifies that
//! a subsequent SUBSCRIBE for a new filter receives `0x80` on MQTT 3.1.1 and
//! `0x97` (Quota Exceeded) on MQTT 5.0.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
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
             max_subscriptions = 0\n",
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
