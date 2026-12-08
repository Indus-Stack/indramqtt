//! Socket conformance suite for the kernel MQTT listener.
//!
//! Each test boots one kernel with `native = true` on ephemeral ports
//! and speaks MQTT over real TCP and WebSocket sockets. No test uses
//! the frame harness or the store directly. The suite covers CONNECT
//! levels, timeouts, limits, QoS replay, will, takeover, retained,
//! malformed input, aliases, receive maximum, packet size, subscription
//! options, shared subscriptions, ban and kick, empty client ids and
//! the WebSocket transport. The SA-08 set adds protocol-error detail:
//! second CONNECT, QoS 0 with DUP, packet id 0, wildcard topic names,
//! empty ids without clean start, receive maximum 0, reserved
//! subscription options, no-local on shared filters, session-present
//! in both versions and unknown unsubscribe filters.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Bound for one socket step. A missing packet fails instead of hanging.
const STEP: Duration = Duration::from_secs(10);
/// Bound for one kernel boot.
const BOOT: Duration = Duration::from_secs(60);
/// Quiet wait. No packet in this time means no delivery.
const QUIET: Duration = Duration::from_millis(1200);
/// API key for the management API. Long enough for the minimum length.
const API_KEY: &str = "lc-conformance-test-key-0001";
/// Read buffer size for socket-close checks.
/// Captures unexpected trailing bytes or a WebSocket close frame.
const CLOSE_READ_BUF_BYTES: usize = 64;

/// One booted kernel for a test.
struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    ws_port: u16,
    api_port: u16,
    scratch: std::path::PathBuf,
    config_dir: std::path::PathBuf,
}

impl Kernel {
    /// Stops the kernel and removes its temp dirs.
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

/// Locates the kernel binary under test.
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

/// Takes one free loopback port.
fn ephemeral_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("probe binds")
        .local_addr()
        .expect("probe addr")
        .port()
}

/// Unique tag for temp dirs of one test.
fn tag(name: &str) -> String {
    format!(
        "lc-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

/// Takes four free loopback ports. All four differ.
/// Parallel tests probe at once. Distinct ports stop self collision.
fn distinct_ports() -> (u16, u16, u16, u16) {
    loop {
        let ports = (
            ephemeral_port(),
            ephemeral_port(),
            ephemeral_port(),
            ephemeral_port(),
        );
        let (a, b, c, d) = ports;
        if a != b && a != c && a != d && b != c && b != d && c != d {
            return ports;
        }
    }
}

/// Boots one kernel with the kernel listener on ephemeral ports.
/// `tcp_max` sets `listeners.tcp.max_connections` when present.
async fn spawn_kernel(name: &str, tcp_max: Option<u32>) -> Kernel {
    boot_kernel(name, tcp_max, "").await
}

/// Boots one kernel with extra lines appended to `indra.toml`.
/// The boot path matches `spawn_kernel`; `extra_toml` carries whole
/// sections such as `[session]`. Each test boots a real kernel and
/// speaks MQTT over real TCP. No test touches the store directly.
async fn boot_kernel(name: &str, tcp_max: Option<u32>, extra_toml: &str) -> Kernel {
    // Retry boot when ports collide. A probe frees its port.
    // Another test sometimes binds it first. Fresh ports fix it.
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
        let max_line = tcp_max.map_or(String::new(), |m| format!("max_connections = {m}\n"));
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
                 {max_line}\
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
            .arg("--allow-anonymous")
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
            if let Ok(Some(status)) = child.try_wait() {
                // Clean stale dirs. Next attempt uses fresh ports.
                let _ = child.kill().await;
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                if attempt >= 3 {
                    panic!("kernel exited during boot: {status}");
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    panic!("kernel never started after retries");
}

/// Opens one TCP connection to the kernel listener.
async fn dial(port: u16) -> tokio::net::TcpStream {
    tokio::time::timeout(STEP, tokio::net::TcpStream::connect(("127.0.0.1", port)))
        .await
        .expect("dial in time")
        .expect("dial")
}

/// Sends bytes with a bound.
async fn send(sock: &mut tokio::net::TcpStream, bytes: &[u8]) {
    tokio::time::timeout(STEP, sock.write_all(bytes))
        .await
        .expect("send in time")
        .expect("send");
}

/// Reads one MQTT packet: the first byte plus the body.
async fn recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, read_mqtt_packet(sock))
        .await
        .expect("packet in time")
        .expect("packet")
}

/// Reads one MQTT packet from the socket.
async fn read_mqtt_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await?;
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
        if multiplier > 128 * 128 * 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "remaining length overflow",
            ));
        }
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}

/// Encodes a remaining length.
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

/// Encodes an MQTT string.
fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

/// Encodes a variable byte integer.
fn varint(mut value: u32) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    out
}

/// Builds an MQTT 3.1.1 CONNECT.
fn connect311(client_id: &str, clean: bool, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    rest.push(if clean { 0x02 } else { 0x00 });
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 3.1 CONNECT with the old protocol name.
fn connect31(client_id: &str, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x02];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 3.1.1 CONNECT with a last will.
fn connect311_will(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x06];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT. `props` carries the raw property section.
fn connect5_with_props(client_id: &str, clean: bool, keepalive: u16, props: &[u8]) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    rest.push(if clean { 0x02 } else { 0x00 });
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(props);
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT with a last will and an alias maximum.
fn connect5(client_id: &str, clean: bool, keepalive: u16, alias_max: u16) -> Vec<u8> {
    let mut props = Vec::new();
    if alias_max != 0 {
        props.push(34);
        props.extend_from_slice(&alias_max.to_be_bytes());
    }
    connect5_with_props(client_id, clean, keepalive, &props)
}

/// Builds an MQTT 5 CONNECT with a receive maximum.
fn connect5_recvmax(client_id: &str, keepalive: u16, max: u16) -> Vec<u8> {
    let props = vec![33, (max >> 8) as u8, (max & 0xFF) as u8];
    connect5_with_props(client_id, true, keepalive, &props)
}

/// Builds a classic SUBSCRIBE.
fn subscribe(packet_id: u16, subs: &[(&str, u8)]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    for (filter, qos) in subs {
        rest.extend_from_slice(&mqtt_str(filter));
        rest.push(*qos);
    }
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 SUBSCRIBE with a subscription identifier.
fn subscribe_v5(packet_id: u16, subs: &[(&str, u8)], sub_id: u32) -> Vec<u8> {
    let mut props = Vec::new();
    if sub_id != 0 {
        props.push(11u8);
        props.extend_from_slice(&varint(sub_id));
    }
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    for (filter, opts) in subs {
        rest.extend_from_slice(&mqtt_str(filter));
        rest.push(*opts);
    }
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 3.1.1 PUBLISH.
fn publish311(topic: &str, packet_id: u16, qos: u8, retain: bool, payload: &[u8]) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30 | (qos << 1) | u8::from(retain)];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 PUBLISH. `alias` sets the topic alias property.
fn publish5(
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    alias: Option<u16>,
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    match alias {
        Some(value) => {
            rest.push(0x03);
            rest.push(35);
            rest.extend_from_slice(&value.to_be_bytes());
        }
        None => rest.push(0x00),
    }
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30 | (qos << 1) | u8::from(retain)];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 UNSUBSCRIBE.
fn unsubscribe_v5(packet_id: u16, filters: &[&str]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.push(0x00);
    for filter in filters {
        rest.extend_from_slice(&mqtt_str(filter));
    }
    let mut packet = vec![0xA2];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds PUBACK, PUBREC, PUBREL or PUBCOMP with one packet id.
fn ack(kind: u8, packet_id: u16) -> Vec<u8> {
    vec![kind, 0x02, (packet_id >> 8) as u8, (packet_id & 0xFF) as u8]
}

/// Parses a 3.1.1 CONNACK body into presence plus return code.
fn parse_connack311(body: &[u8]) -> (bool, u8) {
    assert_eq!(body.len(), 2);
    (body[0] & 0x01 != 0, body[1])
}

/// Parses an MQTT 5 CONNACK body into presence, reason and alias maximum.
fn parse_connack5(body: &[u8]) -> (bool, u8, u16) {
    assert!(body.len() >= 3);
    let present = body[0] & 0x01 != 0;
    let reason = body[1];
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let mut props = &body[2 + used..][..prop_len];
    let mut alias_max = 0u16;
    while !props.is_empty() {
        let (id, used) = decode_varint(props).expect("property id");
        props = &props[used..];
        match id {
            34 => {
                alias_max = u16::from_be_bytes([props[0], props[1]]);
                props = &props[2..];
            }
            17 | 39 => props = &props[4..],
            33 => props = &props[2..],
            18 | 28 | 31 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => panic!("unexpected CONNACK property {id}"),
        }
    }
    (present, reason, alias_max)
}

/// Reports whether an MQTT 5 CONNACK carries property `prop_id`.
fn connack5_has(body: &[u8], prop_id: usize) -> bool {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props).expect("property id");
        props = &props[used..];
        if id == prop_id {
            return true;
        }
        match id {
            17 | 39 => props = &props[4..],
            33 | 34 => props = &props[2..],
            18 | 28 | 31 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => panic!("unexpected CONNACK property {id}"),
        }
    }
    false
}

/// Gets the Maximum Packet Size of a CONNACK.
/// Returns None when the property is absent.
fn connack5_max_packet(body: &[u8]) -> Option<u32> {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props).expect("property id");
        props = &props[used..];
        if id == 39 {
            let value = u32::from_be_bytes([props[0], props[1], props[2], props[3]]);
            return Some(value);
        }
        match id {
            17 | 39 => props = &props[4..],
            33 | 34 => props = &props[2..],
            18 | 28 | 31 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => panic!("unexpected CONNACK property {id}"),
        }
    }
    None
}

/// Decodes one variable byte integer into value plus bytes used.
fn decode_varint(mut bytes: &[u8]) -> Option<(usize, usize)> {
    let mut value = 0usize;
    let mut used = 0usize;
    loop {
        let byte = *bytes.first()?;
        bytes = &bytes[1..];
        used += 1;
        value += ((byte & 0x7F) as usize) * 128usize.pow(used as u32 - 1);
        if byte & 0x80 == 0 {
            return Some((value, used));
        }
        if used == 4 {
            return None;
        }
    }
}

/// One classic PUBLISH delivery.
struct Publish {
    topic: String,
    packet_id: u16,
    qos: u8,
    retain: bool,
    dup: bool,
    payload: Vec<u8>,
}

/// Parses a classic PUBLISH delivery.
fn parse_publish(header: u8, body: &[u8]) -> Publish {
    let dup = header & 0x08 != 0;
    let qos = (header >> 1) & 0x03;
    let retain = header & 0x01 != 0;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + topic_len])
        .expect("topic")
        .to_string();
    let mut rest = &body[2 + topic_len..];
    let packet_id = if qos > 0 {
        let id = u16::from_be_bytes([rest[0], rest[1]]);
        rest = &rest[2..];
        id
    } else {
        0
    };
    Publish {
        topic,
        packet_id,
        qos,
        retain,
        dup,
        payload: rest.to_vec(),
    }
}

/// One MQTT 5 PUBLISH delivery.
struct Publish5 {
    topic: String,
    packet_id: u16,
    dup: bool,
    sub_id: u32,
    alias: u16,
    payload: Vec<u8>,
}

/// Parses an MQTT 5 PUBLISH delivery.
fn parse_publish5(header: u8, body: &[u8]) -> Publish5 {
    let dup = header & 0x08 != 0;
    let qos = (header >> 1) & 0x03;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + topic_len])
        .expect("topic")
        .to_string();
    let mut rest = &body[2 + topic_len..];
    let packet_id = if qos > 0 {
        let id = u16::from_be_bytes([rest[0], rest[1]]);
        rest = &rest[2..];
        id
    } else {
        0
    };
    let (prop_len, used) = decode_varint(rest).expect("property length");
    rest = &rest[used..];
    let mut props = &rest[..prop_len];
    let mut sub_id = 0u32;
    let mut alias = 0u16;
    while !props.is_empty() {
        let (id, used) = decode_varint(props).expect("property id");
        props = &props[used..];
        match id {
            11 => {
                let (v, used) = decode_varint(props).expect("sub id");
                sub_id = v as u32;
                props = &props[used..];
            }
            35 => {
                alias = u16::from_be_bytes([props[0], props[1]]);
                props = &props[2..];
            }
            1 => props = &props[1..],
            2 => props = &props[4..],
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => panic!("unexpected PUBLISH property {id}"),
        }
    }
    Publish5 {
        topic,
        packet_id,
        dup,
        sub_id,
        alias,
        payload: rest[prop_len..].to_vec(),
    }
}

/// Connects one 3.1.1 client and checks its CONNACK. Returns presence.
async fn connect_client(
    sock: &mut tokio::net::TcpStream,
    client_id: &str,
    clean: bool,
    keepalive: u16,
) -> bool {
    send(sock, &connect311(client_id, clean, keepalive)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x20);
    let (present, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNECT of {client_id} is accepted");
    present
}

/// Completes a WebSocket upgrade. Returns the status line.
async fn ws_handshake_raw(
    sock: &mut tokio::net::TcpStream,
    host: &str,
    port: u16,
    path: &str,
    subprotocol: Option<&str>,
) -> String {
    let mut request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
    );
    if let Some(proto) = subprotocol {
        request.push_str(&format!("Sec-WebSocket-Protocol: {proto}\r\n"));
    }
    request.push_str("\r\n");
    tokio::time::timeout(STEP, sock.write_all(request.as_bytes()))
        .await
        .expect("handshake in time")
        .expect("handshake send");
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        tokio::time::timeout(STEP, sock.read_exact(&mut byte))
            .await
            .expect("handshake in time")
            .expect("handshake read");
        head.push(byte[0]);
        if head.len() >= 4 && head[head.len() - 4..] == *b"\r\n\r\n" {
            break;
        }
        assert!(head.len() <= 8192, "handshake head stays bounded");
    }
    String::from_utf8_lossy(&head)
        .lines()
        .next()
        .unwrap_or_default()
        .to_string()
}

/// Sends one masked client WebSocket frame.
async fn ws_send(sock: &mut tokio::net::TcpStream, opcode: u8, payload: &[u8]) {
    const MASK: [u8; 4] = [0x12, 0x34, 0x56, 0x78];
    let mut frame = vec![0x80 | opcode];
    if payload.len() < 126 {
        frame.push(0x80 | payload.len() as u8);
    } else {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    frame.extend_from_slice(&MASK);
    for (i, byte) in payload.iter().enumerate() {
        frame.push(byte ^ MASK[i % 4]);
    }
    send(sock, &frame).await;
}

/// Reads one server WebSocket frame into opcode plus payload.
async fn ws_recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    loop {
        let mut head = [0u8; 2];
        tokio::time::timeout(STEP, sock.read_exact(&mut head))
            .await
            .expect("frame in time")
            .expect("frame head");
        let opcode = head[0] & 0x0F;
        let mut length = (head[1] & 0x7F) as usize;
        if length == 126 {
            let mut ext = [0u8; 2];
            tokio::time::timeout(STEP, sock.read_exact(&mut ext))
                .await
                .expect("frame in time")
                .expect("frame length");
            length = u16::from_be_bytes(ext) as usize;
        }
        assert!(length <= 16_777_216, "frame stays bounded");
        let mut payload = vec![0u8; length];
        tokio::time::timeout(STEP, sock.read_exact(&mut payload))
            .await
            .expect("frame in time")
            .expect("frame payload");
        match opcode {
            0x2 | 0x8 | 0xA => return (opcode, payload),
            0x9 => {
                ws_send(sock, 0xA, &payload).await;
                continue;
            }
            _ => panic!("unexpected WS opcode {opcode}"),
        }
    }
}

/// CONNECT at levels 3, 4 and 5 is accepted through the socket.
#[tokio::test]
async fn lc_connect_levels_3_4_5_accept() {
    let kernel = spawn_kernel("levels", None).await;
    let mut third = dial(kernel.mqtt_port).await;
    send(&mut third, &connect31("lc-level3", 60)).await;
    let (head, body) = recv(&mut third).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let mut fourth = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut fourth, "lc-level4", true, 60).await);

    let mut fifth = dial(kernel.mqtt_port).await;
    send(&mut fifth, &connect5("lc-level5", true, 60, 0)).await;
    let (head, body) = recv(&mut fifth).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);
    kernel.finish().await;
}

/// Concurrent empty client ids get distinct server-assigned identifiers
/// without session takeover, and v5 CONNACK carries property 0x12.
#[tokio::test]
async fn lc_empty_client_id_documents_shared_session() {
    let kernel = spawn_kernel("empty-id", None).await;
    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect311("", true, 60)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let mut second = dial(kernel.mqtt_port).await;
    send(&mut second, &connect311("", true, 60)).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    // Verify first client was not taken over by second client.
    send(&mut first, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());

    let mut fifth = dial(kernel.mqtt_port).await;
    send(&mut fifth, &connect5("", true, 60, 0)).await;
    let (head, body) = recv(&mut fifth).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(
        connack5_has(&body, 18),
        "v5 CONNACK must carry assigned client id"
    );
    kernel.finish().await;
}

/// An idle client closes after 1.5 times its keepalive. A client with
/// keepalive 0 stays open and answers PINGREQ.
#[tokio::test]
async fn lc_keepalive_timeout_closes_idle_client() {
    let kernel = spawn_kernel("keepalive", None).await;
    let mut idle = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut idle, "lc-keep-idle", true, 2).await);
    let closed = tokio::time::timeout(Duration::from_secs(10), read_mqtt_packet(&mut idle)).await;
    assert!(
        closed.is_err() || matches!(&closed, Ok(Err(_))),
        "idle socket closes"
    );

    let mut steady = dial(kernel.mqtt_port).await;
    send(&mut steady, &connect311("lc-keep-steady", true, 0)).await;
    let (head, _) = recv(&mut steady).await;
    assert_eq!(head, 0x20);
    tokio::time::sleep(Duration::from_secs(4)).await;
    send(&mut steady, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut steady).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());
    kernel.finish().await;
}

/// A socket with no CONNECT closes after the 10 s CONNECT timeout.
#[tokio::test]
async fn lc_connect_timeout_closes_silent_socket() {
    let kernel = spawn_kernel("conn-timeout", None).await;
    let mut silent = dial(kernel.mqtt_port).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut live = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut live, "lc-conntime-live", true, 60).await);
    let closed = tokio::time::timeout(Duration::from_secs(15), read_mqtt_packet(&mut silent)).await;
    assert!(
        closed.is_err() || matches!(&closed, Ok(Err(_))),
        "silent socket closes"
    );
    kernel.finish().await;
}

/// Asserts that the peer closes the TCP socket without timing out.
async fn assert_socket_closed(sock: &mut tokio::net::TcpStream, context: &str) {
    let mut buf = [0u8; CLOSE_READ_BUF_BYTES];
    match tokio::time::timeout(STEP, tokio::io::AsyncReadExt::read(sock, &mut buf)).await {
        Ok(Ok(0)) => {}
        Ok(Err(err))
            if matches!(
                err.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
            ) => {}
        Ok(Ok(n)) => panic!("{context}: read {n} unexpected bytes: {:?}", &buf[..n]),
        Ok(Err(err)) => panic!("{context}: unexpected read error: {err}"),
        Err(_) => panic!("{context}: timed out waiting for socket close"),
    }
}

/// The listener refuses connections beyond `max_connections`.
#[tokio::test]
async fn lc_max_connections_refuses_beyond_limit() {
    let kernel = spawn_kernel("max-conn", Some(2)).await;
    // The readiness probe drops at once; still, it frees its slot
    // asynchronously, so the test waits before it fills the limit.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut first = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut first, "lc-max-1", true, 60).await);
    let mut second = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut second, "lc-max-2", true, 60).await);
    let mut third = dial(kernel.mqtt_port).await;
    let _ = tokio::time::timeout(STEP, third.write_all(&connect311("lc-max-3", true, 60))).await;
    assert_socket_closed(&mut third, "third socket closes").await;
    kernel.finish().await;
}

/// QoS 1 delivers both ways. An unacked downlink replays with DUP set
/// after a reconnect of the durable session.
#[tokio::test]
async fn lc_qos1_dup_replays_after_reconnect() {
    let kernel = spawn_kernel("qos1", None).await;
    let topic = "lc/qos1/replay";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "lc-qos1-sub", false, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-qos1-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311(topic, 7, 1, false, b"qos1-live"),
    )
    .await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 0x07]);

    let (head, body) = recv(&mut sub).await;
    let live = parse_publish(head, &body);
    assert_eq!(live.qos, 1);
    assert!(!live.dup);
    assert_eq!(live.payload, b"qos1-live");
    drop(sub);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("lc-qos1-sub", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));
    let (head, body) = recv(&mut resume).await;
    let replay = parse_publish(head, &body);
    assert!(replay.dup, "replay sets DUP");
    assert_eq!(replay.packet_id, live.packet_id);
    assert_eq!(replay.payload, b"qos1-live");
    send(&mut resume, &ack(0x40, replay.packet_id)).await;
    kernel.finish().await;
}

/// QoS 2 completes the full handshake. An unacked downlink replays with
/// DUP set after a reconnect of the durable session.
#[tokio::test]
async fn lc_qos2_handshake_completes_and_replays() {
    let kernel = spawn_kernel("qos2", None).await;
    let topic = "lc/qos2/flow";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "lc-qos2-sub", false, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-qos2-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311(topic, 7, 2, false, b"qos2-live"),
    )
    .await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, 0x50);
    assert_eq!(body, vec![0x00, 0x07]);
    send(&mut publisher, &ack(0x62, 7)).await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, 0x70);
    assert_eq!(body, vec![0x00, 0x07]);

    let (head, body) = recv(&mut sub).await;
    let live = parse_publish(head, &body);
    assert_eq!(live.qos, 2);
    assert!(!live.dup);
    send(&mut sub, &ack(0x50, live.packet_id)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x62);
    send(&mut sub, &ack(0x70, u16::from_be_bytes([body[0], body[1]]))).await;

    send(
        &mut publisher,
        &publish311(topic, 8, 2, false, b"qos2-drop"),
    )
    .await;
    let (head, _) = recv(&mut publisher).await;
    assert_eq!(head, 0x50);
    send(&mut publisher, &ack(0x62, 8)).await;
    let (head, _) = recv(&mut publisher).await;
    assert_eq!(head, 0x70);
    let (head, body) = recv(&mut sub).await;
    let pending = parse_publish(head, &body);
    assert_eq!(pending.payload, b"qos2-drop");
    drop(sub);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("lc-qos2-sub", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));
    let (head, body) = recv(&mut resume).await;
    let replay = parse_publish(head, &body);
    assert!(replay.dup, "replay sets DUP");
    assert_eq!(replay.packet_id, pending.packet_id);
    send(&mut resume, &ack(0x50, replay.packet_id)).await;
    let (head, _) = recv(&mut resume).await;
    assert_eq!(head, 0x62);
    kernel.finish().await;
}

/// The will fires on an abnormal close and never after DISCONNECT.
#[tokio::test]
async fn lc_will_fires_on_drop_not_on_disconnect() {
    let kernel = spawn_kernel("will", None).await;
    let topic = "lc/will/fire";
    let mut watcher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut watcher, "lc-will-watcher", true, 60).await);
    send(&mut watcher, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut watcher).await;
    assert_eq!(head, 0x90);

    let mut abrupt = dial(kernel.mqtt_port).await;
    send(
        &mut abrupt,
        &connect311_will("lc-will-abrupt", 60, topic, b"will-bytes"),
    )
    .await;
    let (head, _) = recv(&mut abrupt).await;
    assert_eq!(head, 0x20);
    drop(abrupt);
    let (head, body) = recv(&mut watcher).await;
    let fired = parse_publish(head, &body);
    assert_eq!(fired.payload, b"will-bytes");

    let mut clean = dial(kernel.mqtt_port).await;
    send(
        &mut clean,
        &connect311_will("lc-will-clean", 60, topic, b"no-will"),
    )
    .await;
    let (head, _) = recv(&mut clean).await;
    assert_eq!(head, 0x20);
    send(&mut clean, &[0xE0, 0x00]).await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut watcher)).await;
    assert!(quiet.is_err(), "no will arrives after DISCONNECT");
    kernel.finish().await;
}

/// A second CONNECT with the same client id resumes the durable session
/// and disconnects the old MQTT 5 socket with 0x8E before closing it.
#[tokio::test]
async fn lc_takeover_resumes_session() {
    let kernel = spawn_kernel("takeover", None).await;
    let topic = "lc/takeover/live";
    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect5("lc-takeover-id", false, 60, 0)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);

    let mut second = dial(kernel.mqtt_port).await;
    send(&mut second, &connect311("lc-takeover-id", false, 60)).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));

    let (head, body) = recv(&mut first).await;
    assert_eq!(head, 0xE0, "takeover sends DISCONNECT to MQTT 5 incumbent");
    assert_eq!(
        body.first().copied(),
        Some(0x8E),
        "takeover DISCONNECT reason code must be 0x8E"
    );
    assert_socket_closed(&mut first, "old takeover socket closes after DISCONNECT").await;
    send(&mut second, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut second).await;
    assert_eq!(head, 0x90);

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-takeover-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311(topic, 0, 0, false, b"takeover-live"),
    )
    .await;
    let (head, body) = recv(&mut second).await;
    let got = parse_publish(head, &body);
    assert_eq!(got.payload, b"takeover-live");
    kernel.finish().await;
}

/// A retained publish reaches a subscriber that arrives later.
#[tokio::test]
async fn lc_retained_delivers_to_late_subscriber() {
    let kernel = spawn_kernel("retained", None).await;
    let topic = "lc/retained/late";
    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-ret-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311(topic, 0, 0, true, b"retained-bytes"),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "lc-ret-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    let (head, body) = recv(&mut sub).await;
    let got = parse_publish(head, &body);
    assert!(got.retain);
    assert_eq!(got.payload, b"retained-bytes");
    kernel.finish().await;
}

/// A malformed packet closes only its own connection.
#[tokio::test]
async fn lc_malformed_packet_closes_only_that_client() {
    let kernel = spawn_kernel("malformed", None).await;
    let mut good = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut good, "lc-mal-good", true, 60).await);

    let mut bad_flags = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut bad_flags, "lc-mal-flags", true, 60).await);
    let mut rest = vec![0x00, 0x07];
    rest.extend_from_slice(&[0x00, 0x01, b'a', 0x00]);
    let mut packet = vec![0x80];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut bad_flags, &packet).await;
    assert_socket_closed(&mut bad_flags, "bad flags close").await;

    let mut twice = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut twice, "lc-mal-twice", true, 60).await);
    send(&mut twice, &connect311("lc-mal-twice-2", true, 60)).await;
    assert_socket_closed(&mut twice, "second CONNECT closes").await;

    let mut qos3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut qos3, "lc-mal-qos3", true, 60).await);
    send(&mut qos3, &publish311("lc/mal/qos3", 0, 3, false, b"x")).await;
    assert_socket_closed(&mut qos3, "QoS 3 closes").await;

    send(&mut good, &subscribe(1, &[("lc/mal/alive", 0)])).await;
    let (head, _) = recv(&mut good).await;
    assert_eq!(head, 0x90);
    kernel.finish().await;
}

/// Topic aliases work in both directions. The client registers an alias
/// and then publishes by reference; the server assigns an alias on a
/// delivery to a client that sent an alias maximum.
#[tokio::test]
async fn lc_topic_alias_both_directions() {
    let kernel = spawn_kernel("alias", None).await;
    let topic = "lc/alias/roundtrip";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "lc-alias-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut publisher = dial(kernel.mqtt_port).await;
    send(&mut publisher, &connect5("lc-alias-pub", true, 60, 10)).await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    send(
        &mut publisher,
        &publish5(topic, 0, 0, false, Some(1), b"first"),
    )
    .await;
    send(
        &mut publisher,
        &publish5("", 0, 0, false, Some(1), b"second"),
    )
    .await;
    for want in [b"first".as_slice(), b"second".as_slice()] {
        let (head, body) = recv(&mut sub).await;
        let got = parse_publish(head, &body);
        assert_eq!(got.topic, topic);
        assert_eq!(got.payload, want);
    }

    let mut v5sub = dial(kernel.mqtt_port).await;
    send(&mut v5sub, &connect5("lc-alias-v5sub", true, 60, 10)).await;
    let (head, body) = recv(&mut v5sub).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, alias_max) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(alias_max > 0, "CONNACK carries the server alias bound");
    send(&mut v5sub, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut v5sub).await;
    assert_eq!(head, 0x90);
    send(
        &mut publisher,
        &publish5(topic, 0, 0, false, None, b"third"),
    )
    .await;
    let (head, body) = recv(&mut v5sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.topic, topic);
    assert!(got.alias != 0, "server assigns an alias");
    assert_eq!(got.payload, b"third");
    kernel.finish().await;
}

/// The client receive maximum sheds QoS 1 downlinks above the window.
#[tokio::test]
async fn lc_receive_maximum_sheds_above_window() {
    let kernel = spawn_kernel("recvmax", None).await;
    let topic = "lc/recvmax/pace";
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("lc-recvmax-sub", 60, 1)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    send(&mut sub, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-recvmax-pub", true, 60).await);
    for (id, payload) in [(11u16, "pace-1"), (12, "pace-2")] {
        send(
            &mut publisher,
            &publish311(topic, id, 1, false, payload.as_bytes()),
        )
        .await;
        let (head, _) = recv(&mut publisher).await;
        assert_eq!(head, 0x40);
    }
    let (head, body) = recv(&mut sub).await;
    let first = parse_publish5(head, &body);
    assert!(!first.dup);
    assert_eq!(first.payload, b"pace-1");
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "second downlink sheds above receive-maximum 1"
    );
    send(&mut sub, &ack(0x40, first.packet_id)).await;
    let (head, body) = recv(&mut sub).await;
    let second = parse_publish5(head, &body);
    assert_eq!(
        second.payload, b"pace-2",
        "buffered frame delivers after ack"
    );
    send(&mut sub, &ack(0x40, second.packet_id)).await;
    kernel.finish().await;
}

/// An oversize publish closes the connection. The CONNACK advertises the cap.
#[tokio::test]
async fn lc_max_packet_size_documents_fixed_cap() {
    let kernel = spawn_kernel("max-packet", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("lc-maxpkt-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(
        connack5_max_packet(&body),
        Some(1_048_576),
        "CONNACK advertises the cap"
    );

    let mut big = dial(kernel.mqtt_port).await;
    send(&mut big, &connect5("lc-maxpkt-big", true, 60, 0)).await;
    let (head, _) = recv(&mut big).await;
    assert_eq!(head & 0xF0, 0x20);
    let payload = vec![0x41u8; 1024 * 1024 + 64];
    // A broken pipe already proves the close.
    // Reason: the broker closes while the large write is in flight.
    let oversize = publish5("lc/maxpkt/big", 0, 0, false, None, &payload);
    let _ = tokio::time::timeout(STEP, big.write_all(&oversize)).await;
    let refused = tokio::time::timeout(STEP, read_mqtt_packet(&mut big))
        .await
        .expect("refusal arrives in time")
        .expect("refusal reads");
    assert_eq!(refused.0, 0xE0, "oversize gets DISCONNECT");
    assert_eq!(refused.1, vec![0x95], "reason is 0x95");
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut big)).await;
    assert!(
        closed.is_err() || matches!(&closed, Ok(Err(_))),
        "socket closes after DISCONNECT"
    );

    let mut live = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut live, "lc-maxpkt-live", true, 60).await);
    kernel.finish().await;
}

/// A subscription identifier rides the delivery. No-local hides a
/// publish from its own publisher only.
#[tokio::test]
async fn lc_subscription_id_and_no_local_options() {
    let kernel = spawn_kernel("subopts", None).await;
    let topic = "lc/subopts/props";
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("lc-subopts-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(7, &[(topic, 0)], 42)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[..2], &[0x00, 0x07]);

    let mut publisher = dial(kernel.mqtt_port).await;
    send(&mut publisher, &connect5("lc-subopts-pub", true, 60, 0)).await;
    let (head, _) = recv(&mut publisher).await;
    assert_eq!(head & 0xF0, 0x20);
    send(
        &mut publisher,
        &publish5(topic, 0, 0, false, None, b"with-id"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.sub_id, 42);
    assert_eq!(got.payload, b"with-id");

    let topic2 = "lc/subopts/nolocal";
    let mut other = dial(kernel.mqtt_port).await;
    send(&mut other, &connect5("lc-subopts-other", true, 60, 0)).await;
    let (head, _) = recv(&mut other).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut other, &subscribe_v5(1, &[(topic2, 0)], 0)).await;
    let (head, _) = recv(&mut other).await;
    assert_eq!(head, 0x90);
    send(&mut sub, &subscribe_v5(8, &[(topic2, 0x04)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    send(&mut sub, &publish5(topic2, 0, 0, false, None, b"nl-bytes")).await;
    let (head, body) = recv(&mut other).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.payload, b"nl-bytes");
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "no-local hides the copy from the publisher");
    kernel.finish().await;
}

/// A shared subscription delivers publishes to its member.
#[tokio::test]
async fn lc_shared_subscription_delivers() {
    let kernel = spawn_kernel("shared", None).await;
    let topic = "lc/shared/deliver";
    let mut member = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut member, "lc-shared-member", true, 60).await);
    let filter = format!("$share/lcgroup/{topic}");
    send(&mut member, &subscribe(1, &[(filter.as_str(), 0)])).await;
    let (head, body) = recv(&mut member).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[2..], &[0x00]);

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-shared-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311(topic, 0, 0, false, b"shared-bytes"),
    )
    .await;
    let (head, body) = recv(&mut member).await;
    let got = parse_publish(head, &body);
    assert_eq!(got.topic, topic);
    assert_eq!(got.payload, b"shared-bytes");
    kernel.finish().await;
}

/// QoS 1 shared fan-in delivers once per publish.
/// Two members share one group. Each publish reaches one member
/// with QoS 1. The member acks. The other member stays quiet.
#[tokio::test]
async fn lc_shared_qos1_fan_in() {
    let kernel = spawn_kernel("shared-qos1", None).await;
    let topic = "lc/shared/qos1/fanin";
    let filter = format!("$share/faninq/{topic}");
    let mut first = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut first, "lc-shared-qos1-a", true, 60).await);
    send(&mut first, &subscribe(1, &[(filter.as_str(), 1)])).await;
    let (head, _) = recv(&mut first).await;
    assert_eq!(head, 0x90);
    let mut second = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut second, "lc-shared-qos1-b", true, 60).await);
    send(&mut second, &subscribe(1, &[(filter.as_str(), 1)])).await;
    let (head, _) = recv(&mut second).await;
    assert_eq!(head, 0x90);
    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-shared-qos1-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311(topic, 7, 1, false, b"fanin-one"),
    )
    .await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 0x07]);
    let (head, body) = recv(&mut first).await;
    let got = parse_publish(head, &body);
    assert_eq!(got.qos, 1);
    assert_eq!(got.topic, topic);
    assert_eq!(got.payload, b"fanin-one");
    assert_ne!(got.packet_id, 0);
    send(&mut first, &ack(0x40, got.packet_id)).await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut second)).await;
    assert!(quiet.is_err(), "one copy reaches one member");
    send(
        &mut publisher,
        &publish311(topic, 8, 1, false, b"fanin-two"),
    )
    .await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, 0x40);
    assert_eq!(body, vec![0x00, 0x08]);
    let (head, body) = recv(&mut second).await;
    let got = parse_publish(head, &body);
    assert_eq!(got.qos, 1);
    assert_eq!(got.payload, b"fanin-two");
    assert_ne!(got.packet_id, 0);
    send(&mut second, &ack(0x40, got.packet_id)).await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut first)).await;
    assert!(quiet.is_err(), "next copy reaches the other member");
    kernel.finish().await;
}

/// Kick closes the socket through the management API. A ban refuses a
/// new CONNECT and its removal admits it again.
#[tokio::test]
async fn lc_ban_and_kick_through_api() {
    let kernel = spawn_kernel("bankick", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut kicked = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut kicked, "lc-kick-me", true, 60).await);
    let res = tokio::time::timeout(
        STEP,
        http.delete(format!("{base}/api/v5/clients/lc-kick-me"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("kick in time")
    .expect("kick send");
    assert_eq!(res.status().as_u16(), 204);
    assert_socket_closed(&mut kicked, "kick closes the socket").await;

    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/banned"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({"as": "clientid", "who": "lc-banned-id"}))
            .send(),
    )
    .await
    .expect("ban in time")
    .expect("ban send");
    assert_eq!(res.status().as_u16(), 200);
    let mut banned = dial(kernel.mqtt_port).await;
    send(&mut banned, &connect311("lc-banned-id", true, 60)).await;
    let (head, body) = recv(&mut banned).await;
    assert_eq!(head, 0x20);
    assert_ne!(body[1], 0, "banned CONNECT is refused");
    let res = tokio::time::timeout(
        STEP,
        http.delete(format!("{base}/api/v5/banned/clientid/lc-banned-id"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("unban in time")
    .expect("unban send");
    assert_eq!(res.status().as_u16(), 204);
    let mut admitted = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut admitted, "lc-banned-id", true, 60).await);
    kernel.finish().await;
}

/// MQTT over WebSocket exchanges publishes with TCP. A wrong path gets
/// 404 and a missing subprotocol gets 400.
#[tokio::test]
async fn lc_websocket_serves_mqtt_and_refusals() {
    let kernel = spawn_kernel("ws-basic", None).await;
    let mut ws = dial(kernel.ws_port).await;
    let status =
        ws_handshake_raw(&mut ws, "127.0.0.1", kernel.ws_port, "/mqtt", Some("mqtt")).await;
    assert!(
        status.starts_with("HTTP/1.1 101"),
        "upgrade accepted, got: {status}"
    );
    ws_send(&mut ws, 0x2, &connect311("lc-ws-client", true, 60)).await;
    let (opcode, payload) = ws_recv(&mut ws).await;
    assert_eq!(opcode, 0x2);
    assert_eq!(payload[0], 0x20);

    let mut tcp = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut tcp, "lc-ws-tcp", true, 60).await);
    send(&mut tcp, &subscribe(1, &[("lc/ws/xchange", 0)])).await;
    let (head, _) = recv(&mut tcp).await;
    assert_eq!(head, 0x90);
    ws_send(
        &mut ws,
        0x2,
        &publish311("lc/ws/xchange", 0, 0, false, b"ws-to-tcp"),
    )
    .await;
    let (head, body) = recv(&mut tcp).await;
    let got = parse_publish(head, &body);
    assert_eq!(got.payload, b"ws-to-tcp");

    let mut bad_path = dial(kernel.ws_port).await;
    let status = ws_handshake_raw(
        &mut bad_path,
        "127.0.0.1",
        kernel.ws_port,
        "/bad",
        Some("mqtt"),
    )
    .await;
    assert!(
        status.starts_with("HTTP/1.1 404"),
        "wrong path gets 404, got: {status}"
    );
    let mut bad_proto = dial(kernel.ws_port).await;
    let status = ws_handshake_raw(&mut bad_proto, "127.0.0.1", kernel.ws_port, "/mqtt", None).await;
    assert!(
        status.starts_with("HTTP/1.1 400"),
        "missing subprotocol gets 400, got: {status}"
    );
    kernel.finish().await;
}

/// A WebSocket client answers ping with pong. An idle WebSocket client
/// closes after 1.5 times its keepalive.
#[tokio::test]
async fn lc_websocket_keepalive_and_ping() {
    let kernel = spawn_kernel("ws-keep", None).await;
    let mut ws = dial(kernel.ws_port).await;
    let status =
        ws_handshake_raw(&mut ws, "127.0.0.1", kernel.ws_port, "/mqtt", Some("mqtt")).await;
    assert!(status.starts_with("HTTP/1.1 101"));
    ws_send(&mut ws, 0x2, &connect311("lc-ws-ping", true, 60)).await;
    let (opcode, _) = ws_recv(&mut ws).await;
    assert_eq!(opcode, 0x2);
    ws_send(&mut ws, 0x9, b"ping1").await;
    let (opcode, payload) = ws_recv(&mut ws).await;
    assert_eq!(opcode, 0xA);
    assert_eq!(payload, b"ping1");

    let mut idle = dial(kernel.ws_port).await;
    let status = ws_handshake_raw(
        &mut idle,
        "127.0.0.1",
        kernel.ws_port,
        "/mqtt",
        Some("mqtt"),
    )
    .await;
    assert!(status.starts_with("HTTP/1.1 101"));
    ws_send(&mut idle, 0x2, &connect311("lc-ws-idle", true, 2)).await;
    let (opcode, _) = ws_recv(&mut idle).await;
    assert_eq!(opcode, 0x2);
    let mut received = Vec::new();
    let mut buf = [0u8; CLOSE_READ_BUF_BYTES];
    loop {
        match tokio::time::timeout(STEP, tokio::io::AsyncReadExt::read(&mut idle, &mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Err(err))
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                ) =>
            {
                break;
            }
            Ok(Ok(n)) => {
                received.extend_from_slice(&buf[..n]);
                assert!(
                    received.len() <= CLOSE_READ_BUF_BYTES,
                    "idle WS socket sent too much data before closing: {:?}",
                    received
                );
            }
            Ok(Err(err)) => panic!("idle WS socket read error: {err}"),
            Err(_) => panic!("idle WS socket timed out instead of closing"),
        }
    }
    if !received.is_empty() {
        assert!(
            received.len() >= 2 && (received[0] & 0x0F) == 0x8,
            "idle WS socket did not send a close frame before closing: {:?}",
            received
        );
    }
    kernel.finish().await;
}

/// A second CONNECT is a protocol error. It ends only that connection.
/// A v5 client gets DISCONNECT 0x82 first. A 3.1.1 client gets no
/// packet. A sibling connection stays open throughout.
#[tokio::test]
async fn lc_sa08_second_connect_refused() {
    let kernel = spawn_kernel("sa08-twice", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "lc-sa08-sib", true, 60).await);

    let mut v5 = dial(kernel.mqtt_port).await;
    send(&mut v5, &connect5("lc-sa08-twice5", true, 60, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    send(&mut v5, &connect5("lc-sa08-twice5-again", true, 60, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head, 0xE0, "v5 protocol error gets DISCONNECT");
    assert_eq!(body, vec![0x82], "reason is 0x82");
    assert_socket_closed(&mut v5, "socket closes after DISCONNECT").await;

    let mut v4 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut v4, "lc-sa08-twice4", true, 60).await);
    send(&mut v4, &connect311("lc-sa08-twice4-again", true, 60)).await;
    assert_socket_closed(&mut v4, "second CONNECT closes the 3.1.1 socket").await;

    send(&mut sibling, &subscribe(1, &[("lc/sa08/alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}

/// Publish protocol errors end only that connection. QoS 0 with DUP
/// set, a QoS 1 packet id of 0 and a wildcard topic name are all
/// refused. A v5 client gets DISCONNECT 0x82 first.
#[tokio::test]
async fn lc_sa08_publish_protocol_errors_close_only_that_client() {
    let kernel = spawn_kernel("sa08-puberr", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "lc-sa08-pub-sib", true, 60).await);

    let mut dup = dial(kernel.mqtt_port).await;
    send(&mut dup, &connect5("lc-sa08-dup", true, 60, 0)).await;
    let (head, body) = recv(&mut dup).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    let mut bad = publish5("lc/sa08/dup", 0, 0, false, None, b"dup-qos0");
    bad[0] |= 0x08;
    send(&mut dup, &bad).await;
    let (head, body) = recv(&mut dup).await;
    assert_eq!(head, 0xE0, "DUP with QoS 0 gets DISCONNECT");
    assert_eq!(body, vec![0x82], "reason is 0x82");
    assert_socket_closed(&mut dup, "socket closes after DISCONNECT").await;

    let mut zero = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut zero, "lc-sa08-zero", true, 60).await);
    send(&mut zero, &publish311("lc/sa08/zero", 0, 1, false, b"x")).await;
    assert_socket_closed(&mut zero, "packet id 0 closes").await;

    let mut wild = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut wild, "lc-sa08-wild", true, 60).await);
    send(&mut wild, &publish311("lc/sa08/#", 0, 0, false, b"x")).await;
    assert_socket_closed(&mut wild, "wildcard topic name closes").await;

    send(&mut sibling, &subscribe(1, &[("lc/sa08/alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}

/// An empty client id without clean start is refused. 3.1.1 answers
/// code 2 and v5 answers 0x85. An empty id with clean start stays
/// accepted in both versions. No session is stored for the refusal.
#[tokio::test]
async fn lc_sa08_empty_client_id_needs_clean_start() {
    let kernel = spawn_kernel("sa08-empty", None).await;
    let mut v4 = dial(kernel.mqtt_port).await;
    send(&mut v4, &connect311("", false, 60)).await;
    let (head, body) = recv(&mut v4).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 2));

    let mut v5 = dial(kernel.mqtt_port).await;
    send(&mut v5, &connect5("", false, 60, 0)).await;
    let (head, body) = recv(&mut v5).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0x85);

    let mut v4clean = dial(kernel.mqtt_port).await;
    send(&mut v4clean, &connect311("", true, 60)).await;
    let (head, body) = recv(&mut v4clean).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let mut v5clean = dial(kernel.mqtt_port).await;
    send(&mut v5clean, &connect5("", true, 60, 0)).await;
    let (head, body) = recv(&mut v5clean).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);

    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "lc-sa08-empty-sib", true, 60).await);
    kernel.finish().await;
}

/// A v5 CONNECT with receive maximum 0 never reaches the session.
/// The wire codec refuses it, so the socket closes with no CONNACK
/// and no session is stored. The sibling connection stays open.
#[tokio::test]
async fn lc_sa08_receive_maximum_zero_refused() {
    let kernel = spawn_kernel("sa08-recv0", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sibling, "lc-sa08-r0-sib", true, 60).await);

    let mut refused = dial(kernel.mqtt_port).await;
    send(&mut refused, &connect5_recvmax("lc-sa08-r0", 60, 0)).await;
    assert_socket_closed(&mut refused, "receive maximum 0 closes with no CONNACK").await;

    send(&mut sibling, &subscribe(1, &[("lc/sa08/r0-alive", 0)])).await;
    let (head, _) = recv(&mut sibling).await;
    assert_eq!(head, 0x90, "sibling stays open");
    kernel.finish().await;
}

/// Reserved SUBSCRIBE option bits fail only that filter with 0x8F.
/// The valid filter is granted and the connection stays open.
#[tokio::test]
async fn lc_sa08_reserved_subscribe_options_fail_one_filter() {
    let kernel = spawn_kernel("sa08-subopt", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("lc-sa08-subopt", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    send(
        &mut sub,
        &subscribe_v5(9, &[("lc/sa08/bad", 0xC1), ("lc/sa08/good", 0)], 0),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[..2], &[0x00, 0x09]);
    assert_eq!(&body[3..], &[0x8F, 0x00]);

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "lc-sa08-subopt-pub", true, 60).await);
    send(
        &mut publisher,
        &publish311("lc/sa08/good", 0, 0, false, b"granted-bytes"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.payload, b"granted-bytes");
    kernel.finish().await;
}

/// No-local on a shared subscription fails only that filter with
/// 0x8F. The connection stays open.
#[tokio::test]
async fn lc_sa08_no_local_on_shared_fails_filter() {
    let kernel = spawn_kernel("sa08-nlshared", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("lc-sa08-nlshared", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    let filter = "$share/lcgroup08/lc/sa08/nlshared";
    send(&mut sub, &subscribe_v5(10, &[(filter, 0x04)], 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[..2], &[0x00, 0x0A]);
    assert_eq!(&body[3..], &[0x8F]);
    send(&mut sub, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xD0, "connection stays open");
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Session-present works in both versions. A first durable CONNECT
/// reports absent. A reconnect without clean start reports present.
/// A clean start reports absent again.
#[tokio::test]
async fn lc_sa08_session_present_both_versions() {
    let kernel = spawn_kernel("sa08-present", None).await;
    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect311("lc-sa08-present4", false, 60)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));
    send(&mut first, &subscribe(1, &[("lc/sa08/present4", 0)])).await;
    let (head, _) = recv(&mut first).await;
    assert_eq!(head, 0x90);
    drop(first);

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("lc-sa08-present4", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(
        parse_connack311(&body),
        (true, 0),
        "durable session resumes"
    );

    let mut clean = dial(kernel.mqtt_port).await;
    send(&mut clean, &connect311("lc-sa08-present4", true, 60)).await;
    let (head, body) = recv(&mut clean).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0), "clean start drops it");

    let mut v5first = dial(kernel.mqtt_port).await;
    // Session Expiry 3600 keeps the detached session past the drop.
    // Without it v5 defaults to 0, which drops at disconnect.
    let props = [17, 0, 0, 0x0E, 0x10];
    send(
        &mut v5first,
        &connect5_with_props("lc-sa08-present5", false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut v5first).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(!present);
    send(
        &mut v5first,
        &subscribe_v5(1, &[("lc/sa08/present5", 0)], 0),
    )
    .await;
    let (head, _) = recv(&mut v5first).await;
    assert_eq!(head, 0x90);
    drop(v5first);

    let mut v5resume = dial(kernel.mqtt_port).await;
    send(
        &mut v5resume,
        &connect5_with_props("lc-sa08-present5", false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut v5resume).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(present, "v5 durable session resumes");
    kernel.finish().await;
}

/// An UNSUBSCRIBE for a filter with no subscription answers 0x11.
/// The connection stays open.
#[tokio::test]
async fn lc_sa08_unsubscribe_unknown_filter_answers_11() {
    let kernel = spawn_kernel("sa08-unsub", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("lc-sa08-unsub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    send(&mut sub, &subscribe_v5(1, &[("lc/sa08/unsub/held", 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    send(
        &mut sub,
        &unsubscribe_v5(21, &["lc/sa08/unsub/held", "lc/sa08/unsub/missing"]),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xB0);
    assert_eq!(&body[..2], &[0x00, 0x15]);
    assert_eq!(body[2], 0x00, "property length");
    assert_eq!(&body[3..], &[0x00, 0x11], "held ok, missing is 0x11");
    send(&mut sub, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xD0, "connection stays open");
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Sends one authed management GET. Returns status plus body text.
async fn api_get(api_port: u16, path: &str) -> (u16, String) {
    let res = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{api_port}{path}"))
        .header("Authorization", format!("Bearer {API_KEY}"))
        .send()
        .await
        .expect("management GET answers");
    let status = res.status().as_u16();
    let text = res.text().await.expect("body reads");
    (status, text)
}

/// Waits until the id leaves the active client list.
/// The list holds connected clients only, so absence proves detach.
async fn wait_detached(api_port: u16, client_id: &str) {
    let deadline = std::time::Instant::now() + STEP;
    loop {
        let (status, text) = api_get(api_port, "/api/v1/clients").await;
        assert_eq!(status, 200);
        let ids: Vec<String> = serde_json::from_str(&text).expect("client list parses");
        if !ids.iter().any(|id| id == client_id) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "detach of {client_id} shows in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Restarts the kernel process on the same dirs and ports.
/// The config and the data dir survive, so durable state reloads.
async fn restart_kernel(kernel: &mut Kernel) {
    kernel
        .child
        .kill()
        .await
        .expect("stop kernel before restart");
    kernel.child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&kernel.config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("restart real kernel");
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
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
                    && tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
                        .await
                        .is_ok()
                {
                    return;
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "restart opens listeners in time"
        );
        assert!(
            kernel.child.try_wait().expect("restart status").is_none(),
            "restarted kernel stays running"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Reads one counter of the Prometheus text exposition.
fn exposition_value(body: &str, name: &str) -> Option<u64> {
    for line in body.lines() {
        if line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if parts.next() == Some(name) {
            return parts.next().and_then(|value| value.parse().ok());
        }
    }
    None
}

/// Torn-tail probe bytes. `0xFF` opens a length prefix above the store
/// frame cap, so recovery must truncate it. 32 bytes cover one maximal
/// varint plus slack and stay far below any allocation bound.
const TORN_PROBE: [u8; 32] = [0xFF; 32];

/// The file offline bound caps a detached durable queue.
/// Five QoS 1 publishes enter a detached session with
/// `max_offline_queue = 3`.
/// The newest three replay in order on reconnect with eviction count two.
#[tokio::test]
async fn sa10_offline_cap_from_file_applies_and_counts() {
    let kernel = boot_kernel("sa10-cap", None, "[session]\nmax_offline_queue = 3\n").await;
    let topic = "sa10/cap/qos1";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "sa10-cap-sub", false, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    drop(sub);
    wait_detached(kernel.api_port, "sa10-cap-sub").await;
    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "sa10-cap-pub", true, 60).await);
    for id in 1..=5u16 {
        let payload = format!("sa10-cap-{id}");
        send(
            &mut publisher,
            &publish311(topic, id, 1, false, payload.as_bytes()),
        )
        .await;
        let (head, body) = recv(&mut publisher).await;
        assert_eq!(head, 0x40);
        assert_eq!(body, vec![(id >> 8) as u8, (id & 0xFF) as u8]);
    }
    let mut resume = dial(kernel.mqtt_port).await;
    assert!(connect_client(&mut resume, "sa10-cap-sub", false, 60).await);
    let mut payloads = Vec::new();
    let mut packet_ids = Vec::new();
    for _ in 0..3 {
        let (head, body) = recv(&mut resume).await;
        assert_eq!(head & 0xF0, 0x30);
        let delivery = parse_publish(head, &body);
        assert_eq!(delivery.qos, 1);
        payloads.push(delivery.payload.clone());
        packet_ids.push(delivery.packet_id);
    }
    assert_eq!(
        payloads,
        vec![
            b"sa10-cap-3".to_vec(),
            b"sa10-cap-4".to_vec(),
            b"sa10-cap-5".to_vec(),
        ]
    );
    for packet_id in packet_ids {
        send(&mut resume, &ack(0x40, packet_id)).await;
    }
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume)).await;
    assert!(
        quiet.is_err(),
        "cap drops the oldest two, nothing more replays"
    );
    let (status, text) = api_get(kernel.api_port, "/api/v1/metrics").await;
    assert_eq!(status, 200);
    assert_eq!(
        exposition_value(&text, "indramqtt_offline_queue_evicted_total"),
        Some(2)
    );
    kernel.finish().await;
}

/// A detached durable backlog survives a process restart.
/// Two buffered publishes replay in order after the kernel restarts
/// on the same data dir, with the session present flag set.
#[tokio::test]
async fn sa10_offline_survives_process_restart() {
    let mut kernel = boot_kernel("sa10-restart", None, "").await;
    let topic = "sa10/restart/qos1";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "sa10-restart-sub", false, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    drop(sub);
    wait_detached(kernel.api_port, "sa10-restart-sub").await;
    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "sa10-restart-pub", true, 60).await);
    for id in 1..=2u16 {
        let payload = format!("sa10-restart-{id}");
        send(
            &mut publisher,
            &publish311(topic, id, 1, false, payload.as_bytes()),
        )
        .await;
        let (head, _) = recv(&mut publisher).await;
        assert_eq!(head, 0x40);
    }
    drop(publisher);
    restart_kernel(&mut kernel).await;
    let mut resume = dial(kernel.mqtt_port).await;
    assert!(connect_client(&mut resume, "sa10-restart-sub", false, 60).await);
    for want in ["sa10-restart-1", "sa10-restart-2"] {
        let (head, body) = recv(&mut resume).await;
        assert_eq!(head & 0xF0, 0x30);
        let delivery = parse_publish(head, &body);
        assert_eq!(delivery.payload, want.as_bytes());
        send(&mut resume, &ack(0x40, delivery.packet_id)).await;
    }
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume)).await;
    assert!(quiet.is_err(), "restart replays each buffered message once");
    kernel.finish().await;
}

/// A torn queue tail truncates at the last good frame on recovery.
/// Garbage appended after the good frames never replays; the good
/// prefix replays in order after the restart.
#[tokio::test]
async fn sa10_torn_tail_truncates_and_replays_prefix() {
    let mut kernel = boot_kernel("sa10-torn", None, "").await;
    let topic = "sa10/torn/qos1";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "sa10-torn-sub", false, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    drop(sub);
    wait_detached(kernel.api_port, "sa10-torn-sub").await;
    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "sa10-torn-pub", true, 60).await);
    for id in 1..=2u16 {
        let payload = format!("sa10-torn-{id}");
        send(
            &mut publisher,
            &publish311(topic, id, 1, false, payload.as_bytes()),
        )
        .await;
        let (head, _) = recv(&mut publisher).await;
        assert_eq!(head, 0x40);
    }
    drop(publisher);
    // No writer is active at this point: the publisher is gone and the
    // session is detached, so the append cannot race a broker write.
    let offline = kernel.scratch.join("offline");
    let logs: Vec<std::path::PathBuf> = std::fs::read_dir(&offline)
        .expect("offline dir lists")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .collect();
    assert!(!logs.is_empty(), "detached queue leaves a log file");
    for path in &logs {
        let mut bytes = std::fs::read(path).expect("log reads");
        bytes.extend_from_slice(&TORN_PROBE);
        std::fs::write(path, &bytes).expect("torn tail writes");
    }
    restart_kernel(&mut kernel).await;
    let mut resume = dial(kernel.mqtt_port).await;
    assert!(connect_client(&mut resume, "sa10-torn-sub", false, 60).await);
    for want in ["sa10-torn-1", "sa10-torn-2"] {
        let (head, body) = recv(&mut resume).await;
        assert_eq!(head & 0xF0, 0x30);
        let delivery = parse_publish(head, &body);
        assert_eq!(delivery.payload, want.as_bytes());
        send(&mut resume, &ack(0x40, delivery.packet_id)).await;
    }
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume)).await;
    assert!(quiet.is_err(), "torn tail never replays");
    kernel.finish().await;
}

/// Counters move with traffic and unavailable metrics stay absent.
/// Three QoS 0 publishes raise `indramqtt_messages_received_total` by
/// exactly three, and the topic-metrics operation answers that
/// per-filter counters are not available instead of serving zeros.
#[tokio::test]
async fn sa10_metrics_come_from_counters() {
    let kernel = boot_kernel("sa10-metrics", None, "").await;
    let (status, before) = api_get(kernel.api_port, "/api/v1/metrics").await;
    assert_eq!(status, 200);
    let base =
        exposition_value(&before, "indramqtt_messages_received_total").expect("counter is served");
    assert!(
        !before
            .lines()
            .any(|line| line.starts_with("indramqtt_topic_")),
        "no per-filter series is invented"
    );
    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "sa10-metrics-pub", true, 60).await);
    for _ in 0..3 {
        send(
            &mut publisher,
            &publish311("sa10/metrics/qos0", 0, 0, false, b"sa10-m"),
        )
        .await;
    }
    send(&mut publisher, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, 0xD0, "ping proves the publishes were processed");
    assert!(body.is_empty());
    let (status, after) = api_get(kernel.api_port, "/api/v1/metrics").await;
    assert_eq!(status, 200);
    assert_eq!(
        exposition_value(&after, "indramqtt_messages_received_total"),
        Some(base + 3)
    );
    let res = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/api/v5/mqtt/topic_metrics2",
            kernel.api_port
        ))
        .header("Authorization", format!("Bearer {API_KEY}"))
        .send()
        .await
        .expect("topic metrics answers");
    assert_eq!(res.status().as_u16(), 400);
    let text = res.text().await.expect("refusal reads");
    assert!(
        text.contains("not available"),
        "unavailable stays unavailable: {text}"
    );
    kernel.finish().await;
}

/// DF-20: `retainer.enable = false` skips retained store/clear (including
/// empty-payload clears) and skips retained delivery on subscribe, while
/// delivering live to active subscribers and persisting across restart.
#[tokio::test]
async fn df20_retainer_disable_blocks_store_and_delivery_across_restart() {
    let mut kernel = boot_kernel("df20-ret-dis", None, "").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    // Seed one retained topic while enabled.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "df20-pub-1", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("df20/ret/before", 1, 1, true, b"kept-before"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    // Disable retainer via management API.
    let res = http
        .put(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "enable": false }))
        .send()
        .await
        .expect("put retainer disable");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("retainer json");
    assert_eq!(body["enable"], serde_json::json!(false));

    // Active subscriber still receives live delivery of a retain=1 publish.
    let mut active_sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut active_sub, "df20-active-sub", true, 60).await);
    send(&mut active_sub, &subscribe(1, &[("df20/ret/after", 1)])).await;
    let (head, _) = recv(&mut active_sub).await;
    assert_eq!(head, 0x90);

    send(
        &mut pub_sock,
        &publish311("df20/ret/after", 2, 1, true, b"live-only"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    let (dhead, dbody) = recv(&mut active_sub).await;
    let live = parse_publish(dhead, &dbody);
    assert_eq!(live.payload, b"live-only");

    // Empty-payload retained clear must also skip retained-store mutation.
    send(
        &mut pub_sock,
        &publish311("df20/ret/before", 3, 1, true, b""),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    // Fresh subscriber receives zero stored retained messages while disabled.
    let mut sub_disabled = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_disabled, "df20-sub-dis", true, 60).await);
    send(&mut sub_disabled, &subscribe(1, &[("df20/ret/#", 1)])).await;
    let (head, _) = recv(&mut sub_disabled).await;
    assert_eq!(head, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_disabled)).await;
    assert!(quiet.is_err(), "disabled retainer delivers no retained");

    // Re-enable before restart: `before` is still in RAM (clear was skipped) and `after` is absent.
    let res = http
        .put(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "enable": true }))
        .send()
        .await
        .expect("put retainer enable");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut sub_reenabled = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_reenabled, "df20-sub-on", true, 60).await);
    send(&mut sub_reenabled, &subscribe(1, &[("df20/ret/#", 1)])).await;
    let (head, _) = recv(&mut sub_reenabled).await;
    assert_eq!(head, 0x90);
    let (rhead, rbody) = recv(&mut sub_reenabled).await;
    let replayed = parse_publish(rhead, &rbody);
    assert_eq!(replayed.topic, "df20/ret/before");
    assert_eq!(replayed.payload, b"kept-before");
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_reenabled)).await;
    assert!(quiet.is_err(), "after topic was never stored");

    // Disable again, restart kernel, and verify `enable: false` persisted.
    let res = http
        .put(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "enable": false }))
        .send()
        .await
        .expect("put retainer disable before restart");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    restart_kernel(&mut kernel).await;
    let (status, cfg_after_raw) = api_get(kernel.api_port, "/api/v5/mqtt/retainer").await;
    assert_eq!(status, 200);
    let cfg_after: serde_json::Value =
        serde_json::from_str(&cfg_after_raw).expect("parse retainer json");
    assert_eq!(cfg_after["enable"], serde_json::json!(false));

    let mut pub_after_restart = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_after_restart, "df20-pub-rst", true, 60).await);
    send(
        &mut pub_after_restart,
        &publish311(
            "df20/ret/after-restart",
            1,
            1,
            true,
            b"blocked-after-restart",
        ),
    )
    .await;
    let (head, _) = recv(&mut pub_after_restart).await;
    assert_eq!(head, 0x40);

    let mut sub_after_restart = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_after_restart, "df20-sub-rst", true, 60).await);
    send(&mut sub_after_restart, &subscribe(1, &[("df20/ret/#", 1)])).await;
    let (head, _) = recv(&mut sub_after_restart).await;
    assert_eq!(head, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_after_restart)).await;
    assert!(
        quiet.is_err(),
        "persisted disable still blocks retained store and delivery"
    );

    kernel.finish().await;
}

/// DF-20: `PUT /api/v5/mqtt/retainer` rejects unknown keys and `storage_type != "ram"`.
#[tokio::test]
async fn df20_retainer_rejects_unknown_keys_and_disc_storage() {
    let kernel = boot_kernel("df20-ret-val", None, "").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    for bad in [
        serde_json::json!({ "unknown_key": true }),
        serde_json::json!({ "flow_control": { "unknown_nested": 1 } }),
        serde_json::json!({ "backend": { "storage_type": "disc" } }),
        serde_json::json!({ "backend": { "unknown_nested": 1 } }),
    ] {
        let res = http
            .put(format!("{base}/api/v5/mqtt/retainer"))
            .bearer_auth(API_KEY)
            .json(&bad)
            .send()
            .await
            .expect("put bad retainer");
        assert_eq!(res.status(), reqwest::StatusCode::BAD_REQUEST, "bad={bad}");
        let body: serde_json::Value = res.json().await.expect("error json");
        assert_eq!(body["code"], serde_json::json!("UPDATE_FAILED"));
    }

    let (status, cfg_raw) = api_get(kernel.api_port, "/api/v5/mqtt/retainer").await;
    assert_eq!(status, 200);
    let cfg: serde_json::Value = serde_json::from_str(&cfg_raw).expect("parse retainer json");
    assert_eq!(cfg["enable"], serde_json::json!(true));
    assert_eq!(cfg["backend"]["storage_type"], serde_json::json!("ram"));

    kernel.finish().await;
}

/// DF-20: `wss:default` loads `record.cert_file`/`record.key_file` on
/// restart after `PUT /api/v5/listeners/wss:default`.
#[tokio::test]
async fn df20_wss_default_cert_reload_takes_effect_on_restart() {
    let cert_dir = std::env::temp_dir().join(format!("indramqtt-{}-certs", tag("df20-wss")));
    std::fs::create_dir_all(&cert_dir).expect("create cert dir");

    let pair_a =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate cert A");
    let cert_a_pem = pair_a.cert.pem();
    let key_a_pem = pair_a.key_pair.serialize_pem();
    let cert_a_path = cert_dir.join("cert-a.pem");
    let key_a_path = cert_dir.join("key-a.pem");
    std::fs::write(&cert_a_path, &cert_a_pem).expect("write cert A");
    std::fs::write(&key_a_path, &key_a_pem).expect("write key A");

    let pair_b =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate cert B");
    let cert_b_pem = pair_b.cert.pem();
    let key_b_pem = pair_b.key_pair.serialize_pem();
    let cert_b_path = cert_dir.join("cert-b.pem");
    let key_b_path = cert_dir.join("key-b.pem");
    std::fs::write(&cert_b_path, &cert_b_pem).expect("write cert B");
    std::fs::write(&key_b_path, &key_b_pem).expect("write key B");

    let wss_port = ephemeral_port();
    let extra = format!(
        r#"[listeners.wss]
bind = "127.0.0.1:{wss_port}"
enabled = true
native = true
cert_file = "{}"
key_file = "{}"
"#,
        cert_a_path.display(),
        key_a_path.display()
    );
    let kernel = boot_kernel("df20-wss", None, &extra).await;

    async fn tls_accepts(port: u16, cert_pem: &str) -> bool {
        use rustls::pki_types::pem::PemObject as _;
        let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
            rustls::pki_types::CertificateDer::pem_slice_iter(cert_pem.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .expect("parse cert");
        let mut roots = rustls::RootCertStore::empty();
        for cert in certs {
            roots.add(cert).expect("add root");
        }
        let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client));
        let Ok(Ok(tcp)) =
            tokio::time::timeout(STEP, tokio::net::TcpStream::connect(("127.0.0.1", port))).await
        else {
            return false;
        };
        let name = rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).expect("name");
        tokio::time::timeout(STEP, connector.connect(name, tcp))
            .await
            .is_ok_and(|res| res.is_ok())
    }

    assert!(
        tls_accepts(wss_port, &cert_a_pem).await,
        "initial cert A works"
    );
    assert!(
        !tls_accepts(wss_port, &cert_b_pem).await,
        "cert B rejected initially"
    );

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .put(format!("{base}/api/v5/listeners/wss:default"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "ssl_options": {
                "certfile": cert_b_path.display().to_string(),
                "keyfile": key_b_path.display().to_string(),
            }
        }))
        .send()
        .await
        .expect("put wss:default");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!("{base}/api/v5/listeners/wss:default/restart"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("restart wss:default");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    assert!(
        tls_accepts(wss_port, &cert_b_pem).await,
        "reloaded cert B works"
    );
    assert!(
        !tls_accepts(wss_port, &cert_a_pem).await,
        "old cert A rejected after reload"
    );

    kernel.finish().await;
    let _ = std::fs::remove_dir_all(&cert_dir);
}

/// DF-20: `POST /api/v5/listeners` and `POST /api/v5/listeners/{id}` refuse
/// creating dead non-kernel listener rows with `400 BAD_REQUEST`.
#[tokio::test]
async fn df20_post_listeners_refuses_dead_rows() {
    let kernel = boot_kernel("df20-post-lst", None, "").await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let port = ephemeral_port();

    let res = http
        .post(format!("{base}/api/v5/listeners"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "name": "deadrow",
            "type": "tcp",
            "bind": format!("127.0.0.1:{port}"),
        }))
        .send()
        .await
        .expect("post /listeners");
    assert_eq!(res.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));

    let res = http
        .post(format!("{base}/api/v5/listeners/tcp:deadrow"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "id": "tcp:deadrow",
            "name": "deadrow",
            "type": "tcp",
            "bind": format!("127.0.0.1:{port}"),
        }))
        .send()
        .await
        .expect("post /listeners/{id}");
    assert_eq!(res.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));

    let (status, _) = api_get(kernel.api_port, "/api/v5/listeners/tcp:deadrow").await;
    assert_eq!(status, 404);

    kernel.finish().await;
}
