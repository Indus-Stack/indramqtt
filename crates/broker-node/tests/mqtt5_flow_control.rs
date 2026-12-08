//! MQTT 5.0 flow control, client Maximum Packet Size, and pre-CONNACK framing E2E tests.
//!
//! Boots a real `indramqtt` subprocess and speaks raw MQTT 5.0 over TCP sockets to
//! verify DF-31 acceptance criteria end to end.

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const STEP: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(350);
const MAX_CONNECT_PACKET_BYTES: usize = 64 * 1024;
const KEEP_ALIVE_SECS: u16 = 60;

fn kernel_binary() -> std::path::PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return std::path::PathBuf::from(built);
    }
    panic!("CARGO_BIN_EXE_indramqtt not set");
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
        "df31-{name}-{}-{}",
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
        let _ = self.child.wait().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

async fn boot_broker(name: &str) -> Kernel {
    let scratch = std::env::temp_dir().join(tag(&format!("{name}-data")));
    let config_dir = std::env::temp_dir().join(tag(&format!("{name}-cfg")));
    std::fs::create_dir_all(&scratch).expect("create scratch");
    std::fs::create_dir_all(&config_dir).expect("create config dir");

    let mqtt_port = ephemeral_port();
    let api_port = ephemeral_port();
    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"df31-{name}\"\n\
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
             allow_anonymous = true\n",
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn indramqtt");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(("127.0.0.1", mqtt_port)).await.is_ok() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "indramqtt did not open MQTT port {mqtt_port} in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    Kernel {
        child,
        mqtt_port,
        scratch,
        config_dir,
    }
}

fn encode_varint(mut n: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut b = (n & 0x7F) as u8;
        n >>= 7;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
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

fn connect_v5(client_id: &str, clean_start: bool, props: &[u8]) -> Vec<u8> {
    let flags = if clean_start { 0x02 } else { 0x00 };
    let mut body = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, flags];
    body.extend_from_slice(&KEEP_ALIVE_SECS.to_be_bytes());
    body.extend_from_slice(&encode_varint(props.len()));
    body.extend_from_slice(props);
    body.extend_from_slice(&mqtt_str(client_id));
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn subscribe_v5(packet_id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0x00); // properties length 0
    body.extend_from_slice(&mqtt_str(filter));
    body.push(qos);
    let mut pkt = vec![0x82];
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn publish_v5(topic: &str, qos: u8, packet_id: u16, props: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&mqtt_str(topic));
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(&encode_varint(props.len()));
    body.extend_from_slice(props);
    body.extend_from_slice(payload);
    let mut pkt = vec![0x30 | ((qos & 0x03) << 1)];
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

/// Reads one complete MQTT packet and returns `(first_byte, total_wire_len, body)`.
async fn read_packet(sock: &mut TcpStream) -> std::io::Result<(u8, usize, Vec<u8>)> {
    let mut first = [0u8; 1];
    sock.read_exact(&mut first).await?;
    let mut rem_len = 0usize;
    let mut mult = 1usize;
    let mut header_len = 1usize;
    loop {
        let mut b = [0u8; 1];
        sock.read_exact(&mut b).await?;
        header_len += 1;
        rem_len += usize::from(b[0] & 0x7F) * mult;
        if b[0] & 0x80 == 0 {
            break;
        }
        mult *= 128;
    }
    let mut body = vec![0u8; rem_len];
    sock.read_exact(&mut body).await?;
    Ok((first[0], header_len + rem_len, body))
}

fn connack_receive_maximum(body: &[u8]) -> Option<u16> {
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
            33 => {
                let v = u16::from_be_bytes([*props.get(i)?, *props.get(i + 1)?]);
                return Some(v);
            }
            19 | 34 => i += 2,
            17 | 39 => i += 4,
            36 | 37 | 40 | 41 | 42 => i += 1,
            18 | 21 | 22 | 26 | 28 | 31 => {
                let len = u16::from_be_bytes([*props.get(i)?, *props.get(i + 1)?]) as usize;
                i += 2 + len;
            }
            38 => {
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
async fn df31_inbound_qos2_exceeding_receive_maximum_sends_disconnect_0x93_and_closes() {
    let kernel = boot_broker("recv-max").await;
    let mut sock = TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect");

    sock.write_all(&connect_v5("df31-q2-pub", true, &[]))
        .await
        .expect("write CONNECT");
    let (head, _, body) = tokio::time::timeout(STEP, read_packet(&mut sock))
        .await
        .expect("CONNACK timeout")
        .expect("CONNACK read");
    assert_eq!(head, 0x20);
    assert_eq!(body[1], 0x00);

    let advertised = connack_receive_maximum(&body).expect("CONNACK Receive Maximum present");
    assert_eq!(
        advertised, 100,
        "CONNACK Receive Maximum must reflect min(65535, max_awaiting_rel)"
    );

    // Fill all advertised inbound QoS 2 slots without sending PUBREL.
    for pid in 1..=advertised {
        let pkt = publish_v5("df31/q2/limit", 2, pid, &[], b"m");
        sock.write_all(&pkt).await.expect("write PUBLISH");
        let (rh, _, rb) = tokio::time::timeout(STEP, read_packet(&mut sock))
            .await
            .expect("PUBREC timeout")
            .expect("PUBREC read");
        assert_eq!(rh, 0x50, "within Receive Maximum receives PUBREC");
        assert_eq!(rb.get(2).copied().unwrap_or(0), 0x00);
    }

    // One more QoS 2 PUBLISH exceeds Receive Maximum: must send DISCONNECT 0x93 + close.
    let overflow = publish_v5("df31/q2/limit", 2, advertised + 1, &[], b"overflow");
    sock.write_all(&overflow).await.expect("write overflow");
    let (oh, _, ob) = tokio::time::timeout(STEP, read_packet(&mut sock))
        .await
        .expect("DISCONNECT timeout")
        .expect("DISCONNECT read");
    assert_eq!(
        oh, 0xE0,
        "exceeding Receive Maximum must send DISCONNECT, never PUBREC"
    );
    assert_eq!(ob.first().copied(), Some(0x93));

    let closed = tokio::time::timeout(STEP, read_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker must close socket after DISCONNECT 0x93"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn df31_oversize_v5_connect_sends_connack_0x95_never_disconnect() {
    let kernel = boot_broker("oversize-conn").await;
    let mut sock = TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect");

    let mut body = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x3C, 0x00,
    ];
    body.extend_from_slice(&(65535u16).to_be_bytes());
    body.extend_from_slice(&vec![b'a'; 65535]);
    assert!(body.len() > MAX_CONNECT_PACKET_BYTES);

    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&encode_varint(body.len()));
    pkt.extend_from_slice(&body);
    sock.write_all(&pkt).await.expect("write oversize CONNECT");

    let (head, _, rbody) = tokio::time::timeout(STEP, read_packet(&mut sock))
        .await
        .expect("CONNACK timeout")
        .expect("CONNACK read");
    assert_eq!(
        head, 0x20,
        "oversize v5 CONNECT must receive CONNACK, never DISCONNECT before CONNACK"
    );
    assert_eq!(rbody, vec![0x00, 0x95, 0x00]);

    let closed = tokio::time::timeout(STEP, read_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker must close socket after CONNACK 0x95"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn df31_live_publish_user_properties_over_client_max_packet_size_discarded_without_inflight_leak(
) {
    let kernel = boot_broker("live-maxpkt").await;
    let topic = "df31/maxpkt/live";

    // Subscriber: Receive Maximum = 1 (prop 33), Maximum Packet Size = 45 (prop 39).
    let mut sub_props = Vec::new();
    sub_props.push(33);
    sub_props.extend_from_slice(&1u16.to_be_bytes());
    sub_props.push(39);
    sub_props.extend_from_slice(&45u32.to_be_bytes());

    let mut sub = TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("sub connect");
    sub.write_all(&connect_v5("df31-maxpkt-sub", true, &sub_props))
        .await
        .expect("sub CONNECT");
    let (h, _, b) = tokio::time::timeout(STEP, read_packet(&mut sub))
        .await
        .expect("sub CONNACK timeout")
        .expect("sub CONNACK");
    assert_eq!(h, 0x20);
    assert_eq!(b[1], 0x00);

    sub.write_all(&subscribe_v5(1, topic, 1))
        .await
        .expect("sub SUBSCRIBE");
    let (sh, _, _) = tokio::time::timeout(STEP, read_packet(&mut sub))
        .await
        .expect("SUBACK timeout")
        .expect("SUBACK");
    assert_eq!(sh, 0x90);

    let mut pub_sock = TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("pub connect");
    pub_sock
        .write_all(&connect_v5("df31-maxpkt-pub", true, &[]))
        .await
        .expect("pub CONNECT");
    let (ph, _, pb) = tokio::time::timeout(STEP, read_packet(&mut pub_sock))
        .await
        .expect("pub CONNACK timeout")
        .expect("pub CONNACK");
    assert_eq!(ph, 0x20);
    assert_eq!(pb[1], 0x00);

    // Publish QoS 1 with small topic + payload (fits 45 bytes alone) PLUS User Property
    // that pushes total encoded PUBLISH past 45 bytes.
    let mut user_prop = vec![38u8];
    user_prop.extend_from_slice(&mqtt_str("trace"));
    user_prop.extend_from_slice(&mqtt_str("0123456789abcdefghij"));
    let oversize = publish_v5(topic, 1, 1, &user_prop, b"hi");
    assert!(oversize.len() > 45);
    pub_sock.write_all(&oversize).await.expect("write oversize");
    let (pah, _, _) = tokio::time::timeout(STEP, read_packet(&mut pub_sock))
        .await
        .expect("PUBACK 1 timeout")
        .expect("PUBACK 1");
    assert_eq!(pah, 0x40);

    // Subscriber must NOT receive the oversize packet.
    let quiet = tokio::time::timeout(QUIET, read_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "subscriber with Maximum Packet Size 45 must not receive PUBLISH pushed over limit by User Properties"
    );

    // Next small QoS 1 PUBLISH must be delivered immediately, proving Receive Maximum=1
    // inflight slot was NOT leaked by the discarded oversize PUBLISH.
    let small = publish_v5(topic, 1, 2, &[], b"ok");
    assert!(small.len() <= 45);
    pub_sock.write_all(&small).await.expect("write small");
    let (pah2, _, _) = tokio::time::timeout(STEP, read_packet(&mut pub_sock))
        .await
        .expect("PUBACK 2 timeout")
        .expect("PUBACK 2");
    assert_eq!(pah2, 0x40);

    let (dh, dlen, dbody) = tokio::time::timeout(STEP, read_packet(&mut sub))
        .await
        .expect("small PUBLISH delivery timeout (inflight leaked if this fails)")
        .expect("small PUBLISH read");
    assert_eq!(dh & 0xF0, 0x30);
    assert!(dlen <= 45);
    assert!(dbody.ends_with(b"ok"));

    kernel.finish().await;
}

#[tokio::test]
async fn df31_refused_connect_tiny_max_packet_size_omits_user_props_and_reason_string() {
    let kernel = boot_broker("refused-maxpkt").await;

    for cap in [24u32, 10u32] {
        let mut sock = TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
            .await
            .expect("connect");

        // Empty client_id with clean_start=false is refused with 0x85.
        // Include a large User Property and tiny Maximum Packet Size.
        let mut props = Vec::new();
        props.push(39);
        props.extend_from_slice(&cap.to_be_bytes());
        props.push(38);
        props.extend_from_slice(&mqtt_str("trace"));
        props.extend_from_slice(&mqtt_str("0123456789abcdefghijklmnopqrstuvwxyz"));

        sock.write_all(&connect_v5("", false, &props))
            .await
            .expect("write refused CONNECT");

        let (head, total_len, body) = tokio::time::timeout(STEP, read_packet(&mut sock))
            .await
            .expect("refused CONNACK timeout")
            .expect("refused CONNACK read");
        assert_eq!(head, 0x20, "refused CONNECT returns CONNACK");
        assert_eq!(
            body[1], 0x85,
            "empty client_id + clean_start=false returns 0x85"
        );
        assert!(
            total_len <= cap as usize,
            "refused CONNACK ({total_len} bytes) must fit within client Maximum Packet Size ({cap})"
        );

        let closed = tokio::time::timeout(STEP, read_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "socket closes after refused CONNACK"
        );
    }

    kernel.finish().await;
}
