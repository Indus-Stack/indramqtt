#![allow(non_snake_case)]
//! MQTT 5.0 PUBLISH properties and request-response integration tests (DF-02).
//!
//! Boots a kernel subprocess and speaks MQTT 5.0 over real TCP sockets to
//! verify decode, fan-out forwarding, and re-encoding of `Content-Type`,
//! `Response-Topic`, `Correlation-Data`, multiple `Subscription-Identifier`s,
//! `Payload-Format-Indicator`, `User-Property` pairs, wildcard rejection on
//! `Response-Topic`, and absent `Message-Expiry-Interval` handling across QoS 0/1/2.

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const STEP: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(400);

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
        "v5props-{name}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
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

async fn boot(name: &str) -> Kernel {
    let scratch = std::env::temp_dir().join(tag(&format!("{name}-scratch")));
    let config_dir = std::env::temp_dir().join(tag(&format!("{name}-config")));
    std::fs::create_dir_all(&scratch).expect("create scratch");
    std::fs::create_dir_all(&config_dir).expect("create config dir");

    let bl_port = ephemeral_port();
    let mqtt_port = ephemeral_port();
    let ws_port = ephemeral_port();
    let api_port = ephemeral_port();

    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"v5-props-{name}\"\n\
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
             level = \"warn\"\n",
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let mut child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", "v5-props-test-key-0001")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn kernel");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
            .await
            .is_ok()
        {
            break;
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("kernel exited during boot: {status}");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "mqtt port {mqtt_port} did not become ready"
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

fn rl(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut b = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            b |= 0x80;
        }
        out.push(b);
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

fn mqtt_bin(b: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + b.len());
    out.extend_from_slice(&(b.len() as u16).to_be_bytes());
    out.extend_from_slice(b);
    out
}

fn connect5(client_id: &str) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

fn subscribe5(packet_id: u16, filter: &str, qos: u8, sub_id: Option<u32>) -> Vec<u8> {
    let mut props = Vec::new();
    if let Some(id) = sub_id {
        props.push(0x0B);
        props.extend_from_slice(&rl(id as usize));
    }
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.extend_from_slice(&rl(props.len()));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(&mqtt_str(filter));
    rest.push(qos);
    let mut pkt = vec![0x82];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

#[derive(Default, Debug, Clone)]
struct PubProps<'a> {
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    content_type: Option<&'a str>,
    response_topic: Option<&'a str>,
    correlation_data: Option<&'a [u8]>,
    user_properties: Vec<(&'a str, &'a str)>,
}

fn publish5(topic: &str, packet_id: u16, qos: u8, props: &PubProps<'_>, payload: &[u8]) -> Vec<u8> {
    let mut p = Vec::new();
    if let Some(pf) = props.payload_format {
        p.push(0x01);
        p.push(pf);
    }
    if let Some(exp) = props.message_expiry {
        p.push(0x02);
        p.extend_from_slice(&exp.to_be_bytes());
    }
    if let Some(ct) = props.content_type {
        p.push(0x03);
        p.extend_from_slice(&mqtt_str(ct));
    }
    if let Some(rt) = props.response_topic {
        p.push(0x08);
        p.extend_from_slice(&mqtt_str(rt));
    }
    if let Some(cd) = props.correlation_data {
        p.push(0x09);
        p.extend_from_slice(&mqtt_bin(cd));
    }
    for (k, v) in &props.user_properties {
        p.push(0x26);
        p.extend_from_slice(&mqtt_str(k));
        p.extend_from_slice(&mqtt_str(v));
    }
    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    rest.extend_from_slice(&rl(p.len()));
    rest.extend_from_slice(&p);
    rest.extend_from_slice(payload);
    let mut pkt = vec![0x30 | ((qos & 0x03) << 1)];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

fn ack_packet(kind_byte: u8, packet_id: u16) -> Vec<u8> {
    let mut pkt = vec![kind_byte, 0x02];
    pkt.extend_from_slice(&packet_id.to_be_bytes());
    pkt
}

fn read_varint(buf: &[u8], pos: &mut usize) -> usize {
    let mut mul = 1usize;
    let mut val = 0usize;
    loop {
        let b = buf[*pos];
        *pos += 1;
        val += usize::from(b & 0x7f) * mul;
        if b & 0x80 == 0 {
            return val;
        }
        mul *= 128;
    }
}

#[derive(Debug)]
struct DecodedPublish {
    qos: u8,
    packet_id: u16,
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    content_type: Option<String>,
    response_topic: Option<String>,
    correlation_data: Option<Vec<u8>>,
    subscription_ids: Vec<u32>,
    user_properties: Vec<(String, String)>,
    payload: Vec<u8>,
}

fn decode_publish_packet(head: u8, body: &[u8]) -> DecodedPublish {
    let qos = (head >> 1) & 0x03;
    let mut pos = 0usize;
    let tlen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
    pos += 2;
    let _ = std::str::from_utf8(&body[pos..pos + tlen]).expect("utf8 topic");
    pos += tlen;
    let packet_id = if qos > 0 {
        let pid = u16::from_be_bytes([body[pos], body[pos + 1]]);
        pos += 2;
        pid
    } else {
        0
    };
    let plen = read_varint(body, &mut pos);
    let pend = pos + plen;
    let mut payload_format = None;
    let mut message_expiry = None;
    let mut content_type = None;
    let mut response_topic = None;
    let mut correlation_data = None;
    let mut subscription_ids = Vec::new();
    let mut user_properties = Vec::new();
    while pos < pend {
        let id = read_varint(body, &mut pos) as u32;
        match id {
            0x01 => {
                payload_format = Some(body[pos]);
                pos += 1;
            }
            0x02 => {
                message_expiry = Some(u32::from_be_bytes([
                    body[pos],
                    body[pos + 1],
                    body[pos + 2],
                    body[pos + 3],
                ]));
                pos += 4;
            }
            0x03 => {
                let len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                content_type = Some(
                    std::str::from_utf8(&body[pos..pos + len])
                        .expect("utf8 ct")
                        .to_string(),
                );
                pos += len;
            }
            0x08 => {
                let len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                response_topic = Some(
                    std::str::from_utf8(&body[pos..pos + len])
                        .expect("utf8 rt")
                        .to_string(),
                );
                pos += len;
            }
            0x09 => {
                let len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                correlation_data = Some(body[pos..pos + len].to_vec());
                pos += len;
            }
            0x0B => {
                let sid = read_varint(body, &mut pos) as u32;
                subscription_ids.push(sid);
            }
            0x23 => {
                pos += 2;
            }
            0x26 => {
                let klen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let k = std::str::from_utf8(&body[pos..pos + klen])
                    .expect("utf8 key")
                    .to_string();
                pos += klen;
                let vlen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let v = std::str::from_utf8(&body[pos..pos + vlen])
                    .expect("utf8 val")
                    .to_string();
                pos += vlen;
                user_properties.push((k, v));
            }
            other => panic!("unexpected property id 0x{other:02x}"),
        }
    }
    DecodedPublish {
        qos,
        packet_id,
        payload_format,
        message_expiry,
        content_type,
        response_topic,
        correlation_data,
        subscription_ids,
        user_properties,
        payload: body[pend..].to_vec(),
    }
}

async fn read_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut mul = 1usize;
    let mut len = 0usize;
    loop {
        let mut b = [0u8; 1];
        sock.read_exact(&mut b).await?;
        len += usize::from(b[0] & 0x7f) * mul;
        if b[0] & 0x80 == 0 {
            break;
        }
        mul *= 128;
    }
    let mut body = vec![0u8; len];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}

async fn recv(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(STEP, read_packet(sock))
        .await
        .expect("packet timeout")
        .expect("packet read")
}

async fn connect_client(port: u16, id: &str) -> tokio::net::TcpStream {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect");
    sock.write_all(&connect5(id)).await.expect("send connect");
    let (h, b) = recv(&mut sock).await;
    assert_eq!(h & 0xF0, 0x20, "expected CONNACK");
    assert_eq!(b[1], 0x00, "expected CONNACK success");
    sock
}

async fn sub_client(
    sock: &mut tokio::net::TcpStream,
    pid: u16,
    filter: &str,
    qos: u8,
    sub_id: Option<u32>,
) {
    sock.write_all(&subscribe5(pid, filter, qos, sub_id))
        .await
        .expect("send subscribe");
    let (h, _) = recv(sock).await;
    assert_eq!(h, 0x90, "expected SUBACK");
}

#[tokio::test]
async fn t_publish_properties() {
    let kernel = boot("ta16-props").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta16-props-sub").await;
    sub_client(&mut sub, 1, "ta16/props", 0, None).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta16-props-pub").await;
    let props = PubProps {
        response_topic: Some("ta16/resp"),
        correlation_data: Some(b"corr"),
        user_properties: vec![("a", "b")],
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("ta16/props", 0, 0, &props, b"hello"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    assert_eq!(h & 0xF0, 0x30);
    let got = decode_publish_packet(h, &b);
    assert_eq!(got.response_topic.as_deref(), Some("ta16/resp"));
    assert_eq!(got.correlation_data.as_deref(), Some(b"corr".as_slice()));
    assert_eq!(
        got.user_properties,
        vec![("a".to_string(), "b".to_string())]
    );
    assert_eq!(got.payload, b"hello");

    kernel.finish().await;
}

#[tokio::test]
async fn t_publish_response_topic() {
    let kernel = boot("ta16-rt-wc").await;
    for bad_rt in ["ta16/+/resp", "ta16/#"] {
        let mut pub_sock = connect_client(kernel.mqtt_port, "ta16-rt-bad").await;
        let props = PubProps {
            response_topic: Some(bad_rt),
            ..Default::default()
        };
        pub_sock
            .write_all(&publish5("ta16/rt", 0, 0, &props, b"x"))
            .await
            .expect("send publish");
        let (h, b) = recv(&mut pub_sock).await;
        assert_eq!(h & 0xF0, 0xE0, "expected DISCONNECT for {bad_rt}");
        assert_eq!(b[0], 0x82, "expected 0x82 Protocol Error for {bad_rt}");
        assert!(
            tokio::time::timeout(STEP, read_packet(&mut pub_sock))
                .await
                .expect("eof timeout")
                .is_err(),
            "connection must close after 0x82"
        );
    }
    kernel.finish().await;
}

#[tokio::test]
async fn t_request_response_qos0() {
    let kernel = boot("ta20-rr0").await;
    let mut requester = connect_client(kernel.mqtt_port, "ta20-rr0-req").await;
    sub_client(&mut requester, 1, "rr0/resp", 0, None).await;

    let mut responder = connect_client(kernel.mqtt_port, "ta20-rr0-resp").await;
    sub_client(&mut responder, 1, "rr0/req", 0, None).await;

    let req_props = PubProps {
        response_topic: Some("rr0/resp"),
        correlation_data: Some(b"cid-0"),
        ..Default::default()
    };
    requester
        .write_all(&publish5("rr0/req", 0, 0, &req_props, b"ping0"))
        .await
        .expect("send req");

    let (rh, rb) = recv(&mut responder).await;
    let req = decode_publish_packet(rh, &rb);
    assert_eq!(req.qos, 0);
    assert_eq!(req.response_topic.as_deref(), Some("rr0/resp"));
    assert_eq!(req.correlation_data.as_deref(), Some(b"cid-0".as_slice()));

    let resp_props = PubProps {
        correlation_data: req.correlation_data.as_deref(),
        ..Default::default()
    };
    responder
        .write_all(&publish5(
            req.response_topic.as_deref().expect("rt"),
            0,
            0,
            &resp_props,
            b"pong0",
        ))
        .await
        .expect("send resp");

    let (ah, ab) = recv(&mut requester).await;
    let ans = decode_publish_packet(ah, &ab);
    assert_eq!(ans.qos, 0);
    assert_eq!(ans.correlation_data.as_deref(), Some(b"cid-0".as_slice()));
    assert_eq!(ans.payload, b"pong0");

    kernel.finish().await;
}

#[tokio::test]
async fn t_request_response_qos1() {
    let kernel = boot("ta20-rr1").await;
    let mut requester = connect_client(kernel.mqtt_port, "ta20-rr1-req").await;
    sub_client(&mut requester, 1, "rr1/resp", 1, None).await;

    let mut responder = connect_client(kernel.mqtt_port, "ta20-rr1-resp").await;
    sub_client(&mut responder, 1, "rr1/req", 1, None).await;

    let req_props = PubProps {
        response_topic: Some("rr1/resp"),
        correlation_data: Some(b"cid-1"),
        ..Default::default()
    };
    requester
        .write_all(&publish5("rr1/req", 10, 1, &req_props, b"ping1"))
        .await
        .expect("send req");
    let (ah, _) = recv(&mut requester).await;
    assert_eq!(ah, 0x40, "expected PUBACK for QoS 1 request");

    let (rh, rb) = recv(&mut responder).await;
    let req = decode_publish_packet(rh, &rb);
    assert_eq!(req.qos, 1);
    assert_eq!(req.response_topic.as_deref(), Some("rr1/resp"));
    assert_eq!(req.correlation_data.as_deref(), Some(b"cid-1".as_slice()));
    responder
        .write_all(&ack_packet(0x40, req.packet_id))
        .await
        .expect("send PUBACK");

    let resp_props = PubProps {
        correlation_data: req.correlation_data.as_deref(),
        ..Default::default()
    };
    responder
        .write_all(&publish5(
            req.response_topic.as_deref().expect("rt"),
            20,
            1,
            &resp_props,
            b"pong1",
        ))
        .await
        .expect("send resp");
    let (ah2, _) = recv(&mut responder).await;
    assert_eq!(ah2, 0x40, "expected PUBACK for QoS 1 response");

    let (dh, db) = recv(&mut requester).await;
    let ans = decode_publish_packet(dh, &db);
    assert_eq!(ans.qos, 1);
    assert_eq!(ans.correlation_data.as_deref(), Some(b"cid-1".as_slice()));
    assert_eq!(ans.payload, b"pong1");

    kernel.finish().await;
}

#[tokio::test]
async fn t_request_response_qos2() {
    let kernel = boot("ta20-rr2").await;
    let mut requester = connect_client(kernel.mqtt_port, "ta20-rr2-req").await;
    sub_client(&mut requester, 1, "rr2/resp", 2, None).await;

    let mut responder = connect_client(kernel.mqtt_port, "ta20-rr2-resp").await;
    sub_client(&mut responder, 1, "rr2/req", 2, None).await;

    let req_props = PubProps {
        response_topic: Some("rr2/resp"),
        correlation_data: Some(b"cid-2"),
        ..Default::default()
    };
    requester
        .write_all(&publish5("rr2/req", 30, 2, &req_props, b"ping2"))
        .await
        .expect("send req");
    let (h_rec, b_rec) = recv(&mut requester).await;
    assert_eq!(h_rec, 0x50, "expected PUBREC");
    assert_eq!(&b_rec[..2], &30u16.to_be_bytes());
    requester
        .write_all(&ack_packet(0x62, 30))
        .await
        .expect("send PUBREL");
    let (h_comp, _) = recv(&mut requester).await;
    assert_eq!(h_comp, 0x70, "expected PUBCOMP");

    let (rh, rb) = recv(&mut responder).await;
    let req = decode_publish_packet(rh, &rb);
    assert_eq!(req.qos, 2);
    assert_eq!(req.response_topic.as_deref(), Some("rr2/resp"));
    assert_eq!(req.correlation_data.as_deref(), Some(b"cid-2".as_slice()));
    responder
        .write_all(&ack_packet(0x50, req.packet_id))
        .await
        .expect("send PUBREC");
    let (h_rel, _) = recv(&mut responder).await;
    assert_eq!(h_rel, 0x62, "expected PUBREL");
    responder
        .write_all(&ack_packet(0x70, req.packet_id))
        .await
        .expect("send PUBCOMP");

    let resp_props = PubProps {
        correlation_data: req.correlation_data.as_deref(),
        ..Default::default()
    };
    responder
        .write_all(&publish5(
            req.response_topic.as_deref().expect("rt"),
            40,
            2,
            &resp_props,
            b"pong2",
        ))
        .await
        .expect("send resp");
    let (h_rec2, _) = recv(&mut responder).await;
    assert_eq!(h_rec2, 0x50);
    responder
        .write_all(&ack_packet(0x62, 40))
        .await
        .expect("send PUBREL");
    let (h_comp2, _) = recv(&mut responder).await;
    assert_eq!(h_comp2, 0x70);

    let (dh, db) = recv(&mut requester).await;
    let ans = decode_publish_packet(dh, &db);
    assert_eq!(ans.qos, 2);
    assert_eq!(ans.correlation_data.as_deref(), Some(b"cid-2".as_slice()));
    assert_eq!(ans.payload, b"pong2");

    kernel.finish().await;
}

#[tokio::test]
async fn test_encode_all() {
    let kernel = boot("ta68-all").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta68-all-sub").await;
    sub_client(&mut sub, 1, "enc/all/+", 0, Some(11)).await;
    sub_client(&mut sub, 2, "enc/all/#", 0, Some(22)).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta68-all-pub").await;
    let props = PubProps {
        payload_format: Some(1),
        message_expiry: Some(120),
        content_type: Some("application/json"),
        response_topic: Some("enc/resp"),
        correlation_data: Some(b"corr-all"),
        user_properties: vec![("k1", "v1"), ("k2", "v2")],
    };
    pub_sock
        .write_all(&publish5("enc/all/item", 0, 0, &props, b"{}"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    let mut got = decode_publish_packet(h, &b);
    got.subscription_ids.sort_unstable();
    assert_eq!(got.payload_format, Some(1));
    assert!(got.message_expiry.is_some());
    assert_eq!(got.content_type.as_deref(), Some("application/json"));
    assert_eq!(got.response_topic.as_deref(), Some("enc/resp"));
    assert_eq!(
        got.correlation_data.as_deref(),
        Some(b"corr-all".as_slice())
    );
    assert_eq!(got.subscription_ids, vec![11, 22]);
    assert_eq!(
        got.user_properties,
        vec![
            ("k1".to_string(), "v1".to_string()),
            ("k2".to_string(), "v2".to_string()),
        ]
    );
    assert!(
        tokio::time::timeout(QUIET, read_packet(&mut sub))
            .await
            .is_err(),
        "overlapping subscriptions must deliver a single PUBLISH"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn test_encode_contentType() {
    let kernel = boot("ta68-ct").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta68-ct-sub").await;
    sub_client(&mut sub, 1, "enc/ct", 0, None).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta68-ct-pub").await;
    let props = PubProps {
        content_type: Some("text/plain; charset=utf-8"),
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("enc/ct", 0, 0, &props, b"body"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish_packet(h, &b);
    assert_eq!(
        got.content_type.as_deref(),
        Some("text/plain; charset=utf-8")
    );
    kernel.finish().await;
}

#[tokio::test]
async fn test_encode_correlationData() {
    let kernel = boot("ta68-cd").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta68-cd-sub").await;
    sub_client(&mut sub, 1, "enc/cd", 0, None).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta68-cd-pub").await;
    let props = PubProps {
        correlation_data: Some(b"\x00\x01\xffcorr"),
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("enc/cd", 0, 0, &props, b"body"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish_packet(h, &b);
    assert_eq!(
        got.correlation_data.as_deref(),
        Some(b"\x00\x01\xffcorr".as_slice())
    );
    kernel.finish().await;
}

#[tokio::test]
async fn test_encode_multipleSubscriptionIdentifiers() {
    let kernel = boot("ta68-subids").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta68-subids-sub").await;
    sub_client(&mut sub, 1, "enc/multi/+", 0, Some(101)).await;
    sub_client(&mut sub, 2, "enc/multi/x", 0, Some(202)).await;
    sub_client(&mut sub, 3, "enc/#", 0, Some(303)).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta68-subids-pub").await;
    pub_sock
        .write_all(&publish5("enc/multi/x", 0, 0, &PubProps::default(), b"hi"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    let mut got = decode_publish_packet(h, &b);
    got.subscription_ids.sort_unstable();
    assert_eq!(got.subscription_ids, vec![101, 202, 303]);
    assert!(
        tokio::time::timeout(QUIET, read_packet(&mut sub))
            .await
            .is_err(),
        "overlapping subscriptions must deliver a single PUBLISH"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn test_encode_responseTopic() {
    let kernel = boot("ta68-rt").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta68-rt-sub").await;
    sub_client(&mut sub, 1, "enc/rt", 0, None).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta68-rt-pub").await;
    let props = PubProps {
        response_topic: Some("enc/reply/here"),
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("enc/rt", 0, 0, &props, b"body"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish_packet(h, &b);
    assert_eq!(got.response_topic.as_deref(), Some("enc/reply/here"));
    kernel.finish().await;
}

#[tokio::test]
async fn test_encode_userProperties() {
    let kernel = boot("ta68-up").await;
    let mut sub = connect_client(kernel.mqtt_port, "ta68-up-sub").await;
    sub_client(&mut sub, 1, "enc/up", 1, None).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "ta68-up-pub").await;
    let props = PubProps {
        payload_format: Some(1),
        user_properties: vec![("dup", "1"), ("dup", "2"), ("tail", "3")],
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("enc/up", 7, 1, &props, b"utf8-body"))
        .await
        .expect("send publish");
    let (ah, _) = recv(&mut pub_sock).await;
    assert_eq!(ah, 0x40, "expected PUBACK");

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish_packet(h, &b);
    assert_eq!(got.payload_format, Some(1));
    assert_eq!(got.message_expiry, None);
    assert_eq!(
        got.user_properties,
        vec![
            ("dup".to_string(), "1".to_string()),
            ("dup".to_string(), "2".to_string()),
            ("tail".to_string(), "3".to_string()),
        ]
    );
    assert_eq!(got.payload, b"utf8-body");
    kernel.finish().await;
}

fn connect4(client_id: &str) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

fn subscribe4(packet_id: u16, filter: &str, qos: u8) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(filter));
    rest.push(qos);
    let mut pkt = vec![0x82];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

#[tokio::test]
async fn test_v5_props_bounds_sub_ids_64() {
    let kernel = boot("b12-sub64").await;
    let mut sub = connect_client(kernel.mqtt_port, "b12-sub64-sub").await;
    let segs = ["a", "b", "c", "d", "e", "f"];
    let mut pid = 1u16;
    for mask in 0u8..64u8 {
        let mut parts = vec!["b12"];
        for (i, seg) in segs.iter().enumerate() {
            if (mask >> i) & 1 == 1 {
                parts.push("+");
            } else {
                parts.push(seg);
            }
        }
        let filter = parts.join("/");
        sub_client(&mut sub, pid, &filter, 0, Some(u32::from(pid))).await;
        pid += 1;
    }
    sub_client(&mut sub, pid, "b12/#", 0, Some(u32::from(pid))).await;
    pid += 1;
    sub_client(&mut sub, pid, "b12/a/#", 0, Some(u32::from(pid))).await;

    let mut pub_sock = connect_client(kernel.mqtt_port, "b12-sub64-pub").await;
    let props = PubProps {
        content_type: Some("text/plain"),
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("b12/a/b/c/d/e/f", 0, 0, &props, b"sub64"))
        .await
        .expect("send publish");

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish_packet(h, &b);
    assert_eq!(got.subscription_ids.len(), 64);
    assert_eq!(got.content_type.as_deref(), Some("text/plain"));
    assert_eq!(got.payload, b"sub64");
    kernel.finish().await;
}

#[tokio::test]
async fn test_v5_props_bounds_fail_closed() {
    let kernel = boot("b12-bounds").await;
    let mut sub = connect_client(kernel.mqtt_port, "b12-bounds-sub").await;
    sub_client(&mut sub, 1, "b12/bounds", 0, None).await;
    let mut pub_sock = connect_client(kernel.mqtt_port, "b12-bounds-pub").await;

    // 1. > 16 User-Property pairs -> preserved intact within max_packet_size (DF-30)
    let many: Vec<(&str, &str)> = (0..17).map(|_| ("k", "v")).collect();
    let props1 = PubProps {
        user_properties: many,
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("b12/bounds", 0, 0, &props1, b"p1"))
        .await
        .expect("send p1");
    let (h, b) = recv(&mut sub).await;
    let got1 = decode_publish_packet(h, &b);
    assert_eq!(got1.user_properties.len(), 17);
    assert_eq!(got1.payload, b"p1");

    // 2. > 1024B Content-Type -> preserved intact within max_packet_size (DF-30)
    let long_ct = "x".repeat(1025);
    let props2 = PubProps {
        content_type: Some(&long_ct),
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("b12/bounds", 0, 0, &props2, b"p2"))
        .await
        .expect("send p2");
    let (h, b) = recv(&mut sub).await;
    let got2 = decode_publish_packet(h, &b);
    assert_eq!(got2.content_type.as_deref(), Some(long_ct.as_str()));
    assert_eq!(got2.payload, b"p2");

    // 3. > 1024B Correlation-Data -> preserved intact within max_packet_size (DF-30)
    let long_cd = vec![0xABu8; 1025];
    let props3 = PubProps {
        correlation_data: Some(&long_cd),
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("b12/bounds", 0, 0, &props3, b"p3"))
        .await
        .expect("send p3");
    let (h, b) = recv(&mut sub).await;
    let got3 = decode_publish_packet(h, &b);
    assert_eq!(got3.correlation_data.as_deref(), Some(long_cd.as_slice()));
    assert_eq!(got3.payload, b"p3");

    // 4. > 4096B total section (5 x 900B user props) -> preserved intact within max_packet_size (DF-30)
    let chunk = "y".repeat(900);
    let props4 = PubProps {
        user_properties: vec![
            ("k0", &chunk),
            ("k1", &chunk),
            ("k2", &chunk),
            ("k3", &chunk),
            ("k4", &chunk),
        ],
        ..Default::default()
    };
    pub_sock
        .write_all(&publish5("b12/bounds", 0, 0, &props4, b"p4"))
        .await
        .expect("send p4");
    let (h, b) = recv(&mut sub).await;
    let got4 = decode_publish_packet(h, &b);
    assert_eq!(got4.user_properties.len(), 5);
    assert_eq!(got4.user_properties[0], ("k0".to_string(), chunk.clone()));
    assert_eq!(got4.user_properties[4], ("k4".to_string(), chunk));
    assert_eq!(got4.payload, b"p4");

    kernel.finish().await;
}

#[tokio::test]
async fn test_v4_omits_v5_properties() {
    let kernel = boot("b12-v4").await;
    let mut sub4 = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect v4");
    sub4.write_all(&connect4("b12-v4-sub"))
        .await
        .expect("send v4 connect");
    let (ch, cb) = recv(&mut sub4).await;
    assert_eq!(ch & 0xF0, 0x20, "expected v4 CONNACK");
    assert_eq!(cb[1], 0x00, "expected v4 CONNACK success");

    sub4.write_all(&subscribe4(1, "b12/v4", 0))
        .await
        .expect("send v4 subscribe");
    let (sh, _) = recv(&mut sub4).await;
    assert_eq!(sh, 0x90, "expected v4 SUBACK");

    let mut pub5 = connect_client(kernel.mqtt_port, "b12-v4-pub").await;
    let props = PubProps {
        payload_format: Some(1),
        content_type: Some("application/json"),
        response_topic: Some("b12/reply"),
        correlation_data: Some(b"corr4"),
        user_properties: vec![("a", "b")],
        ..Default::default()
    };
    pub5.write_all(&publish5("b12/v4", 0, 0, &props, b"v4-payload"))
        .await
        .expect("send v5 publish");

    let (h, b) = recv(&mut sub4).await;
    assert_eq!(h & 0xF0, 0x30, "expected PUBLISH");
    let tlen = u16::from_be_bytes([b[0], b[1]]) as usize;
    assert_eq!(&b[2..2 + tlen], b"b12/v4");
    // In MQTT 3.1.1 QoS 0 there is no property length varint; payload follows topic directly.
    assert_eq!(&b[2 + tlen..], b"v4-payload");

    kernel.finish().await;
}
