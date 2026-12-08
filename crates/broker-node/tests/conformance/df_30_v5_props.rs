//! DF-30 E2E MQTT 5.0 property preservation conformance tests over real TCP sockets.
//!
//! Verifies that Payload Format Indicator, Message Expiry Interval, Content Type,
//! Response Topic, Correlation Data, and ordered User Properties survive unaltered
//! across Will publication (immediate and delayed), retained delivery, offline
//! session queue replay, live mqueue buffering, and QoS 1/2 inflight retransmission,
//! plus >16 User Properties / >1024B values forwarding or explicit rejection and
//! explicit Message Expiry Interval = 0 wire encoding.

use super::support::*;
use std::time::Duration;

const FULL_CT: &str = "application/vnd.df30+json";
const FULL_RT: &str = "reply/df30/target";
const FULL_CD: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02];

fn full_user_props() -> Vec<(&'static str, &'static str)> {
    vec![
        ("dup", "first"),
        ("trace", "t-df30"),
        ("dup", "second"),
        ("order", "last"),
    ]
}

#[derive(Debug, Default, PartialEq, Eq)]
struct DecodedPublish5 {
    dup: bool,
    qos: u8,
    retain: bool,
    topic: String,
    packet_id: u16,
    raw_props: Vec<u8>,
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    content_type: Option<String>,
    response_topic: Option<String>,
    correlation_data: Option<Vec<u8>>,
    user_properties: Vec<(String, String)>,
    payload: Vec<u8>,
}

fn push_bin(out: &mut Vec<u8>, data: &[u8]) {
    out.extend_from_slice(&(data.len() as u16).to_be_bytes());
    out.extend_from_slice(data);
}

fn encode_full_v5_props(
    will_delay: Option<u32>,
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    content_type: Option<&str>,
    response_topic: Option<&str>,
    correlation_data: Option<&[u8]>,
    users: &[(&str, &str)],
) -> Vec<u8> {
    let mut p = Vec::new();
    if let Some(d) = will_delay {
        p.push(0x18);
        p.extend_from_slice(&d.to_be_bytes());
    }
    if let Some(fmt) = payload_format {
        p.push(0x01);
        p.push(fmt);
    }
    if let Some(exp) = message_expiry {
        p.push(0x02);
        p.extend_from_slice(&exp.to_be_bytes());
    }
    if let Some(ct) = content_type {
        p.push(0x03);
        p.extend_from_slice(&mqtt_str(ct));
    }
    if let Some(rt) = response_topic {
        p.push(0x08);
        p.extend_from_slice(&mqtt_str(rt));
    }
    if let Some(cd) = correlation_data {
        p.push(0x09);
        push_bin(&mut p, cd);
    }
    for (k, v) in users {
        p.push(0x26);
        p.extend_from_slice(&mqtt_str(k));
        p.extend_from_slice(&mqtt_str(v));
    }
    p
}

#[allow(clippy::too_many_arguments)]
fn build_connect5_with_will(
    client_id: &str,
    clean_start: bool,
    session_expiry: Option<u32>,
    will_qos: u8,
    will_retain: bool,
    will_props: &[u8],
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut conn_props = Vec::new();
    if let Some(sei) = session_expiry {
        conn_props.push(0x11);
        conn_props.extend_from_slice(&sei.to_be_bytes());
    }
    let flags: u8 =
        u8::from(clean_start) << 1 | 0x04 | ((will_qos & 0x03) << 3) | (u8::from(will_retain) << 5);
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, flags];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&varint(conn_props.len() as u32));
    rest.extend_from_slice(&conn_props);
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&varint(will_props.len() as u32));
    rest.extend_from_slice(will_props);
    rest.extend_from_slice(&mqtt_str(will_topic));
    push_bin(&mut rest, will_payload);

    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

fn build_connect5_durable(client_id: &str, clean_start: bool, session_expiry: u32) -> Vec<u8> {
    let mut props = vec![0x11];
    props.extend_from_slice(&session_expiry.to_be_bytes());
    connect5_with_props(client_id, clean_start, 60, &props)
}

fn build_connect5_recvmax(client_id: &str, recv_max: u16) -> Vec<u8> {
    let mut props = vec![0x21];
    props.extend_from_slice(&recv_max.to_be_bytes());
    connect5_with_props(client_id, true, 60, &props)
}

fn build_publish5(
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&mqtt_str(topic));
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(props);
    body.extend_from_slice(payload);

    let flags = ((qos & 0x03) << 1) | u8::from(retain);
    let mut pkt = vec![0x30 | flags];
    pkt.extend_from_slice(&rl(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn build_puback5(packet_id: u16) -> Vec<u8> {
    let id = packet_id.to_be_bytes();
    vec![0x40, 0x02, id[0], id[1]]
}

fn build_pubrec5(packet_id: u16) -> Vec<u8> {
    let id = packet_id.to_be_bytes();
    vec![0x50, 0x02, id[0], id[1]]
}

fn build_pubrel5(packet_id: u16) -> Vec<u8> {
    let id = packet_id.to_be_bytes();
    vec![0x62, 0x02, id[0], id[1]]
}

fn build_pubcomp5(packet_id: u16) -> Vec<u8> {
    let id = packet_id.to_be_bytes();
    vec![0x70, 0x02, id[0], id[1]]
}

fn decode_publish5_full(head: u8, body: &[u8]) -> DecodedPublish5 {
    assert_eq!(
        head & 0xF0,
        0x30,
        "expected PUBLISH packet, got 0x{head:02x}"
    );
    let dup = (head & 0x08) != 0;
    let qos = (head >> 1) & 0x03;
    let retain = (head & 0x01) != 0;
    let tlen = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + tlen])
        .expect("topic utf8")
        .to_string();
    let mut rest = &body[2 + tlen..];
    let packet_id = if qos > 0 {
        let id = u16::from_be_bytes([rest[0], rest[1]]);
        rest = &rest[2..];
        id
    } else {
        0
    };
    let (prop_len, used) = decode_varint(rest).expect("prop_len");
    rest = &rest[used..];
    let raw_props = rest[..prop_len].to_vec();
    let mut props = &rest[..prop_len];
    let mut out = DecodedPublish5 {
        dup,
        qos,
        retain,
        topic,
        packet_id,
        raw_props,
        ..Default::default()
    };
    while !props.is_empty() {
        let (id, id_used) = decode_varint(props).expect("prop id");
        props = &props[id_used..];
        match id {
            0x01 => {
                out.payload_format = Some(props[0]);
                props = &props[1..];
            }
            0x02 => {
                out.message_expiry =
                    Some(u32::from_be_bytes([props[0], props[1], props[2], props[3]]));
                props = &props[4..];
            }
            0x03 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                out.content_type = Some(
                    std::str::from_utf8(&props[2..2 + len])
                        .expect("ct utf8")
                        .to_string(),
                );
                props = &props[2 + len..];
            }
            0x08 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                out.response_topic = Some(
                    std::str::from_utf8(&props[2..2 + len])
                        .expect("rt utf8")
                        .to_string(),
                );
                props = &props[2 + len..];
            }
            0x09 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                out.correlation_data = Some(props[2..2 + len].to_vec());
                props = &props[2 + len..];
            }
            0x0B => {
                let (_, v_used) = decode_varint(props).expect("sub id");
                props = &props[v_used..];
            }
            0x23 => {
                props = &props[2..];
            }
            0x26 => {
                let klen = u16::from_be_bytes([props[0], props[1]]) as usize;
                let k = std::str::from_utf8(&props[2..2 + klen])
                    .expect("k utf8")
                    .to_string();
                props = &props[2 + klen..];
                let vlen = u16::from_be_bytes([props[0], props[1]]) as usize;
                let v = std::str::from_utf8(&props[2..2 + vlen])
                    .expect("v utf8")
                    .to_string();
                props = &props[2 + vlen..];
                out.user_properties.push((k, v));
            }
            other => panic!("unexpected PUBLISH property id 0x{other:02x}"),
        }
    }
    out.payload = rest[prop_len..].to_vec();
    out
}

fn assert_full_props(got: &DecodedPublish5, max_expiry: u32, label: &str) {
    assert_eq!(got.payload_format, Some(1), "{label}: payload format");
    assert!(
        got.message_expiry.is_some_and(|e| e > 0 && e <= max_expiry),
        "{label}: expected 0 < message_expiry <= {max_expiry}, got {:?}",
        got.message_expiry
    );
    assert_eq!(
        got.content_type.as_deref(),
        Some(FULL_CT),
        "{label}: content type"
    );
    assert_eq!(
        got.response_topic.as_deref(),
        Some(FULL_RT),
        "{label}: response topic"
    );
    assert_eq!(
        got.correlation_data.as_deref(),
        Some(FULL_CD),
        "{label}: correlation data"
    );
    let expected_users: Vec<(String, String)> = full_user_props()
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    assert_eq!(
        got.user_properties, expected_users,
        "{label}: ordered user properties"
    );
}

#[tokio::test]
async fn df_30_will_properties_preserved_on_abnormal_and_delayed_disconnect() {
    let kernel = spawn_kernel("df-30-will", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("df30-will-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("df30/will/#", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    // 1) Immediate abnormal-disconnect Will with all 6 Will properties.
    let imm_props = encode_full_v5_props(
        None,
        Some(1),
        Some(300),
        Some(FULL_CT),
        Some(FULL_RT),
        Some(FULL_CD),
        &full_user_props(),
    );
    let mut pub_imm = dial(kernel.mqtt_port).await;
    send(
        &mut pub_imm,
        &build_connect5_with_will(
            "df30-will-imm",
            true,
            None,
            1,
            false,
            &imm_props,
            "df30/will/imm",
            b"imm-bye",
        ),
    )
    .await;
    assert_eq!(recv(&mut pub_imm).await.0, 0x20);
    drop(pub_imm);

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish5_full(h, &b);
    assert_eq!(got.topic, "df30/will/imm");
    assert_eq!(got.payload, b"imm-bye");
    assert_full_props(&got, 300, "immediate will");
    send(&mut sub, &build_puback5(got.packet_id)).await;

    // 2) Delayed Will (Will Delay Interval = 1s) with all 6 Will properties.
    let delayed_props = encode_full_v5_props(
        Some(1),
        Some(1),
        Some(240),
        Some(FULL_CT),
        Some(FULL_RT),
        Some(FULL_CD),
        &full_user_props(),
    );
    let mut pub_del = dial(kernel.mqtt_port).await;
    send(
        &mut pub_del,
        &build_connect5_with_will(
            "df30-will-delayed",
            false,
            Some(60),
            1,
            false,
            &delayed_props,
            "df30/will/delayed",
            b"delayed-bye",
        ),
    )
    .await;
    assert_eq!(recv(&mut pub_del).await.0, 0x20);
    drop(pub_del);

    let (h2, b2) = recv(&mut sub).await;
    let got2 = decode_publish5_full(h2, &b2);
    assert_eq!(got2.topic, "df30/will/delayed");
    assert_eq!(got2.payload, b"delayed-bye");
    assert_full_props(&got2, 240, "delayed will");
    send(&mut sub, &build_puback5(got2.packet_id)).await;

    kernel.finish().await;
}

#[tokio::test]
async fn df_30_retained_message_properties_preserved_for_new_subscriber() {
    let kernel = spawn_kernel("df-30-retained", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df30-ret-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let props = encode_full_v5_props(
        None,
        Some(1),
        Some(300),
        Some(FULL_CT),
        Some(FULL_RT),
        Some(FULL_CD),
        &full_user_props(),
    );
    send(
        &mut pub_sock,
        &build_publish5("df30/retained/item", 1, 1, true, &props, b"ret-val"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("df30-ret-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("df30/retained/item", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish5_full(h, &b);
    assert!(got.retain, "retained delivery must set retain flag");
    assert_eq!(got.topic, "df30/retained/item");
    assert_eq!(got.payload, b"ret-val");
    assert_full_props(&got, 300, "retained replay");
    send(&mut sub, &build_puback5(got.packet_id)).await;

    kernel.finish().await;
}

#[tokio::test]
async fn df_30_offline_and_live_mqueue_replay_preserves_properties() {
    let kernel = spawn_kernel("df-30-queue", None).await;

    // 1) Offline queue replay after reconnect.
    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &build_connect5_durable("df30-off-sub", false, 300),
    )
    .await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("df30/offline/msg", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub)).await;
    drop(sub);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df30-off-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);
    let props = encode_full_v5_props(
        None,
        Some(1),
        Some(300),
        Some(FULL_CT),
        Some(FULL_RT),
        Some(FULL_CD),
        &full_user_props(),
    );
    send(
        &mut pub_sock,
        &build_publish5("df30/offline/msg", 1, 1, false, &props, b"queued-offline"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &build_connect5_durable("df30-off-sub", false, 300),
    )
    .await;
    assert_eq!(recv(&mut sub2).await.0, 0x20);

    let (h, b) = recv(&mut sub2).await;
    let got = decode_publish5_full(h, &b);
    assert_eq!(got.topic, "df30/offline/msg");
    assert_eq!(got.payload, b"queued-offline");
    assert_full_props(&got, 300, "offline queue replay");
    send(&mut sub2, &build_puback5(got.packet_id)).await;

    // 2) Live mqueue buffering when subscriber Receive Maximum = 1.
    let mut live_sub = dial(kernel.mqtt_port).await;
    send(&mut live_sub, &build_connect5_recvmax("df30-live-mq", 1)).await;
    assert_eq!(recv(&mut live_sub).await.0, 0x20);
    send(
        &mut live_sub,
        &subscribe_v5(1, &[("df30/livemq/msg", 1)], 0),
    )
    .await;
    assert_eq!(recv(&mut live_sub).await.0, 0x90);

    send(
        &mut pub_sock,
        &build_publish5("df30/livemq/msg", 2, 1, false, &props, b"mq-1"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);
    send(
        &mut pub_sock,
        &build_publish5("df30/livemq/msg", 3, 1, false, &props, b"mq-2"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h1, b1) = recv(&mut live_sub).await;
    let got1 = decode_publish5_full(h1, &b1);
    assert_eq!(got1.payload, b"mq-1");
    assert_full_props(&got1, 300, "live first");
    send(&mut live_sub, &build_puback5(got1.packet_id)).await;

    let (h2, b2) = recv(&mut live_sub).await;
    let got2 = decode_publish5_full(h2, &b2);
    assert_eq!(got2.payload, b"mq-2");
    assert_full_props(&got2, 300, "live mqueue drained");
    send(&mut live_sub, &build_puback5(got2.packet_id)).await;

    kernel.finish().await;
}

#[tokio::test]
async fn df_30_qos1_and_qos2_inflight_retransmit_preserves_properties() {
    let kernel = spawn_kernel("df-30-inflight", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df30-inf-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let props = encode_full_v5_props(
        None,
        Some(1),
        Some(300),
        Some(FULL_CT),
        Some(FULL_RT),
        Some(FULL_CD),
        &full_user_props(),
    );

    // Part A: QoS 1 inflight retransmission after reconnect.
    let mut sub_q1 = dial(kernel.mqtt_port).await;
    send(
        &mut sub_q1,
        &build_connect5_durable("df30-inf-q1", false, 300),
    )
    .await;
    assert_eq!(recv(&mut sub_q1).await.0, 0x20);
    send(&mut sub_q1, &subscribe_v5(1, &[("df30/inflight/q1", 1)], 0)).await;
    assert_eq!(recv(&mut sub_q1).await.0, 0x90);

    send(
        &mut pub_sock,
        &build_publish5("df30/inflight/q1", 10, 1, false, &props, b"q1-retrans"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h1, b1) = recv(&mut sub_q1).await;
    let init1 = decode_publish5_full(h1, &b1);
    assert_eq!(init1.qos, 1);
    assert_full_props(&init1, 300, "qos1 initial");
    // Disconnect without PUBACK.
    send(&mut sub_q1, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_q1)).await;
    drop(sub_q1);

    let mut sub_q1_re = dial(kernel.mqtt_port).await;
    send(
        &mut sub_q1_re,
        &build_connect5_durable("df30-inf-q1", false, 300),
    )
    .await;
    assert_eq!(recv(&mut sub_q1_re).await.0, 0x20);
    let (hr1, br1) = recv(&mut sub_q1_re).await;
    let retrans1 = decode_publish5_full(hr1, &br1);
    assert!(retrans1.dup, "QoS 1 replay must set DUP");
    assert_eq!(retrans1.packet_id, init1.packet_id);
    assert_eq!(retrans1.payload, b"q1-retrans");
    assert_full_props(&retrans1, 300, "qos1 inflight retransmit");
    send(&mut sub_q1_re, &build_puback5(retrans1.packet_id)).await;

    // Part B: QoS 2 inflight retransmission after reconnect.
    let mut sub_q2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub_q2,
        &build_connect5_durable("df30-inf-q2", false, 300),
    )
    .await;
    assert_eq!(recv(&mut sub_q2).await.0, 0x20);
    send(&mut sub_q2, &subscribe_v5(1, &[("df30/inflight/q2", 2)], 0)).await;
    assert_eq!(recv(&mut sub_q2).await.0, 0x90);

    send(
        &mut pub_sock,
        &build_publish5("df30/inflight/q2", 11, 2, false, &props, b"q2-retrans"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x50); // PUBREC
    send(&mut pub_sock, &build_pubrel5(11)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70); // PUBCOMP

    let (h2, b2) = recv(&mut sub_q2).await;
    let init2 = decode_publish5_full(h2, &b2);
    assert_eq!(init2.qos, 2);
    assert_full_props(&init2, 300, "qos2 initial");
    // Disconnect without PUBREC.
    send(&mut sub_q2, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_q2)).await;
    drop(sub_q2);

    let mut sub_q2_re = dial(kernel.mqtt_port).await;
    send(
        &mut sub_q2_re,
        &build_connect5_durable("df30-inf-q2", false, 300),
    )
    .await;
    assert_eq!(recv(&mut sub_q2_re).await.0, 0x20);
    let (hr2, br2) = recv(&mut sub_q2_re).await;
    let retrans2 = decode_publish5_full(hr2, &br2);
    assert!(retrans2.dup, "QoS 2 replay must set DUP");
    assert_eq!(retrans2.packet_id, init2.packet_id);
    assert_eq!(retrans2.payload, b"q2-retrans");
    assert_full_props(&retrans2, 300, "qos2 inflight retransmit");
    send(&mut sub_q2_re, &build_pubrec5(retrans2.packet_id)).await;
    assert_eq!(recv(&mut sub_q2_re).await.0, 0x62); // PUBREL
    send(&mut sub_q2_re, &build_pubcomp5(retrans2.packet_id)).await;

    kernel.finish().await;
}

#[tokio::test]
async fn df_30_large_properties_forwarded_intact_and_over_limit_rejected_explicitly() {
    // Part A: >16 User Properties and >1024B values (>4096B total) forwarded intact.
    let kernel = spawn_kernel("df-30-large-ok", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("df30-large-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("df30/large/ok", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df30-large-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let big_val = "v".repeat(1500);
    let big_ct = "x".repeat(1500);
    let big_cd = vec![0xABu8; 1500];
    let owned_users: Vec<(String, String)> = (0..24)
        .map(|i| (format!("k{i:02}"), format!("{i:02}-{big_val}")))
        .collect();
    let user_refs: Vec<(&str, &str)> = owned_users
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let large_props = encode_full_v5_props(
        None,
        Some(1),
        None,
        Some(&big_ct),
        Some(FULL_RT),
        Some(&big_cd),
        &user_refs,
    );
    assert!(large_props.len() > 38_000, "props exceed legacy 4096B cap");

    send(
        &mut pub_sock,
        &build_publish5("df30/large/ok", 1, 1, false, &large_props, b"big-ok"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish5_full(h, &b);
    assert_eq!(got.payload, b"big-ok");
    assert_eq!(got.payload_format, Some(1));
    assert_eq!(got.content_type.as_deref(), Some(big_ct.as_str()));
    assert_eq!(got.response_topic.as_deref(), Some(FULL_RT));
    assert_eq!(got.correlation_data.as_deref(), Some(big_cd.as_slice()));
    assert_eq!(got.user_properties, owned_users);
    send(&mut sub, &build_puback5(got.packet_id)).await;

    kernel.finish().await;

    // Part B: When properties exceed configured max_packet_size, broker rejects
    // explicitly with DISCONNECT 0x95 and never delivers a stripped message.
    let small_kernel = boot_kernel(
        "df-30-large-reject",
        None,
        "[session]\nmax_packet_size = 4096\n",
    )
    .await;

    let mut sub2 = dial(small_kernel.mqtt_port).await;
    send(&mut sub2, &connect5("df30-rej-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub2).await.0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &[("df30/large/rej", 1)], 0)).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut pub2 = dial(small_kernel.mqtt_port).await;
    send(&mut pub2, &connect5("df30-rej-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub2).await.0, 0x20);
    send(
        &mut pub2,
        &build_publish5("df30/large/rej", 1, 1, false, &large_props, b"too-big"),
    )
    .await;

    let (dh, db) = recv(&mut pub2).await;
    assert_eq!(dh, 0xE0, "oversized publish must receive DISCONNECT");
    assert_eq!(
        db.first().copied(),
        Some(0x95),
        "oversized publish DISCONNECT must carry 0x95 Packet too large"
    );

    let quiet = tokio::time::timeout(Duration::from_millis(800), read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "subscriber must never receive a silently stripped message"
    );

    small_kernel.finish().await;
}

#[tokio::test]
async fn df_30_explicit_zero_message_expiry_encodes_on_wire() {
    let kernel = spawn_kernel("df-30-zero-exp", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("df30-zexp-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("df30/expiry/zero", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df30-zexp-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let props = encode_full_v5_props(
        None,
        None,
        Some(0),
        Some("text/plain"),
        None,
        None,
        &[("zero", "exp")],
    );
    send(
        &mut pub_sock,
        &build_publish5("df30/expiry/zero", 0, 0, false, &props, b"ephemeral"),
    )
    .await;

    let (h, b) = recv(&mut sub).await;
    let got = decode_publish5_full(h, &b);
    assert_eq!(got.payload, b"ephemeral");
    assert_eq!(
        got.message_expiry,
        Some(0),
        "Some(0) must be encoded on wire"
    );
    assert!(
        got.raw_props
            .windows(5)
            .any(|w| w == [0x02, 0x00, 0x00, 0x00, 0x00]),
        "raw properties must contain 0x02 0x00 0x00 0x00 0x00, got {:02x?}",
        got.raw_props
    );
    assert_eq!(got.content_type.as_deref(), Some("text/plain"));
    assert_eq!(
        got.user_properties,
        vec![("zero".to_string(), "exp".to_string())]
    );

    kernel.finish().await;
}
