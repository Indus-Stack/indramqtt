//! End-to-end socket conformance tests for DF-34 wire codec strictness,
//! reason code validation, and connection framing across MQTT 3.1 / 3.1.1 / 5.0.

use std::time::Duration;

use super::support::*;

/// Non-minimal (overlong) Variable Byte Integers are rejected ([MQTT-1.5.5-1]).
/// On v5 the broker sends DISCONNECT 0x81 and closes; on v3.1.1 it closes without reply.
#[tokio::test]
async fn df_34_overlong_varint_rejected_on_v5_and_v311() {
    let kernel = spawn_kernel("df34-overlong-vi", None).await;

    // v5: overlong remaining length [0x80, 0x00] on PINGREQ -> DISCONNECT 0x81.
    let mut s5 = dial(kernel.mqtt_port).await;
    send(&mut s5, &connect5("df34-vi-v5", true, 60, 0)).await;
    let (h, b) = recv(&mut s5).await;
    assert_eq!(h, 0x20);
    assert_eq!(parse_connack5(&b).1, 0);
    send(&mut s5, &[0xC0, 0x80, 0x00]).await;
    let (dh, db) = recv(&mut s5).await;
    assert_eq!(dh, 0xE0, "v5 overlong varint triggers DISCONNECT");
    assert_eq!(db, vec![0x81], "v5 overlong varint reason code is 0x81");
    assert!(
        matches!(
            tokio::time::timeout(STEP, read_mqtt_packet(&mut s5)).await,
            Ok(Err(_))
        ),
        "v5 socket closes after DISCONNECT 0x81"
    );

    // v3.1.1: overlong remaining length [0x80, 0x00] on PINGREQ -> closes without PINGRESP.
    let mut s4 = dial(kernel.mqtt_port).await;
    send(&mut s4, &connect311("df34-vi-v4", true, 60)).await;
    let (h, b) = recv(&mut s4).await;
    assert_eq!(h, 0x20);
    assert_eq!(parse_connack311(&b).1, 0);
    send(&mut s4, &[0xC0, 0x80, 0x00]).await;
    assert!(
        matches!(
            tokio::time::timeout(STEP, read_mqtt_packet(&mut s4)).await,
            Ok(Err(_))
        ),
        "v3.1.1 socket closes without reply on overlong varint"
    );

    kernel.finish().await;
}

/// Unsupported protocol levels return CONNACK 0x01 and close ([MQTT-3.1.2-2]).
#[tokio::test]
async fn df_34_unsupported_protocol_level_returns_connack_0x01() {
    let kernel = spawn_kernel("df34-bad-level", None).await;

    let cases: [(&str, &[u8], u8); 3] = [
        ("mqtt-level-6", b"MQTT", 6),
        ("mqtt-level-3", b"MQTT", 3),
        ("mqisdp-level-4", b"MQIsdp", 4),
    ];

    for (label, proto_name, level) in cases {
        let mut sock = dial(kernel.mqtt_port).await;
        let mut rest = Vec::new();
        rest.extend_from_slice(&(proto_name.len() as u16).to_be_bytes());
        rest.extend_from_slice(proto_name);
        rest.push(level);
        rest.push(0x02);
        rest.extend_from_slice(&60u16.to_be_bytes());
        rest.extend_from_slice(&mqtt_str(label));
        let mut pkt = vec![0x10];
        pkt.extend_from_slice(&rl(rest.len()));
        pkt.extend_from_slice(&rest);

        send(&mut sock, &pkt).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0x20, "{label}: broker sends CONNACK");
        assert_eq!(
            body,
            vec![0x00, 0x01],
            "{label}: CONNACK return code must be 0x01"
        );
        assert!(
            matches!(
                tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await,
                Ok(Err(_))
            ),
            "{label}: socket closes after CONNACK 0x01"
        );
    }

    kernel.finish().await;
}

/// PINGREQ with non-zero Remaining Length closes the connection without PINGRESP ([MQTT-3.12.4-1]).
#[tokio::test]
async fn df_34_pingreq_with_body_rejected_on_v311_and_v5() {
    let kernel = spawn_kernel("df34-ping-body", None).await;

    // v3.1.1: closes without PINGRESP.
    let mut s4 = dial(kernel.mqtt_port).await;
    send(&mut s4, &connect311("df34-ping-v4", true, 60)).await;
    assert_eq!(recv(&mut s4).await.0, 0x20);
    send(&mut s4, &[0xC0, 0x01, 0x00]).await;
    assert!(
        matches!(
            tokio::time::timeout(STEP, read_mqtt_packet(&mut s4)).await,
            Ok(Err(_))
        ),
        "v3.1.1 PINGREQ with body closes socket without PINGRESP"
    );

    // v5: sends DISCONNECT 0x81 and closes without PINGRESP.
    let mut s5 = dial(kernel.mqtt_port).await;
    send(&mut s5, &connect5("df34-ping-v5", true, 60, 0)).await;
    assert_eq!(recv(&mut s5).await.0, 0x20);
    send(&mut s5, &[0xC0, 0x02, 0xAA, 0xBB]).await;
    let (dh, db) = recv(&mut s5).await;
    assert_eq!(dh, 0xE0, "v5 PINGREQ with body triggers DISCONNECT");
    assert_eq!(db, vec![0x81], "v5 PINGREQ with body reason code is 0x81");
    assert!(
        matches!(
            tokio::time::timeout(STEP, read_mqtt_packet(&mut s5)).await,
            Ok(Err(_))
        ),
        "v5 socket closes after DISCONNECT 0x81"
    );

    kernel.finish().await;
}

/// Keep Alive timer resets only on a complete Control Packet, not on trickled raw bytes
/// ([MQTT-3.1.2-24], [MQTT-3.1.2-22]).
#[tokio::test]
async fn df_34_keepalive_expires_despite_trickled_incomplete_bytes() {
    let kernel = spawn_kernel("df34-ka-trickle", None).await;

    // Connect with keepalive = 1s (1.5x deadline = 1500ms).
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("df34-ka-trickle-cli", true, 1)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body).1, 0);

    // Start a QoS 0 PUBLISH fixed header promising 100 bytes, then trickle 1 byte every 350ms.
    // Total elapsed exceeds 1.5s without completing a Control Packet.
    send(&mut sock, &[0x30, 100]).await;
    let mut disconnected = false;
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_millis(350)).await;
        let _ = tokio::io::AsyncWriteExt::write_all(&mut sock, b"a").await;
        if let Ok(Err(_)) =
            tokio::time::timeout(Duration::from_millis(50), read_mqtt_packet(&mut sock)).await
        {
            disconnected = true;
            break;
        }
    }
    assert!(
        disconnected,
        "keepalive must expire when only incomplete packet bytes trickle in"
    );

    // Control check: a complete PINGREQ resets Keep Alive and keeps the socket open past 1.5s.
    let mut alive = dial(kernel.mqtt_port).await;
    send(&mut alive, &connect311("df34-ka-alive-cli", true, 1)).await;
    assert_eq!(recv(&mut alive).await.0, 0x20);
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(800)).await;
        send(&mut alive, &[0xC0, 0x00]).await;
        let (ph, pb) = recv(&mut alive).await;
        assert_eq!(
            (ph, pb),
            (0xD0, Vec::new()),
            "complete PINGREQ keeps socket alive"
        );
    }

    kernel.finish().await;
}

/// Sending AUTH (0xF0) before CONNECT closes the socket without CONNACK ([MQTT-3.1.0-1]).
#[tokio::test]
async fn df_34_pre_connect_auth_closes_without_connack() {
    let kernel = spawn_kernel("df34-pre-auth", None).await;

    for raw in [&[0xF0u8, 0x00][..], &[0xF0, 0x02, 0x18, 0x00][..]] {
        let mut sock = dial(kernel.mqtt_port).await;
        send(&mut sock, raw).await;
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "pre-CONNECT AUTH {raw:?} must close socket without CONNACK"
        );
    }

    kernel.finish().await;
}

/// Invalid inbound ACK reason codes, duplicate ACK Reason String, and invalid AUTH reason codes
/// trigger DISCONNECT 0x82 and close the socket ([MQTT-3.4.2-1..3.7.2-1], [MQTT-3.15.2-1]).
#[tokio::test]
async fn df_34_invalid_ack_and_auth_reason_codes_and_dup_ack_reason_string_disconnect_0x82() {
    let kernel = spawn_kernel("df34-ack-auth-rc", None).await;

    let cases: [(&str, &[u8]); 6] = [
        ("puback-bad-rc", &[0x40, 0x03, 0x00, 0x01, 0x92]),
        ("pubrec-bad-rc", &[0x50, 0x03, 0x00, 0x01, 0x82]),
        ("pubrel-bad-rc", &[0x62, 0x03, 0x00, 0x01, 0x10]),
        ("pubcomp-bad-rc", &[0x70, 0x03, 0x00, 0x01, 0x10]),
        (
            "puback-dup-rs",
            &[
                0x40, 12, 0x00, 0x01, 0x00, 8, 0x1F, 0, 1, b'a', 0x1F, 0, 1, b'b',
            ],
        ),
        ("auth-bad-rc", &[0xF0, 0x02, 0x80, 0x00]),
    ];

    for (label, pkt) in cases {
        let mut sock = dial(kernel.mqtt_port).await;
        send(&mut sock, &connect5(label, true, 60, 0)).await;
        let (h, b) = recv(&mut sock).await;
        assert_eq!(h, 0x20);
        assert_eq!(parse_connack5(&b).1, 0);

        send(&mut sock, pkt).await;
        let (dh, db) = recv(&mut sock).await;
        assert_eq!(dh, 0xE0, "{label}: broker sends DISCONNECT");
        assert_eq!(db, vec![0x82], "{label}: DISCONNECT reason code is 0x82");
        assert!(
            matches!(
                tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await,
                Ok(Err(_))
            ),
            "{label}: socket closes after DISCONNECT 0x82"
        );
    }

    kernel.finish().await;
}

/// Client DISCONNECT with Server Reference (0x1C) returns 0x82 while malformed DISCONNECT
/// returns 0x81 ([MQTT-3.14.2-2], section 3.14.2.2.5).
#[tokio::test]
async fn df_34_disconnect_server_reference_0x82_and_malformed_0x81() {
    let kernel = spawn_kernel("df34-disc-check", None).await;

    // Client DISCONNECT carrying Server Reference (0x1C) -> DISCONNECT 0x82.
    let mut s_ref = dial(kernel.mqtt_port).await;
    send(&mut s_ref, &connect5("df34-disc-sref", true, 60, 0)).await;
    assert_eq!(recv(&mut s_ref).await.0, 0x20);
    let pkt_sref = [0xE0, 7, 0x00, 5, 0x1C, 0, 2, b's', b'1'];
    send(&mut s_ref, &pkt_sref).await;
    let (dh, db) = recv(&mut s_ref).await;
    assert_eq!(dh, 0xE0, "client Server Reference triggers DISCONNECT");
    assert_eq!(
        db,
        vec![0x82],
        "client Server Reference reason code is 0x82"
    );
    assert!(
        matches!(
            tokio::time::timeout(STEP, read_mqtt_packet(&mut s_ref)).await,
            Ok(Err(_))
        ),
        "socket closes after DISCONNECT 0x82"
    );

    // Malformed DISCONNECT (truncated Session Expiry Interval) -> DISCONNECT 0x81.
    let mut s_mal = dial(kernel.mqtt_port).await;
    send(&mut s_mal, &connect5("df34-disc-mal", true, 60, 0)).await;
    assert_eq!(recv(&mut s_mal).await.0, 0x20);
    let pkt_mal = [0xE0, 0x06, 0x00, 0x04, 0x11, 0x00, 0x00, 0x01];
    send(&mut s_mal, &pkt_mal).await;
    let (dh, db) = recv(&mut s_mal).await;
    assert_eq!(dh, 0xE0, "malformed DISCONNECT triggers DISCONNECT");
    assert_eq!(db, vec![0x81], "malformed DISCONNECT reason code is 0x81");
    assert!(
        matches!(
            tokio::time::timeout(STEP, read_mqtt_packet(&mut s_mal)).await,
            Ok(Err(_))
        ),
        "socket closes after DISCONNECT 0x81"
    );

    kernel.finish().await;
}
