//! Conformance tests for operations, multi-tenancy and delayed messages (part 32).
//!
//! Proves that the broker supports multi-tenant client presence tracking,
//! session limit quota enforcement, session reconnection takeover within quota,
//! persistent session resumption under the same tenant namespace,
//! delayed message delivery deferral, and delivery timing precision
//! over real TCP sockets and management endpoints.

use super::support::*;
use std::time::Duration;

/// Builds an MQTT 3.1.1 CONNECT packet with username credentials.
fn connect311_user(client_id: &str, clean: bool, keepalive: u16, username: &str) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    let mut flags = if clean { 0x02 } else { 0x00 };
    flags |= 0x80;
    rest.push(flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Client connect and disconnect events track client presence within the tenant namespace.
/// When the broker fails to track connected client presence per tenant namespace,
/// `assert_eq!(a_rows.len(), 1, "tenant a tracks connected client presence")` is the assertion that fails.
#[tokio::test]
async fn ta_032_connect_disconnect_tracks_tenant_presence() {
    let kernel = boot_kernel(
        "ta-032-conn-disc",
        None,
        "[[tenants.rules]]\nlistener = \"*\"\nattribute = \"tenant\"\nexpression = \"${username}\"\n",
    )
    .await;

    let mut cli_a = dial(kernel.mqtt_port).await;
    send(
        &mut cli_a,
        &connect311_user("ta32-conn-disc-c1", true, 60, "ta32-ns-a"),
    )
    .await;
    let (h_a, b_a) = recv(&mut cli_a).await;
    assert_eq!(h_a, 0x20);
    assert_eq!(parse_connack311(&b_a), (false, 0));

    let mut cli_b = dial(kernel.mqtt_port).await;
    send(
        &mut cli_b,
        &connect311_user("ta32-conn-disc-c1", true, 60, "ta32-ns-b"),
    )
    .await;
    let (h_b, b_b) = recv(&mut cli_b).await;
    assert_eq!(h_b, 0x20);
    assert_eq!(parse_connack311(&b_b), (false, 0));

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res_a = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/clients?tenant=ta32-ns-a"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("list tenant a clients in time")
    .expect("list tenant a send");
    assert_eq!(res_a.status(), reqwest::StatusCode::OK);
    let json_a: serde_json::Value = res_a.json().await.expect("json parse");
    let a_rows = json_a["data"].as_array().expect("data array");
    assert_eq!(a_rows.len(), 1, "tenant a tracks connected client presence");
    assert_eq!(a_rows[0]["clientid"], "ta32-conn-disc-c1");

    let res_b = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/clients?tenant=ta32-ns-b"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("list tenant b clients in time")
    .expect("list tenant b send");
    assert_eq!(res_b.status(), reqwest::StatusCode::OK);
    let json_b: serde_json::Value = res_b.json().await.expect("json parse");
    let b_rows = json_b["data"].as_array().expect("data array");
    assert_eq!(b_rows.len(), 1, "tenant b tracks connected client presence");
    assert_eq!(b_rows[0]["clientid"], "ta32-conn-disc-c1");

    let res_unk = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/clients?tenant=ta32-unknown"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("list unknown tenant in time")
    .expect("list unknown send");
    assert_eq!(res_unk.status(), reqwest::StatusCode::OK);
    let json_unk: serde_json::Value = res_unk.json().await.expect("json parse");
    let unk_rows = json_unk["data"].as_array().expect("data array");
    assert_eq!(
        unk_rows.len(),
        0,
        "unknown tenant namespace contains no clients"
    );

    send(&mut cli_a, &[0xE0, 0x00]).await;
    drop(cli_a);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let res_a_after = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/clients?tenant=ta32-ns-a"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("list tenant a after disconnect in time")
    .expect("list tenant a after disconnect send");
    let json_a_after: serde_json::Value = res_a_after.json().await.expect("json parse");
    let a_rows_after = json_a_after["data"].as_array().expect("data array");
    assert_eq!(
        a_rows_after.len(),
        0,
        "disconnected clean start client is removed from presence list"
    );

    let res_b_after = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/clients?tenant=ta32-ns-b"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("list tenant b after disconnect in time")
    .expect("list tenant b after disconnect send");
    let json_b_after: serde_json::Value = res_b_after.json().await.expect("json parse");
    let b_rows_after = json_b_after["data"].as_array().expect("data array");
    assert_eq!(
        b_rows_after.len(),
        1,
        "tenant b client remains tracked as connected"
    );

    send(&mut cli_b, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Active sessions reaching the maximum tenant session limit reject new connections for that tenant.
/// When the broker permits connections beyond the tenant session quota,
/// `assert_ne!(b_lim2[1], 0, "new connection exceeding tenant session limit is refused")` is the assertion that fails.
#[tokio::test]
async fn ta_032_session_limit_exceeded_refuses_connection() {
    let kernel = boot_kernel(
        "ta-032-lim-exceeded",
        None,
        "[[tenants.rules]]\nlistener = \"*\"\nattribute = \"tenant\"\nexpression = \"${username}\"\n\n[quotas]\nmax_sessions_per_tenant = 1\n",
    )
    .await;

    let mut cli1 = dial(kernel.mqtt_port).await;
    send(
        &mut cli1,
        &connect311_user("ta32-lim-c1", true, 60, "ta32-tenant-lim"),
    )
    .await;
    let (h1, b1) = recv(&mut cli1).await;
    assert_eq!(h1, 0x20);
    assert_eq!(
        parse_connack311(&b1),
        (false, 0),
        "first connection within quota is accepted"
    );

    let mut cli2 = dial(kernel.mqtt_port).await;
    send(
        &mut cli2,
        &connect311_user("ta32-lim-c2", true, 60, "ta32-tenant-lim"),
    )
    .await;
    let (h2, b_lim2) = recv(&mut cli2).await;
    assert_eq!(h2, 0x20);
    assert_ne!(
        b_lim2[1], 0,
        "new connection exceeding tenant session limit is refused"
    );

    let mut cli3 = dial(kernel.mqtt_port).await;
    send(
        &mut cli3,
        &connect311_user("ta32-lim-c3", true, 60, "ta32-tenant-other"),
    )
    .await;
    let (h3, b3) = recv(&mut cli3).await;
    assert_eq!(h3, 0x20);
    assert_eq!(
        parse_connack311(&b3),
        (false, 0),
        "connection in a different tenant is accepted within its quota"
    );

    send(&mut cli1, &[0xE0, 0x00]).await;
    send(&mut cli3, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client reconnecting to its session in the same tenant takes over without exceeding session quota.
/// When the broker refuses session takeover by counting it toward the session quota,
/// `assert_eq!(b2[1], 0, "reconnecting client takes over session in same tenant without exceeding quota")` is the assertion that fails.
#[tokio::test]
async fn ta_032_session_reconnect_takeover_within_quota() {
    let kernel = boot_kernel(
        "ta-032-reconnect",
        None,
        "[[tenants.rules]]\nlistener = \"*\"\nattribute = \"tenant\"\nexpression = \"${username}\"\n\n[quotas]\nmax_sessions_per_tenant = 1\n",
    )
    .await;

    let mut cli1 = dial(kernel.mqtt_port).await;
    send(
        &mut cli1,
        &connect311_user("ta32-rec-c1", false, 60, "ta32-tenant-rec"),
    )
    .await;
    let (h1, b1) = recv(&mut cli1).await;
    assert_eq!(h1, 0x20);
    assert_eq!(
        parse_connack311(&b1),
        (false, 0),
        "initial connection is accepted"
    );

    let mut cli2 = dial(kernel.mqtt_port).await;
    send(
        &mut cli2,
        &connect311_user("ta32-rec-c1", false, 60, "ta32-tenant-rec"),
    )
    .await;
    let (h2, b2) = recv(&mut cli2).await;
    assert_eq!(h2, 0x20);
    assert_eq!(
        b2[1], 0,
        "reconnecting client takes over session in same tenant without exceeding quota"
    );

    let term = tokio::time::timeout(STEP, read_mqtt_packet(&mut cli1)).await;
    assert!(
        matches!(term, Ok(Err(_))),
        "original connection is closed upon takeover"
    );

    send(&mut cli2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// When a persistent session reconnects with clean_start false under the same tenant namespace, the session resumes.
/// When the broker fails to preserve persistent session state upon reconnect under the same tenant,
/// `assert!(b_res[0] & 0x01 != 0, "resumed persistent session reports session present flag true")` is the assertion that fails.
#[tokio::test]
async fn ta_032_session_resume_same_namespace_replays_offline() {
    let kernel = boot_kernel(
        "ta-032-resume-same",
        None,
        "[[tenants.rules]]\nlistener = \"*\"\nattribute = \"tenant\"\nexpression = \"${username}\"\n",
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect311_user("ta32-res-c1", false, 60, "ta32-tenant-res"),
    )
    .await;
    let (h0, b0) = recv(&mut sub).await;
    assert_eq!(h0, 0x20);
    assert_eq!(parse_connack311(&b0), (false, 0));

    send(&mut sub, &subscribe(1, &[("ta32/resumed/topic", 1)])).await;
    let (h_sub, b_sub) = recv(&mut sub).await;
    assert_eq!(h_sub, 0x90);
    assert_eq!(b_sub, vec![0x00, 0x01, 0x01]);

    send(&mut sub, &[0xE0, 0x00]).await;
    drop(sub);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut publ = dial(kernel.mqtt_port).await;
    send(
        &mut publ,
        &connect311_user("ta32-res-pub", true, 60, "ta32-tenant-res"),
    )
    .await;
    let (h_pub, b_pub) = recv(&mut publ).await;
    assert_eq!(h_pub, 0x20);
    assert_eq!(parse_connack311(&b_pub), (false, 0));

    send(
        &mut publ,
        &publish311("ta32/resumed/topic", 1, 1, false, b"offline-queued-payload"),
    )
    .await;
    let (h_ack, b_ack) = recv(&mut publ).await;
    assert_eq!(h_ack, 0x40);
    assert_eq!(b_ack, vec![0x00, 0x01]);
    send(&mut publ, &[0xE0, 0x00]).await;
    drop(publ);

    let mut sub_resumed = dial(kernel.mqtt_port).await;
    send(
        &mut sub_resumed,
        &connect311_user("ta32-res-c1", false, 60, "ta32-tenant-res"),
    )
    .await;
    let (h_res, b_res) = recv(&mut sub_resumed).await;
    assert_eq!(h_res, 0x20);
    assert!(
        b_res[0] & 0x01 != 0,
        "resumed persistent session reports session present flag true"
    );
    assert_eq!(b_res[1], 0x00, "resumed session connection accepted");

    let (p_head, p_body) = recv(&mut sub_resumed).await;
    assert_eq!(p_head & 0xF0, 0x30, "downlink is PUBLISH");
    let topic_len = u16::from_be_bytes([p_body[0], p_body[1]]) as usize;
    assert_eq!(&p_body[2..2 + topic_len], b"ta32/resumed/topic");
    let payload_offset = 2 + topic_len + 2;
    assert_eq!(
        &p_body[payload_offset..],
        b"offline-queued-payload",
        "queued message delivered to resumed session"
    );

    let pkt_id = u16::from_be_bytes([p_body[2 + topic_len], p_body[2 + topic_len + 1]]);
    send(&mut sub_resumed, &ack(0x40, pkt_id)).await;
    send(&mut sub_resumed, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// When a client publishes to a delay interval prefix, the broker defers delivery until the interval passes.
/// When the broker delivers a delayed publish before the timer expires or fails to defer delivery,
/// `assert_eq!(&p_body[2 + topic_len..], b"delayed-data-1", "delayed message delivers after delay interval")` is the assertion that fails.
#[tokio::test]
async fn ta_032_delayed_message_defers_delivery() {
    let kernel = spawn_kernel("ta-032-del-msg", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta32-sub-del", true, 60)).await;
    let (h_sub, b_sub) = recv(&mut sub_sock).await;
    assert_eq!(h_sub, 0x20);
    assert_eq!(parse_connack311(&b_sub), (false, 0));

    send(&mut sub_sock, &subscribe(1, &[("ta32/delayed/target", 0)])).await;
    let (h_sack, b_sack) = recv(&mut sub_sock).await;
    assert_eq!(h_sack, 0x90);
    assert_eq!(b_sack, vec![0x00, 0x01, 0x00]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta32-pub-del", true, 60)).await;
    let (h_pub, b_pub) = recv(&mut pub_sock).await;
    assert_eq!(h_pub, 0x20);
    assert_eq!(parse_connack311(&b_pub), (false, 0));

    send(
        &mut pub_sock,
        &publish311(
            "$delayed/1/ta32/delayed/target",
            1,
            1,
            false,
            b"delayed-data-1",
        ),
    )
    .await;
    let (h_ack, b_ack) = recv(&mut pub_sock).await;
    assert_eq!(h_ack, 0x40);
    assert_eq!(b_ack, vec![0x00, 0x01]);

    let early =
        tokio::time::timeout(Duration::from_millis(400), read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        early.is_err(),
        "delayed message must not arrive before delay interval"
    );

    let (p_head, p_body) = recv(&mut sub_sock).await;
    assert_eq!(p_head & 0xF0, 0x30, "downlink is PUBLISH");
    let topic_len = u16::from_be_bytes([p_body[0], p_body[1]]) as usize;
    assert_eq!(&p_body[2..2 + topic_len], b"ta32/delayed/target");
    assert_eq!(
        &p_body[2 + topic_len..],
        b"delayed-data-1",
        "delayed message delivers after delay interval"
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Messages published with a delay interval deliver within the configured time tolerance after timer expiration.
/// When the broker delivers a delayed publish before the minimum delay has elapsed,
/// `assert!(elapsed >= Duration::from_millis(900), "delivery honors minimum delay (elapsed: {:?})", elapsed)` is the assertion that fails.
#[tokio::test]
async fn ta_032_delayed_precision_delivers_within_tolerance() {
    let kernel = spawn_kernel("ta-032-del-prec", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta32-sub-prec", true, 60)).await;
    let (h_sub, b_sub) = recv(&mut sub_sock).await;
    assert_eq!(h_sub, 0x20);
    assert_eq!(parse_connack311(&b_sub), (false, 0));

    send(&mut sub_sock, &subscribe(1, &[("ta32/prec/target", 0)])).await;
    let (h_sack, b_sack) = recv(&mut sub_sock).await;
    assert_eq!(h_sack, 0x90);
    assert_eq!(b_sack, vec![0x00, 0x01, 0x00]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta32-pub-prec", true, 60)).await;
    let (h_pub, b_pub) = recv(&mut pub_sock).await;
    assert_eq!(h_pub, 0x20);
    assert_eq!(parse_connack311(&b_pub), (false, 0));

    let start = std::time::Instant::now();
    send(
        &mut pub_sock,
        &publish311(
            "$delayed/1/ta32/prec/target",
            1,
            1,
            false,
            b"prec-payload-1",
        ),
    )
    .await;
    let (h_ack, b_ack) = recv(&mut pub_sock).await;
    assert_eq!(h_ack, 0x40);
    assert_eq!(b_ack, vec![0x00, 0x01]);

    let (p_head, p_body) = recv(&mut sub_sock).await;
    let elapsed = start.elapsed();
    assert_eq!(p_head & 0xF0, 0x30, "downlink is PUBLISH");
    let topic_len = u16::from_be_bytes([p_body[0], p_body[1]]) as usize;
    assert_eq!(&p_body[2..2 + topic_len], b"ta32/prec/target");
    assert_eq!(&p_body[2 + topic_len..], b"prec-payload-1");
    assert!(
        elapsed >= Duration::from_millis(900),
        "delivery honors minimum delay (elapsed: {:?})",
        elapsed
    );
    assert!(
        elapsed <= Duration::from_millis(4500),
        "delivery arrives within precision tolerance (elapsed: {:?})",
        elapsed
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
