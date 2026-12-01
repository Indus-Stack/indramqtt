use super::support::*;

/// An oversize MQTT 5 minimum PUBLISH exceeds the session packet cap.
/// The broker replies with DISCONNECT reason code 0x95 before closing.
#[tokio::test]
async fn ta_045_oversize_publish_5_minimum_closes() {
    let kernel = spawn_kernel("ta045-op5m", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta045-op5m-c", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    let mut packet = vec![0x32];
    packet.extend_from_slice(&rl(1_048_577));
    send(&mut sock, &packet).await;

    let (head, body) = match tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await {
        Ok(packet) => packet.expect("refusal packet reads"),
        Err(_) => panic!("oversize MQTT 5 minimum PUBLISH: no DISCONNECT arrived in time"),
    };
    assert_eq!(head, 0xE0, "MQTT 5 oversize PUBLISH receives DISCONNECT");
    assert_eq!(body, vec![0x95], "reason code is 0x95");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT"
    );
    kernel.finish().await;
}

/// An oversize MQTT 3.1.1 PUBLISH exceeds the session packet cap.
/// The broker terminates the connection and closes the socket with no DISCONNECT.
#[tokio::test]
async fn ta_045_oversize_publish_311_closes() {
    let kernel = spawn_kernel("ta045-op311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta045-op311-c", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(1_048_577));
    packet.extend_from_slice(&[0x00, 0x05, b't', b'o', b'p', b'i', b'c']);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "oversize 3.1.1 PUBLISH closes socket"
    );
    kernel.finish().await;
}

/// An oversize MQTT 3.1 PUBLISH exceeds the session packet cap.
/// The broker terminates the connection and closes the socket with no DISCONNECT.
#[tokio::test]
async fn ta_045_oversize_publish_31_closes() {
    let kernel = spawn_kernel("ta045-op31", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect31("ta045-op31-c", 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(1_048_577));
    packet.extend_from_slice(&[0x00, 0x05, b't', b'o', b'p', b'i', b'c']);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "oversize 3.1 PUBLISH closes socket"
    );
    kernel.finish().await;
}

/// An oversize MQTT 5 PUBLISH exceeds the session packet cap.
/// The broker replies with DISCONNECT reason code 0x95 before closing.
#[tokio::test]
async fn ta_045_oversize_publish_5_closes() {
    let kernel = spawn_kernel("ta045-op5", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta045-op5-c", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(1_048_577));
    packet.extend_from_slice(&[0x00, 0x05, b't', b'o', b'p', b'i', b'c', 0x00]);
    send(&mut sock, &packet).await;

    let (head, body) = match tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await {
        Ok(packet) => packet.expect("refusal packet reads"),
        Err(_) => panic!("oversize MQTT 5 PUBLISH: no DISCONNECT arrived in time"),
    };
    assert_eq!(head, 0xE0, "oversize MQTT 5 PUBLISH receives DISCONNECT");
    assert_eq!(body, vec![0x95], "reason code is 0x95");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT"
    );
    kernel.finish().await;
}

/// A client that sends a PINGRESP is rejected.
/// The broker treats it as an unsupported packet type and closes the socket.
#[tokio::test]
async fn ta_045_client_sent_pingresp_closes() {
    let kernel = spawn_kernel("ta045-pingresp", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta045-pingresp-c", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0xD0, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "client-sent PINGRESP closes socket"
    );
    kernel.finish().await;
}

/// A client that sends a packet with reserved packet type 15 is rejected.
/// The broker rejects the fixed header and closes the connection.
#[tokio::test]
async fn ta_045_reserved_fifteen_closes() {
    let kernel = spawn_kernel("ta045-res15", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta045-res15-c", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0xF0, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "reserved packet type 15 closes socket"
    );
    kernel.finish().await;
}

/// A client that sends a packet with reserved packet type 0 is rejected.
/// The broker rejects the fixed header and closes the connection.
#[tokio::test]
async fn ta_045_reserved_zero_closes() {
    let kernel = spawn_kernel("ta045-res0", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta045-res0-c", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x00, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "reserved packet type 0 closes socket"
    );
    kernel.finish().await;
}

/// A client that sends a SUBACK is rejected.
/// The broker treats it as an unsupported packet type and closes the connection.
#[tokio::test]
async fn ta_045_client_sent_suback_closes() {
    let kernel = spawn_kernel("ta045-suback", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta045-suback-c", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x90, 0x03, 0x00, 0x01, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "client-sent SUBACK closes socket"
    );
    kernel.finish().await;
}

/// A client that sends an UNSUBACK is rejected.
/// The broker treats it as an unsupported packet type and closes the connection.
#[tokio::test]
async fn ta_045_client_sent_unsuback_closes() {
    let kernel = spawn_kernel("ta045-unsuback", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta045-unsuback-c", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0xB0, 0x02, 0x00, 0x01]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "client-sent UNSUBACK closes socket"
    );
    kernel.finish().await;
}
