use super::support::*;

/// Read buffer size for socket-close checks.
/// Captures any unexpected trailing bytes on closed sockets.
const CLOSE_READ_BUF_BYTES: usize = 64;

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

/// An oversize MQTT 3.1.1 CONNECT exceeds the 64 KB connect cap and
/// the socket closes with no CONNACK.
#[tokio::test]
async fn ta_044_oversize_connect_311_closes() {
    let kernel = spawn_kernel("ta044-oc311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(65547));
    packet.extend_from_slice(b"\x00\x04MQTT\x04\x02\x00\x3c");
    packet.extend_from_slice(&65535u16.to_be_bytes());
    packet.extend_from_slice(&vec![b'A'; 65535]);
    send(&mut sock, &packet).await;

    assert_socket_closed(&mut sock, "oversize 3.1.1 CONNECT closes").await;
    kernel.finish().await;
}

/// An oversize MQTT 5 CONNECT exceeds the 64 KB connect cap and the
/// broker replies with DISCONNECT 0x95 before closing.
#[tokio::test]
async fn ta_044_oversize_connect_5_closes() {
    let kernel = spawn_kernel("ta044-oc5", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(65547));
    packet.extend_from_slice(b"\x00\x04MQTT\x05\x02\x00\x3c");
    packet.extend_from_slice(&65535u16.to_be_bytes());
    packet.extend_from_slice(&vec![b'A'; 65535]);
    send(&mut sock, &packet).await;

    let refused = match tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await {
        Ok(packet) => packet.expect("refusal reads"),
        Err(_) => panic!("oversize MQTT 5 CONNECT: no CONNACK arrived in time"),
    };
    assert_eq!(
        refused.0, 0x20,
        "oversize MQTT 5 CONNECT gets CONNACK, never DISCONNECT"
    );
    assert_eq!(refused.1, vec![0x00, 0x95, 0x00], "CONNACK reason is 0x95");
    assert_socket_closed(&mut sock, "socket closes after CONNACK 0x95").await;
    kernel.finish().await;
}

/// A client that sends a CONNACK (a server-only packet) is treated as
/// an unsupported packet type and the connection closes.
#[tokio::test]
async fn ta_044_client_sent_connack_closes() {
    let kernel = spawn_kernel("ta044-csc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta044-csc-client", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x20, 0x02, 0x00, 0x00]).await;

    assert_socket_closed(&mut sock, "client-sent CONNACK closes").await;
    kernel.finish().await;
}

/// An oversize MQTT 3.1 PUBLISH exceeds the session packet cap and the
/// socket closes with no DISCONNECT.
#[tokio::test]
async fn ta_044_oversize_publish_31_closes() {
    let kernel = spawn_kernel("ta044-op31", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect31("ta044-op31-client", 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    let mut packet = vec![0x32];
    packet.extend_from_slice(&rl(1_048_577));
    send(&mut sock, &packet).await;

    assert_socket_closed(&mut sock, "oversize 3.1 PUBLISH closes").await;
    kernel.finish().await;
}

/// An oversize MQTT 3.1.1 PUBLISH exceeds the session packet cap and
/// the socket closes with no DISCONNECT.
#[tokio::test]
async fn ta_044_oversize_publish_311_closes() {
    let kernel = spawn_kernel("ta044-op311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta044-op311-client", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    let mut packet = vec![0x32];
    packet.extend_from_slice(&rl(1_048_577));
    send(&mut sock, &packet).await;

    assert_socket_closed(&mut sock, "oversize 3.1.1 PUBLISH closes").await;
    kernel.finish().await;
}

/// A fresh QoS 1 delivery clears the DUP flag. The subscriber receives
/// DUP=0 even when the publisher sent DUP=1.
/// When the broker forwards DUP=1 on a first delivery,
/// `assert_eq!(p.dup, false)` is the assertion that fails.
#[tokio::test]
async fn ta_044_dup_cleared_on_fresh_delivery() {
    let kernel = spawn_kernel("ta044-dcp", None).await;
    let topic = "ta044/dup/topic";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta044-dcp-sub", true, 60)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta044-dcp-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);

    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&7u16.to_be_bytes());
    rest.extend_from_slice(b"ta044-dup-payload");
    let mut packet = vec![0x3a];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut pub_sock, &packet).await;

    let (phead, pbody) = recv(&mut sub).await;
    let p = parse_publish(phead, &pbody);
    assert_eq!(p.topic, topic, "delivered topic matches");
    assert_eq!(p.payload, b"ta044-dup-payload", "delivered payload matches");
    assert!(!p.dup, "fresh delivery clears DUP");

    let (ack, _) = recv(&mut pub_sock).await;
    assert_eq!(ack, 0x40, "publisher receives PUBACK");

    kernel.finish().await;
}

/// An empty retained PUBLISH removes the retained state. A late
/// subscriber receives SUBACK but no retained message.
/// When the broker keeps the cleared message,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_044_retained_empty_removes_state() {
    let kernel = spawn_kernel("ta044-rer", None).await;
    let topic = "ta044/retained/topic";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta044-rer-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311(topic, 1, 1, true, b"ta044-retained-data"),
    )
    .await;
    let (ack1, _) = recv(&mut pub_sock).await;
    assert_eq!(ack1, 0x40);

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect311("ta044-rer-sub1", true, 60)).await;
    let (head, _) = recv(&mut sub1).await;
    assert_eq!(head, 0x20);
    send(&mut sub1, &subscribe(1, &[(topic, 0)])).await;
    let (shead, _) = recv(&mut sub1).await;
    assert_eq!(shead, 0x90);
    let (phead, pbody) = recv(&mut sub1).await;
    let p1 = parse_publish(phead, &pbody);
    assert_eq!(p1.payload, b"ta044-retained-data");
    assert!(p1.retain, "replayed message carries retain");

    send(&mut pub_sock, &publish311(topic, 2, 1, true, b"")).await;
    let (ack2, _) = recv(&mut pub_sock).await;
    assert_eq!(ack2, 0x40);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect311("ta044-rer-sub2", true, 60)).await;
    let (head, _) = recv(&mut sub2).await;
    assert_eq!(head, 0x20);
    send(&mut sub2, &subscribe(2, &[(topic, 0)])).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "cleared topic must not deliver retained message to subsequent subscribers"
    );

    kernel.finish().await;
}

/// An empty retained PUBLISH from another connection removes the state
/// after the original publisher disconnects. A late subscriber receives
/// nothing.
/// When the broker keeps the state after the publisher dropped,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_044_retained_empty_removes_state_failed() {
    let kernel = spawn_kernel("ta044-ref", None).await;
    let topic = "ta044/retained/failed";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta044-ref-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311(topic, 1, 1, true, b"ta044-retained-data"),
    )
    .await;
    let (ack1, _) = recv(&mut pub_sock).await;
    assert_eq!(ack1, 0x40);
    drop(pub_sock);

    let mut clear_sock = dial(kernel.mqtt_port).await;
    send(&mut clear_sock, &connect311("ta044-ref-clear", true, 60)).await;
    let (head, _) = recv(&mut clear_sock).await;
    assert_eq!(head, 0x20);
    send(&mut clear_sock, &publish311(topic, 2, 1, true, b"")).await;
    let (ack2, _) = recv(&mut clear_sock).await;
    assert_eq!(ack2, 0x40);
    drop(clear_sock);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta044-ref-sub", true, 60)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    send(&mut sub, &subscribe(3, &[(topic, 0)])).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "cleared topic must not deliver retained message after the publisher dropped"
    );

    kernel.finish().await;
}
