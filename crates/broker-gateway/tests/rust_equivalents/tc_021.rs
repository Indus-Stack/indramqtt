use broker_gateway::coap::{CoapError, CoapListener, CoapMessage};
use std::time::Duration;
use tokio::net::UdpSocket;

/// A datagram with an unsupported protocol version is rejected without a UDP reply.
#[tokio::test]
async fn tc_021_unknown_version_datagram_is_ignored() {
    let pkt = [0x80u8, 0x01, 0x20, 0x00];
    assert_eq!(
        CoapMessage::decode(&pkt),
        Err(CoapError::UnsupportedVersion(2))
    );

    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("listener finishes within timeout");
    assert_eq!(res, Err(CoapError::UnsupportedVersion(2)));

    let mut buf = [0u8; 64];
    let reply = tokio::time::timeout(Duration::from_millis(100), client.recv_from(&mut buf)).await;
    assert!(reply.is_err(), "unknown version must not emit a UDP reply");
}
