use broker_gateway::coap::{
    option_number, CoapCode, CoapGatewayHandler, CoapListener, CoapMessage, CoapObserver,
    CoapOption, CoapType,
};
use bytes::Bytes;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;

/// Two Observe registrations on the same resource with distinct tokens both stay registered and receive notifications.
#[tokio::test]
async fn tc_024_two_tokens_same_resource_receive_notifications() {
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    let mut buf = [0u8; 64];

    for (msg_id, token) in [
        (701u16, b"first".as_slice()),
        (702u16, b"second".as_slice()),
    ] {
        let req = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::GET,
            message_id: msg_id,
            token: Bytes::copy_from_slice(token),
            options: vec![
                CoapOption {
                    number: option_number::OBSERVE,
                    value: Bytes::from_static(b"\x00"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"review"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"two-tokens"),
                },
            ],
            payload: Bytes::new(),
        };
        client
            .send_to(&req.encode(), addr)
            .await
            .expect("send observe");
        tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
            .await
            .expect("observe within timeout")
            .expect("observe succeeds");
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .expect("reply within timeout")
            .expect("recv reply");
        let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
        assert_eq!(reply.message_id, msg_id);
        assert_eq!(reply.token, Bytes::copy_from_slice(token));
    }

    let handler = listener.handler();
    assert_eq!(handler.observer_count(), 2);
    assert_eq!(handler.observers_for("review/two-tokens").len(), 2);

    let seq = handler.next_observe_seq();
    let encodings =
        handler.notify_encodings("review/two-tokens", &Bytes::from_static(b"change"), seq);
    assert_eq!(encodings.len(), 2);

    let mut tokens = Vec::with_capacity(2);
    for (_, raw) in encodings {
        let notify = CoapMessage::decode(&raw).expect("decode notify");
        assert_eq!(notify.message_type, CoapType::NonConfirmable);
        assert_eq!(notify.code, CoapCode::CONTENT);
        assert_eq!(notify.payload, Bytes::from_static(b"change"));
        assert!(notify
            .options
            .iter()
            .any(|o| o.number == option_number::OBSERVE));
        tokens.push(notify.token.to_vec());
    }
    tokens.sort();
    assert_eq!(tokens, vec![b"first".to_vec(), b"second".to_vec()]);
}

/// Observer registration is idempotent per peer and token, removal drops empty topics, and sequence numbers wrap at 24 bits.
#[test]
fn tc_024_observe_manager_register_remove_and_seq_wrap() {
    let handler = CoapGatewayHandler::new();
    let peer: SocketAddr = "127.0.0.1:5683".parse().expect("valid addr");
    let token = Bytes::from_static(b"tok");

    assert!(handler.register_observer("t", peer, token.clone(), None, 0));
    assert!(handler.register_observer("t", peer, token.clone(), None, 0));
    assert_eq!(handler.observer_count(), 1);
    assert!(handler.has_observers());

    assert!(handler.remove_observer("t", peer, &token));
    assert_eq!(handler.observer_count(), 0);
    assert!(!handler.has_observers());
    assert!(handler.observers_for("t").is_empty());
    assert!(!handler.remove_observer("t", peer, &token));

    let seq0 = handler.next_observe_seq();
    let seq1 = handler.next_observe_seq();
    assert!(seq0 <= 0x00FF_FFFF);
    assert!(seq1 <= 0x00FF_FFFF);
    assert_eq!((seq1.wrapping_sub(seq0)) & 0x00FF_FFFF, 1);

    let observer = CoapObserver {
        peer,
        token: token.clone(),
        session: None,
        generation: 0,
    };
    let max_notify = handler.build_notify(&observer, Bytes::from_static(b"v1"), 0x00FF_FFFF);
    let max_obs = max_notify
        .options
        .iter()
        .find(|o| o.number == option_number::OBSERVE)
        .expect("observe option present");
    assert_eq!(max_obs.value, Bytes::from_static(&[0xFF, 0xFF, 0xFF]));

    let wrap_notify = handler.build_notify(&observer, Bytes::from_static(b"v2"), 0x0100_0000);
    let wrap_obs = wrap_notify
        .options
        .iter()
        .find(|o| o.number == option_number::OBSERVE)
        .expect("observe option present");
    assert_eq!(wrap_obs.value, Bytes::from_static(&[0x00]));
}
