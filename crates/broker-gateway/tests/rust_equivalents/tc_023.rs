use broker_gateway::coap::{
    option_number, CoapCode, CoapError, CoapGatewayHandler, CoapListener, CoapMessage, CoapOption,
    CoapType,
};
use bytes::Bytes;
use std::time::Duration;
use tokio::net::UdpSocket;

/// A Uri-Query option without `=` decodes cleanly, and a truncated option returns MalformedOption.
#[test]
fn tc_023_query_without_value_and_truncated_option_error() {
    let query_msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 30,
        token: Bytes::new(),
        options: vec![CoapOption {
            number: option_number::URI_QUERY,
            value: Bytes::from_static(b"plain"),
        }],
        payload: Bytes::new(),
    };
    let encoded = query_msg.encode();
    let decoded = CoapMessage::decode(&encoded).expect("decode plain uri_query");
    let params = decoded.query_params();
    assert_eq!(params.get("plain").map(String::as_str), Some(""));
    assert_eq!(decoded.query_param("plain"), Some(""));

    // Header (ver=1, type=CON, tkl=0, code=0.01, id=31) + option nibble (delta=0, len=1) with 0 value bytes.
    let truncated_pkt = [0x40u8, 0x01, 0x00, 0x1F, 0x01];
    assert_eq!(
        CoapMessage::decode(&truncated_pkt),
        Err(CoapError::MalformedOption)
    );
}

/// A header declaring a 1-byte token with no token bytes returns PacketTooShort.
#[test]
fn tc_023_truncated_token_returns_packet_too_short() {
    // ver=1, type=CON, tkl=1, code=0.01, id=121, missing 1-byte token.
    let pkt = [0x41u8, 0x01, 0x00, 0x79];
    assert_eq!(CoapMessage::decode(&pkt), Err(CoapError::PacketTooShort));
}

/// An unknown elective option (even option number) is decoded and accepted without error.
#[tokio::test]
async fn tc_023_unknown_elective_option_is_accepted() {
    let req = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 111,
        token: Bytes::from_static(b"e1"),
        options: vec![
            CoapOption {
                number: 10,
                value: Bytes::from_static(b"\x01"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"elective"),
            },
        ],
        payload: Bytes::new(),
    };
    let wire = req.encode();
    let decoded = CoapMessage::decode(&wire).expect("decode unknown elective option");
    assert_eq!(decoded.message_id, 111);
    assert_eq!(
        CoapGatewayHandler::coap_topic(&decoded).as_deref(),
        Some("elective")
    );

    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&wire, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("listener finishes within timeout")
        .expect("listener processes request");
    assert!(res.1.is_some(), "listener sends a UDP reply");

    let mut buf = [0u8; 64];
    let (len, _) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("reply arrives within timeout")
        .expect("recv reply");
    let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
    assert_eq!(reply.message_type, CoapType::Acknowledgement);
    assert_eq!(reply.code, CoapCode::NOT_FOUND);
    assert_eq!(reply.message_id, 111);
    assert_eq!(reply.token, Bytes::from_static(b"e1"));
}

/// An Observe deregistration carrying a different token leaves the registered observation intact.
#[tokio::test]
async fn tc_023_observe_deregister_wrong_token_preserves_observation() {
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    let register_req = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 501,
        token: Bytes::from_static(b"right"),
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
                value: Bytes::from_static(b"cancel-token"),
            },
        ],
        payload: Bytes::new(),
    };
    client
        .send_to(&register_req.encode(), addr)
        .await
        .expect("send register");
    tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("register within timeout")
        .expect("register succeeds");
    let mut buf = [0u8; 64];
    let _ = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("register reply within timeout")
        .expect("recv register reply");

    let wrong_cancel = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 502,
        token: Bytes::from_static(b"wrong"),
        options: vec![
            CoapOption {
                number: option_number::OBSERVE,
                value: Bytes::from_static(b"\x01"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"cancel-token"),
            },
        ],
        payload: Bytes::new(),
    };
    client
        .send_to(&wrong_cancel.encode(), addr)
        .await
        .expect("send wrong-token cancel");
    tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("wrong-token request within timeout")
        .expect("wrong-token request succeeds");
    let _ = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("wrong-token reply within timeout")
        .expect("recv wrong-token reply");

    let handler = listener.handler();
    let observers = handler.observers_for("cancel-token");
    assert_eq!(observers.len(), 1);
    assert_eq!(observers[0].token, Bytes::from_static(b"right"));

    let encodings = handler.notify_encodings("cancel-token", &Bytes::from_static(b"ping"), 7);
    assert_eq!(encodings.len(), 1);
    let notify = CoapMessage::decode(&encodings[0].1).expect("decode notify");
    assert_eq!(notify.token, Bytes::from_static(b"right"));
    assert_eq!(notify.payload, Bytes::from_static(b"ping"));
}

/// Repeated Observe registration with the same endpoint and token updates in place without duplicating notifications.
#[tokio::test]
async fn tc_023_repeated_observe_registration_updates_in_place() {
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    let mut buf = [0u8; 64];

    for msg_id in [601u16, 602u16] {
        let req = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::GET,
            message_id: msg_id,
            token: Bytes::from_static(b"repeat"),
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
                    value: Bytes::from_static(b"repeated"),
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
        let _ = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .expect("reply within timeout")
            .expect("recv reply");
    }

    let handler = listener.handler();
    assert_eq!(handler.observer_count(), 1);
    assert_eq!(handler.observers_for("repeated").len(), 1);

    let seq_a = handler.next_observe_seq();
    let seq_b = handler.next_observe_seq();
    assert_eq!((seq_b.wrapping_sub(seq_a)) & 0x00FF_FFFF, 1);

    let encodings = handler.notify_encodings("repeated", &Bytes::from_static(b"once"), seq_b);
    assert_eq!(encodings.len(), 1);
    let notify = CoapMessage::decode(&encodings[0].1).expect("decode notify");
    assert_eq!(notify.token, Bytes::from_static(b"repeat"));
    assert_eq!(notify.payload, Bytes::from_static(b"once"));
}
