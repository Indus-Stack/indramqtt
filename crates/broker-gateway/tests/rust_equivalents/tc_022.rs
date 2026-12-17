use broker_gateway::coap::{
    option_number, CoapCode, CoapError, CoapListener, CoapMessage, CoapOption, CoapType,
};
use bytes::Bytes;
use std::time::Duration;
use tokio::net::UdpSocket;

/// A request with an unknown method code receives 4.05 Method Not Allowed over UDP.
#[tokio::test]
async fn tc_022_unknown_method_code_returns_method_not_allowed() {
    let pkt = [0x41u8, 0x1F, 0x20, 0x04, 0xAA];

    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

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
    assert_eq!(reply.code, CoapCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply.message_id, 0x2004);
    assert_eq!(reply.token, Bytes::from_static(&[0xAA]));
}

/// Extended 8-bit and 16-bit option deltas and lengths decode to the exact option number and value.
#[test]
fn tc_022_decode_extended_option_delta_and_length() {
    let mut pkt13 = vec![0x40u8, 0x01, 0x00, 0x02, 0xDD, 13, 0];
    pkt13.resize(pkt13.len() + 13, b'x');
    let decoded13 = CoapMessage::decode(&pkt13).expect("decode 8-bit extended option");
    assert_eq!(decoded13.message_id, 2);
    assert_eq!(decoded13.options.len(), 1);
    assert_eq!(decoded13.options[0].number, 26);
    assert_eq!(decoded13.options[0].value, Bytes::from(vec![b'x'; 13]));

    let mut pkt14 = vec![0x40u8, 0x01, 0x00, 0x01, 0xEE, 0x00, 0x01, 0x00, 0x00];
    pkt14.resize(pkt14.len() + 269, b'z');
    let decoded14 = CoapMessage::decode(&pkt14).expect("decode 16-bit extended option");
    assert_eq!(decoded14.message_id, 1);
    assert_eq!(decoded14.options.len(), 1);
    assert_eq!(decoded14.options[0].number, 270);
    assert_eq!(decoded14.options[0].value, Bytes::from(vec![b'z'; 269]));
}

/// Duplicate elective options decode without error and preserve both entries.
#[test]
fn tc_022_duplicate_elective_option_decodes() {
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 105,
        token: Bytes::new(),
        options: vec![
            CoapOption {
                number: option_number::CONTENT_FORMAT,
                value: Bytes::from_static(&[0]),
            },
            CoapOption {
                number: option_number::CONTENT_FORMAT,
                value: Bytes::from_static(&[50]),
            },
        ],
        payload: Bytes::new(),
    };
    let encoded = msg.encode();
    let decoded = CoapMessage::decode(&encoded).expect("decode duplicate elective options");
    assert_eq!(decoded.message_id, 105);
    assert_eq!(decoded.options.len(), 2);
    assert_eq!(decoded.options[0].number, option_number::CONTENT_FORMAT);
    assert_eq!(decoded.options[0].value, Bytes::from_static(&[0]));
    assert_eq!(decoded.options[1].number, option_number::CONTENT_FORMAT);
    assert_eq!(decoded.options[1].value, Bytes::from_static(&[50]));
}

/// An empty Reset frame encodes and decodes with Reset type, empty code, and matching ID.
#[test]
fn tc_022_empty_reset_roundtrip() {
    let msg = CoapMessage {
        message_type: CoapType::Reset,
        code: CoapCode::EMPTY,
        message_id: 42,
        token: Bytes::new(),
        options: Vec::new(),
        payload: Bytes::new(),
    };
    let encoded = msg.encode();
    assert_eq!(encoded.as_ref(), &[0x70, 0x00, 0x00, 0x2A]);

    let decoded = CoapMessage::decode(&encoded).expect("decode empty reset");
    assert_eq!(decoded.message_type, CoapType::Reset);
    assert_eq!(decoded.code, CoapCode::EMPTY);
    assert_eq!(decoded.message_id, 42);
    assert!(decoded.token.is_empty());
    assert!(decoded.options.is_empty());
    assert!(decoded.payload.is_empty());
}

/// Encoding sorts options by number and round-trips all standard option types.
#[test]
fn tc_022_encode_decode_sorted_options() {
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 1,
        token: Bytes::new(),
        options: vec![
            CoapOption {
                number: option_number::URI_QUERY,
                value: Bytes::from_static(b"a=1"),
            },
            CoapOption {
                number: option_number::MAX_AGE,
                value: Bytes::from_static(&[61]),
            },
            CoapOption {
                number: option_number::CONTENT_FORMAT,
                value: Bytes::from_static(&[50]),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"path"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"sub"),
            },
            CoapOption {
                number: option_number::URI_PORT,
                value: Bytes::from_static(&[0x16, 0x33]),
            },
            CoapOption {
                number: option_number::OBSERVE,
                value: Bytes::from_static(&[1]),
            },
            CoapOption {
                number: option_number::URI_QUERY,
                value: Bytes::from_static(b"b=2"),
            },
        ],
        payload: Bytes::from_static(b"p"),
    };

    let encoded = msg.encode();
    let decoded = CoapMessage::decode(&encoded).expect("decode sorted options");
    assert_eq!(decoded.message_type, CoapType::Confirmable);
    assert_eq!(decoded.code, CoapCode::GET);
    assert_eq!(decoded.uri_path(), "path/sub");
    assert_eq!(decoded.query_param("a"), Some("1"));
    assert_eq!(decoded.query_param("b"), Some("2"));
    assert_eq!(decoded.payload, Bytes::from_static(b"p"));
    assert_eq!(decoded.options.len(), 8);
    assert!(decoded
        .options
        .windows(2)
        .all(|w| w[0].number <= w[1].number));
}

/// Encoding and decoding handle extended option numbers and 300-byte option values.
#[test]
fn tc_022_encode_decode_extended_values() {
    let long_val = Bytes::from(vec![b'a'; 300]);
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 12,
        token: Bytes::new(),
        options: vec![
            CoapOption {
                number: option_number::URI_QUERY,
                value: long_val.clone(),
            },
            CoapOption {
                number: 300,
                value: Bytes::from_static(&[1]),
            },
        ],
        payload: Bytes::new(),
    };

    let encoded = msg.encode();
    let decoded = CoapMessage::decode(&encoded).expect("decode extended values");
    assert_eq!(decoded.options.len(), 2);
    assert_eq!(decoded.options[0].number, option_number::URI_QUERY);
    assert_eq!(decoded.options[0].value, long_val);
    assert_eq!(decoded.options[1].number, 300);
    assert_eq!(decoded.options[1].value, Bytes::from_static(&[1]));
}

/// A response packet with a reserved option delta returns MalformedOption.
#[test]
fn tc_022_response_with_malformed_option_fails() {
    let pkt = [0x40u8, 0x45, 0x00, 0x75, 0xF0];
    assert_eq!(CoapMessage::decode(&pkt), Err(CoapError::MalformedOption));
}

/// A header with token length greater than 8 returns InvalidTokenLength.
#[test]
fn tc_022_invalid_token_length_fails() {
    let pkt = [0x49u8, 0x01, 0x00, 0x64];
    assert_eq!(
        CoapMessage::decode(&pkt),
        Err(CoapError::InvalidTokenLength(9))
    );
}

/// Message type, code, path, and acknowledgement helpers report exact values.
#[test]
fn tc_022_message_helpers_behave_accurately() {
    assert_eq!(CoapType::from_u8(0), Some(CoapType::Confirmable));
    assert_eq!(CoapType::from_u8(1), Some(CoapType::NonConfirmable));
    assert_eq!(CoapType::from_u8(2), Some(CoapType::Acknowledgement));
    assert_eq!(CoapType::from_u8(3), Some(CoapType::Reset));
    assert_eq!(CoapType::from_u8(4), None);

    assert_eq!(CoapCode::GET.class(), 0);
    assert_eq!(CoapCode::GET.detail(), 1);
    assert!(CoapCode::GET.is_request());
    assert!(!CoapCode::GET.is_response());

    assert_eq!(CoapCode::CONTENT.class(), 2);
    assert_eq!(CoapCode::CONTENT.detail(), 5);
    assert!(!CoapCode::CONTENT.is_request());
    assert!(CoapCode::CONTENT.is_response());

    let req = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 50,
        token: Bytes::from_static(b"tk"),
        options: vec![
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"a"),
            },
        ],
        payload: Bytes::new(),
    };
    assert_eq!(req.uri_path(), "ps/a");

    let ack = req.make_ack(CoapCode::CONTENT, Bytes::from_static(b"ok"));
    assert_eq!(ack.message_type, CoapType::Acknowledgement);
    assert_eq!(ack.code, CoapCode::CONTENT);
    assert_eq!(ack.message_id, 50);
    assert_eq!(ack.token, Bytes::from_static(b"tk"));
    assert_eq!(ack.payload, Bytes::from_static(b"ok"));
}

/// Option header nibbles with reserved value 15 return MalformedOption.
#[test]
fn tc_022_reserved_option_delta_and_length_fail() {
    let delta15 = [0x40u8, 0x01, 0x00, 0x66, 0xF0];
    assert_eq!(
        CoapMessage::decode(&delta15),
        Err(CoapError::MalformedOption)
    );

    let len15 = [0x40u8, 0x01, 0x00, 0x66, 0x0F];
    assert_eq!(CoapMessage::decode(&len15), Err(CoapError::MalformedOption));
}

/// Truncated extended option delta bytes return MalformedOption.
#[test]
fn tc_022_truncated_extended_option_delta_fails() {
    let delta13 = [0x40u8, 0x01, 0x00, 0x71, 0xD0];
    assert_eq!(
        CoapMessage::decode(&delta13),
        Err(CoapError::MalformedOption)
    );

    let delta14 = [0x40u8, 0x01, 0x00, 0x71, 0xE0, 0x00];
    assert_eq!(
        CoapMessage::decode(&delta14),
        Err(CoapError::MalformedOption)
    );
}

/// Truncated extended option length bytes return MalformedOption.
#[test]
fn tc_022_truncated_extended_option_length_fails() {
    let len13 = [0x40u8, 0x01, 0x00, 0x72, 0x0D];
    assert_eq!(CoapMessage::decode(&len13), Err(CoapError::MalformedOption));

    let len14 = [0x40u8, 0x01, 0x00, 0x72, 0x0E, 0x00];
    assert_eq!(CoapMessage::decode(&len14), Err(CoapError::MalformedOption));
}

/// Decoding Reset and standard 2.xx, 4.xx, and 5.xx response codes yields exact codes.
#[test]
fn tc_022_decode_reset_and_response_codes() {
    let reset_pkt = [0x70u8, 0x00, 0x00, 0x0A];
    let reset_msg = CoapMessage::decode(&reset_pkt).expect("decode reset");
    assert_eq!(reset_msg.message_type, CoapType::Reset);
    assert_eq!(reset_msg.code, CoapCode::EMPTY);

    let codes = [
        (2u8, 1u8, CoapCode::CREATED),
        (2, 2, CoapCode::DELETED),
        (2, 3, CoapCode::VALID),
        (2, 4, CoapCode::CHANGED),
        (2, 5, CoapCode::CONTENT),
        (4, 0, CoapCode::BAD_REQUEST),
        (4, 1, CoapCode::UNAUTHORIZED),
        (4, 4, CoapCode::NOT_FOUND),
        (4, 5, CoapCode::METHOD_NOT_ALLOWED),
        (5, 0, CoapCode::INTERNAL_SERVER_ERROR),
        (5, 3, CoapCode::SERVICE_UNAVAILABLE),
    ];
    for (class, detail, expected) in codes {
        let code_byte = (class << 5) | detail;
        let pkt = [0x40u8, code_byte, 0x00, 0x0B];
        let msg = CoapMessage::decode(&pkt).expect("decode response code");
        assert_eq!(msg.code, expected);
        assert_eq!(msg.code.class(), class);
        assert_eq!(msg.code.detail(), detail);
    }
}

/// A datagram shorter than 4 bytes returns PacketTooShort.
#[test]
fn tc_022_incomplete_header_returns_packet_too_short() {
    assert_eq!(CoapMessage::decode(&[0x01]), Err(CoapError::PacketTooShort));
    assert_eq!(
        CoapMessage::decode(&[0x40, 0x01, 0x00]),
        Err(CoapError::PacketTooShort)
    );
}

/// Observe=1 cancels the observation and returns plain 4.04 without Observe.
#[tokio::test]
async fn tc_022_observe_1_cancel() {
    use broker_gateway::coap::CoapListener;
    use std::time::Duration;
    use tokio::net::UdpSocket;

    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("bind"))
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let client = UdpSocket::bind("127.0.0.1:0").await.expect("client");

    let reg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 100,
        token: Bytes::from_static(b"t1"),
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
                value: Bytes::from_static(b"sensors"),
            },
        ],
        payload: Bytes::new(),
    };
    client.send_to(&reg.encode(), addr).await.expect("send reg");
    let _ = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("timeout")
        .expect("reg");
    let mut buf = [0u8; 256];
    let (n, _) = client.recv_from(&mut buf).await.expect("recv reg");
    let reg_resp = CoapMessage::decode(&buf[..n]).expect("decode reg resp");
    assert_eq!(reg_resp.code, CoapCode::CONTENT);
    assert_eq!(listener.handler().observer_count(), 1);

    let cancel = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 101,
        token: Bytes::from_static(b"t1"),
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
                value: Bytes::from_static(b"sensors"),
            },
        ],
        payload: Bytes::new(),
    };
    client
        .send_to(&cancel.encode(), addr)
        .await
        .expect("send cancel");
    let _ = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("timeout")
        .expect("cancel");
    let (n2, _) = client.recv_from(&mut buf).await.expect("recv cancel");
    let cancel_resp = CoapMessage::decode(&buf[..n2]).expect("decode cancel resp");
    assert_eq!(cancel_resp.code, CoapCode::NOT_FOUND);
    assert!(!cancel_resp
        .options
        .iter()
        .any(|o| o.number == option_number::OBSERVE));
    assert_eq!(listener.handler().observer_count(), 0);
}

/// Unknown critical option 9 returns 4.02 Bad Option.
#[test]
fn tc_022_unknown_critical_option_9() {
    let handler = broker_gateway::coap::CoapGatewayHandler::new();
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 109,
        token: Bytes::from_static(b"tk"),
        options: vec![
            CoapOption {
                number: 9,
                value: Bytes::from_static(b"x"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"a"),
            },
        ],
        payload: Bytes::new(),
    };
    let resp = handler
        .handle_message(&msg)
        .expect("handle")
        .expect("reply");
    assert_eq!(resp.code, CoapCode::BAD_OPTION);
    assert_eq!(resp.message_type, CoapType::Acknowledgement);
}

/// /unknown path returns 4.00 Bad Request.
#[test]
fn tc_022_unknown_path() {
    let handler = broker_gateway::coap::CoapGatewayHandler::new();
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 200,
        token: Bytes::new(),
        options: vec![CoapOption {
            number: option_number::URI_PATH,
            value: Bytes::from_static(b"unknown"),
        }],
        payload: Bytes::new(),
    };
    let resp = handler
        .handle_message(&msg)
        .expect("handle")
        .expect("reply");
    assert_eq!(resp.code, CoapCode::BAD_REQUEST);
}

/// Duplicate option 3 (Uri-Host) fails decoding as BadOption.
#[test]
fn tc_022_duplicate_option_3() {
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 100,
        token: Bytes::from_static(b"tk"),
        options: vec![
            CoapOption {
                number: option_number::URI_HOST,
                value: Bytes::from_static(b"a"),
            },
            CoapOption {
                number: option_number::URI_HOST,
                value: Bytes::from_static(b"b"),
            },
        ],
        payload: Bytes::new(),
    };
    let encoded = msg.encode();
    let err = CoapMessage::decode(&encoded).expect_err("duplicate Uri-Host must fail");
    assert!(matches!(err, CoapError::BadOption { .. }));
    let reply = broker_gateway::coap::format_error_reply(&encoded, &err).expect("reply");
    assert_eq!(reply.code, CoapCode::BAD_OPTION);
}

/// Empty 0.00 with 0xFF payload marker fails decoding as EmptyMessageWithData.
#[test]
fn tc_022_empty_00_with_0xff_payload() {
    let pkt = [0x40u8, 0x00, 0x00, 0x04, 0xFF, b'x', b'y', b'z'];
    let err = CoapMessage::decode(&pkt).expect_err("empty 0.00 with 0xFF must fail");
    assert_eq!(err, CoapError::EmptyMessageWithData);
    let reply = broker_gateway::coap::format_error_reply(&pkt, &err).expect("reset reply");
    assert_eq!(reply.message_type, CoapType::Reset);
}

/// Non-empty If-None-Match fails decoding as BadOption.
#[test]
fn tc_022_non_empty_if_none_match() {
    let msg = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 100,
        token: Bytes::from_static(b"tk"),
        options: vec![CoapOption {
            number: option_number::IF_NONE_MATCH,
            value: Bytes::from_static(b"\x01\x02\x03"),
        }],
        payload: Bytes::new(),
    };
    let encoded = msg.encode();
    let err = CoapMessage::decode(&encoded).expect_err("non-empty If-None-Match must fail");
    assert!(matches!(err, CoapError::BadOption { .. }));
    let reply = broker_gateway::coap::format_error_reply(&encoded, &err).expect("reply");
    assert_eq!(reply.code, CoapCode::BAD_OPTION);
}
