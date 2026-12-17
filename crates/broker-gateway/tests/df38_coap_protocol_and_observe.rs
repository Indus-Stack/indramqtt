use broker_gateway::coap::{
    format_error_reply, option_number, parse_publish_options, CoapCode, CoapError,
    CoapGatewayHandler, CoapListener, CoapMessage, CoapOption, CoapType, MAX_NOTIFY_INDEX,
    MAX_OBSERVED_TOPICS, MAX_OBSERVERS_PER_TOPIC,
};
use bytes::Bytes;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;

#[tokio::test]
async fn df38_version_not_1_silent_discard() {
    // Version 2 (0b10_00_0000 = 0x80), GET, mid=1
    let pkt = [0x80u8, 0x01, 0x00, 0x01];
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("listener finishes within timeout");
    assert!(matches!(res, Err(CoapError::UnsupportedVersion(2))));
    let mut buf = [0u8; 64];
    let recv = tokio::time::timeout(Duration::from_millis(50), client.recv_from(&mut buf)).await;
    assert!(recv.is_err(), "version != 1 must produce no UDP reply");
}

#[tokio::test]
async fn df38_con_tkl_gt_8_rejected() {
    // Version 1, CON, TKL=9 (0x49), GET, mid=1, 9-byte token
    let mut pkt = vec![0x49u8, 0x01, 0x00, 0x01];
    pkt.resize(pkt.len() + 9, b'a');
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("timeout")
        .expect("ok");
    assert!(res.1.is_some());
    let mut buf = [0u8; 64];
    let (len, _) = client.recv_from(&mut buf).await.expect("recv");
    let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
    assert_eq!(reply.message_type, CoapType::Reset);
    assert_eq!(reply.code, CoapCode::EMPTY);
    assert_eq!(reply.message_id, 1);
}

#[tokio::test]
async fn df38_trailing_0xff_with_zero_payload() {
    // CON GET mid=4, trailing 0xFF with zero payload bytes
    let pkt = [0x40u8, 0x01, 0x00, 0x04, 0xFF];
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("timeout")
        .expect("ok");
    assert!(res.1.is_some());
    let mut buf = [0u8; 64];
    let (len, _) = client.recv_from(&mut buf).await.expect("recv");
    let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
    assert_eq!(reply.message_type, CoapType::Reset);
    assert_eq!(reply.message_id, 4);
}

#[tokio::test]
async fn df38_empty_message_with_data_rejected() {
    // CON Empty (0.00) mid=5 with trailing data
    let pkt = [0x41u8, 0x00, 0x00, 0x05, b'a'];
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");

    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("timeout")
        .expect("ok");
    assert!(res.1.is_some());
    let mut buf = [0u8; 64];
    let (len, _) = client.recv_from(&mut buf).await.expect("recv");
    let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
    assert_eq!(reply.message_type, CoapType::Reset);
    assert_eq!(reply.message_id, 5);
}

#[tokio::test]
async fn df38_reserved_code_classes_rejected() {
    for code in [1u8 << 5, 6u8 << 5, 7u8 << 5] {
        let pkt = [0x40u8, code, 0x00, 0x07];
        let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("listener addr");
        let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
        client.send_to(&pkt, addr).await.expect("send datagram");

        let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
            .await
            .expect("timeout")
            .expect("ok");
        assert!(res.1.is_some());
        let mut buf = [0u8; 64];
        let (len, _) = client.recv_from(&mut buf).await.expect("recv");
        let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
        assert_eq!(reply.message_type, CoapType::Reset);
        assert_eq!(reply.message_id, 7);
    }
}

#[tokio::test]
async fn df38_con_00_ping_returns_reset() {
    let pkt = [0x40u8, 0x00, 0x12, 0x34];
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    client.send_to(&pkt, addr).await.expect("send datagram");

    let res = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("timeout")
        .expect("ok");
    assert!(res.1.is_some());
    let mut buf = [0u8; 64];
    let (len, _) = client.recv_from(&mut buf).await.expect("recv");
    let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
    assert_eq!(reply.message_type, CoapType::Reset);
    assert_eq!(reply.code, CoapCode::EMPTY);
    assert_eq!(reply.message_id, 0x1234);
}

#[test]
fn df38_wire_format_precedence_over_bad_option() {
    // CON GET with duplicate option 3 (Uri-Host) followed by trailing 0xFF
    let mut pkt = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 99,
        token: Bytes::from_static(b"t"),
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
    }
    .encode()
    .to_vec();
    pkt.push(0xFF);
    let err = CoapMessage::decode(&pkt).expect_err("wire error must fail");
    assert_eq!(err, CoapError::MalformedPayloadMarker);
    let reply = format_error_reply(&pkt, &err).expect("reset reply");
    assert_eq!(reply.message_type, CoapType::Reset);
}

#[test]
fn df38_non_request_and_bad_option_error_replies() {
    // NON 1.00 -> no reply
    let non_100 = [0x50u8, 0x20, 0x00, 0x01];
    let err = CoapMessage::decode(&non_100).expect_err("reserved class");
    assert!(format_error_reply(&non_100, &err).is_none());

    // CON response (2.05) with bad option (non-empty If-None-Match) -> Reset
    let con_resp = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::CONTENT,
        message_id: 55,
        token: Bytes::from_static(b"t"),
        options: vec![CoapOption {
            number: option_number::IF_NONE_MATCH,
            value: Bytes::from_static(b"x"),
        }],
        payload: Bytes::new(),
    }
    .encode();
    let err = CoapMessage::decode(&con_resp).expect_err("bad option");
    let reply = format_error_reply(&con_resp, &err).expect("reset");
    assert_eq!(reply.message_type, CoapType::Reset);
    assert_eq!(reply.message_id, 55);

    // Valid NON 0.00, ACK, Reset, 2.05 -> handle_message returns Ok(None)
    let handler = CoapGatewayHandler::new();
    for (mt, code) in [
        (CoapType::NonConfirmable, CoapCode::EMPTY),
        (CoapType::Acknowledgement, CoapCode::CONTENT),
        (CoapType::Reset, CoapCode::EMPTY),
        (CoapType::Confirmable, CoapCode::CONTENT),
    ] {
        let msg = CoapMessage {
            message_type: mt,
            code,
            message_id: 1,
            token: Bytes::new(),
            options: Vec::new(),
            payload: Bytes::new(),
        };
        assert_eq!(handler.handle_message(&msg).expect("ok"), None);
    }
}

#[test]
fn df38_critical_and_elective_options_and_overflow_and_try_encode() {
    let handler = CoapGatewayHandler::new();
    for crit in [9u16, 23, 27] {
        for mt in [CoapType::Confirmable, CoapType::NonConfirmable] {
            let msg = CoapMessage {
                message_type: mt,
                code: CoapCode::GET,
                message_id: 10,
                token: Bytes::from_static(b"k"),
                options: vec![
                    CoapOption {
                        number: crit,
                        value: Bytes::new(),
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
            let reply = handler.handle_message(&msg).expect("ok").expect("reply");
            assert_eq!(reply.code, CoapCode::BAD_OPTION);
            let expected_mt = if mt == CoapType::Confirmable {
                CoapType::Acknowledgement
            } else {
                CoapType::NonConfirmable
            };
            assert_eq!(reply.message_type, expected_mt);
        }
    }

    // Even elective option (e.g. 28) on NON GET -> NON 4.04
    let non_get = CoapMessage {
        message_type: CoapType::NonConfirmable,
        code: CoapCode::GET,
        message_id: 11,
        token: Bytes::from_static(b"k"),
        options: vec![
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"a"),
            },
            CoapOption {
                number: 28,
                value: Bytes::from_static(b"v"),
            },
        ],
        payload: Bytes::new(),
    };
    let reply = handler
        .handle_message(&non_get)
        .expect("ok")
        .expect("reply");
    assert_eq!(reply.message_type, CoapType::NonConfirmable);
    assert_eq!(reply.code, CoapCode::NOT_FOUND);

    // u16 option number overflow (delta 14 with 0xFFFF -> 0xFFFF + 269 overflows u16)
    let overflow_pkt = [0x40u8, 0x01, 0x00, 0x01, 0xE0, 0xFF, 0xFF];
    assert_eq!(
        CoapMessage::decode(&overflow_pkt),
        Err(CoapError::MalformedOption)
    );

    // try_encode rejects token > 8 bytes
    let long_tok = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 1,
        token: Bytes::from_static(b"123456789"),
        options: Vec::new(),
        payload: Bytes::new(),
    };
    assert_eq!(long_tok.try_encode(), Err(CoapError::InvalidTokenLength(9)));
}

#[test]
fn df38_path_observe_publish_query_and_method_validation() {
    let handler = CoapGatewayHandler::new();

    // Wildcard POST/PUT/DELETE -> 4.00
    for code in [CoapCode::POST, CoapCode::PUT, CoapCode::DELETE] {
        let msg = CoapMessage {
            message_type: CoapType::Confirmable,
            code,
            message_id: 1,
            token: Bytes::new(),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"a/#"),
                },
            ],
            payload: Bytes::new(),
        };
        let reply = handler.handle_message(&msg).expect("ok").expect("reply");
        assert_eq!(reply.code, CoapCode::BAD_REQUEST);
    }

    // Invalid GET filter /ps/a/#/b -> 4.00
    let bad_get = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 2,
        token: Bytes::new(),
        options: vec![
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"a/#/b"),
            },
        ],
        payload: Bytes::new(),
    };
    assert_eq!(
        handler
            .handle_message(&bad_get)
            .expect("ok")
            .expect("r")
            .code,
        CoapCode::BAD_REQUEST
    );

    // Duplicate Observe, Observe > 3 bytes, Observe=2 -> 4.00
    for opts in [
        vec![
            CoapOption {
                number: option_number::OBSERVE,
                value: Bytes::from_static(b"\x00"),
            },
            CoapOption {
                number: option_number::OBSERVE,
                value: Bytes::from_static(b"\x00"),
            },
        ],
        vec![CoapOption {
            number: option_number::OBSERVE,
            value: Bytes::from_static(b"\x00\x00\x00\x00"),
        }],
        vec![CoapOption {
            number: option_number::OBSERVE,
            value: Bytes::from_static(b"\x02"),
        }],
    ] {
        let mut options = opts;
        options.push(CoapOption {
            number: option_number::URI_PATH,
            value: Bytes::from_static(b"ps"),
        });
        options.push(CoapOption {
            number: option_number::URI_PATH,
            value: Bytes::from_static(b"a"),
        });
        let msg = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::GET,
            message_id: 3,
            token: Bytes::new(),
            options,
            payload: Bytes::new(),
        };
        assert_eq!(
            handler.handle_message(&msg).expect("ok").expect("r").code,
            CoapCode::BAD_REQUEST
        );
    }

    // Duplicate, bare, and non-UTF-8 publish queries -> Err
    for q in [
        Bytes::from_static(b"qos=0&qos=1"),
        Bytes::from_static(b"retain"),
        Bytes::from_static(b"\xFF\xFE"),
    ] {
        let msg = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::POST,
            message_id: 4,
            token: Bytes::new(),
            options: vec![CoapOption {
                number: option_number::URI_QUERY,
                value: q,
            }],
            payload: Bytes::new(),
        };
        assert!(parse_publish_options(&msg).is_err());
    }

    // Unknown query key ignored
    let ok_q = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::POST,
        message_id: 5,
        token: Bytes::new(),
        options: vec![CoapOption {
            number: option_number::URI_QUERY,
            value: Bytes::from_static(b"foo=bar&retain=false"),
        }],
        payload: Bytes::new(),
    };
    let parsed = parse_publish_options(&ok_q).expect("valid query");
    assert!(!parsed.retain);

    // Unknown method 0.31 -> 4.05
    let unknown_method = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode(31),
        message_id: 6,
        token: Bytes::new(),
        options: Vec::new(),
        payload: Bytes::new(),
    };
    assert_eq!(
        handler
            .handle_message(&unknown_method)
            .expect("ok")
            .expect("r")
            .code,
        CoapCode::METHOD_NOT_ALLOWED
    );
}

#[test]
fn df38_wildcard_dedup_reset_isolation_and_notify_index_bound() {
    let handler = CoapGatewayHandler::new();
    let peer: SocketAddr = "127.0.0.1:5683".parse().expect("addr");
    let tok1 = Bytes::from_static(b"t1");
    let tok2 = Bytes::from_static(b"t2");

    // Wildcard abc/+ with zero exact observers + exact abc/1 with same (peer, tok1) -> deduped
    assert!(handler.register_observer("abc/+", peer, tok1.clone(), None, 0));
    assert!(handler.register_observer("abc/1", peer, tok1.clone(), None, 0));
    assert!(handler.register_observer("abc/+", peer, tok2.clone(), None, 0));

    let encs = handler.notify_encodings("abc/1", &Bytes::from_static(b"hi"), 1);
    assert_eq!(encs.len(), 2, "tok1 deduplicated across exact+wildcard");
    let m1 = CoapMessage::decode(&encs[0].1).expect("decode");
    let m2 = CoapMessage::decode(&encs[1].1).expect("decode");
    assert_ne!(m1.message_id, m2.message_id);

    // Reset for m1 cancels only tok1 on abc/1, leaving tok1 on abc/+ and tok2 on abc/+
    handler.handle_reset(peer, m1.message_id);
    assert_eq!(handler.observer_count(), 2);

    // Stale Reset preservation: re-register tok2, send old Reset -> tok2 stays
    let old_encs = handler.notify_encodings("abc/1", &Bytes::from_static(b"hi2"), 2);
    let old_m = old_encs
        .iter()
        .map(|(_, b)| CoapMessage::decode(b).expect("decode"))
        .find(|m| m.token == tok2)
        .expect("tok2 notification");
    assert!(handler.register_observer("abc/+", peer, tok2.clone(), None, 0));
    handler.handle_reset(peer, old_m.message_id);
    assert_eq!(handler.observer_count(), 2);

    // Capacity across MAX_OBSERVED_TOPICS
    let cap_handler = CoapGatewayHandler::new();
    for t in 0..MAX_OBSERVED_TOPICS {
        assert!(cap_handler.register_observer(&format!("cap/{t}"), peer, tok1.clone(), None, 0));
    }
    assert!(!cap_handler.register_observer("cap/overflow", peer, tok1.clone(), None, 0));

    // Per-topic cap
    let topic_cap = CoapGatewayHandler::new();
    for i in 0..MAX_OBSERVERS_PER_TOPIC {
        let p = SocketAddr::new(peer.ip(), 20000 + i as u16);
        assert!(topic_cap.register_observer("single/t", p, tok1.clone(), None, 0));
    }
    assert!(!topic_cap.register_observer(
        "single/t",
        SocketAddr::new(peer.ip(), 30000),
        tok1.clone(),
        None,
        0,
    ));

    // notify_index FIFO bound (> MAX_NOTIFY_INDEX): oldest entry is evicted
    let first_encs = cap_handler.notify_encodings("cap/0", &Bytes::from_static(b"n0"), 1);
    let first_msg = CoapMessage::decode(&first_encs[0].1).expect("decode first notify");
    for i in 0..MAX_NOTIFY_INDEX {
        let p = SocketAddr::new(peer.ip(), 10000 + (i / 65536) as u16);
        cap_handler.record_notification(
            p,
            (i % 65536) as u16,
            "cap/1".to_string(),
            tok1.clone(),
            1,
        );
    }
    cap_handler.handle_reset(peer, first_msg.message_id);
    assert_eq!(
        cap_handler.observers_for("cap/0").len(),
        1,
        "evicted oldest notify_index entry must not cancel cap/0 observer"
    );

    let last_encs = cap_handler.notify_encodings("cap/1", &Bytes::from_static(b"n_last"), 2);
    let last_msg = CoapMessage::decode(&last_encs[0].1).expect("decode last notify");
    cap_handler.handle_reset(peer, last_msg.message_id);
    assert!(
        cap_handler.observers_for("cap/1").is_empty(),
        "newest notify_index entry must remain active and cancel cap/1 observer on Reset"
    );
}

#[tokio::test]
async fn df38_listener_capacity_fallback_404_and_observe_1_sibling_retention() {
    let listener = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let client = UdpSocket::bind("127.0.0.1:0").await.expect("bind client");
    let client_addr = client.local_addr().expect("client addr");
    let tok1 = Bytes::from_static(b"t1");

    for t in 0..MAX_OBSERVED_TOPICS {
        assert!(listener.handler().register_observer(
            &format!("lcap/{t}"),
            client_addr,
            tok1.clone(),
            None,
            0,
        ));
    }

    let overflow_req = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 700,
        token: Bytes::from_static(b"ovf"),
        options: vec![
            CoapOption {
                number: option_number::OBSERVE,
                value: Bytes::from_static(b" "),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"lcap"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"overflow"),
            },
        ],
        payload: Bytes::new(),
    };
    client
        .send_to(&overflow_req.encode(), addr)
        .await
        .expect("send overflow GET");
    let _ = tokio::time::timeout(Duration::from_secs(2), listener.receive_and_process_one())
        .await
        .expect("listener timeout")
        .expect("listener ok");
    let mut buf = [0u8; 256];
    let (len, _) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("reply timeout")
        .expect("recv reply");
    let reply = CoapMessage::decode(&buf[..len]).expect("decode reply");
    assert_eq!(reply.message_type, CoapType::Acknowledgement);
    assert_eq!(reply.code, CoapCode::NOT_FOUND);
    assert!(
        !reply
            .options
            .iter()
            .any(|o| o.number == option_number::OBSERVE),
        "capacity fallback 4.04 must not include Observe option"
    );

    // Observe=1 sibling-token retention and plain wildcard GET 4.04 via CoapListener
    let listener2 = CoapListener::bind("127.0.0.1:0".parse().expect("valid addr"))
        .await
        .expect("bind listener2");
    let addr2 = listener2.local_addr().expect("listener2 addr");
    let client2 = UdpSocket::bind("127.0.0.1:0").await.expect("bind client2");

    let plain_wild = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 701,
        token: Bytes::from_static(b"pw"),
        options: vec![
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"abc"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"+"),
            },
        ],
        payload: Bytes::new(),
    };
    client2
        .send_to(&plain_wild.encode(), addr2)
        .await
        .expect("send plain wildcard GET");
    let _ = tokio::time::timeout(Duration::from_secs(2), listener2.receive_and_process_one())
        .await
        .expect("listener2 timeout")
        .expect("listener2 ok");
    let (len, _) = tokio::time::timeout(Duration::from_secs(2), client2.recv_from(&mut buf))
        .await
        .expect("plain wild reply timeout")
        .expect("recv plain wild reply");
    let pw_reply = CoapMessage::decode(&buf[..len]).expect("decode pw reply");
    assert_eq!(pw_reply.code, CoapCode::NOT_FOUND);

    for (mid, tok) in [(702u16, b"s1".as_slice()), (703u16, b"s2".as_slice())] {
        let reg = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::GET,
            message_id: mid,
            token: Bytes::copy_from_slice(tok),
            options: vec![
                CoapOption {
                    number: option_number::OBSERVE,
                    value: Bytes::from_static(b" "),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"sib"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"topic"),
                },
            ],
            payload: Bytes::new(),
        };
        client2
            .send_to(&reg.encode(), addr2)
            .await
            .expect("send observe=0");
        let _ = tokio::time::timeout(Duration::from_secs(2), listener2.receive_and_process_one())
            .await
            .expect("listener2 timeout")
            .expect("listener2 ok");
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), client2.recv_from(&mut buf))
            .await
            .expect("reg reply timeout")
            .expect("recv reg reply");
        let reg_reply = CoapMessage::decode(&buf[..len]).expect("decode reg reply");
        assert_eq!(reg_reply.code, CoapCode::CONTENT);
    }
    assert_eq!(listener2.handler().observers_for("sib/topic").len(), 2);

    let cancel = CoapMessage {
        message_type: CoapType::Confirmable,
        code: CoapCode::GET,
        message_id: 704,
        token: Bytes::from_static(b"s1"),
        options: vec![
            CoapOption {
                number: option_number::OBSERVE,
                value: Bytes::from_static(b""),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"sib"),
            },
            CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"topic"),
            },
        ],
        payload: Bytes::new(),
    };
    client2
        .send_to(&cancel.encode(), addr2)
        .await
        .expect("send observe=1");
    let _ = tokio::time::timeout(Duration::from_secs(2), listener2.receive_and_process_one())
        .await
        .expect("listener2 timeout")
        .expect("listener2 ok");
    let (len, _) = tokio::time::timeout(Duration::from_secs(2), client2.recv_from(&mut buf))
        .await
        .expect("cancel reply timeout")
        .expect("recv cancel reply");
    let cancel_reply = CoapMessage::decode(&buf[..len]).expect("decode cancel reply");
    assert_eq!(cancel_reply.code, CoapCode::NOT_FOUND);
    assert!(
        !cancel_reply
            .options
            .iter()
            .any(|o| o.number == option_number::OBSERVE),
        "Observe=1 reply must not include Observe option"
    );
    let remaining = listener2.handler().observers_for("sib/topic");
    assert_eq!(remaining.len(), 1, "sibling token s2 must be retained");
    assert_eq!(remaining[0].token, Bytes::from_static(b"s2"));
}
