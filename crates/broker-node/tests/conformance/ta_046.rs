use super::support::*;
use tokio::io::AsyncReadExt;

/// Boots a kernel with custom settings without the command-line anonymous override.
async fn boot_kernel_strict_auth(name: &str, extra_toml: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", tag(name));
        let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"lc-{run_tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
                 \n\
                 [listeners.tcp]\n\
                 bind = \"127.0.0.1:{mqtt_port}\"\n\
                 native = true\n\
                 \n\
                 [listeners.ws]\n\
                 bind = \"127.0.0.1:{ws_port}\"\n\
                 native = true\n\
                 \n\
                 [listeners.api]\n\
                 bind = \"127.0.0.1:{api_port}\"\n\
                 \n\
                 [logging]\n\
                 level = \"warn\"\n\
                 {extra_toml}",
                scratch.display(),
            ),
        )
        .expect("write indra.toml");
        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn real kernel");
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = std::time::Instant::now() + BOOT;
        loop {
            let up = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(text) = res.text().await {
                    if text == "OK"
                        && tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
                            .await
                            .is_ok()
                        && tokio::net::TcpStream::connect(("127.0.0.1", ws_port))
                            .await
                            .is_ok()
                    {
                        return Kernel {
                            child,
                            mqtt_port,
                            ws_port,
                            api_port,
                            scratch,
                            config_dir,
                        };
                    }
                }
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                panic!("kernel never opened API {api_port} and MQTT {mqtt_port}");
            }
            if let Ok(Some(_status)) = child.try_wait() {
                let _ = std::fs::remove_dir_all(&scratch);
                let _ = std::fs::remove_dir_all(&config_dir);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    panic!("kernel failed to boot after 3 attempts");
}

/// A client sends CONNECT. The broker accepts the connection and returns CONNACK.
/// When the broker fails to accept the CONNECT packet,
/// `assert_eq!(head, 0x20, "broker sends CONNACK upon receiving CONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_sent_receives_connack() {
    let kernel = spawn_kernel("ta046-conn", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta46-conn-sent", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK upon receiving CONNECT");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false for clean start");
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A client pipelines CONNECT and DISCONNECT in one payload.
/// The broker sends CONNACK and closes the socket immediately upon processing DISCONNECT.
/// When the broker fails to close the socket upon processing pipelined DISCONNECT,
/// `assert!(matches!(closed, Ok(Err(_))), "socket closes immediately upon processing pipelined DISCONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_046_disconnect_pipelined_after_connect_closes_socket() {
    let kernel = spawn_kernel("ta046-disc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    let mut batch = connect311("ta46-pipe-disc", true, 60);
    batch.extend_from_slice(&[0xE0, 0x00]);
    send(&mut sock, &batch).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker responds with CONNACK to pipelined CONNECT"
    );
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes immediately upon processing pipelined DISCONNECT"
    );
    kernel.finish().await;
}

/// A client sends a message before CONNECT.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket upon non-CONNECT first packet,
/// `assert_eq!(n, 0, "socket closes without reply when packet is sent before CONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_046_message_sent_before_connect_closes_socket() {
    let kernel = spawn_kernel("ta046-pre", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &publish311("ta46/pre/connect", 0, 0, false, b"pre-payload"),
    )
    .await;

    let mut buf = [0u8; 16];
    let res = tokio::time::timeout(STEP, sock.read(&mut buf)).await;
    let n = res
        .expect("read does not time out")
        .expect("socket read succeeds");
    assert_eq!(
        n, 0,
        "socket closes without reply when packet is sent before CONNECT"
    );
    kernel.finish().await;
}

/// A client pipelines messages behind a CONNECT that fails authentication.
/// The broker sends CONNACK with error and closes the connection without processing pipelined messages.
/// When the broker processes pipelined messages after failed authentication,
/// `assert!(matches!(closed, Ok(Err(_))), "socket closes on CONNACK failure; pipelined messages are dropped")` is the assertion that fails.
#[tokio::test]
async fn ta_046_pipelined_messages_discarded_on_connack_fail() {
    let kernel =
        boot_kernel_strict_auth("ta046-cfail", "\n[auth]\nallow_anonymous = false\n").await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut batch = connect311("ta46-fail-c", true, 60);
    batch.extend_from_slice(&publish311("ta46/fail/pub", 1, 1, false, b"dropped"));
    batch.extend_from_slice(&subscribe(2, &[("ta46/fail/sub", 1)]));
    send(&mut sock, &batch).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker replies with CONNACK on auth failure");
    let (_, code) = parse_connack311(&body);
    assert_eq!(
        code, 5,
        "CONNACK return code indicates not authorized (code 5)"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes on CONNACK failure; pipelined messages are dropped"
    );
    kernel.finish().await;
}

/// A client pipelines messages behind a CONNECT that succeeds.
/// The broker returns CONNACK, processes pipelined messages, and sends their acknowledgements.
/// When the broker fails to process pipelined messages after CONNACK success,
/// `assert_eq!(head_puback, 0x40, "pipelined PUBLISH receives PUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_046_pipelined_messages_processed_on_connack_success() {
    let kernel = spawn_kernel("ta046-csucc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut batch = connect311("ta46-succ-c", true, 60);
    batch.extend_from_slice(&publish311("ta46/succ/pub", 1, 1, false, b"payload"));
    batch.extend_from_slice(&subscribe(2, &[("ta46/succ/sub", 1)]));
    send(&mut sock, &batch).await;

    let (head_connack, body_connack) = recv(&mut sock).await;
    assert_eq!(head_connack, 0x20, "broker returns CONNACK");
    let (_, code) = parse_connack311(&body_connack);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let (head_puback, body_puback) = recv(&mut sock).await;
    assert_eq!(head_puback, 0x40, "pipelined PUBLISH receives PUBACK");
    assert_eq!(
        &body_puback[..2],
        &1u16.to_be_bytes(),
        "PUBACK packet ID matches"
    );

    let (head_suback, body_suback) = recv(&mut sock).await;
    assert_eq!(head_suback, 0x90, "pipelined SUBSCRIBE receives SUBACK");
    assert_eq!(
        &body_suback[..2],
        &2u16.to_be_bytes(),
        "SUBACK packet ID matches"
    );

    kernel.finish().await;
}

/// A client pipelines a batch of messages after CONNECT.
/// The broker receives and executes each pipelined message in order after CONNACK.
/// When the broker fails to complete all pipelined operations,
/// `assert_eq!(head_pingresp, 0xD0, "pipelined PINGREQ receives PINGRESP after CONNECT and messages")` is the assertion that fails.
#[tokio::test]
async fn ta_046_pipelined_batch_messages_after_connect_processed() {
    let kernel = spawn_kernel("ta046-batch", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut batch = connect311("ta46-batch-c", true, 60);
    batch.extend_from_slice(&publish311("ta46/batch/p1", 1, 1, false, b"m1"));
    batch.extend_from_slice(&subscribe(2, &[("ta46/batch/sub", 1)]));
    batch.extend_from_slice(&publish311("ta46/batch/p2", 3, 1, false, b"m2"));
    batch.extend_from_slice(&[0xC0, 0x00]); // PINGREQ
    send(&mut sock, &batch).await;

    let (head_connack, body_connack) = recv(&mut sock).await;
    assert_eq!(head_connack, 0x20, "broker returns CONNACK");
    let (_, code) = parse_connack311(&body_connack);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let (head_pub1, body_pub1) = recv(&mut sock).await;
    assert_eq!(head_pub1, 0x40, "first PUBLISH receives PUBACK");
    assert_eq!(&body_pub1[..2], &1u16.to_be_bytes());

    let (head_sub, body_sub) = recv(&mut sock).await;
    assert_eq!(head_sub, 0x90, "SUBSCRIBE receives SUBACK");
    assert_eq!(&body_sub[..2], &2u16.to_be_bytes());

    let (head_pub2, body_pub2) = recv(&mut sock).await;
    assert_eq!(head_pub2, 0x40, "second PUBLISH receives PUBACK");
    assert_eq!(&body_pub2[..2], &3u16.to_be_bytes());

    let (head_pingresp, _) = recv(&mut sock).await;
    assert_eq!(
        head_pingresp, 0xD0,
        "pipelined PINGREQ receives PINGRESP after CONNECT and messages"
    );

    kernel.finish().await;
}

/// A client sends CONNECT with reserved fixed header flags set.
/// The broker rejects the packet as malformed and closes the socket without reply.
/// When the broker fails to close the socket on invalid fixed header flags,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with reserved fixed header flags closes socket without reply")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_reserved_fixed_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta046-res-fh", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut packet = connect311("ta46-res-fh-c", true, 60);
    packet[0] = 0x18; // type 1 (CONNECT), flags 0x08 (reserved bit 3 set)
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with reserved fixed header flags closes socket without reply"
    );
    kernel.finish().await;
}

/// A client sends CONNECT containing an invalid UTF-8 byte sequence in the client identifier.
/// The broker rejects the packet and closes the socket without reply.
/// When the broker fails to close the socket on malformed UTF-8 client identifier,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with malformed UTF-8 client identifier closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_bad_utf8_client_id_closes_socket() {
    let kernel = spawn_kernel("ta046-bad-cid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let client_id_bytes = [b'c', b'l', b'i', 0xE0, 0x80];
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&(client_id_bytes.len() as u16).to_be_bytes());
    rest.extend_from_slice(&client_id_bytes);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed UTF-8 client identifier closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT containing an invalid UTF-8 byte sequence in the will topic.
/// The broker rejects the packet and closes the socket without reply.
/// When the broker fails to close the socket on malformed UTF-8 will topic,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with malformed UTF-8 will topic closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_bad_utf8_will_topic_closes_socket() {
    let kernel = spawn_kernel("ta046-bad-wt", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_topic_bytes = [b'w', b'i', b'l', b'l', 0xE0, 0x80];
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x06];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta46-bad-wt"));
    rest.extend_from_slice(&(will_topic_bytes.len() as u16).to_be_bytes());
    rest.extend_from_slice(&will_topic_bytes);
    rest.extend_from_slice(&5u16.to_be_bytes());
    rest.extend_from_slice(b"hello");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed UTF-8 will topic closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a username and no password.
/// The broker accepts the credentials under anonymous allowance and returns CONNACK code 0.
/// When the broker fails to accept CONNECT with username and no password,
/// `assert_eq!(head, 0x20, "broker sends CONNACK for CONNECT with username and no password")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_username_no_password_accepted() {
    let kernel = spawn_kernel("ta046-unopw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x80];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta46-u-nopw"));
    rest.extend_from_slice(&mqtt_str("ta46user"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with username and no password"
    );
    let (present, code) = parse_connack311(&body);
    assert!(!present);
    assert_eq!(code, 0, "return code is 0");
    kernel.finish().await;
}

/// A client sends CONNECT with a username and password.
/// The broker accepts the credentials and returns CONNACK code 0.
/// When the broker fails to accept CONNECT with username and password,
/// `assert_eq!(head, 0x20, "broker sends CONNACK for CONNECT with username and password")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_username_and_password_accepted() {
    let kernel = spawn_kernel("ta046-upw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC0];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta46-u-pw"));
    rest.extend_from_slice(&mqtt_str("ta46user"));
    rest.extend_from_slice(&mqtt_str("ta46password"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with username and password"
    );
    let (present, code) = parse_connack311(&body);
    assert!(!present);
    assert_eq!(code, 0, "return code is 0");
    kernel.finish().await;
}

/// A client sends CONNECT with a last will and no username or password.
/// The broker accepts the connection and returns CONNACK code 0.
/// When the broker fails to accept CONNECT with will and no credentials,
/// `assert_eq!(head, 0x20, "broker sends CONNACK for CONNECT with will and no credentials")` is the assertion that fails.
#[tokio::test]
async fn ta_046_connect_will_no_credentials_accepted() {
    let kernel = spawn_kernel("ta046-willnocred", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x04];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta46-will-nocred"));
    rest.extend_from_slice(&mqtt_str("ta46/will"));
    rest.extend_from_slice(&3u16.to_be_bytes());
    rest.extend_from_slice(b"bye");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with will and no credentials"
    );
    let (present, code) = parse_connack311(&body);
    assert!(!present);
    assert_eq!(code, 0, "return code is 0");
    kernel.finish().await;
}
