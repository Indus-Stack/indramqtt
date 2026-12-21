use super::support::*;

/// Queries `/api/v1/clients/{client_id}` and returns the decoded JSON object.
async fn fetch_client_detail(api_port: u16, client_id: &str) -> serde_json::Value {
    let url = format!("http://127.0.0.1:{api_port}/api/v1/clients/{client_id}");
    let resp = tokio::time::timeout(
        STEP,
        reqwest::Client::new().get(&url).bearer_auth(API_KEY).send(),
    )
    .await
    .expect("get client detail in time")
    .expect("get client detail");
    assert_eq!(resp.status().as_u16(), 200, "client detail status 200");
    resp.json().await.expect("client detail json")
}

/// Builds an MQTT 5 QoS 0 PUBLISH packet carrying one raw string property.
fn publish5_with_raw_str_prop(
    topic: &str,
    prop_id: u8,
    raw_bytes: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut props = vec![prop_id];
    props.extend_from_slice(&(raw_bytes.len() as u16).to_be_bytes());
    props.extend_from_slice(raw_bytes);

    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(payload);

    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Asserts that an MQTT 5 client receives DISCONNECT 0x81 and its socket closes,
/// while `sibling` remains connected.
async fn assert_malformed_disconnects_only_sender(
    bad: &mut tokio::net::TcpStream,
    sibling: &mut tokio::net::TcpStream,
    label: &str,
) {
    let (head, body) = recv(bad).await;
    assert_eq!(head, 0xE0, "{label}: v5 malformed property gets DISCONNECT");
    assert_eq!(body, vec![0x81], "{label}: v5 DISCONNECT reason is 0x81");
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(bad)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{label}: socket closes after DISCONNECT 0x81"
    );

    send(sibling, &[0xC0, 0x00]).await;
    let (ping_head, ping_body) = recv(sibling).await;
    assert_eq!(ping_head, 0xD0, "{label}: sibling stays connected");
    assert!(ping_body.is_empty());
}

/// Connecting with MQTT 3.1.1 records `proto_ver` 4 and `proto_name` "MQTT".
/// Fails at `assert_eq!(detail["proto_ver"], serde_json::json!(4), ...)` if broken.
#[tokio::test]
async fn ta_105_mqtt_v311_connection_reports_proto_ver_4() {
    let kernel = spawn_kernel("ta105-v311", None).await;
    let mut cli = dial(kernel.mqtt_port).await;
    assert!(
        !connect_client(&mut cli, "ta105-v311-cli", true, 60).await,
        "MQTT 3.1.1 clean session"
    );

    let detail = fetch_client_detail(kernel.api_port, "ta105-v311-cli").await;
    assert_eq!(
        detail["proto_ver"],
        serde_json::json!(4),
        "MQTT 3.1.1 reports proto_ver 4"
    );
    assert_eq!(
        detail["proto_name"],
        serde_json::json!("MQTT"),
        "MQTT 3.1.1 reports proto_name MQTT"
    );
    assert_eq!(detail["connected"], serde_json::json!(true));
    kernel.finish().await;
}

/// Connecting with MQTT 5 records `proto_ver` 5 and `proto_name` "MQTT".
/// Fails at `assert_eq!(detail["proto_ver"], serde_json::json!(5), ...)` if broken.
#[tokio::test]
async fn ta_105_mqtt_v5_connection_reports_proto_ver_5() {
    let kernel = spawn_kernel("ta105-v5", None).await;
    let mut cli = dial(kernel.mqtt_port).await;
    send(&mut cli, &connect5("ta105-v5-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut cli).await;
    assert_eq!(head, 0x20, "MQTT 5 CONNACK packet type");
    assert_eq!(parse_connack5(&body).1, 0, "MQTT 5 CONNACK reason is 0");

    let detail = fetch_client_detail(kernel.api_port, "ta105-v5-cli").await;
    assert_eq!(
        detail["proto_ver"],
        serde_json::json!(5),
        "MQTT 5 reports proto_ver 5"
    );
    assert_eq!(
        detail["proto_name"],
        serde_json::json!("MQTT"),
        "MQTT 5 reports proto_name MQTT"
    );
    assert_eq!(detail["connected"], serde_json::json!(true));
    kernel.finish().await;
}

/// Publishing with a UTF-16 surrogate in Content Type sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![0x81], ...)` if surrogate bytes are accepted.
#[tokio::test]
async fn ta_105_publish_content_type_utf8_must_not_surrogate_rejected() {
    let kernel = spawn_kernel("ta105-ct-surr", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5("ta105-ct-sib", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, &connect5("ta105-ct-bad", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut bad).await.1).1, 0);

    let pkt = publish5_with_raw_str_prop("ta105/ct", 0x03, b"text/\xED\xA0\x80", b"hi");
    send(&mut bad, &pkt).await;
    assert_malformed_disconnects_only_sender(&mut bad, &mut sibling, "content_type_surrogate")
        .await;
    kernel.finish().await;
}

/// Publishing with a UTF-16 surrogate in Response Topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![0x81], ...)` if surrogate bytes are accepted.
#[tokio::test]
async fn ta_105_publish_response_topic_utf8_must_not_surrogate_rejected() {
    let kernel = spawn_kernel("ta105-rt-surr", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5("ta105-rt-sib", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, &connect5("ta105-rt-bad", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut bad).await.1).1, 0);

    let pkt = publish5_with_raw_str_prop("ta105/rt", 0x08, b"reply/\xED\xA0\x80", b"hi");
    send(&mut bad, &pkt).await;
    assert_malformed_disconnects_only_sender(&mut bad, &mut sibling, "response_topic_surrogate")
        .await;
    kernel.finish().await;
}

/// Connecting with MQTT 3.1 (`MQIsdp`, protocol level 3) records `proto_ver` 3 and `proto_name` "MQIsdp".
/// Fails at `assert_eq!(detail["proto_ver"], serde_json::json!(3), ...)` if broken.
#[tokio::test]
async fn ta_105_mqtt_v31_connection_reports_proto_ver_3() {
    let kernel = spawn_kernel("ta105-v31", None).await;
    let mut cli = dial(kernel.mqtt_port).await;
    send(&mut cli, &connect31("ta105-v31-cli", 60)).await;
    let (head, body) = recv(&mut cli).await;
    assert_eq!(head, 0x20, "MQTT 3.1 CONNACK packet type");
    assert_eq!(parse_connack311(&body).1, 0, "MQTT 3.1 CONNACK reason is 0");

    let detail = fetch_client_detail(kernel.api_port, "ta105-v31-cli").await;
    assert_eq!(
        detail["proto_ver"],
        serde_json::json!(3),
        "MQTT 3.1 reports proto_ver 3"
    );
    assert_eq!(
        detail["proto_name"],
        serde_json::json!("MQIsdp"),
        "MQTT 3.1 reports proto_name MQIsdp"
    );
    assert_eq!(detail["connected"], serde_json::json!(true));
    kernel.finish().await;
}

/// Publishing with a C0 control character (`U+0001`) in Content Type sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![0x81], ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_105_publish_content_type_utf8_should_not_control_char_rejected() {
    let kernel = spawn_kernel("ta105-ct-ctrl", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5("ta105-ct-ctrl-sib", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, &connect5("ta105-ct-ctrl-bad", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut bad).await.1).1, 0);

    let pkt = publish5_with_raw_str_prop("ta105/ct-ctrl", 0x03, b"text/\x01plain", b"hi");
    send(&mut bad, &pkt).await;
    assert_malformed_disconnects_only_sender(&mut bad, &mut sibling, "content_type_control_char")
        .await;
    kernel.finish().await;
}

/// Publishing with a C0 control character (`U+0001`) in Response Topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![0x81], ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_105_publish_response_topic_utf8_should_not_control_char_rejected() {
    let kernel = spawn_kernel("ta105-rt-ctrl", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5("ta105-rt-ctrl-sib", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, &connect5("ta105-rt-ctrl-bad", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut bad).await.1).1, 0);

    let pkt = publish5_with_raw_str_prop("ta105/rt-ctrl", 0x08, b"reply/\x01topic", b"hi");
    send(&mut bad, &pkt).await;
    assert_malformed_disconnects_only_sender(&mut bad, &mut sibling, "response_topic_control_char")
        .await;
    kernel.finish().await;
}
