use super::support::*;

/// Asserts that no MQTT packet arrives on `sock` within `QUIET`.
async fn assert_no_packet(sock: &mut tokio::net::TcpStream, label: &str) {
    let outcome = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(outcome.is_err(), "{label}");
}

/// Replaces the built-in authorization catch-all rules through the v5 API.
async fn set_catch_all_rules(api_port: u16, rules: serde_json::Value) {
    let url = format!(
        "http://127.0.0.1:{api_port}/api/v5/authorization/sources/built_in_database/rules/all"
    );
    let resp = reqwest::Client::new()
        .post(&url)
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({ "rules": rules }))
        .send()
        .await
        .expect("post catch-all rules");
    assert_eq!(resp.status().as_u16(), 204, "catch-all rules update");
}

/// When authorizers are present and return undecided on a will topic,
/// the default deny policy suppresses will delivery on ungraceful disconnect.
/// Fails inside `assert_no_packet` if an undecided will is delivered.
#[tokio::test]
async fn ta_104_will_publish_undecided_with_authorizer_present_denies() {
    let kernel = spawn_kernel("ta104-will-undec-authz", None).await;
    set_catch_all_rules(
        kernel.api_port,
        serde_json::json!([
            { "action": "subscribe", "permission": "allow", "topic": "ta104/will/+" },
            { "action": "publish", "permission": "allow", "topic": "ta104/will/allowed" },
            { "action": "publish", "permission": "deny", "topic": "other/#" }
        ]),
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    connect_client(&mut sub, "ta104-wu-sub", true, 60).await;
    send(&mut sub, &subscribe(1, &[("ta104/will/+", 0)])).await;
    let (sub_head, sub_body) = recv(&mut sub).await;
    assert_eq!(sub_head, 0x90, "SUBACK packet type");
    assert_eq!(sub_body.get(2).copied(), Some(0x00), "SUBACK grants QoS 0");

    // Positive control: an explicitly allowed will delivers on ungraceful disconnect.
    let mut pub_ok = dial(kernel.mqtt_port).await;
    send(
        &mut pub_ok,
        &connect311_will("ta104-wu-ok", 60, "ta104/will/allowed", b"ok"),
    )
    .await;
    assert_eq!(
        parse_connack311(&recv(&mut pub_ok).await.1).1,
        0,
        "positive control CONNECT accepted"
    );
    drop(pub_ok);
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30, "positive control PUBLISH packet type");
    assert_eq!(
        parse_publish(head, &body).payload,
        b"ok",
        "allowed will delivers on ungraceful disconnect"
    );

    // Undecided will topic with authorizer rules present is denied under default no_match=deny.
    let mut pub_undecided = dial(kernel.mqtt_port).await;
    send(
        &mut pub_undecided,
        &connect311_will("ta104-wu-undecided", 60, "ta104/will/undecided", b"nope"),
    )
    .await;
    assert_eq!(
        parse_connack311(&recv(&mut pub_undecided).await.1).1,
        0,
        "CONNECT with undecided will topic accepted"
    );
    drop(pub_undecided);
    assert_no_packet(
        &mut sub,
        "undecided will with authorizers present must not be delivered",
    )
    .await;

    kernel.finish().await;
}
