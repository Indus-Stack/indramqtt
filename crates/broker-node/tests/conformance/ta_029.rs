//! Conformance tests for management API operations against live clients (part 29).
//!
//! Proves that the broker supports client kickout, pubsub operations,
//! bulk kickout, client subscription listing, persistent session subscription listing,
//! client keepalive modification, bulk subscription installation,
//! keepalive property updates, listener action lifecycle, and listener
//! connection limits over real TCP sockets and the management API.

use super::support::*;
use reqwest::StatusCode;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

/// Kicking a live client via management API closes its live socket.
/// When the broker fails to close the socket of a kicked client,
/// `assert_eq!(read_res.unwrap(), 0, "kicked client socket returns EOF")` is the assertion that fails.
#[tokio::test]
async fn ta_029_kickout_client_disconnects_socket() {
    let kernel = spawn_kernel("ta-029-kick", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-kick", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.delete(format!("{base}/api/v5/clients/ta29-cli-kick"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("delete client in time")
    .expect("delete client send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let mut buf = [0u8; 16];
    let read_res = tokio::time::timeout(STEP, sock.read(&mut buf))
        .await
        .expect("socket read bound");
    assert_eq!(read_res.unwrap(), 0, "kicked client socket returns EOF");

    let not_found_res = tokio::time::timeout(
        STEP,
        http.delete(format!("{base}/api/v5/clients/ta29-nonexistent-client"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("delete nonexistent client in time")
    .expect("delete nonexistent client send");
    assert_eq!(not_found_res.status(), StatusCode::NOT_FOUND);

    kernel.finish().await;
}

/// The management API supports subscribe, publish, and unsubscribe against a live client.
/// When the broker fails to deliver the published message to the subscribed client,
/// `assert_eq!(payload, b"helloworld", "client receives payload published via API")` is the assertion that fails.
#[tokio::test]
async fn ta_029_pubsub_api_subscribe_publish_unsubscribe() {
    let kernel = spawn_kernel("ta-029-pubsub", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-pubsub", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let sub_res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/clients/ta29-cli-pubsub/subscribe"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta29/topic/pubsub",
                "qos": 0
            }))
            .send(),
    )
    .await
    .expect("subscribe in time")
    .expect("subscribe send");
    assert_eq!(sub_res.status(), StatusCode::OK);

    let pub_res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta29/topic/pubsub",
                "payload": "helloworld",
                "qos": 0
            }))
            .send(),
    )
    .await
    .expect("publish in time")
    .expect("publish send");
    assert_eq!(pub_res.status(), StatusCode::OK);

    let (p_head, p_body) = recv(&mut sock).await;
    assert_eq!(p_head & 0xF0, 0x30, "received publish packet");
    let topic_len = u16::from_be_bytes([p_body[0], p_body[1]]) as usize;
    let payload = &p_body[2 + topic_len..];
    assert_eq!(
        payload, b"helloworld",
        "client receives payload published via API"
    );

    let unsub_res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/clients/ta29-cli-pubsub/unsubscribe"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta29/topic/pubsub"
            }))
            .send(),
    )
    .await
    .expect("unsubscribe in time")
    .expect("unsubscribe send");
    assert_eq!(unsub_res.status(), StatusCode::NO_CONTENT);

    kernel.finish().await;
}

/// Kicking multiple clients in bulk closes all their live sockets.
/// When the broker fails to close sockets of bulk-kicked clients,
/// `assert_eq!(r1.unwrap(), 0, "first kicked client socket returns EOF")` is the assertion that fails.
#[tokio::test]
async fn ta_029_kickout_clients_bulk_disconnects_sockets() {
    let kernel = spawn_kernel("ta-029-bulk-kick", None).await;
    let mut sock1 = dial(kernel.mqtt_port).await;
    send(&mut sock1, &connect311("ta29-bulk-k1", true, 60)).await;
    let (h1, b1) = recv(&mut sock1).await;
    assert_eq!(h1, 0x20);
    assert_eq!(parse_connack311(&b1), (false, 0));

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect311("ta29-bulk-k2", true, 60)).await;
    let (h2, b2) = recv(&mut sock2).await;
    assert_eq!(h2, 0x20);
    assert_eq!(parse_connack311(&b2), (false, 0));

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/clients/kickout/bulk"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!(["ta29-bulk-k1", "ta29-bulk-k2"]))
            .send(),
    )
    .await
    .expect("bulk kick in time")
    .expect("bulk kick send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let mut buf = [0u8; 16];
    let r1 = tokio::time::timeout(STEP, sock1.read(&mut buf))
        .await
        .expect("socket 1 read bound");
    assert_eq!(r1.unwrap(), 0, "first kicked client socket returns EOF");

    let r2 = tokio::time::timeout(STEP, sock2.read(&mut buf))
        .await
        .expect("socket 2 read bound");
    assert_eq!(r2.unwrap(), 0, "second kicked client socket returns EOF");

    kernel.finish().await;
}

/// Querying client subscriptions returns active subscriptions and 404 for missing clients.
/// When the broker fails to return client subscriptions,
/// `assert_eq!(subs[0]["topic"], "ta29/list/sub", "subscription topic matches subscribed topic")` is the assertion that fails.
#[tokio::test]
async fn ta_029_list_client_subscriptions_live_client() {
    let kernel = spawn_kernel("ta-029-listsub", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let missing_res = tokio::time::timeout(
        STEP,
        http.get(format!(
            "{base}/api/v5/clients/ta29-cli-listsub/subscriptions"
        ))
        .bearer_auth(API_KEY)
        .send(),
    )
    .await
    .expect("missing client in time")
    .expect("missing client send");
    assert_eq!(missing_res.status(), StatusCode::NOT_FOUND);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-listsub", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let empty_res = tokio::time::timeout(
        STEP,
        http.get(format!(
            "{base}/api/v5/clients/ta29-cli-listsub/subscriptions"
        ))
        .bearer_auth(API_KEY)
        .send(),
    )
    .await
    .expect("empty subs in time")
    .expect("empty subs send");
    assert_eq!(empty_res.status(), StatusCode::OK);
    let empty_subs: Vec<serde_json::Value> = empty_res.json().await.expect("empty subs json");
    assert!(
        empty_subs.is_empty(),
        "client has no subscriptions initially"
    );

    send(&mut sock, &subscribe(1, &[("ta29/list/sub", 1)])).await;
    let (suback_head, suback_body) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);
    assert_eq!(suback_body, vec![0x00, 0x01, 0x01]);

    let list_res = tokio::time::timeout(
        STEP,
        http.get(format!(
            "{base}/api/v5/clients/ta29-cli-listsub/subscriptions"
        ))
        .bearer_auth(API_KEY)
        .send(),
    )
    .await
    .expect("list subs in time")
    .expect("list subs send");
    assert_eq!(list_res.status(), StatusCode::OK);
    let subs: Vec<serde_json::Value> = list_res.json().await.expect("subs json");
    assert_eq!(subs.len(), 1);
    assert_eq!(
        subs[0]["topic"], "ta29/list/sub",
        "subscription topic matches subscribed topic"
    );
    assert_eq!(subs[0]["qos"], 1, "subscription QoS matches subscribed QoS");

    kernel.finish().await;
}

/// Subscriptions of a persistent session remain queryable after client disconnect.
/// When the broker fails to retain persistent session subscriptions after disconnect,
/// `assert_eq!(subs_after[0]["topic"], "ta29/persist/sub", "persistent subscription survives disconnect")` is the assertion that fails.
#[tokio::test]
async fn ta_029_persist_list_subs_across_disconnect() {
    let kernel = spawn_kernel("ta-029-persist", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-persist", false, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(&mut sock, &subscribe(1, &[("ta29/persist/sub", 1)])).await;
    let (suback_head, _) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);

    send(&mut sock, &[0xE0, 0x00]).await;

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let list_res = tokio::time::timeout(
        STEP,
        http.get(format!(
            "{base}/api/v5/clients/ta29-cli-persist/subscriptions"
        ))
        .bearer_auth(API_KEY)
        .send(),
    )
    .await
    .expect("persist subs in time")
    .expect("persist subs send");
    assert_eq!(list_res.status(), StatusCode::OK);
    let subs_after: Vec<serde_json::Value> = list_res.json().await.expect("subs json");
    assert_eq!(subs_after.len(), 1);
    assert_eq!(
        subs_after[0]["topic"], "ta29/persist/sub",
        "persistent subscription survives disconnect"
    );
    assert_eq!(
        subs_after[0]["durable"], true,
        "persistent subscription marked durable"
    );

    kernel.finish().await;
}

/// Setting client keepalive updates the session keepalive and validates input.
/// When the broker fails to update client keepalive or validate input,
/// `assert_eq!(body["keepalive"], 3600, "client keepalive updated to 3600 seconds")` is the assertion that fails.
#[tokio::test]
async fn ta_029_set_client_props_keepalive_live_client() {
    let kernel = spawn_kernel("ta-029-props", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let not_found_res = tokio::time::timeout(
        STEP,
        http.put(format!(
            "{base}/api/v5/clients/ta29-missing-props/keepalive"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({"interval": 3600}))
        .send(),
    )
    .await
    .expect("missing props in time")
    .expect("missing props send");
    assert_eq!(not_found_res.status(), StatusCode::NOT_FOUND);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-props", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let bad_res = tokio::time::timeout(
        STEP,
        http.put(format!("{base}/api/v5/clients/ta29-cli-props/keepalive"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({"interval": "not_a_number"}))
            .send(),
    )
    .await
    .expect("bad props in time")
    .expect("bad props send");
    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);

    let ok_res = tokio::time::timeout(
        STEP,
        http.put(format!("{base}/api/v5/clients/ta29-cli-props/keepalive"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({"interval": 3600}))
            .send(),
    )
    .await
    .expect("ok props in time")
    .expect("ok props send");
    assert_eq!(ok_res.status(), StatusCode::OK);
    let body: serde_json::Value = ok_res.json().await.expect("props json");
    assert_eq!(
        body["keepalive"], 3600,
        "client keepalive updated to 3600 seconds"
    );

    kernel.finish().await;
}

/// Bulk subscribing multiple topics via management API installs all subscriptions and delivers messages.
/// When the broker fails to install bulk subscriptions or deliver messages,
/// `assert_eq!(p_head & 0xF0, 0x30, "client receives message on bulk-subscribed topic")` is the assertion that fails.
#[tokio::test]
async fn ta_029_bulk_subscribe_installs_multiple_subscriptions() {
    let kernel = spawn_kernel("ta-029-bulk-sub", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-bulksub", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let bulk_res = tokio::time::timeout(
        STEP,
        http.post(format!(
            "{base}/api/v5/clients/ta29-cli-bulksub/subscribe/bulk"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!([
            {"topic": "ta29/bulk/sub1", "qos": 0, "nl": 0, "rh": 0},
            {"topic": "ta29/bulk/sub2", "qos": 0, "nl": 0, "rh": 0}
        ]))
        .send(),
    )
    .await
    .expect("bulk sub in time")
    .expect("bulk sub send");
    assert_eq!(bulk_res.status(), StatusCode::OK);
    let subs: Vec<serde_json::Value> = bulk_res.json().await.expect("bulk sub json");
    assert_eq!(subs.len(), 2, "bulk subscribe installs two subscriptions");

    let pub_res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta29/bulk/sub1",
                "payload": "msg_bulk_1",
                "qos": 0
            }))
            .send(),
    )
    .await
    .expect("publish in time")
    .expect("publish send");
    assert_eq!(pub_res.status(), StatusCode::OK);

    let (p_head, p_body) = recv(&mut sock).await;
    assert_eq!(
        p_head & 0xF0,
        0x30,
        "client receives message on bulk-subscribed topic"
    );
    let topic_len = u16::from_be_bytes([p_body[0], p_body[1]]) as usize;
    let payload = &p_body[2 + topic_len..];
    assert_eq!(
        payload, b"msg_bulk_1",
        "received payload matches published bulk message"
    );

    kernel.finish().await;
}

/// Updating keepalive via management API modifies the client interval property.
/// When the broker fails to update client keepalive interval,
/// `assert_eq!(body["keepalive"], 11, "client keepalive updated to 11 seconds")` is the assertion that fails.
#[tokio::test]
async fn ta_029_keepalive_update_interval_on_live_client() {
    let kernel = spawn_kernel("ta-029-keepalive", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let not_found_res = tokio::time::timeout(
        STEP,
        http.put(format!("{base}/api/v5/clients/ta29-cli-keep/keepalive"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({"interval": 11}))
            .send(),
    )
    .await
    .expect("missing keepalive in time")
    .expect("missing keepalive send");
    assert_eq!(not_found_res.status(), StatusCode::NOT_FOUND);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta29-cli-keep", true, 300)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let ok_res = tokio::time::timeout(
        STEP,
        http.put(format!("{base}/api/v5/clients/ta29-cli-keep/keepalive"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({"interval": 11}))
            .send(),
    )
    .await
    .expect("ok keepalive in time")
    .expect("ok keepalive send");
    assert_eq!(ok_res.status(), StatusCode::OK);
    let body: serde_json::Value = ok_res.json().await.expect("keepalive json");
    assert_eq!(
        body["keepalive"], 11,
        "client keepalive updated to 11 seconds"
    );

    let get_res = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/clients/ta29-cli-keep"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get client in time")
    .expect("get client send");
    assert_eq!(get_res.status(), StatusCode::OK);
    let get_body: serde_json::Value = get_res.json().await.expect("get client json");
    assert_eq!(
        get_body["keepalive"], 11,
        "fetched client keepalive reflects updated value"
    );

    kernel.finish().await;
}

/// Stopping, starting, and restarting a listener dynamically controls socket acceptance.
/// When the broker fails to resume socket acceptance after listener restart,
/// `assert!(restart_connect.is_ok(), "client connects successfully after listener restart")` is the assertion that fails.
#[tokio::test]
async fn ta_029_action_listeners_stop_start_restart() {
    let kernel = spawn_kernel("ta-029-action-ls", None).await;
    let mut sock0 = dial(kernel.mqtt_port).await;
    send(&mut sock0, &connect311("ta29-act-0", true, 60)).await;
    let (h0, b0) = recv(&mut sock0).await;
    assert_eq!(h0, 0x20);
    assert_eq!(parse_connack311(&b0), (false, 0));

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let stop_res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/listeners/tcp:default/stop"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("stop listener in time")
    .expect("stop listener send");
    assert_eq!(stop_res.status(), StatusCode::OK);

    let stopped_connect = tokio::time::timeout(
        Duration::from_millis(500),
        TcpStream::connect(("127.0.0.1", kernel.mqtt_port)),
    )
    .await;
    assert!(
        stopped_connect.map_or(true, |r| r.is_err()),
        "TCP connection refused or timed out while listener stopped"
    );

    let restart_res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/listeners/tcp:default/restart"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("restart listener in time")
    .expect("restart listener send");
    assert_eq!(restart_res.status(), StatusCode::OK);

    let restart_connect =
        tokio::time::timeout(STEP, TcpStream::connect(("127.0.0.1", kernel.mqtt_port)))
            .await
            .expect("connect bound");
    assert!(
        restart_connect.is_ok(),
        "client connects successfully after listener restart"
    );

    let mut sock1 = restart_connect.unwrap();
    send(&mut sock1, &connect311("ta29-act-1", true, 60)).await;
    let (h1, b1) = recv(&mut sock1).await;
    assert_eq!(h1, 0x20);
    assert_eq!(parse_connack311(&b1), (false, 0));

    kernel.finish().await;
}

/// Default max_connections is reported by the API and enforced on live connections.
/// When the broker fails to report max_connections or enforce the connection limit,
/// `assert!(closed, "excess connection exceeding max_connections is closed")` is the assertion that fails.
#[tokio::test]
async fn ta_029_max_connection_default_and_limit_enforced() {
    let kernel = spawn_kernel("ta-029-maxconn", Some(1)).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v5/listeners/tcp:default"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get listener in time")
    .expect("get listener send");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("listener json");
    assert_eq!(
        body["max_connections"], 1,
        "listener reports max_connections limit"
    );

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(&mut sock1, &connect311("ta29-max-1", true, 60)).await;
    let (h1, b1) = recv(&mut sock1).await;
    assert_eq!(h1, 0x20);
    assert_eq!(parse_connack311(&b1), (false, 0));

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect311("ta29-max-2", true, 60)).await;
    let mut buf = [0u8; 16];
    let read_res = tokio::time::timeout(STEP, sock2.read(&mut buf))
        .await
        .expect("read bound");
    let closed = matches!(read_res, Ok(0) | Err(_));
    assert!(
        closed,
        "excess connection exceeding max_connections is closed"
    );

    kernel.finish().await;
}
