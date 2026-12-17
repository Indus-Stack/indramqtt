//! Integration tests for Datalayers and Doris connector lifecycle and start/stop behaviour.

use std::sync::Arc;
use std::time::Duration;

use axum::{extract::State, http::StatusCode as AxumStatusCode, routing::post, Router};
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use parking_lot::Mutex;
use reqwest::StatusCode;
use serde_json::json;

/// Start the management API on a loopback socket.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let mut re_cfg = state.rule_engine_config.get();
    re_cfg.ssrf.allow_cidrs.push("127.0.0.1/32".to_string());
    state
        .rule_engine_config
        .replace(re_cfg)
        .expect("allow loopback ssrf in test server");
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state)
}

/// Start a loopback HTTP write receiver and return its base URL and captured bodies.
async fn start_http_receiver(status: AxumStatusCode) -> (String, Arc<Mutex<Vec<String>>>) {
    let bodies: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    async fn handle_write(
        State((state, code)): State<(Arc<Mutex<Vec<String>>>, AxumStatusCode)>,
        body: String,
    ) -> AxumStatusCode {
        state.lock().push(body);
        code
    }
    let app = Router::new()
        .route("/write", post(handle_write))
        .route(
            "/api/:db/:table/_stream_load",
            axum::routing::put(handle_write),
        )
        .with_state((Arc::clone(&bodies), status));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind receiver");
    let port = listener.local_addr().expect("receiver addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve receiver");
    });
    (format!("http://127.0.0.1:{port}"), bodies)
}

/// Mint an administrator API key for test requests.
fn mint_admin_key(state: &ApiState) -> String {
    let mut admin_new = NewApiKey::new("test-admin-key");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

/// Build an HTTP client with a 10-second request timeout.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build client")
}

/// Poll action metrics until `field` reaches `want` within a 5-second bound.
async fn wait_for_action_metric(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    action_id: &str,
    field: &str,
    want: u64,
) -> serde_json::Value {
    for _ in 0..100 {
        let res = client
            .get(format!("{base_url}/api/v5/actions/{action_id}/metrics"))
            .bearer_auth(token)
            .send()
            .await
            .expect("get action metrics");
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.expect("parse metrics json");
        if body["metrics"][field].as_u64().unwrap_or(0) >= want {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("action {action_id} metric {field} did not reach {want} within 5s");
}

#[tokio::test]
async fn tr_080_datalayers_start_stop() {
    let (dl_url, _bodies) = start_http_receiver(AxumStatusCode::NO_CONTENT).await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-ss",
            "server": dl_url,
            "database": "mqtt",
            "table": "mqtt"
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let probe_res = client
        .post(format!("{base_url}/api/v5/actions_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-ss-act",
            "connector": "tr080-dl-ss",
            "server": dl_url,
            "database": "mqtt",
            "table": "mqtt",
            "parameters": {}
        }))
        .send()
        .await
        .expect("probe action");
    assert_eq!(probe_res.status(), StatusCode::NO_CONTENT);

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-ss-act",
            "connector": "tr080-dl-ss",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);
    let act_body: serde_json::Value = act_res.json().await.expect("parse action");
    assert_eq!(act_body["status"], json!("connected"));

    let start_res = client
        .post(format!("{base_url}/api/v5/actions/tr080-dl-ss-act/start"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("start action");
    assert_eq!(start_res.status(), StatusCode::NO_CONTENT);

    let get_act = client
        .get(format!("{base_url}/api/v5/actions/tr080-dl-ss-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get action");
    assert_eq!(get_act.status(), StatusCode::OK);
    let get_act_body: serde_json::Value = get_act.json().await.expect("parse action");
    assert_eq!(get_act_body["enable"], json!(true));
    assert_eq!(get_act_body["status"], json!("connected"));

    let stop_res = client
        .post(format!("{base_url}/api/v5/actions/tr080-dl-ss-act/stop"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop action");
    assert_eq!(stop_res.status(), StatusCode::NO_CONTENT);

    let stopped_act = client
        .get(format!("{base_url}/api/v5/actions/tr080-dl-ss-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stopped action");
    assert_eq!(stopped_act.status(), StatusCode::OK);
    let stopped_act_body: serde_json::Value =
        stopped_act.json().await.expect("parse stopped action");
    assert_eq!(stopped_act_body["enable"], json!(false));

    let restart_res = client
        .post(format!("{base_url}/api/v5/actions/tr080-dl-ss-act/start"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("restart action");
    assert_eq!(restart_res.status(), StatusCode::NO_CONTENT);

    let restarted_act = client
        .get(format!("{base_url}/api/v5/actions/tr080-dl-ss-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get restarted action");
    assert_eq!(restarted_act.status(), StatusCode::OK);
    let restarted_act_body: serde_json::Value =
        restarted_act.json().await.expect("parse restarted action");
    assert_eq!(restarted_act_body["enable"], json!(true));
    assert_eq!(restarted_act_body["status"], json!("connected"));

    let disable_res = client
        .put(format!(
            "{base_url}/api/v5/connectors/tr080-dl-ss/enable/false"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("disable connector");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);

    let get_conn = client
        .get(format!("{base_url}/api/v5/connectors/tr080-dl-ss"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get connector");
    assert_eq!(get_conn.status(), StatusCode::OK);
    let get_conn_body: serde_json::Value = get_conn.json().await.expect("parse connector");
    assert_eq!(get_conn_body["enable"], json!(false));
}

#[tokio::test]
async fn tr_080_datalayers_lifecycle() {
    let (dl_url, bodies) = start_http_receiver(AxumStatusCode::NO_CONTENT).await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-lc",
            "server": dl_url,
            "database": "mqtt",
            "table": "mqtt",
            "field_columns": ["temp"]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);
    let conn_body: serde_json::Value = conn_res.json().await.expect("parse connector");
    assert_eq!(conn_body["status"], json!("connected"));
    assert_eq!(conn_body["enable"], json!(true));

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-lc-act",
            "connector": "tr080-dl-lc",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "tr080-dl-lc-rule",
            "name": "tr080-dl-lc-rule",
            "sql": "SELECT * FROM \"tr080/lc\"",
            "actions": ["tr080-dl-lc-act"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    let pub1 = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr080/lc",
            "payload": "{\"temp\": 21.5}",
            "qos": 0
        }))
        .send()
        .await
        .expect("publish first message");
    assert_eq!(pub1.status(), StatusCode::ACCEPTED);
    wait_for_action_metric(&client, &base_url, &token, "tr080-dl-lc-act", "success", 1).await;
    assert_eq!(bodies.lock().len(), 1);

    let stop1 = client
        .post(format!("{base_url}/api/v5/connectors/tr080-dl-lc/stop"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop connector");
    assert_eq!(stop1.status(), StatusCode::NO_CONTENT);

    let get_stopped = client
        .get(format!("{base_url}/api/v5/connectors/tr080-dl-lc"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stopped connector");
    assert_eq!(get_stopped.status(), StatusCode::OK);
    let stopped_body: serde_json::Value = get_stopped.json().await.expect("parse stopped");
    assert_eq!(stopped_body["enable"], json!(false));

    let stop2 = client
        .post(format!("{base_url}/api/v5/connectors/tr080-dl-lc/stop"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop connector again");
    assert_eq!(stop2.status(), StatusCode::NO_CONTENT);

    let pub_while_stopped = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr080/lc",
            "payload": "{\"temp\": 22.5}",
            "qos": 0
        }))
        .send()
        .await
        .expect("publish while stopped");
    assert_eq!(pub_while_stopped.status(), StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        bodies.lock().len(),
        1,
        "stopped connector must not deliver new messages"
    );

    let restart = client
        .post(format!("{base_url}/api/v5/connectors/tr080-dl-lc/restart"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("restart connector");
    assert_eq!(restart.status(), StatusCode::NO_CONTENT);

    let get_restarted = client
        .get(format!("{base_url}/api/v5/connectors/tr080-dl-lc"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get restarted connector");
    assert_eq!(get_restarted.status(), StatusCode::OK);
    let restarted_body: serde_json::Value = get_restarted.json().await.expect("parse restarted");
    assert_eq!(restarted_body["enable"], json!(true));
    assert_eq!(restarted_body["status"], json!("connected"));

    let pub2 = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr080/lc",
            "payload": "{\"temp\": 23.5}",
            "qos": 0
        }))
        .send()
        .await
        .expect("publish after restart");
    assert_eq!(pub2.status(), StatusCode::ACCEPTED);
    wait_for_action_metric(&client, &base_url, &token, "tr080-dl-lc-act", "success", 2).await;
    assert_eq!(bodies.lock().len(), 2);

    let del_rule = client
        .delete(format!("{base_url}/api/v5/rules/tr080-dl-lc-rule"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete rule");
    assert_eq!(del_rule.status(), StatusCode::NO_CONTENT);

    let del_act = client
        .delete(format!("{base_url}/api/v5/actions/tr080-dl-lc-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete action");
    assert_eq!(del_act.status(), StatusCode::NO_CONTENT);

    let del_conn = client
        .delete(format!("{base_url}/api/v5/connectors/tr080-dl-lc"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete connector");
    assert_eq!(del_conn.status(), StatusCode::NO_CONTENT);

    let get_gone = client
        .get(format!("{base_url}/api/v5/connectors/tr080-dl-lc"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get deleted connector");
    assert_eq!(get_gone.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn tr_080_doris_start_stop() {
    let (doris_url, _bodies) = start_http_receiver(AxumStatusCode::OK).await;
    let host_port = doris_url.trim_start_matches("http://");
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "doris",
            "name": "tr080-doris-ss",
            "server": host_port,
            "database": "mqtt",
            "table": "t_mqtt_msg"
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let probe_res = client
        .post(format!("{base_url}/api/v5/actions_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "doris",
            "name": "tr080-doris-ss-act",
            "connector": "tr080-doris-ss",
            "server": host_port,
            "database": "mqtt",
            "table": "t_mqtt_msg",
            "parameters": {}
        }))
        .send()
        .await
        .expect("probe action");
    assert_eq!(probe_res.status(), StatusCode::NO_CONTENT);

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "doris",
            "name": "tr080-doris-ss-act",
            "connector": "tr080-doris-ss",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);
    let act_body: serde_json::Value = act_res.json().await.expect("parse action");
    assert_eq!(act_body["status"], json!("connected"));

    let start_res = client
        .post(format!(
            "{base_url}/api/v5/actions/tr080-doris-ss-act/start"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("start action");
    assert_eq!(start_res.status(), StatusCode::NO_CONTENT);

    let get_act = client
        .get(format!("{base_url}/api/v5/actions/tr080-doris-ss-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get action");
    assert_eq!(get_act.status(), StatusCode::OK);
    let get_act_body: serde_json::Value = get_act.json().await.expect("parse action");
    assert_eq!(get_act_body["enable"], json!(true));
    assert_eq!(get_act_body["status"], json!("connected"));

    let stop_res = client
        .post(format!("{base_url}/api/v5/actions/tr080-doris-ss-act/stop"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop action");
    assert_eq!(stop_res.status(), StatusCode::NO_CONTENT);

    let stopped_act = client
        .get(format!("{base_url}/api/v5/actions/tr080-doris-ss-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stopped action");
    assert_eq!(stopped_act.status(), StatusCode::OK);
    let stopped_act_body: serde_json::Value =
        stopped_act.json().await.expect("parse stopped action");
    assert_eq!(stopped_act_body["enable"], json!(false));

    let restart_res = client
        .post(format!(
            "{base_url}/api/v5/actions/tr080-doris-ss-act/start"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("restart action");
    assert_eq!(restart_res.status(), StatusCode::NO_CONTENT);

    let restarted_act = client
        .get(format!("{base_url}/api/v5/actions/tr080-doris-ss-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get restarted action");
    assert_eq!(restarted_act.status(), StatusCode::OK);
    let restarted_act_body: serde_json::Value =
        restarted_act.json().await.expect("parse restarted action");
    assert_eq!(restarted_act_body["enable"], json!(true));
    assert_eq!(restarted_act_body["status"], json!("connected"));

    let disable_res = client
        .put(format!(
            "{base_url}/api/v5/connectors/tr080-doris-ss/enable/false"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("disable connector");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);

    let get_conn = client
        .get(format!("{base_url}/api/v5/connectors/tr080-doris-ss"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get connector");
    assert_eq!(get_conn.status(), StatusCode::OK);
    let get_conn_body: serde_json::Value = get_conn.json().await.expect("parse connector");
    assert_eq!(get_conn_body["enable"], json!(false));
}

#[tokio::test]
async fn tr_080_datalayers_sync_query() {
    let (dl_url, bodies) = start_http_receiver(AxumStatusCode::NO_CONTENT).await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-sq",
            "server": dl_url,
            "database": "mqtt",
            "table": "mqtt",
            "field_columns": ["temp"]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr080-dl-sq-act",
            "connector": "tr080-dl-sq",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "tr080-dl-sq-rule",
            "name": "tr080-dl-sq-rule",
            "sql": "SELECT * FROM \"tr080/sq\"",
            "actions": ["tr080-dl-sq-act"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr080/sq",
            "payload": "{\"temp\": 42.0}",
            "qos": 0
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics =
        wait_for_action_metric(&client, &base_url, &token, "tr080-dl-sq-act", "success", 1).await;
    assert_eq!(metrics["metrics"]["success"], json!(1));
    let captured = bodies.lock();
    assert_eq!(captured.len(), 1);
    assert!(captured[0].starts_with("mqtt,"), "line: {}", captured[0]);
}
