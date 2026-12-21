//! Rust equivalent tests for TR-075 (enterprise connectors).

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use broker_connectors::{ConnectorError, Sink};
use broker_connectors_enterprise::mssql::{
    MockMssqlOutcome, MockMssqlTransport, MssqlAuth, MssqlQueryMode, MssqlSink, MssqlSinkConfig,
};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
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

#[tokio::test]
async fn tr_075_mssql_create_with_invalid_password() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_res = client
        .post(format!("{base_url}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "mssql",
            "name": "tr075-mssql-bad-pwd",
            "server": "127.0.0.1:1433",
            "database": "telemetry",
            "username": "sa",
            "password": "wrong_password"
        }))
        .send()
        .await
        .expect("send create mssql connector");
    assert_eq!(create_res.status(), StatusCode::CREATED);

    let config = MssqlSinkConfig {
        host: "127.0.0.1".to_string(),
        port: Some(1433),
        database: "telemetry".to_string(),
        table_template: "t_mqtt_msg".to_string(),
        auth: MssqlAuth::SqlPassword {
            username: "sa".to_string(),
            password: "wrong_password".to_string(),
        },
        query_mode: MssqlQueryMode::InsertJson,
        trust_server_certificate: true,
        batch_size: Some(1),
        batch_bytes: None,
        linger_ms: Some(0),
        max_retries: Some(3),
        initial_backoff_ms: Some(1),
        max_backoff_ms: Some(2),
        timeout_ms: Some(1000),
    };
    let transport = Arc::new(MockMssqlTransport::new());
    transport.script_outcomes(vec![
        MockMssqlOutcome::TdsError {
            number: 18456,
            message: "Login failed for user 'sa'".to_string(),
        },
        MockMssqlOutcome::Ok,
    ]);
    let sink = MssqlSink::new(config, transport.clone()).expect("build mssql sink");
    let topic = Topic::new("devices/1").expect("valid topic");
    let err = sink
        .send(&topic, &Bytes::from("{}"), QoS::AtMostOnce)
        .await
        .expect_err("invalid password error 18456 must fail closed");
    assert!(matches!(err, ConnectorError::Dispatch(_)));
    assert_eq!(transport.calls(), 1);
    assert_eq!(sink.buffered_rows(), 1);
}

#[tokio::test]
async fn tr_075_mssql_update_reconnect() {
    let config = MssqlSinkConfig {
        host: "127.0.0.1".to_string(),
        port: Some(1433),
        database: "telemetry".to_string(),
        table_template: "t_mqtt_msg".to_string(),
        auth: MssqlAuth::SqlPassword {
            username: "sa".to_string(),
            password: "secret".to_string(),
        },
        query_mode: MssqlQueryMode::CustomUpsert {
            sql_template: "UPDATE t_mqtt_msg SET payload = $5 WHERE topic = $2".to_string(),
        },
        trust_server_certificate: true,
        batch_size: Some(1),
        batch_bytes: None,
        linger_ms: Some(0),
        max_retries: Some(3),
        initial_backoff_ms: Some(1),
        max_backoff_ms: Some(2),
        timeout_ms: Some(1000),
    };
    let transport = Arc::new(MockMssqlTransport::new());
    transport.script_outcomes(vec![
        MockMssqlOutcome::ConnectionError("connection reset by peer".to_string()),
        MockMssqlOutcome::Ok,
    ]);
    let sink = MssqlSink::new(config, transport.clone()).expect("build mssql sink");
    let topic = Topic::new("devices/1").expect("valid topic");
    sink.send(
        &topic,
        &Bytes::from(r#"{"state":"online'1"}"#),
        QoS::AtMostOnce,
    )
    .await
    .expect("update must retry on connection failure and succeed after reconnect");

    assert_eq!(transport.calls(), 2);
    assert_eq!(sink.sent_records(), 1);
    assert_eq!(sink.buffered_rows(), 0);
}

#[tokio::test]
async fn tr_075_mssql_update_invalid_sql_template_rejected() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_conn = client
        .post(format!("{base_url}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "mssql",
            "name": "tr075-upd-conn",
            "server": "127.0.0.1:1433",
            "database": "telemetry",
            "username": "sa",
            "password": "secret"
        }))
        .send()
        .await
        .expect("create mssql connector");
    assert_eq!(create_conn.status(), StatusCode::CREATED);

    let valid_sql = "UPDATE t_mqtt_msg SET payload = $5 WHERE topic = $2";
    let create_action = client
        .post(format!("{base_url}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "mssql",
            "name": "tr075-upd-act",
            "connector": "tr075-upd-conn",
            "parameters": {
                "sql": valid_sql
            }
        }))
        .send()
        .await
        .expect("create mssql action");
    assert_eq!(create_action.status(), StatusCode::CREATED);

    let invalid_templates = [
        "UPDATE t_mqtt_msg SET payload = $5 WHERE topic = $2; DROP TABLE t_mqtt_msg",
        "UPDATE t_mqtt_msg SET payload = $5 WHERE topic = $2 -- trailing comment",
        "UPDATE t_mqtt_msg SET payload = $5 /* block comment */ WHERE topic = $2",
        "UPDATE t_mqtt_msg SET payload = $5\0 WHERE topic = $2",
    ];

    for (idx, bad_sql) in invalid_templates.iter().enumerate() {
        let put_res = client
            .put(format!("{base_url}/api/v1/actions/mssql:tr075-upd-act"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "mssql",
                "connector": "tr075-upd-conn",
                "parameters": {
                    "sql": bad_sql
                }
            }))
            .send()
            .await
            .expect("send invalid mssql action update");
        assert_eq!(
            put_res.status(),
            StatusCode::BAD_REQUEST,
            "PUT /api/v1/actions must reject invalid UPDATE SQL template #{idx}: {bad_sql:?}"
        );

        let v1_res = client
            .post(format!("{base_url}/api/v1/direct/connectors"))
            .bearer_auth(&token)
            .json(&json!({
                "id": format!("tr075-bad-upd-{idx}"),
                "kind": "mssql",
                "config": {
                    "host": "127.0.0.1",
                    "port": 1433,
                    "database": "telemetry",
                    "table_template": "dbo.SensorEvents",
                    "auth": {
                        "type": "sql_password",
                        "username": "sa",
                        "password": "secret"
                    },
                    "query_mode": {
                        "mode": "customupsert",
                        "sql_template": bad_sql
                    }
                }
            }))
            .send()
            .await
            .expect("send invalid v1 mssql connector");
        assert_eq!(
            v1_res.status(),
            StatusCode::BAD_REQUEST,
            "POST /api/v1/direct/connectors must reject invalid UPDATE SQL template #{idx}: {bad_sql:?}"
        );
    }

    // Stored action keeps its original valid SQL template after rejected updates.
    let get_res = client
        .get(format!("{base_url}/api/v1/actions/mssql:tr075-upd-act"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stored mssql action");
    assert_eq!(get_res.status(), StatusCode::OK);
    let body: serde_json::Value = get_res.json().await.expect("stored action json");
    assert_eq!(body["parameters"]["sql"], json!(valid_sql));
}
