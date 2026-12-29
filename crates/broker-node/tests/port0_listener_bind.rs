mod common;

use common::BrokerBuilder;

const API_KEY: &str = "port0-listener-bind-test-key-0001";

#[tokio::test]
async fn port0_listener_reports_real_bound_port_in_api() {
    let broker = BrokerBuilder::new()
        .config_toml(
            "[node]\n\
             id = \"port0-bind\"\n\
             data_dir = \"{DATA_DIR}\"\n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
             [listeners.tls]\n\
             enabled = false\n\
             [listeners.ws]\n\
             enabled = false\n\
             [listeners.wss]\n\
             enabled = false\n\
             [listeners.api]\n\
             bind = \"127.0.0.1:0\"\n\
             [auth]\n\
             allow_anonymous = true\n",
        )
        .api_key(API_KEY)
        .start();

    let mqtt_addr = broker.mqtt_addr();
    let api_addr = broker.api_addr();
    assert_ne!(mqtt_addr.port(), 0, "MQTT port must be non-zero");
    assert_ne!(api_addr.port(), 0, "API port must be non-zero");

    let client = reqwest::Client::new();
    let resp = client
        .get(format!("http://{api_addr}/api/v1/listeners"))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("GET /api/v1/listeners");
    let status = resp.status();
    let text = resp.text().await.expect("listeners body");
    assert!(
        status.is_success(),
        "unexpected status: {status}, body: {text}"
    );

    let body: serde_json::Value = serde_json::from_str(&text).expect("listeners json");
    let expected_bind = mqtt_addr.to_string();
    let found = body
        .as_array()
        .or_else(|| body.get("data").and_then(|v| v.as_array()))
        .expect("listeners array")
        .iter()
        .any(|row| {
            row.get("id").and_then(|v| v.as_str()) == Some("tcp:default")
                && row.get("bind").and_then(|v| v.as_str()) == Some(expected_bind.as_str())
        });
    assert!(
        found,
        "expected tcp:default bind={expected_bind} in /api/v1/listeners response: {body}"
    );
}
