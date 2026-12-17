use axum::{extract::State, http::StatusCode, routing::post, Router};
use broker_config::SsrfConf;
use broker_connectors::influxdb::{InfluxDbSink, InfluxDbSinkConfig};
use broker_connectors::ConnectorManager;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::sync::Arc;
use tokio::net::TcpListener;

#[derive(Debug, Default)]
struct Captured {
    body: std::sync::Mutex<String>,
}

async fn serve_captured(captured: Arc<Captured>) -> u16 {
    async fn handler(State(captured): State<Arc<Captured>>, body: String) -> StatusCode {
        *captured.body.lock().unwrap() = body;
        StatusCode::NO_CONTENT
    }
    let app = Router::new()
        .route("/api/v2/write", post(handler))
        .with_state(captured);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    port
}

fn loopback_ssrf() -> SsrfConf {
    SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    }
}

#[tokio::test]
async fn tc_009_influxdb_unicode_payload_preserved() {
    // The sink writes a UTF-8 MQTT payload verbatim to the `payload` field.
    // `escape_field_string` copies non-special UTF-8 characters to the wire unchanged.
    let captured = Arc::new(Captured::default());
    let port = serve_captured(captured.clone()).await;
    let config = InfluxDbSinkConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        bucket: "mqtt".to_string(),
        org: "indra".to_string(),
        token: "secret".to_string(),
        measurement_template: "mqtt_events".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(2_000),
    };
    let sink = Arc::new(
        InfluxDbSink::with_client_and_ssrf(config, reqwest::Client::new(), loopback_ssrf())
            .expect("valid influxdb sink"),
    );
    let manager = ConnectorManager::new();
    manager.register("influx-unicode", sink.clone());

    let topic = Topic::new("sensors/t1").expect("valid topic");
    manager
        .send(
            "influx-unicode",
            &topic,
            &Bytes::from("MQTT 消息中文".to_string()),
            QoS::AtMostOnce,
        )
        .await
        .expect("send within timeout");
    assert_eq!(sink.sent_batches(), 1);

    let body = captured.body.lock().unwrap().clone();
    assert!(
        body.contains("payload=\"MQTT 消息中文\""),
        "unicode payload must be preserved verbatim on the wire: {body}"
    );
}
