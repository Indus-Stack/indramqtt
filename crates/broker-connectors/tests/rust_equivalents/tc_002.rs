use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use broker_config::SsrfConf;
use broker_connectors::http::{HttpSink, HttpSinkConfig, MockHttpTransport, ReqwestHttpTransport};
use broker_connectors::influxdb::{
    probe_influxdb_doc, probe_influxdb_doc_bounded, InfluxDbSink, InfluxDbSinkConfig,
};
use broker_connectors::mqtt_bridge::{
    MqttBridgeProtocol, MqttBridgeSink, MqttBridgeSinkConfig, RumqttcMqttBridgeTransport,
};
use broker_connectors::{ConnectorError, ConnectorManager, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

fn http_test_config(url: &str, timeout_ms: u64, max_retries: usize) -> HttpSinkConfig {
    serde_json::from_value(serde_json::json!({
        "url": url,
        "body_format": "jsonbatcharray",
        "batch_size": 10,
        "linger_ms": 60_000,
        "timeout_ms": timeout_ms,
        "max_retries": max_retries,
        "initial_backoff_ms": 1,
        "max_backoff_ms": 2,
    }))
    .expect("valid http sink config")
}

#[tokio::test]
async fn tc_002_http_timeout_retains_queued_rows_and_delivers_on_retry() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_handler = Arc::clone(&attempts);
    let app = Router::new().route(
        "/hook",
        post(move || {
            let attempts = Arc::clone(&attempts_handler);
            async move {
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                StatusCode::OK
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let config = http_test_config(&format!("http://127.0.0.1:{port}/hook"), 50, 0);
    let transport = Arc::new(
        ReqwestHttpTransport::new(&config, reqwest::Client::new()).expect("valid transport"),
    );
    let sink = Arc::new(HttpSink::new(config, transport).expect("valid http sink"));
    let manager = ConnectorManager::new();
    manager.register("http-timeout", sink.clone());

    let topic = Topic::new("t/timeout").expect("valid topic");
    for i in 0..5 {
        tokio::time::timeout(
            Duration::from_secs(5),
            manager.send(
                "http-timeout",
                &topic,
                &Bytes::from(format!(r#"{{"n":{i}}}"#)),
                QoS::AtLeastOnce,
            ),
        )
        .await
        .expect("send within timeout")
        .expect("send buffers");
    }

    let first = tokio::time::timeout(Duration::from_secs(5), sink.flush())
        .await
        .expect("flush within timeout");
    assert!(matches!(first, Err(ConnectorError::Connection(_))));
    assert_eq!(sink.buffered_rows(), 5);
    assert_eq!(sink.sent_records(), 0);

    // Wait past the 2s initial BackoffState window before retrying.
    tokio::time::sleep(Duration::from_millis(2100)).await;
    tokio::time::timeout(Duration::from_secs(5), sink.flush())
        .await
        .expect("retry flush within timeout")
        .expect("retry flush succeeds");
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_records(), 5);
    assert_eq!(sink.sent_requests(), 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    server.abort();
}

#[tokio::test]
async fn tc_002_http_service_unavailable_503_retried_to_success() {
    let config = http_test_config("http://127.0.0.1:1/hook", 1_000, 2);
    let transport = Arc::new(MockHttpTransport::new());
    transport.script_statuses(vec![503, 200]);
    let sink = Arc::new(HttpSink::new(config, transport.clone()).expect("valid http sink"));
    let manager = ConnectorManager::new();
    manager.register("http-503", sink.clone());

    let topic = Topic::new("t/503").expect("valid topic");
    tokio::time::timeout(
        Duration::from_secs(5),
        manager.send("http-503", &topic, &Bytes::from("{}"), QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout")
    .expect("send buffers");
    tokio::time::timeout(Duration::from_secs(5), sink.flush())
        .await
        .expect("flush within timeout")
        .expect("503 retries to 200");

    assert_eq!(transport.calls(), 2);
    assert_eq!(sink.sent_requests(), 1);
    assert_eq!(sink.sent_records(), 1);
    assert_eq!(sink.buffered_rows(), 0);
}

#[tokio::test]
async fn tc_002_influxdb_auth_error_on_send_message() {
    let app = Router::new().route("/api/v2/write", post(|| async { StatusCode::UNAUTHORIZED }));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let config = InfluxDbSinkConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        bucket: "b".to_string(),
        org: "o".to_string(),
        token: "wrong-token".to_string(),
        measurement_template: "m".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(2_000),
    };
    let ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    let sink = Arc::new(
        InfluxDbSink::with_client_and_ssrf(config, reqwest::Client::new(), ssrf)
            .expect("valid influxdb sink"),
    );
    let manager = ConnectorManager::new();
    manager.register("influx-auth", sink.clone());

    let topic = Topic::new("sensors/t1").expect("valid topic");
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.send(
            "influx-auth",
            &topic,
            &Bytes::from(r#"{"v":1}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send within timeout")
    .expect_err("401 must fail send");
    match err {
        ConnectorError::Dispatch(msg) => assert!(msg.contains("401"), "unexpected message: {msg}"),
        other => panic!("expected Dispatch error, got {other:?}"),
    }
    assert_eq!(sink.sent_batches(), 0);
    assert_eq!(sink.buffered_rows(), 1);

    server.abort();
}

#[tokio::test]
async fn tc_002_influxdb_write_failure_retains_buffer() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let config = InfluxDbSinkConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        bucket: "b".to_string(),
        org: "o".to_string(),
        token: "token".to_string(),
        measurement_template: "m".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(2_000),
    };
    let ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    let sink = Arc::new(
        InfluxDbSink::with_client_and_ssrf(config, reqwest::Client::new(), ssrf)
            .expect("valid influxdb sink"),
    );
    let manager = ConnectorManager::new();
    manager.register("influx-down", sink.clone());

    let topic = Topic::new("sensors/t1").expect("valid topic");
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.send(
            "influx-down",
            &topic,
            &Bytes::from(r#"{"v":1}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send within timeout")
    .expect_err("unreachable endpoint must fail");
    assert!(matches!(err, ConnectorError::Connection(_)));
    assert_eq!(sink.sent_batches(), 0);
    assert_eq!(sink.buffered_rows(), 1);
}

#[tokio::test]
async fn tc_002_mqtt_bridge_unreachable_server_fails_without_leak() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let config = MqttBridgeSinkConfig {
        broker_address: format!("mqtt://127.0.0.1:{port}"),
        client_id: "tc002-bridge".to_string(),
        clean_start: true,
        username: None,
        password: None,
        keep_alive_secs: 60,
        topic_prefix: None,
        topic_template: None,
        payload_template: None,
        qos_override: None,
        retain_override: None,
        max_inflight: Some(100),
        max_batch_size: Some(1),
        linger_ms: Some(0),
        protocol: MqttBridgeProtocol::V311,
        tls: None,
    };
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("valid transport"));
    let sink = Arc::new(MqttBridgeSink::new(config, transport).expect("valid sink"));
    let manager = ConnectorManager::new();
    manager.register("mqtt-down", sink.clone());

    let topic = Topic::new("bridge/t1").expect("valid topic");
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.send(
            "mqtt-down",
            &topic,
            &Bytes::from_static(b"hello"),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send within timeout")
    .expect_err("unreachable broker must fail");
    assert!(matches!(err, ConnectorError::Connection(_)));
    assert_eq!(sink.sent_batches(), 0);
    assert_eq!(sink.buffered_rows(), 1);
}

#[tokio::test]
async fn tc_002_influxdb_probe_auth_failure() {
    let app = Router::new().route("/api/v2/write", post(|| async { StatusCode::UNAUTHORIZED }));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let body = serde_json::json!({
        "endpoint": format!("http://127.0.0.1:{port}"),
        "org": "o",
        "bucket": "b",
        "token": "wrong-token",
    });
    let ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    let result = probe_influxdb_doc_bounded(&body, &ssrf, Duration::from_secs(5)).await;
    assert!(result.is_err(), "401 probe must fail: {result:?}");
    let err = result.unwrap_err();
    assert!(
        err.contains("401") || err.contains("403"),
        "unexpected error: {err}"
    );

    server.abort();
}

#[tokio::test]
async fn tc_002_influxdb_probe_success() {
    let app = Router::new().route("/api/v2/write", post(|| async { StatusCode::NO_CONTENT }));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let body = serde_json::json!({
        "endpoint": format!("http://127.0.0.1:{port}"),
        "org": "o",
        "bucket": "b",
        "token": "valid-token",
    });
    let ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    let result = probe_influxdb_doc_bounded(&body, &ssrf, Duration::from_secs(5)).await;
    assert!(result.is_ok(), "204 probe must succeed: {result:?}");

    server.abort();
}

#[derive(Clone, Default)]
struct CapturedProbeReq {
    auth: Option<String>,
    org: Option<String>,
    bucket: Option<String>,
    precision: Option<String>,
    body: String,
}

type ProbeState = (
    Arc<AtomicUsize>,
    Arc<std::sync::Mutex<Vec<CapturedProbeReq>>>,
);

#[tokio::test]
async fn tc_002_influxdb_sink_probe_health_and_flush_transitions() {
    let status_code = Arc::new(AtomicUsize::new(401));
    let captured = Arc::new(std::sync::Mutex::new(Vec::<CapturedProbeReq>::new()));
    let app = Router::new()
        .route(
            "/api/v2/write",
            post(
                |State((code, cap)): State<ProbeState>,
                 Query(params): Query<std::collections::HashMap<String, String>>,
                 headers: HeaderMap,
                 body: String| async move {
                    cap.lock().expect("lock").push(CapturedProbeReq {
                        auth: headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string),
                        org: params.get("org").cloned(),
                        bucket: params.get("bucket").cloned(),
                        precision: params.get("precision").cloned(),
                        body,
                    });
                    StatusCode::from_u16(code.load(Ordering::Relaxed) as u16)
                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
                },
            ),
        )
        .with_state((Arc::clone(&status_code), Arc::clone(&captured)));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    let config = InfluxDbSinkConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        bucket: "b".to_string(),
        org: "o".to_string(),
        token: "tok".to_string(),
        measurement_template: "m".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(5_000),
    };
    let sink = InfluxDbSink::new_with_ssrf(config, &ssrf).expect("sink builds");

    // Initial pending state
    let initial = sink.health().expect("initial health");
    assert!(!initial.healthy);
    assert_eq!(initial.reason.as_deref(), Some("health check pending"));

    // 401 marks unhealthy with authentication failed
    let err = sink.probe().await.expect_err("401 fails probe");
    assert!(
        err.contains("401") && err.contains("authentication failed"),
        "{err}"
    );
    let h401 = sink.health().expect("401 health");
    assert!(!h401.healthy);
    assert!(
        h401.reason
            .as_deref()
            .unwrap_or("")
            .contains("authentication failed"),
        "{h401:?}"
    );

    // 403 marks unhealthy with authentication failed
    status_code.store(403, Ordering::Relaxed);
    let err = sink.probe().await.expect_err("403 fails probe");
    assert!(
        err.contains("403") && err.contains("authentication failed"),
        "{err}"
    );
    let h403 = sink.health().expect("403 health");
    assert!(!h403.healthy);

    // 204 marks healthy and sends empty body with auth & query params
    status_code.store(204, Ordering::Relaxed);
    sink.probe().await.expect("204 probe succeeds");
    let h204 = sink.health().expect("204 health");
    assert!(h204.healthy);
    assert!(h204.reason.is_none());

    let reqs = captured.lock().expect("lock").clone();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[2].auth.as_deref(), Some("Token tok"));
    assert_eq!(reqs[2].org.as_deref(), Some("o"));
    assert_eq!(reqs[2].bucket.as_deref(), Some("b"));
    assert_eq!(reqs[2].precision.as_deref(), Some("ms"));
    assert!(reqs[2].body.is_empty());

    // flush() transition to unhealthy on 401, then healthy on 204
    status_code.store(401, Ordering::Relaxed);
    let topic = Topic::new("t/1").expect("topic");
    let payload = Bytes::from_static(br#"{"v":1}"#);
    let err = sink
        .send(&topic, &payload, QoS::AtMostOnce)
        .await
        .expect_err("401 write fails");
    assert!(matches!(err, ConnectorError::Dispatch(_)));
    assert!(!sink.health().expect("health").healthy);

    status_code.store(204, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    sink.flush().await.expect("204 flush succeeds");
    assert!(sink.health().expect("health").healthy);

    server.abort();
}

#[tokio::test]
async fn tc_002_influxdb_probe_refuses_redirect_ssrf_and_empty_endpoint() {
    let app = Router::new().route(
        "/api/v2/write",
        post(|| async {
            (
                StatusCode::FOUND,
                [(axum::http::header::LOCATION, "http://127.0.0.1:9/other")],
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let allow_ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    // 302 redirect refused
    let body = serde_json::json!({
        "server": format!("127.0.0.1:{port}"),
        "org": "o",
        "bucket": "b",
        "token": "t",
    });
    let err = probe_influxdb_doc(&body, &allow_ssrf)
        .await
        .expect_err("302 refused");
    assert!(err.contains("302") || err.contains("redirect"), "{err}");

    // SSRF refused when loopback not allowlisted
    let deny_ssrf = SsrfConf {
        enable: true,
        allow_cidrs: vec![],
        ..SsrfConf::default()
    };
    let err = probe_influxdb_doc(&body, &deny_ssrf)
        .await
        .expect_err("SSRF refused");
    assert!(err.contains("SSRF") || err.contains("refused"), "{err}");

    // Empty resolved endpoint fails closed
    let empty_file = std::env::temp_dir().join("tc_002_empty_endpoint.txt");
    std::fs::write(&empty_file, "   ").expect("write temp file");
    let empty_body = serde_json::json!({
        "endpoint": format!("file:{}", empty_file.display()),
        "org": "o",
        "bucket": "b",
        "token": "t",
    });
    let err = probe_influxdb_doc(&empty_body, &allow_ssrf)
        .await
        .expect_err("empty resolved endpoint fails closed");
    assert!(err.contains("empty"), "{err}");
    let _ = std::fs::remove_file(&empty_file);

    // ssl.enable / tls.enable normalizes schemeless endpoint to https:// (cannot connect to plain HTTP)
    let tls_body = serde_json::json!({
        "server": format!("127.0.0.1:{port}"),
        "ssl": {"enable": true},
        "org": "o",
        "bucket": "b",
        "token": "t",
    });
    let err = probe_influxdb_doc(&tls_body, &allow_ssrf)
        .await
        .expect_err("https probe against plain TCP fails TLS handshake");
    assert!(!err.contains("302"), "must have attempted https: {err}");

    server.abort();
}

#[tokio::test]
async fn tc_002_influxdb_probe_resolves_secret_refs() {
    let captured = Arc::new(std::sync::Mutex::new(Vec::<Option<String>>::new()));
    let app = Router::new()
        .route(
            "/api/v2/write",
            post(
                |State(cap): State<Arc<std::sync::Mutex<Vec<Option<String>>>>>,
                 headers: HeaderMap| async move {
                    cap.lock().expect("lock").push(
                        headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string),
                    );
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .with_state(Arc::clone(&captured));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let endpoint_file = std::env::temp_dir().join("tc_002_influx_endpoint.txt");
    let token_file = std::env::temp_dir().join("tc_002_influx_token.txt");
    std::fs::write(&endpoint_file, format!("127.0.0.1:{port}")).expect("write endpoint");
    std::fs::write(&token_file, "resolved-secret-token").expect("write token");

    let ssrf = SsrfConf {
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..SsrfConf::default()
    };
    let body = serde_json::json!({
        "server": format!("file:{}", endpoint_file.display()),
        "org": "o",
        "bucket": "b",
        "token": format!("file:{}", token_file.display()),
    });
    probe_influxdb_doc(&body, &ssrf)
        .await
        .expect("secret-ref probe succeeds");

    let _ = std::fs::remove_file(&endpoint_file);
    let _ = std::fs::remove_file(&token_file);
    let auths = captured.lock().expect("lock").clone();
    assert_eq!(auths, vec![Some("Token resolved-secret-token".to_string())]);

    server.abort();
}
