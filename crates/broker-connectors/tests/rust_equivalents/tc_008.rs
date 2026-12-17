use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Router,
};
use broker_connectors::http::{
    HttpAuth, HttpBodyFormat, HttpMethod, HttpSink, HttpSinkConfig, ReqwestHttpTransport,
};
use broker_connectors::{ConnectorError, ConnectorManager};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use tokio::net::TcpListener;
use tokio::time::Duration;

/// Bound every async operation in these tests so a stalled sink fails fast.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Short HTTP request timeout for unreachable-host failure tests.
const SHORT_HTTP_TIMEOUT_MS: u64 = 500;

/// Trigger a batch flush after 10 rows so small test sends stay bounded.
const TEST_BATCH_SIZE: usize = 10;

/// Cap each batch at 1 MiB, matching the default HTTP sink batch limit.
const TEST_BATCH_BYTES: usize = 1_048_576;

/// Linger 50 ms before flushing partial batches in tests.
const TEST_LINGER_MS: u64 = 50;

/// Default per-request HTTP timeout of 5 s for loopback test calls.
const TEST_REQUEST_TIMEOUT_MS: u64 = 5_000;

/// Allow up to 3 retries by default for retryable HTTP statuses.
const TEST_MAX_RETRIES: usize = 3;

/// Disable retries so the unreachable-host test fails immediately.
const TEST_NO_RETRIES: usize = 0;

/// Start retry backoff at 1 ms so retry tests finish quickly.
const TEST_INITIAL_BACKOFF_MS: u64 = 1;

/// Cap retry backoff at 2 ms so retry tests do not stall.
const TEST_MAX_BACKOFF_MS: u64 = 2;

/// Bound the in-memory test buffer to 100 rows.
const TEST_BUFFER_CAPACITY: usize = 100;

fn base_http_config(url: String) -> HttpSinkConfig {
    HttpSinkConfig {
        url,
        method: HttpMethod::Post,
        headers: HashMap::new(),
        auth: HttpAuth::None,
        body_format: HttpBodyFormat::RawJson,
        signature: None,
        batch_size: Some(TEST_BATCH_SIZE),
        batch_bytes: Some(TEST_BATCH_BYTES),
        linger_ms: Some(TEST_LINGER_MS),
        timeout_ms: Some(TEST_REQUEST_TIMEOUT_MS),
        max_retries: Some(TEST_MAX_RETRIES),
        initial_backoff_ms: Some(TEST_INITIAL_BACKOFF_MS),
        max_backoff_ms: Some(TEST_MAX_BACKOFF_MS),
        buffer_capacity: Some(TEST_BUFFER_CAPACITY),
    }
}

#[derive(Debug, Default)]
struct CapturedState {
    calls: AtomicU64,
    headers: Mutex<Vec<Vec<(String, String)>>>,
    bodies: Mutex<Vec<Vec<u8>>>,
}

/// Custom non-standard header names pass validation and reach the receiver.
#[tokio::test]
async fn tc_008_http_custom_nonstandard_headers_delivered() {
    async fn handler(
        State(state): State<Arc<CapturedState>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        state.calls.fetch_add(1, Ordering::SeqCst);
        let pairs = headers
            .iter()
            .filter_map(|(k, v)| {
                v.to_str()
                    .ok()
                    .map(|val| (k.as_str().to_string(), val.to_string()))
            })
            .collect();
        state.headers.lock().expect("headers lock").push(pairs);
        state
            .bodies
            .lock()
            .expect("bodies lock")
            .push(body.to_vec());
        StatusCode::NO_CONTENT
    }

    let state = Arc::new(CapturedState::default());
    let app = Router::new()
        .route("/hook", post(handler))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut config = base_http_config(format!("http://127.0.0.1:{port}/hook"));
    config.headers.insert(
        "x-custom-unseen-header".to_string(),
        "custom-value".to_string(),
    );
    config
        .headers
        .insert("x-event-qos".to_string(), "${qos}".to_string());

    let transport = Arc::new(
        ReqwestHttpTransport::new(&config, reqwest::Client::new()).expect("valid transport"),
    );
    let sink = Arc::new(HttpSink::new(config, transport).expect("valid sink"));
    let manager = ConnectorManager::new();
    manager.register("http-tc008-headers", sink.clone());

    let topic = Topic::new("sensors/tc008").expect("valid topic");
    tokio::time::timeout(
        TEST_TIMEOUT,
        manager.send(
            "http-tc008-headers",
            &topic,
            &Bytes::from_static(br#"{"msg":"hi"}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send completes within timeout")
    .expect("send succeeds");

    tokio::time::timeout(TEST_TIMEOUT, sink.flush())
        .await
        .expect("flush completes within timeout")
        .expect("flush succeeds");

    assert_eq!(state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(sink.sent_requests(), 1);
    assert_eq!(sink.sent_records(), 1);

    let captured_headers = state.headers.lock().expect("headers lock");
    assert_eq!(captured_headers.len(), 1);
    assert!(
        captured_headers[0]
            .iter()
            .any(|(k, v)| k == "x-custom-unseen-header" && v == "custom-value"),
        "expected custom header in {:?}",
        captured_headers[0]
    );
    assert!(
        captured_headers[0]
            .iter()
            .any(|(k, v)| k == "x-event-qos" && v == "1"),
        "expected rendered qos header in {:?}",
        captured_headers[0]
    );

    server.abort();
}

/// An origin URL with no path delivers to the root path `/`.
#[tokio::test]
async fn tc_008_http_empty_path_delivers_to_root() {
    async fn root_handler(State(state): State<Arc<CapturedState>>, body: Bytes) -> StatusCode {
        state.calls.fetch_add(1, Ordering::SeqCst);
        state
            .bodies
            .lock()
            .expect("bodies lock")
            .push(body.to_vec());
        StatusCode::OK
    }

    let state = Arc::new(CapturedState::default());
    let app = Router::new()
        .route("/", post(root_handler))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let config = base_http_config(format!("http://127.0.0.1:{port}"));
    let transport = Arc::new(
        ReqwestHttpTransport::new(&config, reqwest::Client::new()).expect("valid transport"),
    );
    let sink = Arc::new(HttpSink::new(config, transport).expect("valid sink"));
    let manager = ConnectorManager::new();
    manager.register("http-tc008-root", sink.clone());

    let topic = Topic::new("sensors/root").expect("valid topic");
    tokio::time::timeout(
        TEST_TIMEOUT,
        manager.send(
            "http-tc008-root",
            &topic,
            &Bytes::from_static(br#"{"root":true}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send completes within timeout")
    .expect("send succeeds");

    tokio::time::timeout(TEST_TIMEOUT, sink.flush())
        .await
        .expect("flush completes within timeout")
        .expect("flush succeeds");

    assert_eq!(state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(sink.sent_requests(), 1);
    assert_eq!(sink.sent_records(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    let bodies = state.bodies.lock().expect("bodies lock");
    assert_eq!(bodies.len(), 1);
    let parsed: serde_json::Value = serde_json::from_slice(&bodies[0]).expect("valid json body");
    assert_eq!(parsed, serde_json::json!({"root": true}));

    server.abort();
}

/// An unresolvable host fails with a connection error and retains buffered rows.
#[tokio::test]
async fn tc_008_http_nxdomain_fails_and_retains_buffer() {
    let mut config = base_http_config("http://nonexistent.invalid/hook".to_string());
    config.timeout_ms = Some(SHORT_HTTP_TIMEOUT_MS);
    config.max_retries = Some(TEST_NO_RETRIES);

    let transport = Arc::new(
        ReqwestHttpTransport::new(&config, reqwest::Client::new()).expect("valid transport"),
    );
    let sink = Arc::new(HttpSink::new(config, transport).expect("valid sink"));
    let manager = ConnectorManager::new();
    manager.register("http-tc008-nxdomain", sink.clone());

    let topic = Topic::new("sensors/nxdomain").expect("valid topic");
    tokio::time::timeout(
        TEST_TIMEOUT,
        manager.send(
            "http-tc008-nxdomain",
            &topic,
            &Bytes::from_static(br#"{"v":1}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send completes within timeout")
    .expect("buffering succeeds before flush");

    let err = tokio::time::timeout(TEST_TIMEOUT, sink.flush())
        .await
        .expect("flush completes within timeout")
        .expect_err("unresolvable host must fail");
    assert!(
        matches!(err, ConnectorError::Connection(_)),
        "expected Connection error, got {err:?}"
    );
    assert_eq!(sink.sent_requests(), 0);
    assert_eq!(sink.buffered_rows(), 1);
}

/// A 404 response aborts without retry and retains the buffered row.
#[tokio::test]
async fn tc_008_http_404_aborts_without_retry_and_retains_buffer() {
    async fn not_found_handler(State(state): State<Arc<CapturedState>>) -> StatusCode {
        state.calls.fetch_add(1, Ordering::SeqCst);
        StatusCode::NOT_FOUND
    }

    let state = Arc::new(CapturedState::default());
    let app = Router::new()
        .route("/missing", post(not_found_handler))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut config = base_http_config(format!("http://127.0.0.1:{port}/missing"));
    config.max_retries = Some(TEST_MAX_RETRIES);

    let transport = Arc::new(
        ReqwestHttpTransport::new(&config, reqwest::Client::new()).expect("valid transport"),
    );
    let sink = Arc::new(HttpSink::new(config, transport).expect("valid sink"));
    let manager = ConnectorManager::new();
    manager.register("http-tc008-404", sink.clone());

    let topic = Topic::new("sensors/404").expect("valid topic");
    tokio::time::timeout(
        TEST_TIMEOUT,
        manager.send(
            "http-tc008-404",
            &topic,
            &Bytes::from_static(br#"{"v":404}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send completes within timeout")
    .expect("buffering succeeds before flush");

    let err = tokio::time::timeout(TEST_TIMEOUT, sink.flush())
        .await
        .expect("flush completes within timeout")
        .expect_err("404 must fail");
    assert!(
        matches!(err, ConnectorError::Dispatch(ref msg) if msg.contains("404")),
        "expected Dispatch error containing 404, got {err:?}"
    );
    assert_eq!(state.calls.load(Ordering::SeqCst), 1);
    assert_eq!(sink.sent_requests(), 0);
    assert_eq!(sink.buffered_rows(), 1);

    server.abort();
}
