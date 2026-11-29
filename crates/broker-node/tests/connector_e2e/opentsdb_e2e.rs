//! End-to-end tests for the OpenTSDB connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule through the management API.
//! It publishes on a real MQTT socket.
//! It reads each series back from OpenTSDB or VictoriaMetrics.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::json;

use super::e2e_support::TestBroker;

/// Five seconds bounds quiet intervals for negative delivery checks.
/// Reason: 5 s absorbs late flush writes per wave ruling.
/// Source: CE2-13 specification behaviour notes.
const NEGATIVE_WAIT: Duration = Duration::from_secs(5);

/// Ten seconds bounds query polling and batched delivery wait.
/// Reason: 10 s covers batch flush and server ingestion under test load.
/// Source: CE2-13 specification behaviour notes.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Three seconds bounds timeout failure propagation.
/// Reason: 3 s covers 200 ms timeout plus rule action failure accounting.
/// Source: CE2-13 specification behaviour notes.
const TIMEOUT_FAIL_BUDGET: Duration = Duration::from_secs(3);

/// Thirty seconds bounds total query client HTTP operations.
/// Reason: 30 s covers slow container HTTP response under load.
/// Source: pipeline timeout budget.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(30);

/// Reads one required qualification variable from the environment.
/// Panics when the variable is missing or blank.
/// Reason: qualification must fail closed, never skip.
/// Source: CE2-13 specification environment rules.
fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must point at a real server for qualification"))
}

/// Reads the three required OpenTSDB environment variables.
/// Panics when any variable is absent.
/// Reason: all tests require a defined test environment.
/// Source: CE2-13 specification environment rules.
fn require_env() -> (String, String, String) {
    (
        qual_env("OPENTSDB_HTTP_URL"),
        qual_env("OPENTSDB_TELNET_ADDR"),
        qual_env("OPENTSDB_QUERY_URL"),
    )
}

/// Builds an HTTP client with standard query timeout.
/// Reason: bounds query latency against slow containers.
/// Source: pipeline timeout budget.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(CLIENT_TIMEOUT)
        .build()
        .expect("query http client builds")
}

/// Constructs a base OpenTSDB HTTP connector configuration.
fn base_cfg(ep: &str, metric: &str, extra: &[(&str, serde_json::Value)]) -> serde_json::Value {
    let mut m = serde_json::Map::from_iter([
        ("endpoint".into(), json!(ep)),
        ("protocol".into(), json!("http")),
        ("metric_template".into(), json!(metric)),
        ("value_field".into(), json!("val")),
        ("batch_size".into(), json!(1)),
    ]);
    for (k, v) in extra {
        m.insert(k.to_string(), v.clone());
    }
    serde_json::Value::Object(m)
}

/// Registers one connector and forward rule on the test broker.
async fn create_forward(
    broker: &TestBroker,
    id: &str,
    topic: &str,
    cfg: serde_json::Value,
) -> String {
    broker.create_connector(id, "opentsdb", cfg).await;
    broker
        .create_forward_rule(&format!("{id}-rule"), topic, id)
        .await
}

/// Publishes one JSON metric message and waits for rule delivery success.
async fn pub_and_wait(broker: &TestBroker, rule: &str, topic: &str, val: f64) {
    broker
        .publish("p", topic, format!(r#"{{"val":{val}}}"#).as_bytes(), 1)
        .await;
    broker
        .wait_for_action_success(rule, 1, DELIVERY_TIMEOUT)
        .await;
}

/// One parsed metric series from the query export route.
#[derive(Debug, Clone)]
struct ExportPoint {
    metric: String,
    tags: HashMap<String, String>,
    values: Vec<f64>,
}

/// Triggers in-memory flush on the server so queries see recent writes.
/// Reason: the time-series server buffers recent points in memory.
/// Source: CE2-13 behaviour notes.
async fn force_flush(client: &reqwest::Client, query_url: &str) {
    let url = format!("{}/internal/force_flush", query_url.trim_end_matches('/'));
    let _ = client.get(&url).send().await;
}

/// Deletes series by metric name to ensure test isolation.
/// Reason: cleans server state between tests.
/// Source: CE2-13 behaviour notes.
async fn clean_series(client: &reqwest::Client, query_url: &str, metrics: &[&str]) {
    for metric in metrics {
        let url = format!(
            "{}/api/v1/admin/tsdb/delete_series?match[]={metric}",
            query_url.trim_end_matches('/')
        );
        let _ = client.post(&url).send().await;
    }
}

/// Parses JSON line export responses into points for one metric.
fn parse_export_lines(body: &str, metric: &str) -> Vec<ExportPoint> {
    body.lines()
        .map(str::trim)
        .filter(|s| s.starts_with('{'))
        .filter_map(|raw| {
            let val = serde_json::from_str::<serde_json::Value>(raw).ok()?;
            let metric_obj = val.get("metric")?.as_object()?;
            if metric_obj.get("__name__")?.as_str()? != metric {
                return None;
            }
            let tags = metric_obj
                .iter()
                .filter(|(k, _)| *k != "__name__")
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect();
            let values = val
                .get("values")?
                .as_array()?
                .iter()
                .filter_map(|x| x.as_f64())
                .collect();
            Some(ExportPoint {
                metric: metric.to_string(),
                tags,
                values,
            })
        })
        .collect()
}

/// Reads current points for one metric from the export route.
async fn export_points(
    client: &reqwest::Client,
    query_url: &str,
    metric: &str,
) -> Vec<ExportPoint> {
    force_flush(client, query_url).await;
    let url = format!("{}/api/v1/export", query_url.trim_end_matches('/'));
    let resp = client
        .post(&url)
        .form(&[("match[]", metric), ("start", "-1d")])
        .send()
        .await
        .expect("export");
    assert!(
        resp.status().is_success(),
        "export failed: {}",
        resp.status()
    );
    parse_export_lines(&resp.text().await.unwrap_or_default(), metric)
}

/// Polls the export route until at least expected count points arrive.
async fn wait_for_points(
    client: &reqwest::Client,
    query_url: &str,
    metric: &str,
    expected: usize,
    timeout: Duration,
) -> Vec<ExportPoint> {
    let deadline = Instant::now() + timeout;
    loop {
        let points = export_points(client, query_url, metric).await;
        let total: usize = points.iter().map(|p| p.values.len()).sum();
        if total >= expected {
            return points;
        }
        if Instant::now() >= deadline {
            panic!("expected {expected} points for {metric}, found {total}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Reads the first value for one metric after arrival.
async fn wait_first_val(
    client: &reqwest::Client,
    query_url: &str,
    metric: &str,
    expected: usize,
) -> f64 {
    let p = wait_for_points(client, query_url, metric, expected, DELIVERY_TIMEOUT).await;
    assert!(!p.is_empty() && !p[0].values.is_empty());
    p[0].values[0]
}

/// Asserts that creating a connector with invalid configuration fails with 400.
async fn assert_bad_config(b: &TestBroker, id: &str, cfg: serde_json::Value, err: &str) {
    let (s, res) = b
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({"id": id, "kind": "opentsdb", "config": cfg}),
        )
        .await;
    assert_eq!(s, 400, "expected 400 for {id}: {res}");
    assert!(
        res.to_string().contains(err),
        "expected error {err} in {res}"
    );
}

/// Captured request details from the local HTTP test inspector.
#[derive(Debug, Clone)]
struct InspectedRequest {
    path: String,
    encoding: Option<String>,
    body: Vec<u8>,
}

/// Loopback HTTP receiver for request verification.
/// Reason: avoids QUAL_FAULT_FILE to prevent test runner qualification server restarts.
/// Source: CE2-13 harness G3.
struct LocalHttpInspector {
    addr: String,
    records: std::sync::Arc<parking_lot::Mutex<Vec<InspectedRequest>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl LocalHttpInspector {
    async fn start(delay: Duration) -> Self {
        let records = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let rec = records.clone();
        let app = axum::Router::new().fallback(
            move |uri: axum::http::Uri, headers: axum::http::HeaderMap, body: bytes::Bytes| {
                let rec = rec.clone();
                async move {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let encoding = headers
                        .get("content-encoding")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    let path = uri
                        .path_and_query()
                        .map_or_else(|| uri.path().to_string(), |pq| pq.as_str().to_string());
                    rec.lock().push(InspectedRequest {
                        path,
                        encoding,
                        body: body.to_vec(),
                    });
                    axum::http::StatusCode::OK
                }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("inspector binds");
        let addr = format!("http://{}", listener.local_addr().expect("local addr"));
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            addr,
            records,
            handle,
        }
    }

    fn address(&self) -> String {
        self.addr.clone()
    }

    fn records(&self) -> Vec<InspectedRequest> {
        self.records.lock().clone()
    }

    async fn wait_for_count(&self, expected: usize) -> usize {
        let deadline = Instant::now() + DELIVERY_TIMEOUT;
        loop {
            let count = self.records.lock().len();
            if count >= expected {
                return count;
            }
            if Instant::now() >= deadline {
                panic!("received {count}, expected {expected}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for LocalHttpInspector {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Proves OpenTSDB HTTP ingestion through the broker.
/// The test publishes on MQTT and reads back metric, value and tags.
/// It verifies endpoint, template, mapping, and value validation rules.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_http_end_to_end_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    clean_series(&client, &query_url, &["metric.opentsdb"]).await;
    let broker = TestBroker::start("").await;

    let (c1, c2, c3, c4) = (
        json!({"endpoint": "", "metric_template": "m", "value_field": "v"}),
        json!({"endpoint": "localhost:4243", "metric_template": "m", "value_field": "v"}),
        json!({"endpoint": &http_url, "metric_template": "", "value_field": "v"}),
        json!({"endpoint": &http_url, "metric_template": "m", "value_field": ""}),
    );
    assert_bad_config(&broker, "v1", c1, "opentsdb endpoint cannot be empty").await;
    assert_bad_config(&broker, "v2", c2, "opentsdb http endpoint must be http(s)").await;
    assert_bad_config(
        &broker,
        "v3",
        c3,
        "opentsdb metric_template cannot be empty",
    )
    .await;
    assert_bad_config(&broker, "v4", c4, "opentsdb value_field cannot be empty").await;

    let tags = json!({"host": "${client_id}", "unit": "celsius"});
    let extra = [
        ("tag_mappings", tags),
        ("value_field", json!("${payload.temp}")),
    ];
    let cfg = base_cfg(&http_url, "metric.${topic_segment_1}", &extra);
    broker
        .create_connector("ce2-opentsdb-http", "opentsdb", cfg)
        .await;

    let rule_body = json!({
        "name": "ce2-opentsdb-http-rule", "topic_filter": "ce2/opentsdb/http",
        "sql_query": "SELECT *, 'client-1' AS client_id FROM \"ce2/opentsdb/http\"",
        "actions": [{"type": "forwardconnector", "connector_id": "ce2-opentsdb-http"}]
    });
    let (status, rule_resp) = broker
        .api(reqwest::Method::POST, "/api/v1/rules", rule_body)
        .await;
    assert_eq!(status, 201);
    let rule_id = rule_resp["id"].as_str().expect("rule id");

    broker
        .publish("client-1", "ce2/opentsdb/http", br#"{"temp":23.5}"#, 1)
        .await;
    broker
        .wait_for_action_success(rule_id, 1, DELIVERY_TIMEOUT)
        .await;

    let points = wait_for_points(&client, &query_url, "metric.opentsdb", 1, DELIVERY_TIMEOUT).await;
    assert_eq!(points.len(), 1);
    let p = &points[0];
    assert_eq!(p.metric, "metric.opentsdb");
    assert_eq!(p.tags.get("host").map(String::as_str), Some("client-1"));
    assert_eq!(p.tags.get("unit").map(String::as_str), Some("celsius"));
    assert!(!p.values.is_empty() && (p.values[0] - 23.5).abs() < 0.001);

    clean_series(&client, &query_url, &["metric.opentsdb"]).await;
    broker.finish().await;
}

/// Proves OpenTSDB Telnet line protocol ingestion through the broker.
/// The test serializes points as Telnet lines over TCP.
/// It verifies telnet endpoint host and port validation rules.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_telnet_end_to_end_through_broker() {
    let (_http_url, telnet_addr, query_url) = require_env();
    let client = http_client();
    clean_series(&client, &query_url, &["metric.telnet"]).await;
    let broker = TestBroker::start("").await;

    let (c1, c2) = (
        json!({"endpoint": "telnet://", "protocol": "telnet", "metric_template": "m", "value_field": "v"}),
        json!({"endpoint": "telnet://localhost:badport", "protocol": "telnet", "metric_template": "m", "value_field": "v"}),
    );
    assert_bad_config(&broker, "v1", c1, "opentsdb telnet endpoint has no host").await;
    assert_bad_config(&broker, "v2", c2, "opentsdb telnet endpoint has a bad port").await;

    let cfg = json!({
        "endpoint": format!("telnet://{}", telnet_addr.trim()), "protocol": "telnet",
        "metric_template": "metric.telnet", "tag_mappings": {"source": "telnet"},
        "value_field": "val", "batch_size": 1
    });
    let rule = create_forward(&broker, "ce2-opentsdb-telnet", "ce2/opentsdb/telnet", cfg).await;

    pub_and_wait(&broker, &rule, "ce2/opentsdb/telnet", 42.0).await;

    let points = wait_for_points(&client, &query_url, "metric.telnet", 1, DELIVERY_TIMEOUT).await;
    assert_eq!(points.len(), 1);
    let p = &points[0];
    assert_eq!(p.metric, "metric.telnet");
    assert_eq!(p.tags.get("source").map(String::as_str), Some("telnet"));
    assert!(!p.values.is_empty() && (p.values[0] - 42.0).abs() < 0.001);

    clean_series(&client, &query_url, &["metric.telnet"]).await;
    broker.finish().await;
}

/// Proves summary query flag behavior on HTTP PUT requests.
/// The test verifies the URL query flag on the local inspector.
/// Both metrics ingest points into the server.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_summary_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    let ms = ["metric.summary.true", "metric.summary.false"];
    clean_series(&client, &query_url, &ms).await;
    let target = LocalHttpInspector::start(Duration::ZERO).await;
    let broker = TestBroker::start("").await;

    let addr = target.address();
    let cfg_t1 = base_cfg(&addr, "t1", &[("summary", json!(true))]);
    let cfg_t2 = base_cfg(&addr, "t2", &[("summary", json!(false))]);
    let tr1 = create_forward(&broker, "st1", "ce2/opentsdb/s/t1", cfg_t1).await;
    let tr2 = create_forward(&broker, "st2", "ce2/opentsdb/s/t2", cfg_t2).await;
    pub_and_wait(&broker, &tr1, "ce2/opentsdb/s/t1", 1.0).await;
    pub_and_wait(&broker, &tr2, "ce2/opentsdb/s/t2", 2.0).await;
    target.wait_for_count(2).await;
    let recs = target.records();
    assert!(
        recs.iter().any(|r| r.path == "/api/put?summary"),
        "summary true sets ?summary"
    );
    assert!(
        recs.iter().any(|r| r.path == "/api/put"),
        "summary false omits ?summary"
    );

    let cfg_s1 = base_cfg(&http_url, ms[0], &[("summary", json!(true))]);
    let cfg_s2 = base_cfg(&http_url, ms[1], &[("summary", json!(false))]);
    let r1 = create_forward(&broker, "s1", "ce2/opentsdb/s/1", cfg_s1).await;
    let r2 = create_forward(&broker, "s2", "ce2/opentsdb/s/2", cfg_s2).await;
    pub_and_wait(&broker, &r1, "ce2/opentsdb/s/1", 11.0).await;
    pub_and_wait(&broker, &r2, "ce2/opentsdb/s/2", 22.0).await;

    assert!((wait_first_val(&client, &query_url, ms[0], 1).await - 11.0).abs() < 0.001);
    assert!((wait_first_val(&client, &query_url, ms[1], 1).await - 22.0).abs() < 0.001);

    clean_series(&client, &query_url, &ms).await;
    broker.finish().await;
}

/// Proves payload compression codecs on HTTP PUT requests.
/// The test verifies Content-Encoding headers on the local inspector.
/// Both metrics ingest points into the server.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_compression_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    let ms = ["metric.comp.none", "metric.comp.gzip"];
    clean_series(&client, &query_url, &ms).await;
    let target = LocalHttpInspector::start(Duration::ZERO).await;
    let broker = TestBroker::start("").await;

    let addr = target.address();
    let cfg_t1 = base_cfg(&addr, "t1", &[("compression", json!("none"))]);
    let cfg_t2 = base_cfg(&addr, "t2", &[("compression", json!("gzip"))]);
    let tr1 = create_forward(&broker, "ct1", "ce2/opentsdb/c/t1", cfg_t1).await;
    let tr2 = create_forward(&broker, "ct2", "ce2/opentsdb/c/t2", cfg_t2).await;
    pub_and_wait(&broker, &tr1, "ce2/opentsdb/c/t1", 3.0).await;
    pub_and_wait(&broker, &tr2, "ce2/opentsdb/c/t2", 4.0).await;
    target.wait_for_count(2).await;
    let recs = target.records();
    let gz = recs.iter().find(|r| r.encoding.as_deref() == Some("gzip"));
    assert!(
        gz.is_some(),
        "compression gzip must send Content-Encoding: gzip"
    );
    assert!(
        gz.is_some_and(|r| r.body.starts_with(&[0x1f, 0x8b])),
        "gzip magic bytes"
    );
    assert!(
        recs.iter().any(|r| r.encoding.is_none()),
        "compression none must omit Content-Encoding"
    );

    let cfg_c1 = base_cfg(&http_url, ms[0], &[("compression", json!("none"))]);
    let cfg_c2 = base_cfg(&http_url, ms[1], &[("compression", json!("gzip"))]);
    let r1 = create_forward(&broker, "c1", "ce2/opentsdb/c/1", cfg_c1).await;
    let r2 = create_forward(&broker, "c2", "ce2/opentsdb/c/2", cfg_c2).await;
    pub_and_wait(&broker, &r1, "ce2/opentsdb/c/1", 33.0).await;
    pub_and_wait(&broker, &r2, "ce2/opentsdb/c/2", 44.0).await;

    assert!((wait_first_val(&client, &query_url, ms[0], 1).await - 33.0).abs() < 0.001);
    assert!((wait_first_val(&client, &query_url, ms[1], 1).await - 44.0).abs() < 0.001);

    clean_series(&client, &query_url, &ms).await;
    broker.finish().await;
}

/// Proves batch size triggering without timer flushes.
/// Nine messages remain buffered after five seconds.
/// The tenth message flushes all ten points.
/// A create with batch size zero fails with bad request.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_batch_size_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    clean_series(&client, &query_url, &["metric.batch.size"]).await;
    let broker = TestBroker::start("").await;

    assert_bad_config(
        &broker,
        "v0",
        json!({"endpoint": &http_url, "metric_template": "m", "value_field": "v", "batch_size": 0}),
        "opentsdb batch_size must be >= 1",
    )
    .await;

    let extra = [("batch_size", json!(10))];
    let cfg = base_cfg(&http_url, "metric.batch.size", &extra);
    create_forward(&broker, "ce2-batch", "ce2/opentsdb/batch", cfg).await;

    for i in 1..=9 {
        let payload = format!(r#"{{"val":{i}.0}}"#);
        broker
            .publish(
                &format!("batch-pub-{i}"),
                "ce2/opentsdb/batch",
                payload.as_bytes(),
                1,
            )
            .await;
    }

    tokio::time::sleep(NEGATIVE_WAIT).await;
    let points = export_points(&client, &query_url, "metric.batch.size").await;
    let total: usize = points.iter().map(|p| p.values.len()).sum();
    assert_eq!(total, 0, "server must hold 0 points after 9 messages");

    broker
        .publish("batch-pub-10", "ce2/opentsdb/batch", br#"{"val":10.0}"#, 1)
        .await;

    let points = wait_for_points(
        &client,
        &query_url,
        "metric.batch.size",
        10,
        DELIVERY_TIMEOUT,
    )
    .await;
    let total: usize = points.iter().map(|p| p.values.len()).sum();
    assert_eq!(total, 10, "10th message must trigger flush of 10 points");

    clean_series(&client, &query_url, &["metric.batch.size"]).await;
    broker.finish().await;
}

/// Proves bounded memory queue drops upon capacity breach.
/// Two messages stay buffered at batch size 100 and buffer capacity 2.
/// The third message triggers an action failure.
/// A create with buffer capacity zero fails with bad request.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_buffer_capacity_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    clean_series(&client, &query_url, &["metric.buffer.cap"]).await;
    let broker = TestBroker::start("").await;

    assert_bad_config(
        &broker,
        "v0",
        json!({"endpoint": &http_url, "metric_template": "m", "value_field": "v", "buffer_capacity": 0}),
        "opentsdb buffer_capacity must be >= 1",
    )
    .await;

    let extra = [("batch_size", json!(100)), ("buffer_capacity", json!(2))];
    let cfg = base_cfg(&http_url, "metric.buffer.cap", &extra);
    let rule = create_forward(&broker, "ce2-cap", "ce2/opentsdb/cap", cfg).await;

    let mut mqtt = broker.connect("pub-cap-client").await;
    for i in 1..=3 {
        let p = format!(r#"{{"val":{i}.0}}"#);
        mqtt.publish("ce2/opentsdb/cap", p.as_bytes(), 1).await;
    }
    mqtt.disconnect().await;

    let (_, _, failed) = broker
        .wait_for_action_failures(&rule, 1, DELIVERY_TIMEOUT)
        .await;
    assert!(failed >= 1, "action failures must be at least 1");

    tokio::time::sleep(NEGATIVE_WAIT).await;
    let points = export_points(&client, &query_url, "metric.buffer.cap").await;
    let total: usize = points.iter().map(|p| p.values.len()).sum();
    assert_eq!(total, 0, "server must hold 0 points after 5 seconds");

    clean_series(&client, &query_url, &["metric.buffer.cap"]).await;
    broker.finish().await;
}

/// Proves network timeout enforcement.
/// The test points the connector at a delayed HTTP loopback server.
/// The action fails within three seconds.
#[tokio::test]
#[ignore = "needs no server; loopback target delays response"]
async fn opentsdb_timeout_through_broker() {
    let (_http_url, _telnet_addr, _query_url) = require_env();
    let target = LocalHttpInspector::start(Duration::from_millis(500)).await;

    let broker = TestBroker::start("").await;
    let extra = [("timeout_ms", json!(200))];
    let cfg = base_cfg(&target.address(), "metric.timeout", &extra);
    let rule = create_forward(&broker, "ce2-tout", "ce2/opentsdb/timeout", cfg).await;

    broker
        .publish("pub-tout", "ce2/opentsdb/timeout", br#"{"val":99.0}"#, 1)
        .await;

    let (_, _, failed) = broker
        .wait_for_action_failures(&rule, 1, TIMEOUT_FAIL_BUDGET)
        .await;
    assert!(
        failed >= 1,
        "timeout must produce at least 1 failed action within 3 seconds"
    );

    broker.finish().await;
}

/// Proves TLS scheme acceptance in connector creation.
/// The test sends an HTTPS endpoint to the create route.
/// The create route answers 201.
#[tokio::test]
#[ignore = "needs no server; the endpoint scheme validation runs in qualification"]
async fn opentsdb_tls_scheme_through_api() {
    let (_http_url, _telnet_addr, _query_url) = require_env();
    let broker = TestBroker::start("").await;

    let cfg = base_cfg("https://127.0.0.1:4243", "metric.tls", &[]);
    let (s, b) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({"id": "ce2-tls", "kind": "opentsdb", "config": cfg}),
        )
        .await;

    assert_eq!(s, 201, "create with https answers 201: {b}");
    broker.finish().await;
}

/// Proves duplicate connector rejection on the v5 route.
/// The second create answers 400 with ALREADY_EXISTS.
#[tokio::test]
#[ignore = "needs no server; the v5 duplicate path runs in qualification"]
async fn opentsdb_duplicate_through_broker() {
    let (_http_url, _telnet_addr, _query_url) = require_env();
    let broker = TestBroker::start("").await;

    let cfg = json!({
        "name": "ce2-dup", "type": "opentsdb",
        "endpoint": "http://127.0.0.1:4243", "metric": "metric.dup", "value": "val"
    });

    let (s1, a1) = broker
        .api(reqwest::Method::POST, "/api/v5/connectors", cfg.clone())
        .await;
    assert_eq!(s1, 201, "first connector create answers 201: {a1}");

    let (s2, a2) = broker
        .api(reqwest::Method::POST, "/api/v5/connectors", cfg)
        .await;
    assert_eq!(s2, 400, "duplicate connector create answers 400: {a2}");
    assert_eq!(
        a2.get("code").and_then(|c| c.as_str()),
        Some("ALREADY_EXISTS")
    );

    broker.finish().await;
}

/// Proves unmatched topics produce no ingested points.
/// The test publishes to an unmatched topic.
/// The server holds zero points after five seconds.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_unmatched_topic_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    clean_series(&client, &query_url, &["metric.unmatched"]).await;
    let broker = TestBroker::start("").await;

    let cfg = base_cfg(&http_url, "metric.unmatched", &[]);
    create_forward(&broker, "ce2-nomatch", "ce2/opentsdb/rule", cfg).await;

    broker
        .publish("pub-nomatch", "ce2/opentsdb/other", br#"{"val":55.0}"#, 1)
        .await;

    tokio::time::sleep(NEGATIVE_WAIT).await;
    let points = export_points(&client, &query_url, "metric.unmatched").await;
    let total: usize = points.iter().map(|p| p.values.len()).sum();
    assert_eq!(total, 0, "server must hold 0 points for unmatched topic");

    clean_series(&client, &query_url, &["metric.unmatched"]).await;
    broker.finish().await;
}

/// Proves connector and rule persistence across broker restarts.
/// The test publishes before and after an orderly restart.
/// Both points exist in the server.
#[tokio::test]
#[ignore = "needs a real server (see OPENTSDB_* env)"]
async fn opentsdb_persist_across_restart_through_broker() {
    let (http_url, _telnet_addr, query_url) = require_env();
    let client = http_client();
    clean_series(&client, &query_url, &["metric.restart"]).await;
    let mut broker = TestBroker::start("").await;

    let c_body = json!({"name": "ce2-rst-c", "type": "opentsdb", "endpoint": &http_url, "metric": "metric.restart", "value": "val"});
    let (s, b) = broker
        .api(reqwest::Method::POST, "/api/v5/connectors", c_body)
        .await;
    assert_eq!(s, 201, "v5 connector: {b}");

    let a_body = json!({"name": "ce2-rst-a", "type": "opentsdb", "connector": "ce2-rst-c", "parameters": {"metric": "metric.restart", "value": "val"}});
    let (s, b) = broker
        .api(reqwest::Method::POST, "/api/v5/actions", a_body)
        .await;
    assert_eq!(s, 201, "v5 action: {b}");

    let r_body = json!({"id": "ce2-rst-r", "name": "ce2-rst-r", "sql": "SELECT * FROM \"ce2/opentsdb/restart\"", "actions": ["ce2-rst-a"]});
    let (s, b) = broker
        .api(reqwest::Method::POST, "/api/v5/rules", r_body)
        .await;
    assert_eq!(s, 201, "v5 rule: {b}");

    broker
        .publish("rst-pub1", "ce2/opentsdb/restart", br#"{"val":10.0}"#, 1)
        .await;

    let points = wait_for_points(&client, &query_url, "metric.restart", 1, DELIVERY_TIMEOUT).await;
    let total: usize = points.iter().map(|p| p.values.len()).sum();
    assert_eq!(total, 1, "message 1 produces 1 point before restart");

    broker.stop_and_restart_orderly().await;

    broker
        .publish("rst-pub2", "ce2/opentsdb/restart", br#"{"val":20.0}"#, 1)
        .await;

    let points = wait_for_points(&client, &query_url, "metric.restart", 2, DELIVERY_TIMEOUT).await;
    let total: usize = points.iter().map(|p| p.values.len()).sum();
    assert_eq!(total, 2, "both points exist after restart");

    clean_series(&client, &query_url, &["metric.restart"]).await;
    broker.finish().await;
}
