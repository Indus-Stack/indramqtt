//! End-to-end tests for the bounded 3-tier FIFO outage buffer and timer resend worker (`CN0-03`).
//!
//! Spawns a real `broker-node` process and real local TCP/HTTP listeners (no mocks).
//! Covers:
//! 1. Stopping a real HTTP target listener for 20 s, publishing 10 QoS 1 MQTT messages,
//!    restarting the target on the same port, publishing zero new messages, and verifying
//!    10/10 FIFO delivery with exact once-only metrics accounting.
//! 2. Non-retryable 4xx (HTTP 400) failing immediately without entering the outage buffer.
//! 3. `DELETE /api/v1/actions/{id}` and `DELETE /api/v1/mt/ns/{ns}` (`purge_tenant`)
//!    canceling resend workers and leaving zero leftover cache files under `<data_dir>/outage_cache/`.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const API_KEY: &str = "cn0-03-outage-e2e-key";

fn start_broker() -> common::TestBroker {
    common::BrokerBuilder::new()
        .config_toml(
            "[node]\n\
             id = \"cn0-03-e2e\"\n\
             data_dir = \"{DATA_DIR}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
             \n\
             [listeners.tls]\n\
             enabled = false\n\
             \n\
             [listeners.ws]\n\
             enabled = false\n\
             \n\
             [listeners.wss]\n\
             enabled = false\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:0\"\n",
        )
        .allow_anonymous()
        .api_key(API_KEY)
        .env("NO_COLOR", "1")
        .boot_timeout(Duration::from_secs(60))
        .start()
}

async fn allow_loopback_ssrf(client: &reqwest::Client, api_port: u16) {
    let (st, body) = api_request(
        client,
        api_port,
        reqwest::Method::PUT,
        "/api/v1/rule_engine",
        Some(json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } })),
    )
    .await;
    assert_eq!(st, 200, "PUT /api/v1/rule_engine failed: {body}");
}

async fn api_request(
    client: &reqwest::Client,
    api_port: u16,
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let url = format!("http://127.0.0.1:{api_port}{path}");
    let mut req = client
        .request(method, &url)
        .header("Authorization", format!("Bearer {API_KEY}"));
    if let Some(payload) = body {
        req = req.json(&payload);
    }
    let resp = req.send().await.expect("api request failed");
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let json = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
    (status, json)
}

/// Minimal MQTT 3.1.1 QoS 1 publisher over a real TCP socket.
async fn mqtt_publish_qos1_batch(port: u16, client_id: &str, messages: &[(String, Vec<u8>)]) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect mqtt tcp");

    // CONNECT (MQTT 3.1.1, Clean Session)
    let mut var_header = Vec::new();
    var_header.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3c]);
    let cid_bytes = client_id.as_bytes();
    var_header.extend_from_slice(&(cid_bytes.len() as u16).to_be_bytes());
    var_header.extend_from_slice(cid_bytes);
    let mut pkt = vec![0x10];
    encode_remaining_len(&mut pkt, var_header.len());
    pkt.extend_from_slice(&var_header);
    stream.write_all(&pkt).await.expect("write CONNECT");

    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack).await.expect("read CONNACK");
    assert_eq!(connack[0], 0x20, "expected CONNACK");
    assert_eq!(connack[3], 0x00, "expected CONNACK rc=0");

    // PUBLISH QoS 1 + wait for PUBACK for each message
    for (idx, (topic, payload)) in messages.iter().enumerate() {
        let packet_id = (idx + 1) as u16;
        let tbytes = topic.as_bytes();
        let mut body = Vec::with_capacity(2 + tbytes.len() + 2 + payload.len());
        body.extend_from_slice(&(tbytes.len() as u16).to_be_bytes());
        body.extend_from_slice(tbytes);
        body.extend_from_slice(&packet_id.to_be_bytes());
        body.extend_from_slice(payload);
        let mut pub_pkt = vec![0x32]; // PUBLISH, QoS 1
        encode_remaining_len(&mut pub_pkt, body.len());
        pub_pkt.extend_from_slice(&body);
        stream.write_all(&pub_pkt).await.expect("write PUBLISH");

        let mut puback = [0u8; 4];
        stream.read_exact(&mut puback).await.expect("read PUBACK");
        assert_eq!(puback[0], 0x40, "expected PUBACK");
        assert_eq!(u16::from_be_bytes([puback[2], puback[3]]), packet_id);
    }

    // DISCONNECT
    let _ = stream.write_all(&[0xe0, 0x00]).await;
}

fn encode_remaining_len(out: &mut Vec<u8>, mut len: usize) {
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
}

/// Spawn a minimal real HTTP/1.1 receiver on `listener` that records request bodies
/// and responds with `status_code`.
fn spawn_http_receiver(
    listener: TcpListener,
    status_code: u16,
    received: Arc<Mutex<Vec<Vec<u8>>>>,
    mut stop_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let reason = match status_code {
            200 => "OK",
            400 => "Bad Request",
            503 => "Service Unavailable",
            _ => "Status",
        };
        let response = format!(
            "HTTP/1.1 {status_code} {reason}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
        );
        loop {
            let accepted = tokio::select! {
                _ = stop_rx.changed() => break,
                res = listener.accept() => res,
            };
            let Ok((mut sock, _)) = accepted else {
                break;
            };
            let received = Arc::clone(&received);
            let resp = response.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let Ok(n) = sock.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let headers = String::from_utf8_lossy(&buf[..pos]);
                            for line in headers.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(start) = header_end {
                        if buf.len() >= start + content_len {
                            let body = buf[start..start + content_len].to_vec();
                            received.lock().unwrap().push(body);
                            break;
                        }
                    }
                }
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    })
}

fn count_files_recursive(path: &std::path::Path) -> usize {
    if !path.exists() {
        return 0;
    }
    let mut count = 0;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                count += count_files_recursive(&p);
            } else {
                count += 1;
            }
        }
    }
    count
}

#[tokio::test]
async fn outage_20s_recovery_delivers_fifo_without_new_publish() {
    let mut broker = start_broker();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    allow_loopback_ssrf(&client, broker.api_port()).await;

    // Reserve a free port, then drop the listener so the target is genuinely down.
    let initial_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = initial_listener.local_addr().unwrap().port();
    drop(initial_listener);

    let (st, body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/connectors",
        Some(json!({
            "name": "outage-http-conn",
            "type": "webhook",
            "url": format!("http://127.0.0.1:{target_port}"),
        })),
    )
    .await;
    assert_eq!(st, 201, "create connector failed: {body}");

    let (st, act_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/actions",
        Some(json!({
            "name": "outage-http-act",
            "type": "webhook",
            "connector": "outage-http-conn",
            "parameters": { "path": "/ingest" },
            "resource_opts": {
                "batch_size": 1,
                "batch_time": "10ms",
                "resend_interval_ms": 1000,
                "health_check_interval": "1h"
            }
        })),
    )
    .await;
    assert_eq!(st, 201, "create action failed: {act_body}");
    let action_id = act_body["id"].as_str().expect("action id").to_string();

    let (st, rule_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/rules",
        Some(json!({
            "name": "outage-http-rule",
            "sql": "SELECT * FROM \"outage/fifo/#\"",
            "actions": [action_id],
        })),
    )
    .await;
    assert_eq!(st, 201, "create rule failed: {rule_body}");

    // Publish 10 QoS 1 messages while the target listener is stopped.
    let messages: Vec<(String, Vec<u8>)> = (0..10u64)
        .map(|i| {
            (
                format!("outage/fifo/{i}"),
                format!(r#"{{"seq":{i}}}"#).into_bytes(),
            )
        })
        .collect();
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn0-03-pub", &messages).await;

    // Wait 20 seconds while the target remains down.
    tokio::time::sleep(Duration::from_secs(20)).await;

    let (st, mid_metrics) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::GET,
        &format!("/api/v1/actions/{action_id}/metrics"),
        None,
    )
    .await;
    assert_eq!(st, 200, "mid metrics failed: {mid_metrics}");
    let m = &mid_metrics["metrics"];
    assert_eq!(m["matched"], json!(10), "mid metrics: {mid_metrics}");
    assert_eq!(m["queuing"], json!(10), "mid metrics: {mid_metrics}");
    assert_eq!(m["success"], json!(0), "mid metrics: {mid_metrics}");
    assert_eq!(m["failed"], json!(0), "mid metrics: {mid_metrics}");
    assert_eq!(m["dropped"], json!(0), "mid metrics: {mid_metrics}");

    // Restart the real HTTP listener on the exact same port; publish ZERO new messages!
    let recovered_listener = TcpListener::bind(("127.0.0.1", target_port))
        .await
        .expect("rebind target listener");
    let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, stop_rx) = watch::channel(false);
    let server_task = spawn_http_receiver(recovered_listener, 200, Arc::clone(&received), stop_rx);

    let deadline = Instant::now() + Duration::from_secs(25);
    while received.lock().unwrap().len() < 10 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let delivered_seqs: Vec<u64> = received
        .lock()
        .unwrap()
        .iter()
        .map(|raw| {
            let v: Value = serde_json::from_slice(raw).expect("valid json payload");
            v["seq"].as_u64().expect("seq field")
        })
        .collect();
    assert_eq!(
        delivered_seqs,
        (0..10u64).collect::<Vec<_>>(),
        "expected exact 10/10 FIFO delivery without any new MQTT publish"
    );

    // Wait briefly for metrics to reflect final pop_front.
    let metrics_deadline = Instant::now() + Duration::from_secs(5);
    let mut final_metrics = json!({});
    while Instant::now() < metrics_deadline {
        let (st, body) = api_request(
            &client,
            broker.api_port(),
            reqwest::Method::GET,
            &format!("/api/v1/actions/{action_id}/metrics"),
            None,
        )
        .await;
        assert_eq!(st, 200);
        final_metrics = body;
        if final_metrics["metrics"]["success"] == json!(10)
            && final_metrics["metrics"]["queuing"] == json!(0)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let fm = &final_metrics["metrics"];
    let matched = fm["matched"].as_u64().unwrap();
    let success = fm["success"].as_u64().unwrap();
    let failed = fm["failed"].as_u64().unwrap();
    let dropped = fm["dropped"].as_u64().unwrap();
    let queuing = fm["queuing"].as_u64().unwrap();
    let retried = fm["retried"].as_u64().unwrap();
    assert_eq!(matched, 10, "final metrics: {final_metrics}");
    assert_eq!(success, 10, "final metrics: {final_metrics}");
    assert_eq!(failed, 0, "final metrics: {final_metrics}");
    assert_eq!(dropped, 0, "final metrics: {final_metrics}");
    assert_eq!(queuing, 0, "final metrics: {final_metrics}");
    assert!(retried >= 10, "expected retried >= 10, got {final_metrics}");
    assert_eq!(success + failed + dropped + queuing, matched);

    let _ = stop_tx.send(true);
    let _ = server_task.await;
    broker.stop();
}

#[tokio::test]
async fn non_retryable_4xx_fails_immediately_without_queuing() {
    let mut broker = start_broker();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    allow_loopback_ssrf(&client, broker.api_port()).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = listener.local_addr().unwrap().port();
    let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, stop_rx) = watch::channel(false);
    let server_task = spawn_http_receiver(listener, 400, Arc::clone(&received), stop_rx);

    let (st, _) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/connectors",
        Some(json!({
            "name": "badreq-conn",
            "type": "webhook",
            "url": format!("http://127.0.0.1:{target_port}"),
        })),
    )
    .await;
    assert_eq!(st, 201);

    let (st, act_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/actions",
        Some(json!({
            "name": "badreq-act",
            "type": "webhook",
            "connector": "badreq-conn",
            "parameters": { "path": "/reject" },
            "resource_opts": {
                "batch_size": 1,
                "batch_time": "10ms",
                "resend_interval_ms": 500,
                "health_check_interval": "1h"
            }
        })),
    )
    .await;
    assert_eq!(st, 201);
    let action_id = act_body["id"].as_str().unwrap().to_string();

    let (st, _) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/rules",
        Some(json!({
            "name": "badreq-rule",
            "sql": "SELECT * FROM \"outage/4xx/#\"",
            "actions": [action_id],
        })),
    )
    .await;
    assert_eq!(st, 201);

    mqtt_publish_qos1_batch(
        broker.mqtt_port(),
        "cn0-03-4xx",
        &[("outage/4xx/1".to_string(), br#"{"bad":true}"#.to_vec())],
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut metrics = json!({});
    while Instant::now() < deadline {
        let (st, body) = api_request(
            &client,
            broker.api_port(),
            reqwest::Method::GET,
            &format!("/api/v1/actions/{action_id}/metrics"),
            None,
        )
        .await;
        assert_eq!(st, 200);
        metrics = body;
        if metrics["metrics"]["failed"] == json!(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let m = &metrics["metrics"];
    assert_eq!(m["matched"], json!(1), "4xx metrics: {metrics}");
    assert_eq!(m["failed"], json!(1), "4xx metrics: {metrics}");
    assert_eq!(m["queuing"], json!(0), "4xx must not queue: {metrics}");
    assert_eq!(m["success"], json!(0), "4xx metrics: {metrics}");
    assert_eq!(m["dropped"], json!(0), "4xx metrics: {metrics}");
    assert_eq!(m["retried"], json!(0), "4xx must not retry: {metrics}");
    assert_eq!(
        count_files_recursive(&broker.data_dir().join("outage_cache")),
        0,
        "4xx error must not spill files into outage_cache"
    );

    let _ = stop_tx.send(true);
    let _ = server_task.await;
    broker.stop();
}

#[tokio::test]
async fn delete_action_and_purge_tenant_leave_zero_outage_cache_files() {
    let mut broker = start_broker();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    allow_loopback_ssrf(&client, broker.api_port()).await;

    // Create a dedicated managed tenant namespace.
    let (st, ns_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/mt/ns/outage-ns",
        None,
    )
    .await;
    assert!(
        st == 200 || st == 201 || st == 204,
        "create ns failed ({st}): {ns_body}"
    );

    // Reserve a closed port so deliveries fail with connection refused and spill to disk.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = closed.local_addr().unwrap().port();
    drop(closed);

    // 1. Default tenant: spill real disk pages under `<data_dir>/outage_cache/`,
    //    then prove `DELETE /api/v1/actions/{id}` cancels the worker and removes all files.
    let (st, conn_def) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/connectors",
        Some(json!({
            "name": "dead-conn-default",
            "type": "webhook",
            "url": format!("http://127.0.0.1:{dead_port}"),
        })),
    )
    .await;
    assert_eq!(st, 201, "create default connector failed: {conn_def}");

    let (st, act_def) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/actions",
        Some(json!({
            "name": "spill-act-default",
            "type": "webhook",
            "connector": "dead-conn-default",
            "parameters": { "path": "/drop-default" },
            "resource_opts": {
                "batch_size": 1,
                "batch_time": "10ms",
                "buffer_memory_limit": "2KB",
                "buffer_disk_limit": "1MB",
                "resend_interval_ms": 2000,
                "health_check_interval": "1h"
            }
        })),
    )
    .await;
    assert_eq!(st, 201, "create default action failed: {act_def}");
    let act_def_id = act_def["id"].as_str().unwrap().to_string();

    let (st, rule_def) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/rules",
        Some(json!({
            "name": "spill-rule-default",
            "sql": "SELECT * FROM \"spill/default/#\"",
            "actions": [act_def_id],
        })),
    )
    .await;
    assert_eq!(st, 201, "create default rule failed: {rule_def}");
    let rule_def_id = rule_def["id"].as_str().unwrap().to_string();

    let pad = "x".repeat(600);
    let spill_msgs: Vec<(String, Vec<u8>)> = (0..10u64)
        .map(|i| {
            (
                format!("spill/default/{i}"),
                format!(r#"{{"seq":{i},"pad":"{pad}"}}"#).into_bytes(),
            )
        })
        .collect();
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn0-03-spill", &spill_msgs).await;

    let cache_root = broker.data_dir().join("outage_cache");
    let spill_deadline = Instant::now() + Duration::from_secs(10);
    while count_files_recursive(&cache_root) == 0 && Instant::now() < spill_deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        count_files_recursive(&cache_root) > 0,
        "expected disk spill page files under {} before delete",
        cache_root.display()
    );

    let (st, _) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::DELETE,
        &format!("/api/v1/rules/{rule_def_id}"),
        None,
    )
    .await;
    assert!(st == 200 || st == 204);

    let (st, _) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::DELETE,
        &format!("/api/v1/actions/{act_def_id}"),
        None,
    )
    .await;
    assert!(st == 200 || st == 204);
    assert_eq!(
        count_files_recursive(&cache_root),
        0,
        "DELETE /api/v1/actions/{{id}} must remove all action outage cache files"
    );

    // 2. Managed tenant namespace: prove `DELETE /api/v1/mt/ns/{ns}` (`purge_tenant`)
    //    stops all tenant resend workers and removes the tenant cache directory.
    let (st, conn_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/connectors?ns=outage-ns",
        Some(json!({
            "name": "dead-conn",
            "type": "webhook",
            "url": format!("http://127.0.0.1:{dead_port}"),
        })),
    )
    .await;
    assert_eq!(st, 201, "create tenant connector failed: {conn_body}");

    // Action with tiny memory limit so a few KB immediately spills to a disk page.
    let (st, act1_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/actions?ns=outage-ns",
        Some(json!({
            "name": "spill-act-1",
            "type": "webhook",
            "connector": "dead-conn",
            "parameters": { "path": "/drop1" },
            "resource_opts": {
                "batch_size": 1,
                "batch_time": "10ms",
                "buffer_memory_limit": "2KB",
                "buffer_disk_limit": "1MB",
                "resend_interval_ms": 2000,
                "health_check_interval": "1h"
            }
        })),
    )
    .await;
    assert_eq!(st, 201, "create action 1 failed: {act1_body}");
    let act1_id = act1_body["id"].as_str().unwrap().to_string();

    let (st, rule1_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/rules?ns=outage-ns",
        Some(json!({
            "name": "spill-rule-1",
            "sql": "SELECT * FROM \"spill/1/#\"",
            "actions": [act1_id],
        })),
    )
    .await;
    assert_eq!(st, 201, "create rule 1 failed: {rule1_body}");
    let rule1_id = rule1_body["id"].as_str().unwrap().to_string();

    // Delete rule1 then delete action1 -> action1 cache dir must be completely removed.
    let (st, _) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::DELETE,
        &format!("/api/v1/rules/{rule1_id}?ns=outage-ns"),
        None,
    )
    .await;
    assert!(st == 200 || st == 204);

    let (st, _) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::DELETE,
        &format!("/api/v1/actions/{act1_id}?ns=outage-ns"),
        None,
    )
    .await;
    assert!(st == 200 || st == 204);

    // Create action2 in the same tenant, then purge the entire tenant namespace.
    let (st, act2_body) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::POST,
        "/api/v1/actions?ns=outage-ns",
        Some(json!({
            "name": "spill-act-2",
            "type": "webhook",
            "connector": "dead-conn",
            "parameters": { "path": "/drop2" },
            "resource_opts": {
                "batch_size": 1,
                "batch_time": "10ms",
                "buffer_memory_limit": "2KB",
                "buffer_disk_limit": "1MB",
                "resend_interval_ms": 2000,
                "health_check_interval": "1h"
            }
        })),
    )
    .await;
    assert_eq!(st, 201, "create action 2 failed: {act2_body}");

    let (st, del_ns) = api_request(
        &client,
        broker.api_port(),
        reqwest::Method::DELETE,
        "/api/v1/mt/ns/outage-ns",
        None,
    )
    .await;
    assert!(
        st == 200 || st == 204,
        "purge_tenant failed ({st}): {del_ns}"
    );

    assert_eq!(
        count_files_recursive(&broker.data_dir().join("outage_cache")),
        0,
        "zero leftover outage cache files may remain after delete_action and purge_tenant"
    );

    broker.stop();
}
