use super::*;

#[tokio::test]
async fn action_resource_opts_apply_through_publish_and_metrics_report_them() {
    // RO-01: a console-style body with every documented default is
    // accepted. A non-default value that the action runtime cannot
    // apply is refused with the field named and stores nothing.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let (address, hits, receiver) = spawn_ro_counting_http_target().await;
    let (status, _) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "id": "ro-hook",
                "type": "webhook",
                "url": format!("http://{address}"),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "webhook connector creates");
    let defaults = json!({
        "name": "ro-default-action",
        "type": "webhook",
        "connector": "ro-hook",
        "parameters": {"path": "/hook"},
        "resource_opts": {
            "batch_size": 1,
            "batch_time": "0ms",
            "dispatch_strategy": "per_clientid",
            "health_check_interval": "15s",
            "health_check_interval_jitter": "0ms",
            "health_check_timeout": "60s",
            "inflight_window": 100,
            "max_buffer_bytes": "256MB",
            "query_mode": "async",
            "request_ttl": "45s",
            "worker_pool_size": 16,
        },
    });
    let (status, body) = server.post_auth("/api/v1/actions", defaults, &token).await;
    assert_eq!(status, 201, "all-default resource_opts accepted: {body}");
    let (status, _) = server
        .delete_auth("/api/v1/actions/ro-default-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "ro-refused-action",
                "type": "webhook",
                "connector": "ro-hook",
                "parameters": {"path": "/hook"},
                "resource_opts": {"health_check_interval_jitter": "1s"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "an unapplied setting is refused: {body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or("")
            .contains("health_check_interval_jitter"),
        "the refusal names the field: {body}"
    );
    let (status, _) = server
        .get_auth("/api/v1/actions/ro-refused-action", &token)
        .await;
    assert_eq!(status, 404, "a refused write stores nothing");
    // A real publish drives the batch and the counters.
    let (status, _) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "ro-batch-action",
                "type": "webhook",
                "connector": "ro-hook",
                "parameters": {"path": "/hook"},
                "resource_opts": {
                    "batch_size": 2,
                    "batch_time": "1s",
                    "inflight_window": 3,
                    "worker_pool_size": 2,
                },
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    let (status, rule_body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "ro-batch-rule",
                "sql": "SELECT * FROM \"ro/in\"",
                "actions": ["ro-batch-action"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    let rule_id = rule_body["id"].as_str().expect("rule id").to_string();
    let broker_sink: std::sync::Arc<dyn broker_rules::BrokerSink> =
        std::sync::Arc::new(NoopBrokerSink);
    let topic = broker_protocol::Topic::new("ro/in").expect("topic");
    let payload = bytes::Bytes::from_static(b"{\"k\":1}");
    state
        .engine
        .dispatch_ingress(
            &topic,
            &payload,
            broker_protocol::QoS::AtMostOnce,
            &broker_sink,
        )
        .await;
    // One row stays in the bounded action buffer until the batch is
    // full or its time elapses. A raw sink delivers it now, so this
    // assertion fails when the runtime is absent.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the runtime holds the first row in its batch buffer"
    );
    state
        .engine
        .dispatch_ingress(
            &topic,
            &payload,
            broker_protocol::QoS::AtMostOnce,
            &broker_sink,
        )
        .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while hits.load(std::sync::atomic::Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the batch reached the HTTP target"
    );
    let (status, body) = server
        .get_auth("/api/v1/actions/ro-batch-action/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["matched"], json!(2));
    assert_eq!(body["metrics"]["success"], json!(2));
    assert_eq!(body["metrics"]["failed"], json!(0));
    assert_eq!(body["metrics"]["queuing"], json!(0));
    assert_eq!(body["metrics"]["inflight"], json!(0));
    assert_eq!(
        body["metrics"]["retried"],
        json!(0),
        "CN0-03 exposes retried counter starting at 0: {body}"
    );
    let (status, _) = server
        .send(
            "PUT",
            "/api/v1/actions/ro-batch-action/metrics/reset",
            Some(json!({})),
            Some(&token),
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .get_auth("/api/v1/actions/ro-batch-action/metrics", &token)
        .await;
    assert_eq!(status, 200);
    for counter in [
        "total",
        "matched",
        "success",
        "failed",
        "dropped",
        "dropped.queue_full",
        "dropped.resource_not_found",
        "dropped.resource_stopped",
        "dropped.other",
        "queuing",
        "inflight",
    ] {
        assert_eq!(
            body["metrics"][counter],
            json!(0),
            "reset zeroes {counter}: {body}"
        );
    }
    let (status, _) = server
        .delete_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/actions/ro-batch-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/ro-hook", &token)
        .await;
    assert_eq!(status, 204);
    receiver.abort();
}

/// Check one refused `resource_opts` field for RO-01.
/// Creates with the field, expects 400 naming it and nothing stored,
/// then updates the old action and expects the old action unchanged.
/// Keeps the loop body in one place so the test stays small.
#[cfg(test)]
async fn check_one_refused_resource_opt(
    server: &TestServer,
    token: &str,
    field: &str,
    opts: &Value,
) {
    let name = format!("ro-refused-{field}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": name,
                "type": "webhook",
                "connector": "ro-refusal-hook",
                "parameters": {"path": "/new"},
                "resource_opts": opts,
            }),
            token,
        )
        .await;
    assert_eq!(status, 400, "{field} is refused: {body}");
    assert!(
        body["message"].as_str().unwrap_or("").contains(field),
        "the refusal names {field}: {body}"
    );
    let (status, _) = server
        .get_auth(&format!("/api/v1/actions/{name}"), token)
        .await;
    assert_eq!(status, 404, "a refused create stores nothing: {field}");
    let (status, body) = server
        .put_auth(
            "/api/v1/actions/ro-refusal-action",
            json!({
                "name": "ro-refusal-action",
                "type": "webhook",
                "connector": "ro-refusal-hook",
                "parameters": {"path": "/new"},
                "resource_opts": opts,
            }),
            token,
        )
        .await;
    assert_eq!(status, 400, "a refused update names {field}: {body}");
    assert!(
        body["message"].as_str().unwrap_or("").contains(field),
        "the update refusal names {field}: {body}"
    );
    let (status, body) = server
        .get_auth("/api/v1/actions/ro-refusal-action", token)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["parameters"]["path"],
        json!("/old"),
        "the refused update keeps the old parameters: {body}"
    );
    assert_eq!(
        body["resource_opts"],
        json!({}),
        "the refused update keeps the old options: {body}"
    );
}

#[tokio::test]
async fn action_resource_opts_refusals_name_the_field_and_keep_the_old_action() {
    // RO-01: each refused resource option answers 400 with the field
    // name, stores nothing, and a refused update leaves the old
    // action and its options unchanged.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({"name": "ro-refusal-hook", "type": "webhook", "url": "http://1.2.3.4:9"}),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "ro-refusal-action",
                "type": "webhook",
                "connector": "ro-refusal-hook",
                "parameters": {"path": "/old"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "action create: {body}");
    let above_max = (tokio::sync::Semaphore::MAX_PERMITS as u64) + 1;
    // `health_check_timeout` is applied (default 60s), so a
    // non-default value parses and is not in the refused list.
    let bad_fields = [
        ("dispatch_strategy", json!({"dispatch_strategy": "random"})),
        (
            "health_check_interval_jitter",
            json!({"health_check_interval_jitter": "1s"}),
        ),
        ("no_such_option", json!({"no_such_option": 1})),
        ("batch_time", json!({"batch_time": "infinity"})),
        ("max_buffer_bytes", json!({"max_buffer_bytes": "0"})),
        ("inflight_window", json!({"inflight_window": above_max})),
    ];
    for (field, opts) in &bad_fields {
        check_one_refused_resource_opt(&server, &token, field, opts).await;
    }
    let (status, _) = server
        .delete_auth("/api/v1/actions/ro-refusal-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/ro-refusal-hook", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn action_health_probe_reports_a_closed_target() {
    // RO-01: a non-default health interval is applied. The probe marks
    // a closed target disconnected and names the probe failure.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a port");
    let address = listener.local_addr().expect("closed address");
    drop(listener);
    let (status, body) = server
            .post_auth(
                "/api/v1/connectors",
                json!({"name": "ro-health-hook", "type": "webhook", "url": format!("http://{address}")}),
                &token,
            )
            .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "ro-health-action",
                "type": "webhook",
                "connector": "ro-health-hook",
                "parameters": {"path": "/health"},
                "resource_opts": {"health_check_interval": "20ms"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "action create: {body}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let (status, body) = server
            .get_auth("/api/v1/actions/ro-health-action", &token)
            .await;
        assert_eq!(status, 200, "{body}");
        if body["status"] == json!("disconnected") {
            assert!(
                body["status_reason"]
                    .as_str()
                    .is_some_and(|reason| !reason.is_empty()),
                "the probe names the failure: {body}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the health probe marked the closed target: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let (status, _) = server
        .delete_auth("/api/v1/actions/ro-health-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/ro-health-hook", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn action_batch_time_larger_than_request_ttl_is_refused() {
    // A batch time larger than the request TTL is refused. The
    // refused write stores nothing. An equal pair stays accepted.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({"name": "sb25-refusal-hook", "type": "webhook", "url": "http://1.2.3.4:9"}),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "sb25-refused-action",
                "type": "webhook",
                "connector": "sb25-refusal-hook",
                "parameters": {"path": "/refused"},
                "resource_opts": {"batch_time": "10s", "request_ttl": "5s"},
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "a batch time larger than the TTL is refused: {body}"
    );
    assert!(
        body["message"]
            .as_str()
            .unwrap_or("")
            .contains("batch_time"),
        "the refusal names the field: {body}"
    );
    let (status, _) = server
        .get_auth("/api/v1/actions/sb25-refused-action", &token)
        .await;
    assert_eq!(status, 404, "a refused write stores nothing");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "sb25-equal-action",
                "type": "webhook",
                "connector": "sb25-refusal-hook",
                "parameters": {"path": "/equal"},
                "resource_opts": {"batch_time": "5s", "request_ttl": "5s"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "an equal pair stays accepted: {body}");
    let (status, _) = server
        .delete_auth("/api/v1/actions/sb25-equal-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/sb25-refusal-hook", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn action_update_drains_waiting_rows_with_no_loss() {
    // One row waits in the bounded buffer. An action update drains it
    // to the old target with no loss.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let (address, hits, receiver) = spawn_ro_counting_http_target().await;
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "name": "sb25-update-hook",
                "type": "webhook",
                "url": format!("http://{address}"),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");
    let action = json!({
        "name": "sb25-update-action",
        "type": "webhook",
        "connector": "sb25-update-hook",
        "parameters": {"path": "/before"},
        "resource_opts": {
            "batch_size": 100,
            "batch_time": "10s",
            "request_ttl": "30s",
            "health_check_interval": "1h",
        },
    });
    let (status, body) = server
        .post_auth("/api/v1/actions", action.clone(), &token)
        .await;
    assert_eq!(status, 201, "action create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "sb25-update-rule",
                "sql": "SELECT * FROM \"sb25/in/update\"",
                "actions": ["sb25-update-action"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "rule create: {body}");
    let sink: Arc<dyn broker_rules::BrokerSink> = Arc::new(NoopBrokerSink);
    state
        .engine
        .dispatch_ingress(
            &Topic::new("sb25/in/update").expect("topic"),
            &bytes::Bytes::from_static(br#"{"n":1}"#),
            QoS::AtMostOnce,
            &sink,
        )
        .await;
    let (status, body) = server
        .get_auth("/api/v1/actions/sb25-update-action/metrics", &token)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["metrics"]["queuing"], json!(1), "{body}");
    let mut updated = action.clone();
    updated["parameters"] = json!({"path": "/after"});
    let (status, body) = server
        .put_auth("/api/v1/actions/sb25-update-action", updated, &token)
        .await;
    assert_eq!(status, 200, "action update: {body}");
    let (status, body) = server
        .get_auth("/api/v1/actions/sb25-update-action/metrics", &token)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["metrics"]["success"], json!(1), "{body}");
    assert_eq!(body["metrics"]["dropped"], json!(0), "{body}");
    assert_eq!(
        body["metrics"]["dropped.resource_stopped"],
        json!(0),
        "{body}"
    );
    assert_eq!(body["metrics"]["queuing"], json!(0), "{body}");
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the waiting row reached the old target"
    );
    let (status, _) = server
        .delete_auth("/api/v1/rules/sb25-update-rule", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/actions/sb25-update-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/sb25-update-hook", &token)
        .await;
    assert_eq!(status, 204);
    receiver.abort();
}

#[tokio::test]
async fn action_health_reason_hides_the_probe_target() {
    // The probe marks a closed target disconnected. The reason names
    // the failure without the resolved host and port.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a port");
    let address = listener.local_addr().expect("closed address");
    drop(listener);
    let (status, body) = server
            .post_auth(
                "/api/v1/connectors",
                json!({"name": "sb25-health-hook", "type": "webhook", "url": format!("http://{address}")}),
                &token,
            )
            .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "sb25-health-action",
                "type": "webhook",
                "connector": "sb25-health-hook",
                "parameters": {"path": "/health"},
                "resource_opts": {"health_check_interval": "20ms"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "action create: {body}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let (status, body) = server
            .get_auth("/api/v1/actions/sb25-health-action", &token)
            .await;
        assert_eq!(status, 200, "{body}");
        if body["status"] == json!("disconnected") {
            let reason = body["status_reason"].as_str().unwrap_or("");
            assert!(!reason.is_empty(), "the probe names the failure: {body}");
            assert!(
                !reason.contains(&address.to_string()),
                "the reason hides the target: {body}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the health probe marked the closed target: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let (status, _) = server
        .delete_auth("/api/v1/actions/sb25-health-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/sb25-health-hook", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn action_slow_target_runs_concurrent_driver_calls() {
    // Ten publishes with a 200 ms target each finish in less than 1 s
    // only when the driver calls run together.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind slow target");
    let address = listener.local_addr().expect("slow target address");
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = std::sync::Arc::clone(&hits);
    let receiver = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            // One task per connection. A single accept loop would
            // serve the ten slow calls one after another and hide
            // broker concurrency. The sleep stays 200 ms per call.
            let counter = std::sync::Arc::clone(&counter);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0u8; 2048];
                let body_start = loop {
                    let Ok(read) = socket.read(&mut chunk).await else {
                        break None;
                    };
                    if read == 0 {
                        break None;
                    }
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(pos) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                        break Some(pos + 4);
                    }
                };
                if let Some(start) = body_start {
                    let headers = String::from_utf8_lossy(&request[..start]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    while request.len() < start + length {
                        let Ok(read) = socket.read(&mut chunk).await else {
                            break;
                        };
                        if read == 0 {
                            break;
                        }
                        request.extend_from_slice(&chunk[..read]);
                    }
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
            });
        }
    });
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "name": "sb25-slow-hook",
                "type": "webhook",
                "url": format!("http://{address}"),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "sb25-slow-action",
                "type": "webhook",
                "connector": "sb25-slow-hook",
                "parameters": {"path": "/slow"},
                "resource_opts": {
                    "batch_size": 1,
                    "batch_time": "0ms",
                    "inflight_window": 10,
                    "worker_pool_size": 1,
                    "health_check_interval": "1h",
                },
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "action create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "sb25-slow-rule",
                "sql": "SELECT * FROM \"sb25/in/slow\"",
                "actions": ["sb25-slow-action"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "rule create: {body}");
    let start = std::time::Instant::now();
    let mut tasks = Vec::new();
    for index in 0..10 {
        let engine = std::sync::Arc::clone(&state.engine);
        let payload = bytes::Bytes::from(format!("{{\"n\":{index}}}"));
        tasks.push(tokio::spawn(async move {
            let sink: Arc<dyn broker_rules::BrokerSink> = Arc::new(NoopBrokerSink);
            engine
                .dispatch_ingress(
                    &Topic::new("sb25/in/slow").expect("topic"),
                    &payload,
                    QoS::AtMostOnce,
                    &sink,
                )
                .await
        }));
    }
    for task in tasks {
        task.await.expect("publish task runs");
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(1),
        "ten slow calls ran together: {elapsed:?}"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let (status, body) = server
            .get_auth("/api/v1/actions/sb25-slow-action/metrics", &token)
            .await;
        assert_eq!(status, 200, "{body}");
        if body["metrics"]["success"] == json!(10) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "all ten rows reached the target: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        10,
        "the target saw ten driver calls"
    );
    let (status, _) = server
        .delete_auth("/api/v1/rules/sb25-slow-rule", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/actions/sb25-slow-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/sb25-slow-hook", &token)
        .await;
    assert_eq!(status, 204);
    receiver.abort();
}

#[tokio::test]
async fn action_health_probe_resolves_the_endpoint_alias() {
    // RO-01: the `endpoint` alias resolves like `url` before the
    // probe. A secret reference never becomes a fabricated target.
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the health target");
    let address = listener.local_addr().expect("health target address");
    let variable = format!("RO01_ENDPOINT_TARGET_{}", std::process::id());
    std::env::set_var(&variable, format!("http://{address}"));
    let reference = format!("env:{variable}");
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "name": "ro-endpoint-hook",
                "type": "webhook",
                "endpoint": reference,
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "ro-endpoint-action",
                "type": "webhook",
                "connector": "ro-endpoint-hook",
                "parameters": {"path": "/endpoint"},
                "resource_opts": {"health_check_interval": "20ms"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "action create: {body}");
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let (status, body) = server
        .get_auth("/api/v1/actions/ro-endpoint-action", &token)
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["status"],
        json!("connected"),
        "the endpoint alias resolves before the probe: {body}"
    );
    let (status, _) = server
        .delete_auth("/api/v1/actions/ro-endpoint-action", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/connectors/ro-endpoint-hook", &token)
        .await;
    assert_eq!(status, 204);
    std::env::remove_var(&variable);
}

#[tokio::test]
async fn rule_action_metrics_sync_and_async_success_and_failure() {
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind metrics target");
    let address = listener.local_addr().expect("metrics target addr");
    let receiver = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let resp = if req.starts_with("POST /fail ") {
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                };
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "name": "tr102-hook",
                "type": "webhook",
                "url": format!("http://{address}"),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");

    let cases = [
        ("tr102-sync-ok", "sync", "/ok", "tr102/sync/ok", true),
        ("tr102-sync-fail", "sync", "/fail", "tr102/sync/fail", false),
        ("tr102-async-ok", "async", "/ok", "tr102/async/ok", true),
        (
            "tr102-async-fail",
            "async",
            "/fail",
            "tr102/async/fail",
            false,
        ),
    ];

    for (name, mode, path, topic, _expect_ok) in cases {
        let batch_size = if mode == "async" { 2 } else { 1 };
        let (status, body) = server
            .post_auth(
                "/api/v1/actions",
                json!({
                    "name": name,
                    "type": "webhook",
                    "connector": "tr102-hook",
                    "parameters": {"path": path},
                    "resource_opts": {
                        "query_mode": mode,
                        "batch_size": batch_size,
                        "batch_time": "10ms",
                        "health_check_interval": "1h",
                    },
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "action {name} create: {body}");

        let (status, body) = server
            .post_auth(
                "/api/v1/rules",
                json!({
                    "name": name,
                    "sql": format!("SELECT * FROM \"{topic}\""),
                    "actions": [name],
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "rule {name} create: {body}");
    }

    let sink: Arc<dyn broker_rules::BrokerSink> = Arc::new(NoopBrokerSink);
    for (name, _mode, _path, topic, expect_ok) in cases {
        state
            .engine
            .dispatch_ingress(
                &Topic::new(topic).expect("valid topic"),
                &bytes::Bytes::from_static(br#"{"v":1}"#),
                QoS::AtMostOnce,
                &sink,
            )
            .await;

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let (status, body) = server
                .get_auth(&format!("/api/v1/rules/{name}/metrics"), &token)
                .await;
            assert_eq!(status, 200, "metrics {name}: {body}");
            let m = &body["metrics"];
            if expect_ok {
                if m["actions.success"] == json!(1) {
                    assert_eq!(m["matched"], json!(1), "{name}: {body}");
                    assert_eq!(m["actions.total"], json!(1), "{name}: {body}");
                    assert_eq!(m["actions.discarded"], json!(0), "{name}: {body}");
                    assert_eq!(m["actions.failed"], json!(0), "{name}: {body}");
                    break;
                }
            } else {
                // /fail returns HTTP 500 (retryable), so CN0-03 buffers it in the
                // outage queue (`queuing == 1`, `failed == 0`).
                let (astatus, abody) = server
                    .get_auth(&format!("/api/v1/actions/{name}/metrics"), &token)
                    .await;
                assert_eq!(astatus, 200, "action metrics {name}: {abody}");
                let am = &abody["metrics"];
                if am["queuing"] == json!(1) && m["actions.total"] == json!(1) {
                    assert_eq!(m["matched"], json!(1), "{name}: {body}");
                    assert_eq!(m["actions.discarded"], json!(0), "{name}: {body}");
                    assert_eq!(m["actions.success"], json!(0), "{name}: {body}");
                    assert_eq!(m["actions.failed"], json!(0), "{name}: {body}");
                    let success = am["success"].as_u64().unwrap_or(0);
                    let failed = am["failed"].as_u64().unwrap_or(0);
                    let dropped = am["dropped"].as_u64().unwrap_or(0);
                    let queuing = am["queuing"].as_u64().unwrap_or(0);
                    let matched = am["matched"].as_u64().unwrap_or(0);
                    assert_eq!(
                        success + failed + dropped + queuing,
                        matched,
                        "{name} accounting invariant: {abody}"
                    );
                    assert_eq!(failed, 0, "{name} retryable failure is queued: {abody}");
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {name} metrics: {body}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    for (name, _, _, _, _) in cases {
        let (status, _) = server
            .delete_auth(&format!("/api/v1/rules/{name}"), &token)
            .await;
        assert_eq!(status, 204);
        let (status, _) = server
            .delete_auth(&format!("/api/v1/actions/{name}"), &token)
            .await;
        assert_eq!(status, 204);
    }
    let (status, _) = server
        .delete_auth("/api/v1/connectors/tr102-hook", &token)
        .await;
    assert_eq!(status, 204);
    receiver.abort();
}

#[tokio::test]
async fn rule_action_metrics_discarded_and_reset() {
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;

    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "name": "tr102-disc-hook",
                "type": "webhook",
                "url": "http://127.0.0.1:9",
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "connector create: {body}");

    let sink: Arc<dyn broker_rules::BrokerSink> = Arc::new(NoopBrokerSink);

    // 1. Disabled action skip increments actions.discarded without actions.total.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "tr102-disabled-act",
                "type": "webhook",
                "connector": "tr102-disc-hook",
                "enable": false,
                "parameters": {"path": "/ok"},
                "resource_opts": {"health_check_interval": "1h"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "tr102-disabled-rule",
                "sql": "SELECT * FROM \"tr102/disc/disabled\"",
                "actions": ["tr102-disabled-act"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    state
        .engine
        .dispatch_ingress(
            &Topic::new("tr102/disc/disabled").expect("topic"),
            &bytes::Bytes::from_static(br#"{"v":1}"#),
            QoS::AtMostOnce,
            &sink,
        )
        .await;
    let (status, body) = server
        .get_auth("/api/v1/rules/tr102-disabled-rule/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["actions.discarded"], json!(1));
    assert_eq!(body["metrics"]["actions.total"], json!(0));
    assert_eq!(body["metrics"]["actions.success"], json!(0));
    assert_eq!(body["metrics"]["actions.failed"], json!(0));

    let (status, _) = server
        .send(
            "PUT",
            "/api/v1/rules/tr102-disabled-rule/metrics/reset",
            Some(json!({})),
            Some(&token),
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .get_auth("/api/v1/rules/tr102-disabled-rule/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["actions.discarded"], json!(0));

    // 2. Enqueue-time overflow increments actions.discarded.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "tr102-overflow-act",
                "type": "webhook",
                "connector": "tr102-disc-hook",
                "parameters": {"path": "/ok"},
                "resource_opts": {
                    "max_buffer_bytes": "16B",
                    "health_check_interval": "1h",
                },
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "tr102-overflow-rule",
                "sql": "SELECT * FROM \"tr102/disc/overflow\"",
                "actions": ["tr102-overflow-act"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    state
        .engine
        .dispatch_ingress(
            &Topic::new("tr102/disc/overflow").expect("topic"),
            &bytes::Bytes::from_static(br#"{"v":"payload-exceeding-16-bytes"}"#),
            QoS::AtMostOnce,
            &sink,
        )
        .await;
    let (status, body) = server
        .get_auth("/api/v1/rules/tr102-overflow-rule/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["actions.total"], json!(1));
    assert_eq!(body["metrics"]["actions.success"], json!(0));
    assert_eq!(body["metrics"]["actions.failed"], json!(0));
    assert_eq!(body["metrics"]["actions.discarded"], json!(1));

    // 3. Enqueue-time TTL expiry increments actions.discarded.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "tr102-ttl-act",
                "type": "webhook",
                "connector": "tr102-disc-hook",
                "parameters": {"path": "/ok"},
                "resource_opts": {
                    "request_ttl": "0ms",
                    "health_check_interval": "1h",
                },
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "tr102-ttl-rule",
                "sql": "SELECT * FROM \"tr102/disc/ttl\"",
                "actions": ["tr102-ttl-act"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    state
        .engine
        .dispatch_ingress(
            &Topic::new("tr102/disc/ttl").expect("topic"),
            &bytes::Bytes::from_static(br#"{"v":1}"#),
            QoS::AtMostOnce,
            &sink,
        )
        .await;
    let (status, body) = server
        .get_auth("/api/v1/rules/tr102-ttl-rule/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["actions.total"], json!(1));
    assert_eq!(body["metrics"]["actions.success"], json!(0));
    assert_eq!(body["metrics"]["actions.failed"], json!(0));
    assert_eq!(body["metrics"]["actions.discarded"], json!(1));

    // 4. Buffer overflow eviction and pre-flush discard increment actions.discarded.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "name": "tr102-evict-act",
                "type": "webhook",
                "connector": "tr102-disc-hook",
                "parameters": {"path": "/ok"},
                "resource_opts": {
                    "query_mode": "async",
                    "max_buffer_bytes": "200B",
                    "batch_size": 10,
                    "batch_time": "5000ms",
                    "health_check_interval": "1h",
                },
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "name": "tr102-evict-rule",
                "sql": "SELECT * FROM \"tr102/disc/evict\"",
                "actions": ["tr102-evict-act"],
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "{body}");
    let pad = "x".repeat(60);
    let big_payload = bytes::Bytes::from(format!("{{\"pad\":\"{pad}\"}}"));
    for _ in 0..3 {
        state
            .engine
            .dispatch_ingress(
                &Topic::new("tr102/disc/evict").expect("topic"),
                &big_payload,
                QoS::AtMostOnce,
                &sink,
            )
            .await;
    }
    let (status, body) = server
        .get_auth("/api/v1/rules/tr102-evict-rule/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["actions.total"], json!(3));
    assert_eq!(body["metrics"]["actions.success"], json!(0));
    assert_eq!(body["metrics"]["actions.failed"], json!(0));
    let evicted = body["metrics"]["actions.discarded"]
        .as_u64()
        .expect("discarded count");
    assert!(evicted >= 1, "expected buffer eviction discard: {body}");

    // Pre-flush discard on remaining buffered items increments actions.discarded.
    state
        .engine
        .connectors()
        .get(&broker_config::v5_action_sink_key("tr102-evict-act"))
        .expect("evict sink")
        .discard_buffered();
    let (status, body) = server
        .get_auth("/api/v1/rules/tr102-evict-rule/metrics", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["metrics"]["actions.success"], json!(0));
    assert_eq!(body["metrics"]["actions.failed"], json!(0));
    assert_eq!(body["metrics"]["actions.discarded"], json!(3));

    for r in [
        "tr102-disabled-rule",
        "tr102-overflow-rule",
        "tr102-ttl-rule",
        "tr102-evict-rule",
    ] {
        let (status, _) = server
            .delete_auth(&format!("/api/v1/rules/{r}"), &token)
            .await;
        assert_eq!(status, 204);
    }
    for a in [
        "tr102-disabled-act",
        "tr102-overflow-act",
        "tr102-ttl-act",
        "tr102-evict-act",
    ] {
        let (status, _) = server
            .delete_auth(&format!("/api/v1/actions/{a}"), &token)
            .await;
        assert_eq!(status, 204);
    }
    let (status, _) = server
        .delete_auth("/api/v1/connectors/tr102-disc-hook", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn mn31_action_runtime_flush_runs_inner_flush_after_pending_send_error() {
    // R-CLARIFY-1121 #2: an HTTP client cannot deterministically force both
    // a failing pending-queue drain and a non-empty inner driver buffer at once.
    struct FailingSendBufferedSink {
        pending: std::sync::atomic::AtomicUsize,
        fail_send: std::sync::atomic::AtomicBool,
        fail_flush: std::sync::atomic::AtomicBool,
        flush_calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl broker_connectors::Sink for FailingSendBufferedSink {
        async fn send(
            &self,
            _topic: &Topic,
            _payload: &bytes::Bytes,
            _qos: QoS,
        ) -> broker_connectors::Result<()> {
            Ok(())
        }

        async fn send_batch(
            &self,
            items: &[broker_connectors::SinkBatchItem],
        ) -> broker_connectors::Result<()> {
            if self.fail_send.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(broker_connectors::ConnectorError::Dispatch(
                    "pending send_batch failed".to_string(),
                ));
            }
            self.pending
                .fetch_add(items.len(), std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        async fn flush(&self) -> broker_connectors::Result<()> {
            self.flush_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.pending.store(0, std::sync::atomic::Ordering::SeqCst);
            if self.fail_flush.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(broker_connectors::ConnectorError::Dispatch(
                    "inner flush failed".to_string(),
                ));
            }
            Ok(())
        }

        fn pending_rows(&self) -> usize {
            self.pending.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn kind(&self) -> &'static str {
            "test_buffered"
        }
    }

    /// Hold queued rows until explicit `flush()` runs during this test.
    /// Reason: 60 s keeps the background flush timer from draining before `flush()`.
    const TEST_BATCH_HOLD_SECS: u64 = 60;
    /// Action batch limit above the enqueued row count so `send` stays queued.
    /// Reason: 10 exceeds the single queued row so `send` does not flush early.
    const TEST_BATCH_SIZE: usize = 10;

    for fail_flush in [false, true] {
        let inner = Arc::new(FailingSendBufferedSink {
            pending: std::sync::atomic::AtomicUsize::new(1),
            fail_send: std::sync::atomic::AtomicBool::new(true),
            fail_flush: std::sync::atomic::AtomicBool::new(fail_flush),
            flush_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: TEST_BATCH_SIZE,
            batch_time: std::time::Duration::from_secs(TEST_BATCH_HOLD_SECS),
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let metrics = Arc::new(broker_rules::ActionMetrics::new());
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::new(
            Arc::clone(&inner) as Arc<dyn broker_connectors::Sink>,
            opts,
            Arc::clone(&metrics),
            None,
        );
        let topic = Topic::new("mn31/flush").expect("topic");
        let payload = bytes::Bytes::from_static(br#"{"v":1}"#);
        broker_connectors::Sink::send(&runtime, &topic, &payload, QoS::AtMostOnce)
            .await
            .expect("row enqueues into action buffer");
        assert!(
            broker_connectors::Sink::pending_rows(inner.as_ref()) > 0,
            "inner buffer must hold buffered rows before flush"
        );

        let err = broker_connectors::Sink::flush(&runtime)
            .await
            .expect_err("flush must return the first error from flush_pending");
        assert!(
            err.to_string().contains("pending send_batch failed"),
            "flush must return the first error (fail_flush={fail_flush}): {err}"
        );
        assert_eq!(
            inner.flush_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "inner.flush() must run even when flush_pending fails (fail_flush={fail_flush})"
        );
        assert_eq!(
            broker_connectors::Sink::pending_rows(inner.as_ref()),
            0,
            "inner.flush() must drain buffered inner rows (fail_flush={fail_flush})"
        );
        assert_eq!(
            metrics.snapshot().failed,
            1,
            "failed pending send must credit failed counter (fail_flush={fail_flush})"
        );
    }
}
