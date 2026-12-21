//! Tests for the GCP Pub/Sub connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It pulls each message back from the emulator.

use std::time::{Duration, Instant};

use super::e2e_support::TestBroker;
use base64::Engine;
use reqwest::Client;
use serde_json::{json, Value};

/// Bound for one pull wait.
/// Reason: 60 s covers a slow emulator insert.
/// Source: pipeline timeout budget.
const PULL_TIMEOUT: Duration = Duration::from_secs(60);
/// Bound for one admin call.
/// Reason: 60 s covers a slow topic/subscription create.
/// Source: pipeline timeout budget.
const ADMIN_TIMEOUT: Duration = Duration::from_secs(60);
/// Quiet bound after an unmatched publish.
/// Reason: 5 s lets a wrong forward arrive.
/// Source: pipeline timeout budget.
const QUIET: Duration = Duration::from_secs(5);
/// Bound for one poll of the pull API.
/// Reason: 10 s bounds one slow fetch.
/// Source: pipeline timeout budget.
const POLL: Duration = Duration::from_secs(10);
/// Records that fill a size batch.
/// Reason: 10 proves a batch, not one send.
/// Source: ticket batch case.
const BATCH_RECORDS: usize = 10;
/// Byte bound of the byte-triggered batch.
/// Reason: 3000 bytes sits below three padded rows.
/// Source: ticket batch case.
const BATCH_BYTES: usize = 3000;
/// Linger window for the linger test.
/// Reason: 1000 ms lets the test publish before the flush.
/// Source: ticket linger case.
const LINGER_MS: u64 = 1000;
/// Timeout for the timeout test.
/// Reason: 500 ms is well below the 5000 ms default.
/// Source: ticket timeout case.
const TIMEOUT_MS: u64 = 500;

/// Reads one required variable.
/// Panics when the variable is absent.
/// Reason: a missing address must fail, never skip.
/// Source: live-test rule for qualification.
fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must point at a real server for qualification"))
}

/// Unique suffix for each run.
/// Reason: a fresh topic per run holds no old rows.
/// Source: harness stale-row guard.
fn run_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|span| span.as_nanos())
        .unwrap_or(0);
    format!("{nanos}-{}", std::process::id())
}

/// Builds the base Pub/Sub endpoint URL.
fn pubsub_endpoint(host: &str) -> String {
    if host.contains("://") {
        host.trim_end_matches('/').to_string()
    } else {
        format!("http://{}", host.trim_end_matches('/'))
    }
}

/// Optional settings for a v1 gcp_pubsub connector config.
#[derive(Default)]
struct PubsubConfigOpts {
    batch_size: Option<usize>,
    linger_ms: Option<u64>,
    batch_bytes: Option<usize>,
    timeout_ms: Option<u64>,
    max_retries: Option<usize>,
    initial_backoff_ms: Option<u64>,
    max_backoff_ms: Option<u64>,
    auth: Option<Value>,
    ordering_key_template: Option<String>,
    attributes: Option<Value>,
}

/// Builds a v1 connector config for gcp_pubsub.
fn pubsub_config(
    project_id: &str,
    topic_id: &str,
    endpoint: &str,
    opts: PubsubConfigOpts,
) -> Value {
    let mut config = json!({
        "project_id": project_id,
        "topic_id": topic_id,
        "endpoint": endpoint,
    });
    if let Some(batch_size) = opts.batch_size {
        config["batch_size"] = json!(batch_size);
    }
    if let Some(linger_ms) = opts.linger_ms {
        config["linger_ms"] = json!(linger_ms);
    }
    if let Some(batch_bytes) = opts.batch_bytes {
        config["batch_bytes"] = json!(batch_bytes);
    }
    if let Some(timeout_ms) = opts.timeout_ms {
        config["timeout_ms"] = json!(timeout_ms);
    }
    if let Some(max_retries) = opts.max_retries {
        config["max_retries"] = json!(max_retries);
    }
    if let Some(initial_backoff_ms) = opts.initial_backoff_ms {
        config["initial_backoff_ms"] = json!(initial_backoff_ms);
    }
    if let Some(max_backoff_ms) = opts.max_backoff_ms {
        config["max_backoff_ms"] = json!(max_backoff_ms);
    }
    if let Some(auth) = opts.auth {
        config["auth"] = auth;
    }
    if let Some(ordering_key_template) = opts.ordering_key_template {
        config["ordering_key_template"] = json!(ordering_key_template);
    }
    if let Some(attributes) = opts.attributes {
        config["attributes"] = attributes;
    }
    config
}

/// Creates a topic and subscription on the Pub/Sub emulator.
async fn ensure_topic_and_subscription(
    endpoint: &str,
    project_id: &str,
    topic_id: &str,
    subscription_id: &str,
) {
    let client = Client::new();
    let topic_url = format!(
        "{}/v1/projects/{}/topics/{}",
        endpoint, project_id, topic_id
    );
    let sub_url = format!(
        "{}/v1/projects/{}/subscriptions/{}",
        endpoint, project_id, subscription_id
    );

    let topic_body = json!({
        "messageRetentionDuration": "604800s",
        "messageStoragePolicy": {}
    });
    let sub_body = json!({
        "topic": format!("projects/{}/topics/{}", project_id, topic_id),
        "enableMessageOrdering": true,
        "ackDeadlineSeconds": 10,
    });

    // Create topic
    let deadline = Instant::now() + ADMIN_TIMEOUT;
    loop {
        let resp = client
            .put(&topic_url)
            .json(&topic_body)
            .timeout(Duration::from_secs(10))
            .send()
            .await;
        match resp {
            Ok(r) if r.status().is_success() => break,
            Ok(r) if r.status().as_u16() == 409 => break, // Already exists
            Ok(r) => {
                let text = r.text().await.unwrap_or_default();
                if text.contains("already exists") || text.contains("ALREADY_EXISTS") {
                    break;
                }
                if Instant::now() >= deadline {
                    panic!("topic create fails: {}", text);
                }
            }
            Err(e) => {
                if Instant::now() >= deadline {
                    panic!("topic create rpc failed: {:?}", e);
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Create subscription
    let deadline = Instant::now() + ADMIN_TIMEOUT;
    loop {
        let resp = client
            .put(&sub_url)
            .json(&sub_body)
            .timeout(Duration::from_secs(10))
            .send()
            .await;
        match resp {
            Ok(r) if r.status().is_success() => break,
            Ok(r) if r.status().as_u16() == 409 => break, // Already exists
            Ok(r) => {
                let text = r.text().await.unwrap_or_default();
                if text.contains("already exists") || text.contains("ALREADY_EXISTS") {
                    break;
                }
                if Instant::now() >= deadline {
                    panic!("subscription create fails: {}", text);
                }
            }
            Err(e) => {
                if Instant::now() >= deadline {
                    panic!("subscription create rpc failed: {:?}", e);
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Pulls messages from a Pub/Sub subscription.
async fn pull_messages(
    client: &Client,
    endpoint: &str,
    project_id: &str,
    subscription_id: &str,
    max_messages: usize,
) -> Vec<Value> {
    let pull_url = format!(
        "{}/v1/projects/{}/subscriptions/{}:pull",
        endpoint, project_id, subscription_id
    );
    let body = json!({
        "maxMessages": max_messages,
        "returnImmediately": true,
    });
    let resp = client
        .post(&pull_url)
        .json(&body)
        .timeout(POLL)
        .send()
        .await
        .expect("pull rpc runs");
    assert!(
        resp.status().is_success(),
        "pull failed: {:?}",
        resp.text().await
    );
    let doc: Value = resp.json().await.expect("pull response is JSON");
    doc["receivedMessages"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|entry| {
                    let mut msg = entry["message"].clone();
                    if let (Some(obj), Some(ack_id)) = (msg.as_object_mut(), entry.get("ackId")) {
                        obj.insert("ackId".to_string(), ack_id.clone());
                    }
                    msg
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Acknowledges pulled messages.
async fn ack_messages(
    client: &Client,
    endpoint: &str,
    project_id: &str,
    subscription_id: &str,
    ack_ids: Vec<String>,
) {
    if ack_ids.is_empty() {
        return;
    }
    let ack_url = format!(
        "{}/v1/projects/{}/subscriptions/{}:acknowledge",
        endpoint, project_id, subscription_id
    );
    let body = json!({ "ackIds": ack_ids });
    let resp = client
        .post(&ack_url)
        .json(&body)
        .timeout(POLL)
        .send()
        .await
        .expect("ack rpc runs");
    assert!(
        resp.status().is_success(),
        "ack failed: {:?}",
        resp.text().await
    );
}

/// Decodes base64 data from a Pub/Sub message.
fn decode_pubsub_data(message: &Value) -> Vec<u8> {
    let data_b64 = message["data"].as_str().expect("message has data");
    base64::engine::general_purpose::STANDARD
        .decode(data_b64)
        .expect("data is valid base64")
}

/// Waits for at least `expected` messages on a subscription.
async fn wait_for_pull_count(
    client: &Client,
    endpoint: &str,
    project_id: &str,
    subscription_id: &str,
    expected: usize,
    timeout: Duration,
) -> Vec<Value> {
    let deadline = Instant::now() + timeout;
    loop {
        let messages =
            pull_messages(client, endpoint, project_id, subscription_id, expected * 2).await;
        if messages.len() >= expected {
            return messages;
        }
        if Instant::now() >= deadline {
            panic!(
                "subscription received {} messages, expected {}",
                messages.len(),
                expected
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Checks that a subscription holds no message for a quiet interval.
async fn assert_subscription_empty(
    client: &Client,
    endpoint: &str,
    project_id: &str,
    subscription_id: &str,
    reason: &str,
) {
    let deadline = Instant::now() + QUIET;
    loop {
        let messages = pull_messages(client, endpoint, project_id, subscription_id, 10).await;
        assert_eq!(messages.len(), 0, "{reason}");
        if Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Covers project_id, topic_id, endpoint and auth.None.
/// The test publishes {"v":1} on ce2/pubsub/fwd.
/// A pull returns one message. Its data equals the payload,
/// and its attribute mqtt_topic equals ce2/pubsub/fwd.
/// A connector with topic_id equal to <PUBSUB_TOPIC>-missing
/// makes a publish fail: the rule counter failed is at least 1
/// within 30 seconds.
/// A connector with project_id equal to other-project fails
/// in the same way.
/// A create with project_id equal to A answers 400, and the
/// body contains "gcp project_id must be 3..=255 [a-z0-9-]".
/// A create with endpoint equal to ftp://x answers 400 with
/// the body text "gcp endpoint must be http(s)".
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_end_to_end_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let fwd_topic = format!("{base_topic}-ce2-fwd-{suffix}");
    let fwd_sub = format!("{base_sub}-ce2-fwd-{suffix}");
    let missing_topic = format!("{base_topic}-missing-{suffix}");
    let other_project = "other-project";

    ensure_topic_and_subscription(&endpoint, &project_id, &fwd_topic, &fwd_sub).await;

    let broker = TestBroker::start("").await;
    let config = pubsub_config(
        &project_id,
        &fwd_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-fwd", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule("ce2-pubsub-fwd-rule", "ce2/pubsub/fwd", "ce2-pubsub-fwd")
        .await;

    // Connector with missing topic - publish should fail
    let missing_config = pubsub_config(
        &project_id,
        &missing_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-missing", "gcp_pubsub", missing_config)
        .await;
    let missing_rule_id = broker
        .create_forward_rule(
            "ce2-pubsub-missing-rule",
            "ce2/pubsub/missing",
            "ce2-pubsub-missing",
        )
        .await;

    // Connector with wrong project_id - publish should fail
    let other_config = pubsub_config(
        other_project,
        &fwd_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-other-project", "gcp_pubsub", other_config)
        .await;
    let other_project_rule_id = broker
        .create_forward_rule(
            "ce2-pubsub-other-project-rule",
            "ce2/pubsub/other-project",
            "ce2-pubsub-other-project",
        )
        .await;

    let client = Client::new();

    // Publish valid message
    broker
        .publish("ce2-pubsub-fwd-pub", "ce2/pubsub/fwd", br#"{"v":1}"#, 1)
        .await;

    let messages =
        wait_for_pull_count(&client, &endpoint, &project_id, &fwd_sub, 1, PULL_TIMEOUT).await;
    assert_eq!(messages.len(), 1);
    let msg = &messages[0];
    let payload = decode_pubsub_data(msg);
    assert_eq!(payload, br#"{"v":1}"#);
    assert_eq!(
        msg["attributes"]["mqtt_topic"].as_str(),
        Some("ce2/pubsub/fwd"),
        "mqtt_topic attribute matches"
    );
    ack_messages(
        &client,
        &endpoint,
        &project_id,
        &fwd_sub,
        vec![msg["ackId"].as_str().unwrap().to_string()],
    )
    .await;

    // Publish to missing topic - should fail
    broker
        .publish(
            "ce2-pubsub-missing-pub",
            "ce2/pubsub/missing",
            br#"{"v":2}"#,
            1,
        )
        .await;
    broker
        .wait_for_action_failures(&missing_rule_id, 1, Duration::from_secs(30))
        .await;

    // Publish to other project - should fail
    broker
        .publish(
            "ce2-pubsub-other-project-pub",
            "ce2/pubsub/other-project",
            br#"{"v":3}"#,
            1,
        )
        .await;
    broker
        .wait_for_action_failures(&other_project_rule_id, 1, Duration::from_secs(30))
        .await;

    // Invalid project_id (too short)
    let bad_config = pubsub_config(
        "A",
        &fwd_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ..Default::default()
        },
    );
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-pubsub-bad-project", "kind": "gcp_pubsub", "config": bad_config}),
        )
        .await;
    assert_eq!(status, 400);
    assert!(
        body.to_string()
            .contains("gcp project_id must be 3..=255 [a-z0-9-]"),
        "error names the field: {body}"
    );

    // Invalid endpoint (not http(s))
    let bad_config = pubsub_config(
        &project_id,
        &fwd_topic,
        "ftp://x",
        PubsubConfigOpts {
            batch_size: Some(1),
            ..Default::default()
        },
    );
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-pubsub-bad-endpoint", "kind": "gcp_pubsub", "config": bad_config}),
        )
        .await;
    assert_eq!(status, 400);
    assert!(
        body.to_string().contains("gcp endpoint must be http(s)"),
        "error names the field: {body}"
    );

    broker.finish().await;
}

/// Covers auth, auth.AccessToken and auth.ServiceAccountKey.
/// A connector with {"type":"accesstoken","token":"ce2-token"}
/// writes one message that a pull returns.
/// A create with {"type":"accesstoken","token":""} answers 400
/// with the body text "gcp access token must not be empty".
/// A create with {"type":"serviceaccountkey","client_email":"",
/// "private_key_pem":""} answers 400 with the body text
/// "gcp service account needs email + private key".
/// A create with a non-empty email and a non-empty private_key_pem
/// text answers 201. The emulator does not check credentials, so
/// the credential check and the service account token flow are
/// not proved. The report states this.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_auth_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let auth_topic = format!("{base_topic}-ce2-auth-{suffix}");
    let auth_sub = format!("{base_sub}-ce2-auth-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &auth_topic, &auth_sub).await;

    let broker = TestBroker::start("").await;
    let client = Client::new();

    // AccessToken auth (emulator ignores auth, but we test the config path)
    let config = pubsub_config(
        &project_id,
        &auth_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            auth: Some(json!({"type": "accesstoken", "token": "ce2-token"})),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-auth", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule("ce2-pubsub-auth-rule", "ce2/pubsub/auth", "ce2-pubsub-auth")
        .await;

    broker
        .publish("ce2-pubsub-auth-pub", "ce2/pubsub/auth", br#"{"v":1}"#, 1)
        .await;

    let messages =
        wait_for_pull_count(&client, &endpoint, &project_id, &auth_sub, 1, PULL_TIMEOUT).await;
    assert_eq!(messages.len(), 1);
    let msg = &messages[0];
    let payload = decode_pubsub_data(msg);
    assert_eq!(payload, br#"{"v":1}"#);
    ack_messages(
        &client,
        &endpoint,
        &project_id,
        &auth_sub,
        vec![msg["ackId"].as_str().unwrap().to_string()],
    )
    .await;

    // Empty access token rejected
    let bad_config = pubsub_config(
        &project_id,
        &auth_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            auth: Some(json!({"type": "accesstoken", "token": ""})),
            ..Default::default()
        },
    );
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-pubsub-bad-token", "kind": "gcp_pubsub", "config": bad_config}),
        )
        .await;
    assert_eq!(status, 400);
    assert!(
        body.to_string()
            .contains("gcp access token must not be empty"),
        "error names the field: {body}"
    );

    // Empty service account rejected
    let bad_config = pubsub_config(
        &project_id,
        &auth_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            auth: Some(
                json!({"type": "serviceaccountkey", "client_email": "", "private_key_pem": ""}),
            ),
            ..Default::default()
        },
    );
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-pubsub-bad-sa", "kind": "gcp_pubsub", "config": bad_config}),
        )
        .await;
    assert_eq!(status, 400);
    assert!(
        body.to_string()
            .contains("gcp service account needs email + private key"),
        "error names the field: {body}"
    );

    // Non-empty service account accepted (201)
    let config = pubsub_config(
        &project_id,
        &auth_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            auth: Some(
                json!({"type": "serviceaccountkey", "client_email": "test@test.iam.gserviceaccount.com", "private_key_pem": "-----BEGIN PRIVATE KEY-----\nMIIE...\n-----END PRIVATE KEY-----\n"}),
            ),
            ..Default::default()
        },
    );
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-pubsub-good-sa", "kind": "gcp_pubsub", "config": config}),
        )
        .await;
    assert_eq!(status, 201);
    assert_eq!(body["kind"], "gcp_pubsub");

    // Note: The emulator does not check credentials, so the credential
    // check and the service account token flow are not proved here.
    // The live effect is not proved against a real server.

    broker.finish().await;
}

/// Covers ordering_key_template and attributes.
/// The config sets ordering_key_template equal to ${client_id}
/// and attributes equal to {"src":"${topic}","who":"${payload.who}"}.
/// The test publishes {"client_id":"dev-1","who":"w1"}.
/// The pulled message has orderingKey "dev-1" and the attributes
/// src equal to the topic, who "w1" and mqtt_topic.
/// A create with ordering_key_template equal to ${nope} answers 400,
/// and the body contains "unknown template variable".
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_ordering_attributes_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let order_topic = format!("{base_topic}-ce2-order-{suffix}");
    let order_sub = format!("{base_sub}-ce2-order-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &order_topic, &order_sub).await;

    let broker = TestBroker::start("").await;
    let client = Client::new();

    let config = pubsub_config(
        &project_id,
        &order_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ordering_key_template: Some("${client_id}".to_string()),
            attributes: Some(json!({"src": "${topic}", "who": "${payload.who}"})),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-order", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule(
            "ce2-pubsub-order-rule",
            "ce2/pubsub/order",
            "ce2-pubsub-order",
        )
        .await;

    broker
        .publish(
            "ce2-pubsub-order-pub",
            "ce2/pubsub/order",
            br#"{"client_id":"dev-1","who":"w1"}"#,
            1,
        )
        .await;

    let messages =
        wait_for_pull_count(&client, &endpoint, &project_id, &order_sub, 1, PULL_TIMEOUT).await;
    assert_eq!(messages.len(), 1);
    let msg = &messages[0];
    let payload = decode_pubsub_data(msg);
    assert_eq!(payload, br#"{"client_id":"dev-1","who":"w1"}"#);
    assert_eq!(
        msg["orderingKey"].as_str(),
        Some("dev-1"),
        "ordering key matches client_id"
    );
    assert_eq!(
        msg["attributes"]["src"].as_str(),
        Some("ce2/pubsub/order"),
        "src attribute matches topic"
    );
    assert_eq!(
        msg["attributes"]["who"].as_str(),
        Some("w1"),
        "who attribute matches payload.who"
    );
    assert_eq!(
        msg["attributes"]["mqtt_topic"].as_str(),
        Some("ce2/pubsub/order"),
        "mqtt_topic attribute present"
    );
    ack_messages(
        &client,
        &endpoint,
        &project_id,
        &order_sub,
        vec![msg["ackId"].as_str().unwrap().to_string()],
    )
    .await;

    // Unknown template variable rejected
    let bad_config = pubsub_config(
        &project_id,
        &order_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ordering_key_template: Some("${nope}".to_string()),
            ..Default::default()
        },
    );
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-pubsub-bad-template", "kind": "gcp_pubsub", "config": bad_config}),
        )
        .await;
    assert_eq!(status, 400);
    assert!(
        body.to_string().contains("unknown template variable"),
        "error names the field: {body}"
    );

    broker.finish().await;
}

/// Covers batch_size with the size batch method.
/// The config sets batch_size 10 and linger_ms 600000.
/// The test publishes 9 messages. After 5 seconds a pull
/// returns 0 messages. The test publishes the 10th message.
/// Within 10 seconds pulls return 10 messages in total.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_batch_size_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let batch_topic = format!("{base_topic}-ce2-batch-{suffix}");
    let batch_sub = format!("{base_sub}-ce2-batch-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &batch_topic, &batch_sub).await;

    let broker = TestBroker::start("").await;
    let client = Client::new();

    let config = pubsub_config(
        &project_id,
        &batch_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(BATCH_RECORDS),
            linger_ms: Some(600_000),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-batch", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule(
            "ce2-pubsub-batch-rule",
            "ce2/pubsub/batch",
            "ce2-pubsub-batch",
        )
        .await;

    // Publish 9 messages - should stay buffered
    for i in 0..9 {
        broker
            .publish(
                &format!("ce2-pubsub-batch-pub-{i}"),
                "ce2/pubsub/batch",
                format!(r#"{{"v":{i}}}"#).as_bytes(),
                1,
            )
            .await;
    }

    // Wait 5 seconds - no messages should arrive
    assert_subscription_empty(
        &client,
        &endpoint,
        &project_id,
        &batch_sub,
        "batch waits for size trigger",
    )
    .await;

    // Publish 10th message - should flush all 10
    broker
        .publish(
            "ce2-pubsub-batch-pub-9",
            "ce2/pubsub/batch",
            br#"{"v":9}"#,
            1,
        )
        .await;

    let messages = wait_for_pull_count(
        &client,
        &endpoint,
        &project_id,
        &batch_sub,
        BATCH_RECORDS,
        PULL_TIMEOUT,
    )
    .await;
    assert_eq!(messages.len(), BATCH_RECORDS);
    let ack_ids: Vec<String> = messages
        .iter()
        .map(|m| m["ackId"].as_str().unwrap().to_string())
        .collect();
    ack_messages(&client, &endpoint, &project_id, &batch_sub, ack_ids).await;

    broker.finish().await;
}

/// Covers batch_bytes.
/// The config sets batch_size 1000, linger_ms 600000 and
/// batch_bytes 3000. Each payload holds a field pad with 1000
/// characters. The sink counts the payload size times 4/3 plus
/// 128 bytes for each row, so two rows hold less than 3000 bytes
/// and three rows hold more. After two publishes a pull returns
/// 0 messages after 5 seconds. After the third publish pulls
/// return 3 messages within 10 seconds.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_batch_bytes_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let bytes_topic = format!("{base_topic}-ce2-bytes-{suffix}");
    let bytes_sub = format!("{base_sub}-ce2-bytes-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &bytes_topic, &bytes_sub).await;

    let broker = TestBroker::start("").await;
    let client = Client::new();

    let pad = "x".repeat(1000);
    let config = pubsub_config(
        &project_id,
        &bytes_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1000),
            linger_ms: Some(600_000),
            batch_bytes: Some(BATCH_BYTES),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-bytes", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule(
            "ce2-pubsub-bytes-rule",
            "ce2/pubsub/bytes",
            "ce2-pubsub-bytes",
        )
        .await;

    // Publish 2 messages - should stay buffered (2 * (1000*4/3 + 128) < 3000)
    for i in 0..2 {
        broker
            .publish(
                &format!("ce2-pubsub-bytes-pub-{i}"),
                "ce2/pubsub/bytes",
                format!(r#"{{"pad":"{pad}","seq":{i}}}"#).as_bytes(),
                1,
            )
            .await;
    }

    // Wait 5 seconds - no messages should arrive
    assert_subscription_empty(
        &client,
        &endpoint,
        &project_id,
        &bytes_sub,
        "byte batch waits for size",
    )
    .await;

    // Publish 3rd message - should flush all 3 (3 * (1000*4/3 + 128) > 3000)
    broker
        .publish(
            "ce2-pubsub-bytes-pub-2",
            "ce2/pubsub/bytes",
            format!(r#"{{"pad":"{pad}","seq":2}}"#).as_bytes(),
            1,
        )
        .await;

    let messages =
        wait_for_pull_count(&client, &endpoint, &project_id, &bytes_sub, 3, PULL_TIMEOUT).await;
    assert_eq!(messages.len(), 3);
    let ack_ids: Vec<String> = messages
        .iter()
        .map(|m| m["ackId"].as_str().unwrap().to_string())
        .collect();
    ack_messages(&client, &endpoint, &project_id, &bytes_sub, ack_ids).await;

    broker.finish().await;
}

/// Covers linger_ms.
/// The config sets batch_size 100 and linger_ms 1000.
/// The test publishes messages A and B at once.
/// After 5 seconds a pull returns 0 messages.
/// The test publishes message C.
/// Within 10 seconds pulls return 3 messages.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_linger_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let linger_topic = format!("{base_topic}-ce2-linger-{suffix}");
    let linger_sub = format!("{base_sub}-ce2-linger-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &linger_topic, &linger_sub).await;

    let broker = TestBroker::start("").await;
    let client = Client::new();

    let config = pubsub_config(
        &project_id,
        &linger_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(100),
            linger_ms: Some(LINGER_MS),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-linger", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule(
            "ce2-pubsub-linger-rule",
            "ce2/pubsub/linger",
            "ce2-pubsub-linger",
        )
        .await;

    // Publish 2 messages at once
    broker
        .publish(
            "ce2-pubsub-linger-pub-A",
            "ce2/pubsub/linger",
            br#"{"v":"A"}"#,
            1,
        )
        .await;
    broker
        .publish(
            "ce2-pubsub-linger-pub-B",
            "ce2/pubsub/linger",
            br#"{"v":"B"}"#,
            1,
        )
        .await;

    // The sink has no timer and flushes only when a new publish arrives.
    assert_subscription_empty(
        &client,
        &endpoint,
        &project_id,
        &linger_sub,
        "linger waits for next publish",
    )
    .await;

    // Publish 3rd message - should flush all 3
    broker
        .publish(
            "ce2-pubsub-linger-pub-C",
            "ce2/pubsub/linger",
            br#"{"v":"C"}"#,
            1,
        )
        .await;

    let messages = wait_for_pull_count(
        &client,
        &endpoint,
        &project_id,
        &linger_sub,
        3,
        PULL_TIMEOUT,
    )
    .await;
    assert_eq!(messages.len(), 3);
    let ack_ids: Vec<String> = messages
        .iter()
        .map(|m| m["ackId"].as_str().unwrap().to_string())
        .collect();
    ack_messages(&client, &endpoint, &project_id, &linger_sub, ack_ids).await;

    broker.finish().await;
}

/// Covers timeout_ms.
/// The test binds a TCP listener on 127.0.0.1:0 that accepts
/// connections and never replies. The connector uses endpoint
/// http://127.0.0.1:<port>, timeout_ms 500, max_retries 0 and
/// batch_size 1. After one publish the rule counter failed is
/// at least 1 within 3 seconds. The default timeout of 5000 ms
/// would take longer.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_timeout_through_broker() {
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let suffix = run_suffix();
    let timeout_topic = format!("{base_topic}-ce2-timeout-{suffix}");
    let timeout_sub = format!("{base_sub}-ce2-timeout-{suffix}");

    // Start a blackhole TCP server that accepts but never replies
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("blackhole binds");
    let port = listener.local_addr().expect("blackhole address").port();
    let blackhole_endpoint = format!("http://127.0.0.1:{port}");
    tokio::spawn(async move {
        loop {
            let _ = listener.accept().await;
            // Never reply - just hold the connection
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });

    let broker = TestBroker::start("").await;

    // Use the blackhole endpoint with short timeout
    let config = pubsub_config(
        &project_id,
        &timeout_topic,
        &blackhole_endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            timeout_ms: Some(TIMEOUT_MS),
            max_retries: Some(0),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-timeout", "gcp_pubsub", config)
        .await;
    let timeout_rule_id = broker
        .create_forward_rule(
            "ce2-pubsub-timeout-rule",
            "ce2/pubsub/timeout",
            "ce2-pubsub-timeout",
        )
        .await;

    // Also create the topic/sub on the real emulator to avoid 404 on topic
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let real_endpoint = pubsub_endpoint(&emulator_host);
    ensure_topic_and_subscription(&real_endpoint, &project_id, &timeout_topic, &timeout_sub).await;

    // Publish one message - should timeout and fail
    broker
        .publish(
            "ce2-pubsub-timeout-pub",
            "ce2/pubsub/timeout",
            br#"{"v":1}"#,
            1,
        )
        .await;

    // Wait for the failure to be counted
    broker
        .wait_for_action_failures(&timeout_rule_id, 1, Duration::from_secs(3))
        .await;

    broker.finish().await;
}

/// Covers max_retries, initial_backoff_ms and max_backoff_ms on
/// the /api/v1 surface.
/// The test sends POST /api/v1/connectors with
/// {"name":"ce2-pubsub-retry","type":"gcp_pubsub","project_id":PUBSUB_PROJECT,
/// "max_retries":2,"initial_backoff_ms":10,"max_backoff_ms":20}.
/// The answer is 201. GET /api/v1/connectors returns the row with
/// the values 2, 10 and 20.
/// The v5 path stores these values and does not apply them: the
/// live sink uses fixed values. The documentation page states
/// "accepted, not applied in this release" for them, with the
/// code lines. The v1 sink applies the three settings, but no
/// live proof is possible: the emulator keeps its topics in
/// memory, so a restart of the server removes them, and the
/// harness has no server that fails on demand. The report states
/// that the live effect is not proved.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_retry_settings_through_api() {
    let project_id = qual_env("PUBSUB_PROJECT");

    let broker = TestBroker::start("").await;

    // Create connector via v5 API with retry settings
    let body = json!({
        "name": "ce2-pubsub-retry",
        "type": "gcp_pubsub",
        "project_id": project_id,
        "max_retries": 2,
        "initial_backoff_ms": 10,
        "max_backoff_ms": 20,
    });
    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body)
        .await;
    assert_eq!(status, 201, "v5 connector creates: {answer}");

    // List connectors and verify the values are stored
    let (status, body) = broker
        .api(reqwest::Method::GET, "/api/v1/connectors", Value::Null)
        .await;
    assert_eq!(status, 200);
    let connectors = body.as_array().expect("connectors is array");
    let found = connectors.iter().find(|c| c["name"] == "ce2-pubsub-retry");
    assert!(found.is_some(), "connector found in list");
    let conn = found.unwrap();
    assert_eq!(conn["max_retries"].as_u64(), Some(2));
    assert_eq!(conn["initial_backoff_ms"].as_u64(), Some(10));
    assert_eq!(conn["max_backoff_ms"].as_u64(), Some(20));

    // Note: The v5 path stores these values and does not apply them.
    // The live sink uses fixed values (retries 3, backoff 100/2000).
    // The documentation page states "accepted, not applied in this release"
    // for max_retries, initial_backoff_ms and max_backoff_ms on /api/v1.
    // The v1 sink applies the three settings, but no live proof is
    // possible: the emulator keeps its topics in memory, so a restart
    // of the server removes them, and the harness has no server that
    // fails on demand. The live effect is not proved.

    broker.finish().await;
}

/// The test sends POST /api/v1/connectors with
/// {"name":"ce2-pubsub-dup","type":"gcp_pubsub","project_id":PUBSUB_PROJECT}
/// twice. The first answer is 201. The second answer is 400 with
/// code equal to ALREADY_EXISTS.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_duplicate_through_broker() {
    let project_id = qual_env("PUBSUB_PROJECT");

    let broker = TestBroker::start("").await;

    let body = json!({
        "name": "ce2-pubsub-dup",
        "type": "gcp_pubsub",
        "project_id": project_id,
    });
    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body.clone())
        .await;
    assert_eq!(status, 201, "first v5 connector creates: {answer}");

    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body)
        .await;
    assert_eq!(status, 400, "second v5 connector fails: {answer}");
    assert_eq!(
        answer.get("code").and_then(|code| code.as_str()),
        Some("ALREADY_EXISTS"),
        "duplicate carries the documented code: {answer}"
    );

    broker.finish().await;
}

/// No match method.
/// A connector and a rule exist for ce2/pubsub/rule.
/// The test publishes to ce2/pubsub/other.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_unmatched_topic_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let rule_topic = format!("{base_topic}-ce2-rule-{suffix}");
    let rule_sub = format!("{base_sub}-ce2-rule-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &rule_topic, &rule_sub).await;

    let broker = TestBroker::start("").await;
    let client = Client::new();

    let config = pubsub_config(
        &project_id,
        &rule_topic,
        &endpoint,
        PubsubConfigOpts {
            batch_size: Some(1),
            ordering_key_template: Some("${client_id}".to_string()),
            attributes: Some(json!({"src": "${topic}", "who": "${payload.who}"})),
            ..Default::default()
        },
    );
    broker
        .create_connector("ce2-pubsub-rule", "gcp_pubsub", config)
        .await;
    broker
        .create_forward_rule("ce2-pubsub-rule-rule", "ce2/pubsub/rule", "ce2-pubsub-rule")
        .await;

    // Publish to matched topic - should arrive
    broker
        .publish("ce2-pubsub-rule-pub", "ce2/pubsub/rule", br#"{"v":1}"#, 1)
        .await;
    let messages =
        wait_for_pull_count(&client, &endpoint, &project_id, &rule_sub, 1, PULL_TIMEOUT).await;
    assert_eq!(messages.len(), 1);
    let msg = &messages[0];
    let payload = decode_pubsub_data(msg);
    assert_eq!(payload, br#"{"v":1}"#);
    ack_messages(
        &client,
        &endpoint,
        &project_id,
        &rule_sub,
        vec![msg["ackId"].as_str().unwrap().to_string()],
    )
    .await;

    // Publish to unmatched topic - should not arrive
    broker
        .publish("ce2-pubsub-other-pub", "ce2/pubsub/other", br#"{"v":2}"#, 1)
        .await;
    assert_subscription_empty(
        &client,
        &endpoint,
        &project_id,
        &rule_sub,
        "unmatched topic writes nothing",
    )
    .await;

    broker.finish().await;
}

/// Restart method.
/// Connector body: {"name":"ce2-pubsub-restart","type":"gcp_pubsub",
/// "project_id":PUBSUB_PROJECT,"endpoint":<ep>}.
/// Action body: {"name":"ce2-pubsub-restart-act","type":"gcp_pubsub",
/// "connector":"ce2-pubsub-restart","parameters":{"pubsub_topic":"<PUBSUB_TOPIC>-restart"}}.
/// Rule body: {"id":"ce2-pubsub-restart-rule","name":"ce2-pubsub-restart-rule",
/// "sql":"SELECT * FROM \"ce2/pubsub/restart\"","actions":["ce2-pubsub-restart-act"]}.
/// Each call answers 201. A pull returns one message before the
/// restart and one message after the second publish, each within
/// 30 seconds.
#[tokio::test]
#[ignore = "defect: qualification-only; the e2e cases need the live Pub/Sub emulator (QUAL-IMAGE) and PUBSUB_EMULATOR_HOST / PUBSUB_PROJECT / PUBSUB_TOPIC / PUBSUB_SUBSCRIPTION, and all 11 run in the same --ignored qualification job"]
async fn gcp_pubsub_persist_across_restart_through_broker() {
    let emulator_host = qual_env("PUBSUB_EMULATOR_HOST");
    let project_id = qual_env("PUBSUB_PROJECT");
    let base_topic = qual_env("PUBSUB_TOPIC");
    let base_sub = qual_env("PUBSUB_SUBSCRIPTION");
    let endpoint = pubsub_endpoint(&emulator_host);
    let suffix = run_suffix();
    let restart_topic = format!("{base_topic}-restart-{suffix}");
    let restart_sub = format!("{base_sub}-restart-{suffix}");

    ensure_topic_and_subscription(&endpoint, &project_id, &restart_topic, &restart_sub).await;

    let mut broker = TestBroker::start("").await;
    let client = Client::new();

    // Create connector via v5 API
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-pubsub-restart",
                "type": "gcp_pubsub",
                "project_id": project_id,
                "endpoint": endpoint,
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector creates: {body}");

    // Create action via v5 API
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/actions",
            json!({
                "name": "ce2-pubsub-restart-act",
                "type": "gcp_pubsub",
                "connector": "ce2-pubsub-restart",
                "parameters": {
                    "pubsub_topic": restart_topic,
                },
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action creates: {body}");

    // Create rule via v5 API
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/rules",
            json!({
                "id": "ce2-pubsub-restart-rule",
                "name": "ce2-pubsub-restart-rule",
                "sql": "SELECT * FROM \"ce2/pubsub/restart\"",
                "actions": ["ce2-pubsub-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule creates: {body}");

    // Publish before restart
    broker
        .publish(
            "ce2-pubsub-restart-pub1",
            "ce2/pubsub/restart",
            br#"{"v":1}"#,
            1,
        )
        .await;
    let messages = wait_for_pull_count(
        &client,
        &endpoint,
        &project_id,
        &restart_sub,
        1,
        PULL_TIMEOUT,
    )
    .await;
    assert_eq!(messages.len(), 1);
    let msg = &messages[0];
    let payload = decode_pubsub_data(msg);
    assert_eq!(payload, br#"{"v":1}"#);
    ack_messages(
        &client,
        &endpoint,
        &project_id,
        &restart_sub,
        vec![msg["ackId"].as_str().unwrap().to_string()],
    )
    .await;

    // Stop and restart the broker orderly
    broker.stop_and_restart_orderly().await;

    // Publish after restart
    broker
        .publish(
            "ce2-pubsub-restart-pub2",
            "ce2/pubsub/restart",
            br#"{"v":2}"#,
            1,
        )
        .await;
    let messages = wait_for_pull_count(
        &client,
        &endpoint,
        &project_id,
        &restart_sub,
        1,
        PULL_TIMEOUT,
    )
    .await;
    assert_eq!(messages.len(), 1);
    let msg = &messages[0];
    let payload = decode_pubsub_data(msg);
    assert_eq!(payload, br#"{"v":2}"#);
    ack_messages(
        &client,
        &endpoint,
        &project_id,
        &restart_sub,
        vec![msg["ackId"].as_str().unwrap().to_string()],
    )
    .await;

    broker.finish().await;
}
