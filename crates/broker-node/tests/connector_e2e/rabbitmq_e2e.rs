//! End-to-end tests for the RabbitMQ connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It reads each message back from the server.

use std::time::{Duration, Instant};

use super::e2e_support::TestBroker;
use lapin::message::Delivery;
use lapin::options::{
    BasicGetOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    QueuePurgeOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{Channel, Connection, ConnectionProperties, ExchangeKind};
use serde_json::{json, Value};

/// Bound for one server round trip.
/// Reason: 60 s covers a slow server publish or confirm.
/// Source: pipeline timeout budget.
const MSG_WAIT: Duration = Duration::from_secs(60);
/// Pause between queue polls.
/// Reason: 200 ms polls fast without load.
/// Source: loopback delivery is instant.
const POLL_WAIT: Duration = Duration::from_millis(200);
/// Quiet bound before asserting zero messages.
/// Reason: 5 s lets any unexpected publish arrive.
/// Source: CE2-17 quiet proof method.
const QUIET_WAIT: Duration = Duration::from_secs(5);
/// AMQP non-persistent delivery mode.
/// Reason: 1 selects transient delivery.
/// Source: CE2-17 delivery_mode case.
const DELIVERY_NON_PERSISTENT: u8 = 1;
/// AMQP persistent delivery mode.
/// Reason: 2 selects persistent delivery.
/// Source: CE2-17 delivery_mode case.
const DELIVERY_PERSISTENT: u8 = 2;

struct RabbitMqEnv {
    host: String,
    port: u16,
    username: String,
    password: String,
    exchange: String,
    queue: String,
}

impl RabbitMqEnv {
    /// Reads required server settings from the environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-17 qualification rule.
    fn load() -> Self {
        Self {
            host: qual_env("RABBITMQ_HOST"),
            port: qual_env("RABBITMQ_PORT").parse().expect("port parses"),
            username: qual_env("RABBITMQ_USERNAME"),
            password: qual_env("RABBITMQ_PASSWORD"),
            exchange: qual_env("RABBITMQ_EXCHANGE"),
            queue: qual_env("RABBITMQ_QUEUE"),
        }
    }

    fn endpoint(&self) -> String {
        format!(
            "amqp://{}:{}@{}:{}/%2f",
            self.username, self.password, self.host, self.port
        )
    }

    fn servers(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

fn qual_env(name: &str) -> String {
    let value = std::env::var(name).unwrap_or_else(|_| panic!("{name} env var must be set"));
    assert!(!value.trim().is_empty(), "{name} env var must not be empty");
    value
}

fn standard_config(env: &RabbitMqEnv) -> Value {
    json!({
        "endpoint": env.endpoint(),
        "exchange": env.exchange,
        "routing_key_template": "qual.${topic}",
        "delivery_mode": DELIVERY_PERSISTENT,
    })
}

async fn setup_rabbitmq(env: &RabbitMqEnv) -> (Connection, Channel) {
    let conn = Connection::connect(&env.endpoint(), ConnectionProperties::default())
        .await
        .expect("connect to rabbitmq");
    let channel = conn.create_channel().await.expect("create channel");
    channel
        .exchange_declare(
            env.exchange.clone().into(),
            ExchangeKind::Topic,
            ExchangeDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("declare exchange");
    channel
        .queue_declare(
            env.queue.clone().into(),
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("declare queue");
    channel
        .queue_bind(
            env.queue.clone().into(),
            env.exchange.clone().into(),
            "qual.#".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("bind queue");
    channel
        .queue_purge(env.queue.clone().into(), QueuePurgeOptions::default())
        .await
        .expect("purge queue");
    (conn, channel)
}

async fn wait_message(channel: &Channel, queue: &str, timeout: Duration) -> Delivery {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(msg) = channel
            .basic_get(queue.into(), BasicGetOptions { no_ack: true })
            .await
            .expect("basic_get")
        {
            return msg.delivery;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for message on queue {queue}"
        );
        tokio::time::sleep(POLL_WAIT).await;
    }
}

async fn assert_no_message(channel: &Channel, queue: &str, quiet: Duration) {
    tokio::time::sleep(quiet).await;
    let msg = channel
        .basic_get(queue.into(), BasicGetOptions { no_ack: true })
        .await
        .expect("basic_get");
    assert!(
        msg.is_none(),
        "expected 0 messages in queue {queue}, got one"
    );
}

async fn create_rejected(broker: &TestBroker, id: &str, config: Value, expected_text: &str) {
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": id, "kind": "rabbitmq", "config": config}),
        )
        .await;
    assert_eq!(status, 400, "connector {id} expected 400: {body}");
    assert!(
        body.to_string().contains(expected_text),
        "connector {id} body {body} missing {expected_text:?}"
    );
}

fn header_str<'a>(table: &'a FieldTable, key: &str) -> &'a str {
    match table.inner().get(key) {
        Some(AMQPValue::LongString(s)) => {
            std::str::from_utf8(s.as_bytes()).expect("header string is UTF-8")
        }
        other => panic!("expected LongString header for {key}, got {other:?}"),
    }
}

/// Case 1: covers `endpoint`, `exchange`, `routing_key_template`,
/// validation errors, and default exchange routing.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_end_to_end_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let broker = TestBroker::start("").await;

    broker
        .create_connector("ce2-rabbit-e2e", "rabbitmq", standard_config(&env))
        .await;
    broker
        .create_forward_rule("ce2-rabbit-e2e-rule", "ce2/rabbit/e2e", "ce2-rabbit-e2e")
        .await;

    broker
        .publish(
            "ce2-rabbit-e2e-pub",
            "ce2/rabbit/e2e",
            br#"{"device_id":"dev-1","v":42}"#,
            0,
        )
        .await;

    let delivery = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(delivery.exchange.as_str(), env.exchange);
    assert_eq!(delivery.routing_key.as_str(), "qual.ce2.rabbit.e2e");
    let parsed: Value = serde_json::from_slice(&delivery.data).expect("JSON payload");
    assert_eq!(parsed, json!({"device_id": "dev-1", "v": 42}));

    // Validation rejections.
    let mut bad = standard_config(&env);
    bad["endpoint"] = json!("");
    create_rejected(
        &broker,
        "ce2-rabbit-bad-empty",
        bad,
        "rabbitmq endpoint must not be empty",
    )
    .await;

    let mut bad = standard_config(&env);
    bad["endpoint"] = json!("http://127.0.0.1:5672/%2f");
    create_rejected(
        &broker,
        "ce2-rabbit-bad-scheme",
        bad,
        "rabbitmq endpoint must start with amqp://",
    )
    .await;

    let mut bad = standard_config(&env);
    bad["endpoint"] = json!("amqp://qual:qualpass1@127.0.0.1:notaport/%2f");
    create_rejected(&broker, "ce2-rabbit-bad-port", bad, "rabbitmq bad port").await;

    let mut bad = standard_config(&env);
    bad["endpoint"] = json!("amqp://qual:qualpass1@/%2f");
    create_rejected(
        &broker,
        "ce2-rabbit-bad-host",
        bad,
        "rabbitmq endpoint needs a host",
    )
    .await;

    let mut bad = standard_config(&env);
    bad["endpoint"] = json!("amqp://:qualpass1@127.0.0.1:5672/%2f");
    create_rejected(
        &broker,
        "ce2-rabbit-bad-user",
        bad,
        "rabbitmq endpoint needs a username",
    )
    .await;

    let mut bad = standard_config(&env);
    bad["exchange"] = json!("a".repeat(256));
    create_rejected(
        &broker,
        "ce2-rabbit-bad-ex",
        bad,
        "rabbitmq exchange must be 0..=255 bytes",
    )
    .await;

    let mut bad = standard_config(&env);
    bad["routing_key_template"] = json!("");
    create_rejected(
        &broker,
        "ce2-rabbit-bad-rk",
        bad,
        "rabbitmq routing_key_template must not be empty",
    )
    .await;

    // Empty exchange routes directly to the default exchange by queue name.
    broker
        .create_connector(
            "ce2-rabbit-default-ex",
            "rabbitmq",
            json!({
                "endpoint": env.endpoint(),
                "exchange": "",
                "routing_key_template": env.queue,
                "delivery_mode": DELIVERY_PERSISTENT,
            }),
        )
        .await;
    broker
        .create_forward_rule(
            "ce2-rabbit-default-ex-rule",
            "ce2/rabbit/default_ex",
            "ce2-rabbit-default-ex",
        )
        .await;

    broker
        .publish(
            "ce2-rabbit-default-ex-pub",
            "ce2/rabbit/default_ex",
            br#"{"default_ex":true}"#,
            0,
        )
        .await;

    let delivery = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(delivery.exchange.as_str(), "");
    assert_eq!(delivery.routing_key.as_str(), env.queue);
    let parsed: Value = serde_json::from_slice(&delivery.data).expect("JSON payload");
    assert_eq!(parsed, json!({"default_ex": true}));

    broker.finish().await;
}

/// Case 2: covers `delivery_mode` 1, 2, and invalid mode 3 rejection.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_delivery_mode_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let broker = TestBroker::start("").await;

    let mut cfg1 = standard_config(&env);
    cfg1["delivery_mode"] = json!(DELIVERY_NON_PERSISTENT);
    broker
        .create_connector("ce2-rabbit-dm1", "rabbitmq", cfg1)
        .await;
    broker
        .create_forward_rule("ce2-rabbit-dm1-rule", "ce2/rabbit/dm1", "ce2-rabbit-dm1")
        .await;
    broker
        .publish("ce2-rabbit-dm1-pub", "ce2/rabbit/dm1", br#"{"dm":1}"#, 0)
        .await;
    let d1 = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(
        *d1.properties.delivery_mode(),
        Some(DELIVERY_NON_PERSISTENT)
    );

    let mut cfg2 = standard_config(&env);
    cfg2["delivery_mode"] = json!(DELIVERY_PERSISTENT);
    broker
        .create_connector("ce2-rabbit-dm2", "rabbitmq", cfg2)
        .await;
    broker
        .create_forward_rule("ce2-rabbit-dm2-rule", "ce2/rabbit/dm2", "ce2-rabbit-dm2")
        .await;
    broker
        .publish("ce2-rabbit-dm2-pub", "ce2/rabbit/dm2", br#"{"dm":2}"#, 0)
        .await;
    let d2 = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(*d2.properties.delivery_mode(), Some(DELIVERY_PERSISTENT));

    let mut bad = standard_config(&env);
    bad["delivery_mode"] = json!(3);
    create_rejected(
        &broker,
        "ce2-rabbit-dm3",
        bad,
        "rabbitmq delivery_mode must be 1 or 2, got 3",
    )
    .await;

    broker.finish().await;
}

/// Case 3: covers `extra_headers` and built-in `mqtt.*` headers.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_extra_headers_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let broker = TestBroker::start("").await;

    let mut cfg = standard_config(&env);
    cfg["extra_headers"] = json!([
        ["x-sensor", "${topic}"],
        ["x-payload", "${payload}"],
        ["x-env", "qual"]
    ]);
    broker
        .create_connector("ce2-rabbit-hdrs", "rabbitmq", cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-rabbit-hdrs-rule",
            "ce2/rabbit/headers",
            "ce2-rabbit-hdrs",
        )
        .await;

    broker
        .publish(
            "ce2-rabbit-hdrs-pub",
            "ce2/rabbit/headers",
            br#"{"temperature":23}"#,
            1,
        )
        .await;

    let delivery = wait_message(&channel, &env.queue, MSG_WAIT).await;
    let headers = delivery
        .properties
        .headers()
        .as_ref()
        .expect("message has headers");
    assert_eq!(header_str(headers, "x-sensor"), "ce2/rabbit/headers");
    assert_eq!(header_str(headers, "x-payload"), r#"{"temperature":23}"#);
    assert_eq!(header_str(headers, "x-env"), "qual");
    assert_eq!(header_str(headers, "mqtt.topic"), "ce2/rabbit/headers");
    assert_eq!(
        headers.inner().get("mqtt.qos"),
        Some(&AMQPValue::LongInt(1))
    );
    match headers.inner().get("mqtt.timestamp") {
        Some(AMQPValue::Timestamp(ts)) => assert!(*ts > 0, "timestamp must be positive"),
        other => panic!("expected Timestamp for mqtt.timestamp, got {other:?}"),
    }

    broker.finish().await;
}

/// Case 4: covers `payload_template`, raw payload passthrough, and non-UTF-8 fail-closed.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_payload_template_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let broker = TestBroker::start("").await;

    let mut cfg = standard_config(&env);
    cfg["payload_template"] = json!(r#"{"templated":true,"topic":"${topic}","data":${payload}}"#);
    broker
        .create_connector("ce2-rabbit-tpl", "rabbitmq", cfg)
        .await;
    let rule_id = broker
        .create_forward_rule(
            "ce2-rabbit-tpl-rule",
            "ce2/rabbit/template",
            "ce2-rabbit-tpl",
        )
        .await;

    broker
        .publish(
            "ce2-rabbit-tpl-pub",
            "ce2/rabbit/template",
            br#"{"val":99}"#,
            0,
        )
        .await;

    let delivery = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(
        std::str::from_utf8(&delivery.data).expect("UTF-8 body"),
        r#"{"templated":true,"topic":"ce2/rabbit/template","data":{"val":99}}"#
    );

    // Non-UTF-8 bytes sent to a template with ${payload} fail closed.
    broker
        .publish(
            "ce2-rabbit-tpl-bad-pub",
            "ce2/rabbit/template",
            &[0xff, 0xfe, 0xfd],
            0,
        )
        .await;
    broker.wait_for_action_failures(&rule_id, 1, MSG_WAIT).await;
    assert_no_message(&channel, &env.queue, QUIET_WAIT).await;

    // Omitting payload_template forwards raw payload bytes without alteration.
    broker
        .create_connector("ce2-rabbit-raw", "rabbitmq", standard_config(&env))
        .await;
    broker
        .create_forward_rule("ce2-rabbit-raw-rule", "ce2/rabbit/raw", "ce2-rabbit-raw")
        .await;
    let raw_bytes: &[u8] = b"\x01\x02raw\xff";
    broker
        .publish("ce2-rabbit-raw-pub", "ce2/rabbit/raw", raw_bytes, 0)
        .await;
    let raw_delivery = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(raw_delivery.data, raw_bytes);

    broker.finish().await;
}

/// Case 5: covers lazy auth failure counting `actions.failed`.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_auth_failure_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let broker = TestBroker::start("").await;

    let mut cfg = standard_config(&env);
    cfg["endpoint"] = json!(format!(
        "amqp://{}:bad_password@{}:{}/%2f",
        env.username, env.host, env.port
    ));
    broker
        .create_connector("ce2-rabbit-auth", "rabbitmq", cfg)
        .await;
    let rule_id = broker
        .create_forward_rule("ce2-rabbit-auth-rule", "ce2/rabbit/auth", "ce2-rabbit-auth")
        .await;

    broker
        .publish("ce2-rabbit-auth-pub", "ce2/rabbit/auth", br#"{"a":1}"#, 0)
        .await;
    broker.wait_for_action_failures(&rule_id, 1, MSG_WAIT).await;
    assert_no_message(&channel, &env.queue, QUIET_WAIT).await;

    broker.finish().await;
}

/// Case 6: covers unmatched topic and unroutable routing key.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_unmatched_topic_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let broker = TestBroker::start("").await;

    broker
        .create_connector("ce2-rabbit-match", "rabbitmq", standard_config(&env))
        .await;
    broker
        .create_forward_rule(
            "ce2-rabbit-match-rule",
            "ce2/rabbit/matched",
            "ce2-rabbit-match",
        )
        .await;

    broker
        .publish(
            "ce2-rabbit-unmatch-pub",
            "ce2/rabbit/unmatched",
            br#"{"skip":true}"#,
            0,
        )
        .await;
    assert_no_message(&channel, &env.queue, QUIET_WAIT).await;

    // Unroutable routing key does not match `qual.#` binding and does not loop.
    let mut unroutable_cfg = standard_config(&env);
    unroutable_cfg["routing_key_template"] = json!("unroutable.${topic}");
    broker
        .create_connector("ce2-rabbit-unroutable", "rabbitmq", unroutable_cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-rabbit-unroutable-rule",
            "ce2/rabbit/unroutable",
            "ce2-rabbit-unroutable",
        )
        .await;

    broker
        .publish(
            "ce2-rabbit-unroutable-pub",
            "ce2/rabbit/unroutable",
            br#"{"drop":true}"#,
            0,
        )
        .await;
    assert_no_message(&channel, &env.queue, QUIET_WAIT).await;

    broker.finish().await;
}

/// Case 7: covers duplicate `/api/v1/connectors` creation returning `ALREADY_EXISTS`.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_duplicate_through_broker() {
    let env = RabbitMqEnv::load();
    let broker = TestBroker::start("").await;
    let payload = json!({
        "name": "ce2-rabbit-dup",
        "type": "rabbitmq",
        "servers": env.servers(),
        "username": env.username,
        "password": env.password,
    });

    let (status1, body1) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", payload.clone())
        .await;
    assert_eq!(status1, 201, "first create: {body1}");

    let (status2, body2) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", payload)
        .await;
    assert_eq!(status2, 400, "duplicate create: {body2}");
    assert_eq!(body2["code"], "ALREADY_EXISTS");

    broker.finish().await;
}

/// Case 8: persists `/api/v1` connector, action, and rule across an orderly restart.
#[tokio::test]
#[ignore = "needs a real server (see RABBITMQ_* env)"]
async fn rabbitmq_persist_across_restart_through_broker() {
    let env = RabbitMqEnv::load();
    let (_conn, channel) = setup_rabbitmq(&env).await;
    let mut broker = TestBroker::start("").await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-rabbit-restart",
                "type": "rabbitmq",
                "servers": env.servers(),
                "username": env.username,
                "password": env.password,
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/actions",
            json!({
                "name": "ce2-rabbit-restart-act",
                "type": "rabbitmq",
                "connector": "ce2-rabbit-restart",
                "parameters": {
                    "exchange": env.exchange,
                    "routing_key": "qual.restart",
                    "delivery_mode": "persistent",
                },
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/rules",
            json!({
                "id": "ce2-rabbit-restart-rule",
                "name": "ce2-rabbit-restart-rule",
                "sql": "SELECT * FROM \"ce2/rabbit/restart\"",
                "actions": ["ce2-rabbit-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule creates: {body}");

    broker
        .publish(
            "ce2-rabbit-restart-pub1",
            "ce2/rabbit/restart",
            br#"{"seq":1}"#,
            0,
        )
        .await;
    let d1 = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&d1.data).expect("msg 1 JSON"),
        json!({"seq": 1})
    );

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "ce2-rabbit-restart-pub2",
            "ce2/rabbit/restart",
            br#"{"seq":2}"#,
            0,
        )
        .await;
    let d2 = wait_message(&channel, &env.queue, MSG_WAIT).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&d2.data).expect("msg 2 JSON"),
        json!({"seq": 2})
    );

    broker.finish().await;
}
