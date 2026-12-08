//! End-to-end tests for the Redis connector.
//!
//! Each test boots one real broker.
//! It creates the connector, action, and rule through `/api/v5`.
//! It publishes on a real MQTT socket and reads back from Redis.

use std::time::{Duration, Instant};

use futures::StreamExt;
use redis::AsyncCommands;
use serde_json::{json, Value};

use super::e2e_support::TestBroker;

/// Bound for one Redis delivery wait.
/// Reason: 15 s covers connection setup and command execution.
/// Source: pipeline timeout budget.
const REDIS_WAIT: Duration = Duration::from_secs(15);
/// Quiet wait before asserting no Redis write occurred.
/// Reason: 5 s lets any wrong forward arrive.
/// Source: CTO ruling (b).6.
const QUIET_WAIT: Duration = Duration::from_secs(5);
/// Poll interval while waiting for a Redis key or stream entry.
/// Reason: 50 ms polls fast without load.
/// Source: pipeline timeout budget.
const POLL_WAIT: Duration = Duration::from_millis(50);

struct RedisEnv {
    host: String,
    port: u16,
    password: String,
    database: u8,
}

impl RedisEnv {
    /// Reads required Redis server settings from the environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-18 qualification rule.
    fn load() -> Self {
        Self {
            host: qual_env("REDIS_HOST"),
            port: qual_env("REDIS_PORT").parse().expect("REDIS_PORT parses"),
            password: qual_env("REDIS_PASSWORD"),
            database: qual_env("REDIS_DB").parse().expect("REDIS_DB parses"),
        }
    }

    fn servers(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    fn url(&self) -> String {
        format!(
            "redis://:{}@{}:{}/{}",
            self.password, self.host, self.port, self.database
        )
    }
}

/// Reads one required environment variable.
fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must point at a real server for qualification"))
}

/// Builds a unique suffix for one test run.
fn run_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|span| span.as_nanos())
        .unwrap_or(0);
    format!("{nanos}_{}", std::process::id())
}

/// Connects one observer client to Redis.
fn open_client(env: &RedisEnv) -> redis::Client {
    redis::Client::open(env.url()).expect("observer builds redis client")
}

/// Opens a multiplexed async connection to Redis.
async fn connect_redis(client: &redis::Client) -> redis::aio::MultiplexedConnection {
    client
        .get_multiplexed_async_connection()
        .await
        .expect("observer connects to redis")
}

/// Creates a v5 Redis connector, action, and rule through the API.
async fn create_redis_pipeline(
    broker: &TestBroker,
    env: &RedisEnv,
    name: &str,
    password: &str,
    command_template: Value,
    topic_filter: &str,
) -> String {
    let action_name = format!("{name}-act");
    let rule_id = format!("{name}-rule");
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/connectors",
            json!({
                "name": name,
                "type": "redis",
                "servers": env.servers(),
                "password": password,
                "database": env.database,
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector {name} creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/actions",
            json!({
                "name": action_name,
                "type": "redis",
                "connector": name,
                "parameters": {
                    "command_template": command_template,
                },
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action {action_name} creates: {body}");

    let sql = format!("SELECT * FROM \"{}\"", topic_filter.replace('"', "\\\""));
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/rules",
            json!({
                "id": rule_id,
                "name": rule_id,
                "sql": sql,
                "actions": [action_name],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule {rule_id} creates: {body}");
    body["id"].as_str().expect("rule id").to_string()
}

/// Polls Redis GET until `key` holds `expected` bytes.
async fn wait_get_bytes(
    conn: &mut redis::aio::MultiplexedConnection,
    key: &str,
    expected: &[u8],
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        let value: Option<Vec<u8>> = conn.get(key).await.expect("GET succeeds");
        if value.as_deref() == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "key {key} holds {value:?}, want {expected:?}"
        );
        tokio::time::sleep(POLL_WAIT).await;
    }
}

/// Polls Redis HGET until `key`/`field` holds `expected` bytes.
async fn wait_hget_bytes(
    conn: &mut redis::aio::MultiplexedConnection,
    key: &str,
    field: &str,
    expected: &[u8],
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        let value: Option<Vec<u8>> = conn.hget(key, field).await.expect("HGET succeeds");
        if value.as_deref() == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "hash {key} field {field} holds {value:?}, want {expected:?}"
        );
        tokio::time::sleep(POLL_WAIT).await;
    }
}

/// Deletes Redis keys created by a test.
async fn cleanup_keys(conn: &mut redis::aio::MultiplexedConnection, keys: &[&str]) {
    for key in keys {
        let _: usize = conn.del(*key).await.expect("DEL succeeds");
    }
}

/// Case 1: forwards SET with TTL and ignores unmatched topics.
///
/// Covers `redis.endpoint` and `SET` read-back via `GET`.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_set_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let topic = format!("ce2/redis/set/{suffix}");
    let unmatched = format!("ce2/redis/unmatched/{suffix}");
    let key = format!("ce2:set:{topic}");
    let unmatched_key = format!("ce2:set:{unmatched}");
    cleanup_keys(&mut conn, &[&key, &unmatched_key]).await;

    let broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-set",
        &env.password,
        json!(["SET", "ce2:set:${topic}", "${payload}", "EX", "120"]),
        &topic,
    )
    .await;

    broker
        .publish("ce2-redis-unmatched-pub", &unmatched, b"ignored", 0)
        .await;
    tokio::time::sleep(QUIET_WAIT).await;
    let missing: Option<Vec<u8>> = conn.get(&unmatched_key).await.expect("GET succeeds");
    assert_eq!(missing, None, "unmatched topic writes nothing");

    broker
        .publish("ce2-redis-set-pub", &topic, b"online-state", 0)
        .await;
    broker.wait_for_action_success(&rule, 1, REDIS_WAIT).await;
    wait_get_bytes(&mut conn, &key, b"online-state", REDIS_WAIT).await;

    let ttl: i64 = conn.ttl(&key).await.expect("TTL succeeds");
    assert!(ttl > 0 && ttl <= 120, "expected bounded TTL, got {ttl}");

    cleanup_keys(&mut conn, &[&key, &unmatched_key]).await;
    broker.finish().await;
}

/// Case 2: forwards HSET and reads back the exact field via HGET.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_hset_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let topic = format!("ce2/redis/hset/{suffix}");
    let key = format!("ce2:hset:{topic}");
    cleanup_keys(&mut conn, &[&key]).await;

    let broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-hset",
        &env.password,
        json!(["HSET", "ce2:hset:${topic}", "temp", "${payload}"]),
        &topic,
    )
    .await;

    broker
        .publish("ce2-redis-hset-pub", &topic, b"42.5", 0)
        .await;
    broker.wait_for_action_success(&rule, 1, REDIS_WAIT).await;
    wait_hget_bytes(&mut conn, &key, "temp", b"42.5", REDIS_WAIT).await;

    cleanup_keys(&mut conn, &[&key]).await;
    broker.finish().await;
}

/// Case 3: forwards PUBLISH and receives it on a subscriber socket.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_publish_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let suffix = run_suffix();
    let topic = format!("ce2/redis/pub/{suffix}");
    let channel = format!("ce2:pub:{topic}");

    let mut pubsub = client
        .get_async_pubsub()
        .await
        .expect("observer opens pubsub");
    pubsub
        .subscribe(&channel)
        .await
        .expect("subscribe succeeds");

    let broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-pub",
        &env.password,
        json!(["PUBLISH", "ce2:pub:${topic}", "${payload}"]),
        &topic,
    )
    .await;

    broker
        .publish("ce2-redis-pub-pub", &topic, b"alert-fire", 0)
        .await;
    broker.wait_for_action_success(&rule, 1, REDIS_WAIT).await;

    let msg = tokio::time::timeout(REDIS_WAIT, pubsub.on_message().next())
        .await
        .expect("pubsub message arrives in time")
        .expect("pubsub stream yields message");
    assert_eq!(msg.get_channel_name(), channel);
    let payload: Vec<u8> = msg.get_payload_bytes().to_vec();
    assert_eq!(payload, b"alert-fire");

    drop(pubsub);
    broker.finish().await;
}

/// Case 4: forwards XADD and reads back the stream entry via XREAD.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_xadd_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let topic = format!("ce2/redis/xadd/{suffix}");
    let stream_key = format!("ce2:xadd:{topic}");
    cleanup_keys(&mut conn, &[&stream_key]).await;

    let broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-xadd",
        &env.password,
        json!([
            "XADD",
            "ce2:xadd:${topic}",
            "MAXLEN",
            "~",
            "100",
            "*",
            "payload",
            "${payload}"
        ]),
        &topic,
    )
    .await;

    broker
        .publish("ce2-redis-xadd-pub", &topic, b"stream-evt-1", 0)
        .await;
    broker.wait_for_action_success(&rule, 1, REDIS_WAIT).await;

    let deadline = Instant::now() + REDIS_WAIT;
    let entries = loop {
        let value: redis::Value = redis::cmd("XREAD")
            .arg("STREAMS")
            .arg(&stream_key)
            .arg("0-0")
            .query_async(&mut conn)
            .await
            .expect("XREAD succeeds");
        if let redis::Value::Bulk(mut streams) = value {
            if let Some(redis::Value::Bulk(mut stream_pair)) = streams.pop() {
                if stream_pair.len() == 2 {
                    if let redis::Value::Bulk(entries) = stream_pair.remove(1) {
                        if !entries.is_empty() {
                            break entries;
                        }
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "stream {stream_key} stayed empty"
        );
        tokio::time::sleep(POLL_WAIT).await;
    };
    assert_eq!(entries.len(), 1);
    let redis::Value::Bulk(mut entry) = entries.into_iter().next().expect("one stream entry")
    else {
        panic!("expected stream entry array");
    };
    let redis::Value::Bulk(fields) = entry.remove(1) else {
        panic!("expected stream entry fields");
    };
    assert_eq!(
        fields,
        vec![
            redis::Value::Data(b"payload".to_vec()),
            redis::Value::Data(b"stream-evt-1".to_vec()),
        ]
    );

    cleanup_keys(&mut conn, &[&stream_key]).await;
    broker.finish().await;
}

/// Case 5: forwards Raw command templates and keeps spaces in one argument.
///
/// Covers `redis.command` and `redis.command.Raw`.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_raw_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let topic = format!("ce2/redis/raw/{suffix}");
    let list_key = format!("ce2:raw:{topic}");
    let evil_key = format!("ce2:raw:evil:{suffix}");
    cleanup_keys(&mut conn, &[&list_key, &evil_key]).await;

    let broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-raw",
        &env.password,
        json!(["RPUSH", "ce2:raw:${topic}", "${payload}"]),
        &topic,
    )
    .await;

    let payload = format!("hello SET {evil_key} 1");
    broker
        .publish("ce2-redis-raw-pub", &topic, payload.as_bytes(), 0)
        .await;
    broker.wait_for_action_success(&rule, 1, REDIS_WAIT).await;

    let items: Vec<Vec<u8>> = conn
        .lrange(&list_key, 0, -1)
        .await
        .expect("LRANGE succeeds");
    assert_eq!(items, vec![payload.into_bytes()]);
    let evil_exists: bool = conn.exists(&evil_key).await.expect("EXISTS succeeds");
    assert!(!evil_exists, "spaced payload must stay one argument");

    cleanup_keys(&mut conn, &[&list_key, &evil_key]).await;
    broker.finish().await;
}

/// Case 6: rejects wrong Redis password and writes nothing.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_wrong_password_rejected_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let topic = format!("ce2/redis/badpw/{suffix}");
    let key = format!("ce2:badpw:{topic}");
    cleanup_keys(&mut conn, &[&key]).await;

    let broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-badpw",
        "wrongpass1",
        json!(["SET", "ce2:badpw:${topic}", "${payload}"]),
        &topic,
    )
    .await;

    broker
        .publish("ce2-redis-badpw-pub", &topic, b"blocked", 0)
        .await;
    let (_, _, failed) = broker.wait_for_action_failures(&rule, 1, REDIS_WAIT).await;
    assert!(failed >= 1, "wrong password counts an action failure");

    tokio::time::sleep(QUIET_WAIT).await;
    let value: Option<Vec<u8>> = conn.get(&key).await.expect("GET succeeds");
    assert_eq!(value, None, "wrong password writes nothing");

    cleanup_keys(&mut conn, &[&key]).await;
    broker.finish().await;
}

/// Case 7: rejects malformed Raw commands, duplicate connectors, and CRLF injection.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_malformed_raw_rejected_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let bad_topic = format!("ce2/redis/badtpl/{suffix}");
    let bad_key = format!("ce2:badtpl:{bad_topic}");
    let crlf_topic = format!("ce2/redis/crlf/{suffix}");
    let crlf_key = format!("ce2:crlf:{crlf_topic}");
    let injected_key = format!("ce2:injected:{suffix}");
    cleanup_keys(&mut conn, &[&bad_key, &crlf_key, &injected_key]).await;

    let broker = TestBroker::start("").await;
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/connectors",
            json!({
                "name": "ce2-redis-dup",
                "type": "redis",
                "servers": env.servers(),
                "password": env.password,
                "database": env.database,
            }),
        )
        .await;
    assert_eq!(status, 201, "first connector creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/connectors",
            json!({
                "name": "ce2-redis-dup",
                "type": "redis",
                "servers": env.servers(),
                "password": env.password,
                "database": env.database,
            }),
        )
        .await;
    assert_eq!(status, 400, "duplicate connector returns 400: {body}");
    assert_eq!(body["code"], json!("ALREADY_EXISTS"));

    for bad_tpl in [json!([]), json!(["SET", ""])] {
        let (status, body) = broker
            .api(
                reqwest::Method::POST,
                "/api/v5/actions",
                json!({
                    "name": "ce2-redis-empty-tpl",
                    "type": "redis",
                    "connector": "ce2-redis-dup",
                    "parameters": { "command_template": bad_tpl },
                }),
            )
            .await;
        assert_eq!(
            status, 400,
            "malformed command_template returns 400: {body}"
        );
        assert_eq!(body["code"], json!("BAD_REQUEST"));
    }

    let bad_rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-badtpl",
        &env.password,
        json!(["SET", "ce2:badtpl:${topic}", "${unknown_var}"]),
        &bad_topic,
    )
    .await;
    broker
        .publish("ce2-redis-badtpl-pub", &bad_topic, b"val", 0)
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures(&bad_rule, 1, REDIS_WAIT)
        .await;
    assert!(failed >= 1, "unknown template variable fails dispatch");
    tokio::time::sleep(QUIET_WAIT).await;
    let missing: Option<Vec<u8>> = conn.get(&bad_key).await.expect("GET succeeds");
    assert_eq!(missing, None, "malformed template writes nothing");

    let crlf_rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-crlf",
        &env.password,
        json!(["SET", "ce2:crlf:${topic}", "${payload}"]),
        &crlf_topic,
    )
    .await;
    let crlf_payload = format!("safe\r\nSET {injected_key} 1");
    broker
        .publish(
            "ce2-redis-crlf-pub",
            &crlf_topic,
            crlf_payload.as_bytes(),
            0,
        )
        .await;
    broker
        .wait_for_action_success(&crlf_rule, 1, REDIS_WAIT)
        .await;
    wait_get_bytes(&mut conn, &crlf_key, crlf_payload.as_bytes(), REDIS_WAIT).await;
    let injected_exists: bool = conn.exists(&injected_key).await.expect("EXISTS succeeds");
    assert!(
        !injected_exists,
        "CRLF payload must not run a second command"
    );

    cleanup_keys(&mut conn, &[&bad_key, &crlf_key, &injected_key]).await;
    broker.finish().await;
}

/// Case 8: persists connector, action, and rule across an orderly restart.
#[tokio::test]
#[ignore = "needs a real server (see REDIS_* env)"]
async fn redis_persist_across_restart_through_broker() {
    let env = RedisEnv::load();
    let client = open_client(&env);
    let mut conn = connect_redis(&client).await;
    let suffix = run_suffix();
    let topic = format!("ce2/redis/restart/{suffix}");
    let key = format!("ce2:restart:{topic}");
    cleanup_keys(&mut conn, &[&key]).await;

    let mut broker = TestBroker::start("").await;
    let rule = create_redis_pipeline(
        &broker,
        &env,
        "ce2-redis-restart",
        &env.password,
        json!(["SET", "ce2:restart:${topic}", "${payload}"]),
        &topic,
    )
    .await;

    broker
        .publish("ce2-redis-restart-pub1", &topic, b"before-restart", 0)
        .await;
    broker.wait_for_action_success(&rule, 1, REDIS_WAIT).await;
    wait_get_bytes(&mut conn, &key, b"before-restart", REDIS_WAIT).await;

    broker.stop_and_restart_orderly().await;

    broker
        .publish("ce2-redis-restart-pub2", &topic, b"after-restart", 0)
        .await;
    wait_get_bytes(&mut conn, &key, b"after-restart", REDIS_WAIT).await;

    cleanup_keys(&mut conn, &[&key]).await;
    broker.finish().await;
}
