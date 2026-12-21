//! End-to-end tests for the OPC-UA connector.
//!
//! Each test boots one real broker, creates the connector and rule,
//! publishes on a real socket, and reads node values back with the driver.

use std::sync::Arc;
use std::time::{Duration, Instant};

use opcua::client::{ClientBuilder, IdentityToken, Session};
use opcua::types::{
    AttributeId, DataValue, MessageSecurityMode, NodeId, NumericRange, QualifiedName, ReadValueId,
    TimestampsToReturn, Variant, WriteValue,
};
use serde_json::{json, Value};

use super::e2e_support::TestBroker;

/// Quiet bound after an unmatched or buffered publish (5 s lets unexpected writes land).
const QUIET: Duration = Duration::from_secs(5);
/// Poll bound for a batched or normal write (10 s covers flush and driver round-trip).
const POLL: Duration = Duration::from_secs(10);
/// Poll bound after a broker restart (30 s covers cold reconnect and write).
const RESTART_POLL: Duration = Duration::from_secs(30);
/// Poll interval between OPC-UA read-back checks (100 ms avoids busy loops).
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Bound for one OPC-UA client connect, read, or write call (30 s covers slow startup).
const OPCUA_OP_TIMEOUT: Duration = Duration::from_secs(30);
/// Batch size used to prove batching without hitting the default 100-row cap.
const BATCH_RECORDS: usize = 10;
/// Buffer capacity used to prove bounded buffering before a batch flush.
const BUFFER_CAP: usize = 3;
/// Long linger window so size-batch and buffer tests do not flush on time.
const LONG_LINGER_MS: u64 = 600_000;
/// Linger window for the linger test (1000 ms separates buffer from trigger publish).
const LINGER_MS: u64 = 1000;
/// Stored timeout value for the API known-limit test (1234 ms is distinct from 5000 ms).
const API_TIMEOUT_MS: u64 = 1234;
/// PLC namespace URI exported by the OPC-PLC qualification server.
const PLC_NAMESPACE_URI: &str = "http://microsoft.com/Opc/OpcPlc/";
/// Security policy URI for Basic256Sha256.
const POLICY_BASIC256SHA256: &str = "http://opcfoundation.org/UA/SecurityPolicy#Basic256Sha256";

fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must be set for OPC-UA qualification"))
}

struct OpcUaEnv {
    endpoint: String,
    username: String,
    password: String,
}

impl OpcUaEnv {
    fn from_env() -> Self {
        Self {
            endpoint: qual_env("OPCUA_ENDPOINT"),
            username: qual_env("OPCUA_USERNAME"),
            password: qual_env("OPCUA_PASSWORD"),
        }
    }
}

struct OpcUaProbe {
    session: Arc<Session>,
    plc_ns: u16,
    _pki_dir: tempfile::TempDir,
}

impl OpcUaProbe {
    async fn connect(env: &OpcUaEnv) -> Self {
        let pki_dir = tempfile::tempdir().expect("create opc-ua pki tempdir");
        let mut client = ClientBuilder::new()
            .application_name("IndraMQTT OPC-UA E2E Probe")
            .application_uri("urn:indra:mqtt:opc-ua-e2e-probe")
            .trust_server_certs(true)
            .verify_server_certs(false)
            .create_sample_keypair(true)
            .pki_dir(pki_dir.path().to_path_buf())
            .session_retry_limit(0)
            .client()
            .expect("opc-ua probe client builds");

        let (session, event_loop) = tokio::time::timeout(
            OPCUA_OP_TIMEOUT,
            client.connect_to_matching_endpoint(
                (
                    env.endpoint.as_str(),
                    POLICY_BASIC256SHA256,
                    MessageSecurityMode::SignAndEncrypt,
                ),
                IdentityToken::UserName(env.username.clone(), env.password.clone().into()),
            ),
        )
        .await
        .expect("opc-ua probe connect timed out")
        .expect("opc-ua probe connect failed");

        let _handle = event_loop.spawn();
        assert!(
            tokio::time::timeout(OPCUA_OP_TIMEOUT, session.wait_for_connection())
                .await
                .expect("opc-ua session wait timed out"),
            "opc-ua probe session did not connect"
        );
        let plc_ns = tokio::time::timeout(
            OPCUA_OP_TIMEOUT,
            session.get_namespace_index(PLC_NAMESPACE_URI),
        )
        .await
        .expect("opc-ua namespace lookup timed out")
        .expect("opc-ua plc namespace missing");

        Self {
            session,
            plc_ns,
            _pki_dir: pki_dir,
        }
    }

    fn node_str(&self, name: &str) -> String {
        format!("ns={};s={name}", self.plc_ns)
    }

    fn node_id(&self, name: &str) -> NodeId {
        NodeId::new(self.plc_ns, name.to_string())
    }

    async fn write_value(&self, name: &str, value: Variant) {
        let req = WriteValue {
            node_id: self.node_id(name),
            attribute_id: AttributeId::Value as u32,
            index_range: NumericRange::None,
            value: DataValue::value_only(value),
        };
        let codes = tokio::time::timeout(
            OPCUA_OP_TIMEOUT,
            self.session.write(std::slice::from_ref(&req)),
        )
        .await
        .expect("opc-ua write timed out")
        .expect("opc-ua write failed");
        assert!(
            codes.first().is_some_and(|code| code.is_good()),
            "opc-ua write rejected for {name}: {codes:?}"
        );
    }

    async fn read_u32(&self, name: &str) -> u32 {
        let req = ReadValueId {
            node_id: self.node_id(name),
            attribute_id: AttributeId::Value as u32,
            index_range: NumericRange::None,
            data_encoding: QualifiedName::null(),
        };
        let values = tokio::time::timeout(
            OPCUA_OP_TIMEOUT,
            self.session
                .read(std::slice::from_ref(&req), TimestampsToReturn::Neither, 0.0),
        )
        .await
        .expect("opc-ua read timed out")
        .expect("opc-ua read failed");
        match values.first().and_then(|dv| dv.value.as_ref()) {
            Some(Variant::UInt32(v)) => *v,
            other => panic!("expected UInt32 for {name}, got {other:?}"),
        }
    }

    async fn freeze_and_zero(&self, nodes: &[&str]) {
        self.write_value("SlowNumberOfUpdates", Variant::Int32(0))
            .await;
        for name in nodes {
            self.write_value(name, Variant::UInt32(0)).await;
        }
    }

    async fn wait_u32(&self, name: &str, expected: u32, bound: Duration) {
        let deadline = Instant::now() + bound;
        loop {
            let current = self.read_u32(name).await;
            if current == expected {
                return;
            }
            if Instant::now() >= deadline {
                panic!("node {name} stayed {current}, expected {expected} within {bound:?}");
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn thaw_and_close(self) {
        let req = WriteValue {
            node_id: self.node_id("SlowNumberOfUpdates"),
            attribute_id: AttributeId::Value as u32,
            index_range: NumericRange::None,
            value: DataValue::value_only(Variant::Int32(-1)),
        };
        let _ = tokio::time::timeout(
            OPCUA_OP_TIMEOUT,
            self.session.write(std::slice::from_ref(&req)),
        )
        .await;
        let _ = self.session.disconnect().await;
    }
}

fn base_config(
    env: &OpcUaEnv,
    node_id: &str,
    write_pattern: &str,
    batch_size: usize,
    linger_ms: u64,
) -> Value {
    json!({
        "endpoint_url": env.endpoint,
        "security_policy": "Basic256Sha256",
        "security_mode": "signandencrypt",
        "auth": {
            "type": "usernamepassword",
            "username": env.username,
            "password": env.password,
        },
        "node_subscriptions": [
            {
                "node_id": node_id,
                "sampling_interval_ms": 1000,
                "publish_topic_template": "ce2/opcua/in/${node.sanitized_id}",
                "write_topic_pattern": write_pattern,
            }
        ],
        "batch_size": batch_size,
        "linger_ms": linger_ms,
    })
}

async fn setup_rule(broker: &TestBroker, id: &str, topic_filter: &str, config: Value) -> String {
    broker.create_connector(id, "opc_ua", config).await;
    broker.create_forward_rule(id, topic_filter, id).await
}

/// Case 1: end-to-end write via Basic256Sha256 + SignAndEncrypt + UsernamePassword + malformed rejection.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_end_to_end_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let cfg = base_config(&env, &probe.node_str("SlowUInt1"), "ce2/opcua/w/+", 1, 10);
    let rule_id = setup_rule(&broker, "ce2-opcua-e2e", "ce2/opcua/w/+", cfg).await;

    let mut mqtt = broker.connect("ce2-opcua-e2e-pub").await;
    mqtt.publish("ce2/opcua/w/1", br#"{"value":42}"#, 1).await;
    probe.wait_u32("SlowUInt1", 42, POLL).await;

    // Malformed write: non-JSON payload must fail action dispatch.
    mqtt.publish("ce2/opcua/w/1", b"not-json", 1).await;
    broker.wait_for_action_failures(&rule_id, 1, POLL).await;
    mqtt.disconnect().await;

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 2: Basic256Sha256 with Sign security mode writes to the server.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_security_sign_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/sign/+",
        1,
        10,
    );
    cfg["security_mode"] = json!("sign");
    setup_rule(&broker, "ce2-opcua-sign", "ce2/opcua/sign/+", cfg).await;

    broker
        .publish(
            "ce2-opcua-sign-pub",
            "ce2/opcua/sign/1",
            br#"{"value":55}"#,
            1,
        )
        .await;
    probe.wait_u32("SlowUInt1", 55, POLL).await;

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 3: Anonymous auth succeeds against the server; wrong password fails.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_auth_anonymous_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let mut anon_cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/anon/+",
        1,
        10,
    );
    anon_cfg["auth"] = json!({"type": "anonymous"});
    setup_rule(&broker, "ce2-opcua-anon", "ce2/opcua/anon/+", anon_cfg).await;

    broker
        .publish(
            "ce2-opcua-anon-pub",
            "ce2/opcua/anon/1",
            br#"{"value":66}"#,
            1,
        )
        .await;
    probe.wait_u32("SlowUInt1", 66, POLL).await;

    let mut bad_cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/badauth/+",
        1,
        10,
    );
    bad_cfg["auth"] = json!({
        "type": "usernamepassword",
        "username": env.username,
        "password": "wrong-password-for-qual",
    });
    let bad_rule = setup_rule(&broker, "ce2-opcua-badauth", "ce2/opcua/badauth/+", bad_cfg).await;
    broker
        .publish(
            "ce2-opcua-badauth-pub",
            "ce2/opcua/badauth/1",
            br#"{"value":99}"#,
            1,
        )
        .await;
    broker.wait_for_action_failures(&bad_rule, 1, POLL).await;
    assert_eq!(probe.read_u32("SlowUInt1").await, 66);

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 4: changing node_id routes writes to distinct server nodes.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_node_id_selection_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1", "SlowUInt2"]).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "endpoint_url": env.endpoint,
        "security_policy": "Basic256Sha256",
        "security_mode": "signandencrypt",
        "auth": {
            "type": "usernamepassword",
            "username": env.username,
            "password": env.password,
        },
        "node_subscriptions": [
            {
                "node_id": probe.node_str("SlowUInt1"),
                "sampling_interval_ms": 1000,
                "publish_topic_template": "ce2/opcua/in/one",
                "write_topic_pattern": "ce2/opcua/node/one",
            },
            {
                "node_id": probe.node_str("SlowUInt2"),
                "sampling_interval_ms": 1000,
                "publish_topic_template": "ce2/opcua/in/two",
                "write_topic_pattern": "ce2/opcua/node/two",
            }
        ],
        "batch_size": 1,
        "linger_ms": 10,
    });
    setup_rule(&broker, "ce2-opcua-nodes", "ce2/opcua/node/+", cfg).await;

    let mut mqtt = broker.connect("ce2-opcua-nodes-pub").await;
    mqtt.publish("ce2/opcua/node/one", br#"{"value":111}"#, 1)
        .await;
    mqtt.publish("ce2/opcua/node/two", br#"{"value":222}"#, 1)
        .await;
    mqtt.disconnect().await;

    probe.wait_u32("SlowUInt1", 111, POLL).await;
    probe.wait_u32("SlowUInt2", 222, POLL).await;

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 5: batch_size holds rows until the 10th message triggers flush.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_batch_size_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/batch/+",
        BATCH_RECORDS,
        LONG_LINGER_MS,
    );
    setup_rule(&broker, "ce2-opcua-batch", "ce2/opcua/batch/+", cfg).await;

    let mut mqtt = broker.connect("ce2-opcua-batch-pub").await;
    for seq in 1..BATCH_RECORDS {
        let body = format!(r#"{{"value":{seq}}}"#);
        mqtt.publish("ce2/opcua/batch/1", body.as_bytes(), 1).await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(probe.read_u32("SlowUInt1").await, 0);

    let final_body = format!(r#"{{"value":{BATCH_RECORDS}}}"#);
    mqtt.publish("ce2/opcua/batch/1", final_body.as_bytes(), 1)
        .await;
    mqtt.disconnect().await;
    probe
        .wait_u32("SlowUInt1", BATCH_RECORDS as u32, POLL)
        .await;

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 6: linger_ms buffers early rows and flushes when a publish arrives after linger_ms.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_linger_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/linger/+",
        100,
        LINGER_MS,
    );
    setup_rule(&broker, "ce2-opcua-linger", "ce2/opcua/linger/+", cfg).await;

    let mut mqtt = broker.connect("ce2-opcua-linger-pub").await;
    mqtt.publish("ce2/opcua/linger/1", br#"{"value":21}"#, 1)
        .await;
    mqtt.publish("ce2/opcua/linger/1", br#"{"value":22}"#, 1)
        .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(probe.read_u32("SlowUInt1").await, 0);

    mqtt.publish("ce2/opcua/linger/1", br#"{"value":23}"#, 1)
        .await;
    mqtt.disconnect().await;
    probe.wait_u32("SlowUInt1", 23, POLL).await;

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 7: buffer_capacity rejects rows once the pending buffer is full.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_buffer_capacity_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/buf/+",
        BATCH_RECORDS,
        LONG_LINGER_MS,
    );
    cfg["buffer_capacity"] = json!(BUFFER_CAP);
    let rule_id = setup_rule(&broker, "ce2-opcua-buf", "ce2/opcua/buf/+", cfg).await;

    let mut mqtt = broker.connect("ce2-opcua-buf-pub").await;
    for seq in 1..=BUFFER_CAP {
        let body = format!(r#"{{"value":{seq}}}"#);
        mqtt.publish("ce2/opcua/buf/1", body.as_bytes(), 1).await;
    }
    broker
        .wait_for_action_success(&rule_id, BUFFER_CAP as u64, POLL)
        .await;

    mqtt.publish("ce2/opcua/buf/1", br#"{"value":99}"#, 1).await;
    mqtt.disconnect().await;
    broker.wait_for_action_failures(&rule_id, 1, POLL).await;

    tokio::time::sleep(QUIET).await;
    assert_eq!(probe.read_u32("SlowUInt1").await, 0);

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 8: connector and rule configuration persists across an orderly broker restart.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_restart_persists_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let mut broker = TestBroker::start("").await;
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-opcua-restart",
                "type": "opc_ua",
                "endpoint_url": env.endpoint,
                "security_policy": "Basic256Sha256",
                "security_mode": "signandencrypt",
                "auth": {
                    "type": "usernamepassword",
                    "username": env.username,
                    "password": env.password,
                },
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/actions",
            json!({
                "name": "ce2-opcua-restart-act",
                "type": "opc_ua",
                "connector": "ce2-opcua-restart",
                "parameters": {
                    "node_id": probe.node_str("SlowUInt1"),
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
                "id": "ce2-opcua-restart-rule",
                "name": "ce2-opcua-restart-rule",
                "sql": "SELECT * FROM \"ce2/opcua/restart/+\"",
                "actions": ["ce2-opcua-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule creates: {body}");

    broker
        .publish(
            "ce2-opcua-restart-1",
            "ce2/opcua/restart/1",
            br#"{"value":77}"#,
            1,
        )
        .await;
    probe.wait_u32("SlowUInt1", 77, POLL).await;

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "ce2-opcua-restart-2",
            "ce2/opcua/restart/1",
            br#"{"value":88}"#,
            1,
        )
        .await;
    probe.wait_u32("SlowUInt1", 88, RESTART_POLL).await;

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 9: unmatched topic writes nothing after 5 s; duplicate v5 connector id answers 400.
#[tokio::test]
#[ignore = "needs a real server (see OPCUA_* env)"]
async fn opc_ua_unmatched_topic_through_broker() {
    let env = OpcUaEnv::from_env();
    let probe = OpcUaProbe::connect(&env).await;
    probe.freeze_and_zero(&["SlowUInt1"]).await;

    let broker = TestBroker::start("").await;
    let cfg = base_config(
        &env,
        &probe.node_str("SlowUInt1"),
        "ce2/opcua/match/+",
        1,
        10,
    );
    setup_rule(&broker, "ce2-opcua-match", "ce2/opcua/match/+", cfg).await;

    broker
        .publish(
            "ce2-opcua-unmatched-pub",
            "ce2/opcua/other/1",
            br#"{"value":99}"#,
            1,
        )
        .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(probe.read_u32("SlowUInt1").await, 0);

    probe.thaw_and_close().await;
    broker.finish().await;
}

/// Case 10: HTTP API accepts known-limit settings, rejects certificate auth, and rejects duplicate ids.
#[tokio::test]
async fn opc_ua_known_limits_and_api_through_broker() {
    let broker = TestBroker::start("").await;

    // Known limits: security_policy.None, security_mode.None, timeout_ms, sampling_interval_ms, publish_topic_template.
    let (none_status, none_answer) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-opcua-none-api",
                "type": "opc_ua",
                "endpoint_url": "opc.tcp://127.0.0.1:50000",
                "security_policy": "None",
                "security_mode": "none",
                "auth": {"type": "anonymous"},
                "node_subscriptions": [{
                    "node_id": "ns=2;s=SlowUInt1",
                    "sampling_interval_ms": 250,
                    "publish_topic_template": "opcua/${node.sanitized_id}",
                    "write_topic_pattern": "opcua/w/+",
                }],
                "timeout_ms": API_TIMEOUT_MS,
            }),
        )
        .await;
    assert_eq!(
        none_status, 201,
        "none v5 create answers 201: {none_answer}"
    );

    // Known limit: Aes128Sha256RsaOaep stored through API.
    let (aes_status, aes_answer) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-opcua-aes-api",
                "type": "opc_ua",
                "endpoint_url": "opc.tcp://127.0.0.1:50000",
                "security_policy": "Aes128Sha256RsaOaep",
                "security_mode": "signandencrypt",
                "auth": {"type": "anonymous"},
                "node_subscriptions": [{
                    "node_id": "ns=2;s=SlowUInt1",
                    "sampling_interval_ms": 500,
                    "publish_topic_template": "opcua/${node.sanitized_id}",
                    "write_topic_pattern": "opcua/w/+",
                }],
            }),
        )
        .await;
    assert_eq!(aes_status, 201, "aes v5 create answers 201: {aes_answer}");

    let (list_status, listed) = broker
        .api(reqwest::Method::GET, "/api/v1/connectors", Value::Null)
        .await;
    assert_eq!(list_status, 200, "list connectors: {listed}");
    let items = listed.as_array().expect("connectors list is an array");
    let stored_none = items
        .iter()
        .find(|item| item["id"] == "ce2-opcua-none-api")
        .expect("none connector is stored");
    assert_eq!(stored_none["security_policy"], "None");
    assert_eq!(stored_none["security_mode"], "none");
    assert_eq!(stored_none["timeout_ms"], API_TIMEOUT_MS);
    assert_eq!(
        stored_none["node_subscriptions"][0]["sampling_interval_ms"],
        250
    );
    assert_eq!(
        stored_none["node_subscriptions"][0]["publish_topic_template"],
        "opcua/${node.sanitized_id}"
    );
    let stored_aes = items
        .iter()
        .find(|item| item["id"] == "ce2-opcua-aes-api")
        .expect("aes connector is stored");
    assert_eq!(stored_aes["security_policy"], "Aes128Sha256RsaOaep");

    // Certificate auth is refused on creation by DriverOpcUaTransport::new.
    let cert_body = json!({
        "id": "ce2-opcua-cert-api",
        "kind": "opc_ua",
        "config": {
            "endpoint_url": "opc.tcp://127.0.0.1:50000",
            "security_policy": "Basic256Sha256",
            "security_mode": "signandencrypt",
            "auth": {
                "type": "certificate",
                "cert_pem": "-----BEGIN CERTIFICATE-----\nMII=\n-----END CERTIFICATE-----",
                "key_pem": "-----BEGIN PRIVATE KEY-----\nMII=\n-----END PRIVATE KEY-----",
            },
            "node_subscriptions": [{
                "node_id": "ns=2;s=SlowUInt1",
                "sampling_interval_ms": 1000,
                "publish_topic_template": "opcua/${node.sanitized_id}",
                "write_topic_pattern": "opcua/w/+",
            }],
        }
    });
    let (cert_status, cert_answer) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            cert_body,
        )
        .await;
    assert_eq!(
        cert_status, 400,
        "certificate auth must be refused: {cert_answer}"
    );

    // Duplicate v5 connector name returns 400 ALREADY_EXISTS.
    let v5_body = json!({
        "name": "ce2-opcua-v5-dup",
        "type": "opc_ua",
        "endpoint_url": "opc.tcp://127.0.0.1:50000",
    });
    let (first_status, first_answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", v5_body.clone())
        .await;
    assert_eq!(
        first_status, 201,
        "first v5 create answers 201: {first_answer}"
    );
    let (dup_status, dup_answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", v5_body)
        .await;
    assert_eq!(
        dup_status, 400,
        "duplicate v5 connector answers 400: {dup_answer}"
    );
    assert_eq!(
        dup_answer.get("code").and_then(|c| c.as_str()),
        Some("ALREADY_EXISTS")
    );

    broker.finish().await;
}
