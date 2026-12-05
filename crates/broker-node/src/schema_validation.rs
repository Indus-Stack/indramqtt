//! Publish payload schema validation execution and failure handling.
//!
//! Validates MQTT publish payloads against schemas and SQL conditions
//! before message routing. Enforces message contracts on configured topics.

use bytes::Bytes;
use std::sync::Arc;

use crate::{BrokerFrame, OpCode, Shared};
use broker_observability::Metrics;
use broker_protocol::{QoS, Topic};
use broker_rules::{RuleEngine, StreamEvent};
use broker_session::Session;

/// Rejection reason code sent in DISCONNECT on validation failure.
/// Code 0x83 represents Implementation Specific Error in MQTT 5.0.
pub const VALIDATION_DISCONNECT_RC: u8 = 0x83;

/// Result of publish schema validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationOutcome {
    /// Validation passed or failure action is ignore.
    Pass,
    /// Validation failed and failure action is drop.
    Drop,
    /// Validation failed and failure action is disconnect.
    Disconnect,
}

/// Evaluates publish payload against configured schema validations.
pub async fn validate_publish(
    shared: &Shared,
    frame: &BrokerFrame,
    topic: &Topic,
    qos: QoS,
    publisher_session: &Option<Arc<Session>>,
) -> ValidationOutcome {
    let store = broker_api::v5::schema_validation::SchemaValidationStore::global();
    if !store.has_validations() {
        return ValidationOutcome::Pass;
    }

    match store
        .execute_validation(topic.as_str(), &frame.payload)
        .await
    {
        broker_api::v5::schema_validation::ExecutionOutcome::Passed => {
            shared.metrics.inc_validation_succeeded();
            ValidationOutcome::Pass
        }
        broker_api::v5::schema_validation::ExecutionOutcome::Failed {
            validation_name,
            failure_action,
            log_level,
        } => {
            shared.metrics.inc_validation_failed();

            if log_level != "none" {
                tracing::warn!(
                    validation = %validation_name,
                    action = %failure_action,
                    topic = %topic.as_str(),
                    "MQTT publish failed schema validation"
                );
            }

            fire_validation_failed_event(
                shared,
                publisher_session,
                topic,
                qos,
                &frame.payload,
                &validation_name,
            );

            match failure_action.as_str() {
                "drop" => {
                    shared.metrics.inc_messages_dropped();
                    ValidationOutcome::Drop
                }
                "disconnect" => {
                    shared.metrics.inc_messages_dropped();
                    order_validation_disconnect(shared, frame.header.conn_id);
                    ValidationOutcome::Disconnect
                }
                _ => ValidationOutcome::Pass,
            }
        }
    }
}

/// Validates republished message from a rule action.
pub async fn validate_republish(
    topic: &str,
    payload: &[u8],
    metrics: &Metrics,
    engine: &RuleEngine,
) -> Result<(), broker_rules::RuleEngineError> {
    let store = broker_api::v5::schema_validation::SchemaValidationStore::global();
    if !store.has_validations() {
        return Ok(());
    }

    match store.execute_validation(topic, payload).await {
        broker_api::v5::schema_validation::ExecutionOutcome::Passed => {
            metrics.inc_validation_succeeded();
            Ok(())
        }
        broker_api::v5::schema_validation::ExecutionOutcome::Failed {
            validation_name,
            failure_action,
            log_level,
        } => {
            metrics.inc_validation_failed();

            if log_level != "none" {
                tracing::warn!(
                    validation = %validation_name,
                    action = %failure_action,
                    topic = %topic,
                    "Rule republish failed schema validation"
                );
            }

            fire_republish_failed_event(engine, topic, payload, &validation_name);

            if failure_action == "ignore" {
                Ok(())
            } else {
                metrics.inc_messages_dropped();
                Err(broker_rules::RuleEngineError::Execution(
                    "schema validation failed on republish".to_string(),
                ))
            }
        }
    }
}

fn fire_validation_failed_event(
    shared: &Shared,
    publisher_session: &Option<Arc<Session>>,
    topic: &Topic,
    qos: QoS,
    payload: &[u8],
    validation: &str,
) {
    let (clientid, username, peerhost) = match publisher_session {
        Some(session) => (
            session.client_id.clone(),
            session.username.read().clone(),
            session.peerhost.read().clone(),
        ),
        None => (String::new(), None, None),
    };
    let publish_received_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let payload_val = match serde_json::from_slice::<serde_json::Value>(payload) {
        Ok(v) => v,
        Err(_) => serde_json::Value::String(String::from_utf8_lossy(payload).to_string()),
    };

    let mut map = serde_json::Map::new();
    map.insert("clientid".to_string(), serde_json::Value::String(clientid));
    if let Some(u) = username {
        map.insert("username".to_string(), serde_json::Value::String(u));
    }
    if let Some(p) = peerhost {
        map.insert("peerhost".to_string(), serde_json::Value::String(p));
    }
    map.insert(
        "topic".to_string(),
        serde_json::Value::String(topic.to_string()),
    );
    map.insert(
        "qos".to_string(),
        serde_json::Value::Number((qos as u8).into()),
    );
    map.insert(
        "publish_received_at".to_string(),
        serde_json::Value::Number(publish_received_at.into()),
    );
    map.insert("payload".to_string(), payload_val);
    map.insert(
        "validation".to_string(),
        serde_json::Value::String(validation.to_string()),
    );

    let record_bytes = Bytes::from(serde_json::to_vec(&map).unwrap_or_default());
    if let Ok(event_topic) = Topic::new("$events/schema_validation_failed".to_string()) {
        let stream_event = StreamEvent::new(event_topic, record_bytes);
        let _ = shared.engine.input().try_push(stream_event);
    }
}

fn fire_republish_failed_event(engine: &RuleEngine, topic: &str, payload: &[u8], validation: &str) {
    let publish_received_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let payload_val = match serde_json::from_slice::<serde_json::Value>(payload) {
        Ok(v) => v,
        Err(_) => serde_json::Value::String(String::from_utf8_lossy(payload).to_string()),
    };

    let mut map = serde_json::Map::new();
    map.insert(
        "clientid".to_string(),
        serde_json::Value::String(String::new()),
    );
    map.insert(
        "topic".to_string(),
        serde_json::Value::String(topic.to_string()),
    );
    map.insert("qos".to_string(), serde_json::Value::Number(0.into()));
    map.insert(
        "publish_received_at".to_string(),
        serde_json::Value::Number(publish_received_at.into()),
    );
    map.insert("payload".to_string(), payload_val);
    map.insert(
        "validation".to_string(),
        serde_json::Value::String(validation.to_string()),
    );

    let record_bytes = Bytes::from(serde_json::to_vec(&map).unwrap_or_default());
    if let Ok(event_topic) = Topic::new("$events/schema_validation_failed".to_string()) {
        let stream_event = StreamEvent::new(event_topic, record_bytes);
        let _ = engine.input().try_push(stream_event);
    }
}

fn order_validation_disconnect(shared: &Shared, conn_id: u64) {
    if let Ok(close) = BrokerFrame::new(
        OpCode::ConnClose,
        conn_id,
        0,
        Bytes::from(vec![VALIDATION_DISCONNECT_RC]),
        Bytes::new(),
    ) {
        let _ = shared.conns.order_close(conn_id, close);
    }
    if let Some(key) = shared.sessions.key_for_conn(conn_id) {
        let _ = shared
            .sessions
            .unbind_connection_in_tenant(&key.tenant, &key.client_id, conn_id);
    } else if let Some(client_id) = shared.sessions.client_id_for_conn(conn_id) {
        let _ = shared.sessions.unbind_connection(&client_id, conn_id);
    }
}

/// Attach the schema validation policy file from the data directory.
pub fn attach_policy(data_dir: impl AsRef<std::path::Path>) -> Result<(), String> {
    let path = data_dir.as_ref().join("schema_validations.json");
    let loaded = broker_api::v5::schema_validation::SchemaValidationStore::global()
        .attach_file(path)
        .map_err(|e| format!("schema validation policy not loaded: {e}"))?;
    if loaded > 0 {
        tracing::info!("Loaded {loaded} schema validations");
    }
    Ok(())
}
