//! MQTT 5.0 Message Expiry Interval evaluation and drop handling.
//!
//! Tracks elapsed seconds since publication for messages carried in
//! offline queues, inflight windows, retained stores, and QoS 2 outbound
//! entries. When the elapsed time reaches the configured interval, the
//! message is treated as expired: it is not delivered and the
//! `delivery.dropped.expired` counter is incremented.

use broker_observability::Metrics;
use broker_protocol::Topic;
use broker_rules::EventSource;
use broker_session::{PendingReplayItem, QueuedMessage, Session, SessionManager};
use broker_storage::{MemoryStore, RetainedStore};
use brokerlink::{BrokerFrame, OpCode};
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// Return `true` when the message identified by `publish_at_ms` and
/// `message_expiry_interval` has expired relative to `now_ms`.
///
/// `None` interval means the message never expires. `None` publish
/// timestamp means the message carries no publish time and never expires.
pub fn is_expired(
    publish_at_ms: Option<u64>,
    message_expiry_interval: Option<u32>,
    now_ms: u64,
) -> bool {
    let Some(interval) = message_expiry_interval else {
        return false;
    };
    let Some(pub_ms) = publish_at_ms else {
        return false;
    };
    let elapsed = now_ms.saturating_sub(pub_ms);
    let interval_ms = u64::from(interval) * 1_000;
    elapsed >= interval_ms
}

/// Increment drop counters and fire `$events/delivery_dropped` for one expired message.
///
/// Increments `delivery.dropped.expired` and `messages.dropped`. When a rule
/// engine is present and selecting the DeliveryDropped event source, fires the
/// event with `reason = "expired"`.
pub fn record_expired_drop(
    metrics: &Metrics,
    session: Option<&Session>,
    rules: Option<&broker_rules::RuleEngine>,
    topic: &str,
    qos: u8,
) {
    metrics.inc_delivery_dropped_expired();
    metrics.inc_messages_dropped();

    let Some(engine) = rules else {
        return;
    };
    if !engine.is_event_source_selected(EventSource::DeliveryDropped) {
        return;
    }
    let (client_id, username, peerhost) = match session {
        Some(session) => {
            if !session.tenant_is_default.load(Ordering::Relaxed) {
                return;
            }
            (
                session.client_id.clone(),
                session.username.read().clone(),
                session.peerhost.read().clone(),
            )
        }
        None => (String::new(), None, None),
    };
    engine.fire_delivery_dropped(broker_rules::DeliveryDroppedEvent {
        client_id,
        username,
        peerhost,
        topic: topic.to_string(),
        qos,
        reason: "expired".to_string(),
    });
}

/// Check whether a QoS 1 inflight message has expired, drop it, and record the drop.
/// Returns `true` if dropped.
pub fn check_and_drop_expired_inflight(
    session: &Session,
    packet_id: u16,
    metrics: &Metrics,
    engine: Option<&broker_rules::RuleEngine>,
    topic: &str,
    qos: u8,
) -> bool {
    let now = broker_storage::now_ms();
    let check_entry = |entry: &broker_session::InflightMessage| {
        is_expired(entry.publish_at_ms, entry.message_expiry_interval, now)
            || (entry.message_expiry_interval.is_some()
                && entry.remaining_expiry_secs().is_none_or(|s| s == 0))
    };
    let expired = session
        .inflight
        .read()
        .iter()
        .find(|m| m.packet_id == packet_id)
        .map(check_entry)
        .or_else(|| {
            if session.has_spill() {
                session
                    .inflight_spill
                    .read()
                    .iter()
                    .find(|m| m.packet_id == packet_id)
                    .map(check_entry)
            } else {
                None
            }
        })
        .unwrap_or(false);
    if expired {
        let _ = session.ack_inflight(packet_id);
        record_expired_drop(metrics, Some(session), engine, topic, qos);
        true
    } else {
        false
    }
}

/// Check whether an outbound QoS 2 message has expired, drop it, and record the drop.
/// Returns `true` if dropped.
pub fn check_and_drop_expired_qos2_outbound(
    session: &Session,
    packet_id: u16,
    metrics: &Metrics,
    engine: Option<&broker_rules::RuleEngine>,
    topic: &str,
) -> bool {
    let now = broker_storage::now_ms();
    let expired = session
        .qos2_outbound
        .read()
        .iter()
        .find(|m| m.packet_id == packet_id)
        .is_some_and(|held| {
            is_expired(held.publish_at_ms, held.message_expiry_interval, now)
                || (held.message_expiry_interval.is_some()
                    && held.remaining_expiry_secs().is_none_or(|s| s == 0))
        });
    if expired {
        let _ = session.ack_qos2_pubcomp(packet_id);
        record_expired_drop(metrics, Some(session), engine, topic, 2);
        true
    } else {
        false
    }
}

/// Create a new in-memory retained store with an expiry drop hook attached.
pub fn new_retained_store(
    metrics: &Arc<Metrics>,
    engine: &Arc<broker_rules::RuleEngine>,
) -> Arc<dyn RetainedStore> {
    let retained_store = Arc::new(MemoryStore::new());
    let m = metrics.clone();
    let eng = engine.clone();
    retained_store.set_expiry_drop_hook(Arc::new(move |topic, qos, tenant| {
        let rules = if tenant == broker_storage::DEFAULT_TENANT_ID {
            Some(eng.as_ref())
        } else {
            None
        };
        record_expired_drop(&m, None, rules, topic.as_str(), u8::from(qos));
    }));
    retained_store
}

/// Encode a retained message publish out frame with optional message expiry.
pub fn encode_retained_publish_out(
    conn_id: u64,
    topic: &Topic,
    downlink_id: u16,
    effective_qos: u8,
    sub_id: u32,
    payload: Bytes,
    expiry: Option<u32>,
) -> Option<BrokerFrame> {
    let props = crate::v5_props::PublishV5Props {
        format: 0,
        expiry,
        users: Vec::new(),
    };
    crate::v5_props::encode_publish_out_full_with_props(
        conn_id,
        topic.as_str(),
        downlink_id,
        effective_qos,
        true,
        false,
        0,
        sub_id,
        &payload,
        &props,
    )
}

/// Encode a pending replay item for redelivery, or drop it and record metrics if expired.
pub fn encode_pending_replay_item(
    item: &PendingReplayItem,
    session: &Session,
    metrics: &Metrics,
    engine: &broker_rules::RuleEngine,
    conn_id: u64,
) -> Option<BrokerFrame> {
    match item {
        PendingReplayItem::Qos1 { entry, .. } => {
            if entry.is_expired()
                || (entry.message_expiry_interval.is_some()
                    && entry.remaining_expiry_secs().is_none_or(|s| s == 0))
            {
                let _ = session.ack_inflight(entry.packet_id);
                record_expired_drop(
                    metrics,
                    Some(session),
                    Some(engine),
                    entry.topic.as_str(),
                    u8::from(entry.qos),
                );
                return None;
            }
            let remaining_secs = entry.remaining_expiry_secs();
            let props = crate::v5_props::PublishV5Props {
                format: 0,
                expiry: remaining_secs,
                users: Vec::new(),
            };
            crate::v5_props::encode_publish_out_full_with_props(
                conn_id,
                entry.topic.as_str(),
                entry.packet_id,
                u8::from(entry.qos),
                entry.retain,
                true,
                0,
                0,
                &entry.payload,
                &props,
            )
        }
        PendingReplayItem::Qos2(held) => {
            if held.is_expired()
                || (held.message_expiry_interval.is_some()
                    && held.remaining_expiry_secs().is_none_or(|s| s == 0))
            {
                let _ = session.ack_qos2_pubcomp(held.packet_id);
                record_expired_drop(metrics, Some(session), Some(engine), held.topic.as_str(), 2);
                return None;
            }
            let remaining_secs = held.remaining_expiry_secs();
            let props = crate::v5_props::PublishV5Props {
                format: 0,
                expiry: remaining_secs,
                users: Vec::new(),
            };
            crate::v5_props::encode_publish_out_full_with_props(
                conn_id,
                held.topic.as_str(),
                held.packet_id,
                2,
                held.retain,
                true,
                0,
                0,
                &held.payload,
                &props,
            )
        }
    }
}

/// Check if a queued message has expired, drop it, and record the drop.
/// Returns `true` if dropped.
pub fn check_and_drop_expired_queued(
    queued: &QueuedMessage,
    session: &Session,
    metrics: &Metrics,
    engine: &broker_rules::RuleEngine,
) -> bool {
    if queued.is_expired()
        || (queued.message_expiry_interval.is_some()
            && queued.remaining_expiry_secs().is_none_or(|s| s == 0))
    {
        record_expired_drop(
            metrics,
            Some(session),
            Some(engine),
            queued.topic.as_str(),
            u8::from(queued.qos),
        );
        true
    } else {
        false
    }
}

/// Encode an offline queued message into a PublishOut frame with expiry properties.
pub fn encode_offline_publish_out(
    conn_id: u64,
    downlink_id: u16,
    queued: &QueuedMessage,
) -> Option<BrokerFrame> {
    let remaining_secs = queued.remaining_expiry_secs().unwrap_or(0);
    let presence = (remaining_secs != 0) as u8;
    let topic_str = queued.topic.as_str();
    let mut meta = Vec::with_capacity(2 + topic_str.len() + 2 + 3 + 2 + 4 + 1 + 1 + 4 + 2);
    meta.extend_from_slice(&(topic_str.len() as u16).to_be_bytes());
    meta.extend_from_slice(topic_str.as_bytes());
    meta.extend_from_slice(&downlink_id.to_be_bytes());
    meta.push(u8::from(queued.qos));
    meta.push(u8::from(queued.retain));
    meta.push(0u8); // dup
    meta.extend_from_slice(&0u16.to_be_bytes()); // topic alias: 0 (full topic)
    meta.extend_from_slice(&0u32.to_be_bytes()); // subscription id: 0
    meta.push(0u8); // payload format: 0
    meta.push(presence); // message expiry presence
    if presence == 1 {
        meta.extend_from_slice(&remaining_secs.to_be_bytes());
    }
    meta.extend_from_slice(&0u16.to_be_bytes()); // user property count: 0
    BrokerFrame::new(
        OpCode::PublishOut,
        conn_id,
        0,
        Bytes::from(meta),
        queued.payload.clone(),
    )
    .ok()
}

/// Lookup session and expected connection ID for offline client replay.
pub fn lookup_replay_session(
    sessions: &SessionManager,
    client_id: &str,
    conn_id: u64,
) -> Option<(Arc<Session>, Option<u64>)> {
    sessions
        .get(client_id)
        .filter(|s| {
            let cur = *s.conn_id.read();
            cur == Some(conn_id) || (cur.is_none() && s.ended_at_ms.read().is_none())
        })
        .map(|s| {
            let expected = (*s.conn_id.read()).map(|_| conn_id);
            (s, expected)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn never_expires_without_interval() {
        assert!(!is_expired(Some(1_000), None, 2_000));
    }

    #[test]
    fn never_expires_without_publish_time() {
        assert!(!is_expired(None, Some(60), 2_000));
    }

    #[test]
    fn expired_when_elapsed_equals_interval() {
        assert!(is_expired(Some(1_000), Some(1), 2_000));
    }

    #[test]
    fn not_expired_when_elapsed_less_than_interval() {
        assert!(!is_expired(Some(1_000), Some(2), 2_000));
    }

    #[test]
    fn record_expired_drop_increments_counters() {
        let metrics = Metrics::new();
        record_expired_drop(&metrics, None, None, "test/topic", 1);
        assert_eq!(metrics.delivery_dropped_expired(), 1);
        assert_eq!(metrics.messages_dropped(), 1);
    }
}
