//! Delayed-publish routing for rule republish targets.
//!
//! Routes `$delayed/<interval>/<topic>` rule republishes through the node's
//! shared [`DelayedScheduler`]. Uses the same prefix parser, bounds, and
//! runtime switch as normal MQTT publishes.

use std::sync::Arc;

use broker_delayed::{DelayedEntry, DelayedScheduler};
use broker_protocol::{QoS, Topic};
use broker_router::strip_delayed_prefix;
use broker_rules::RuleEngineError;
use bytes::Bytes;
use tracing::warn;

use crate::v5_props::PublishV5Props;

/// Milliseconds per second used to convert `$delayed/<secs>/` intervals.
const MS_PER_SEC: u64 = 1_000;

/// Route a `$delayed/<secs>/<inner>` republish through `delayed` when enabled.
///
/// Returns `Ok(Some(topic))` to fan out immediately when delayed publish is
/// disabled, when the topic has no valid `$delayed/` prefix, or when `<secs>`
/// is zero (returning the inner topic). Returns `Ok(None)` when the message is
/// scheduled on the wheel. Returns an error and counts the drop when the inner
/// topic is invalid or the scheduler rejects the entry.
pub(crate) fn maybe_schedule(
    delayed: &Arc<DelayedScheduler>,
    tenant: &str,
    topic: Topic,
    payload: &Bytes,
    qos: QoS,
    retain: bool,
    props: &PublishV5Props,
) -> Result<Option<Topic>, RuleEngineError> {
    if !delayed.is_enabled() {
        return Ok(Some(topic));
    }
    let Some((delay_secs, inner)) = strip_delayed_prefix(topic.as_str()) else {
        return Ok(Some(topic));
    };
    let inner_topic = match Topic::new(inner.to_string()) {
        Ok(inner_topic) => inner_topic,
        Err(error) => {
            delayed.note_malformed();
            warn!(
                "Dropping delayed rule republish with bad inner topic: {}",
                error
            );
            return Err(RuleEngineError::Execution(format!(
                "invalid delayed republish inner topic: {error}"
            )));
        }
    };
    if delay_secs == 0 {
        return Ok(Some(inner_topic));
    }
    let max_secs = delayed.max_secs();
    if delay_secs > max_secs {
        warn!(
            "Dropping delayed rule republish: {}s exceeds the {}s cap",
            delay_secs, max_secs
        );
    }
    let now_ms = broker_storage::now_ms();
    let entry = DelayedEntry {
        id: delayed.next_id(),
        deliver_at_ms: now_ms.saturating_add(delay_secs.saturating_mul(MS_PER_SEC)),
        publish_at_ms: now_ms,
        topic: inner_topic.as_str().to_string(),
        qos: qos as u8,
        retain,
        payload: payload.to_vec(),
        publisher: None,
        username: None,
        publisher_tenant: tenant.to_string(),
        v5_format: props.format,
        v5_expiry: props.expiry,
        v5_users: props.users.clone(),
    };
    if let Err(error) = delayed.persist_and_schedule(entry, delay_secs) {
        if delay_secs <= max_secs {
            warn!("Dropping delayed rule republish: {:?}", error);
        }
        return Err(RuleEngineError::Execution(format!(
            "delayed republish dropped: {error:?}"
        )));
    }
    Ok(None)
}
