//! Per-rule action outcome counters and dispatch helper for forward actions.
//!
//! Async and buffered action sinks defer outcome accounting until batch flush
//! or drop. This module passes the rule's counter handles through a
//! task-local scope so the sink records outcomes without double-counting.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use broker_connectors::{ConnectorError, ConnectorManager};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;

/// Rule-level action counter handles carried across async sink boundaries.
#[derive(Debug, Clone)]
pub struct RuleActionCounters {
    /// Count of actions that complete without error.
    pub success: Arc<AtomicU64>,
    /// Count of actions that fail.
    pub failed: Arc<AtomicU64>,
    /// Count of actions that the runtime skips, evicts, expires, or drops.
    pub discarded: Arc<AtomicU64>,
    /// Flag that an async sink sets to `true` when it claims outcome accounting.
    deferred: Arc<AtomicBool>,
}

impl RuleActionCounters {
    /// Build a counter handle from a rule's atomic outcome counters.
    pub fn new(success: Arc<AtomicU64>, failed: Arc<AtomicU64>, discarded: Arc<AtomicU64>) -> Self {
        Self {
            success,
            failed,
            discarded,
            deferred: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Mark outcome accounting as deferred to the sink runtime.
    pub fn mark_deferred(&self) {
        self.deferred.store(true, Ordering::Relaxed);
    }

    /// Return `true` when the sink claimed deferred outcome accounting.
    pub fn is_deferred(&self) -> bool {
        self.deferred.load(Ordering::Relaxed)
    }

    /// Increment the rule's `actions.success` counter.
    pub fn record_success(&self) {
        self.success.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment the rule's `actions.failed` counter.
    pub fn record_failed(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    /// Increment the rule's `actions.discarded` counter.
    pub fn record_discarded(&self) {
        self.discarded.fetch_add(1, Ordering::Relaxed);
    }
}

tokio::task_local! {
    static CURRENT_RULE_COUNTERS: RuleActionCounters;
}

/// Return a clone of the current task's rule counter handle, if present.
pub fn current_rule_counters() -> Option<RuleActionCounters> {
    CURRENT_RULE_COUNTERS.try_with(Clone::clone).ok()
}

/// Run `fut` with `counters` bound in the task-local rule counter scope.
pub async fn with_rule_counters<F, R>(counters: RuleActionCounters, fut: F) -> R
where
    F: std::future::Future<Output = R>,
{
    CURRENT_RULE_COUNTERS.scope(counters, fut).await
}

/// Dispatch one `RuleAction::ForwardConnector` action and update rule and
/// per-action metrics.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_forward_action(
    rule_id: &str,
    connector_id: &str,
    topic: &Topic,
    payload: &Bytes,
    qos_cap: QoS,
    connectors: &Arc<ConnectorManager>,
    counters: &super::ActionCounters,
    throttle: &parking_lot::Mutex<HashMap<(String, String), super::ThrottleEntry>>,
    disabled: &HashSet<String>,
    action_metrics: &HashMap<String, Arc<super::ActionMetrics>>,
    raw_ingress_payload: Option<&[u8]>,
) {
    let lookup = connectors.forward_lookup(connector_id);
    let per_action = action_metrics.get(connector_id).or_else(|| {
        if broker_config::is_v5_action_sink_key(connector_id)
            || lookup.is_v1
            || lookup.has_action_sink
        {
            return None;
        }
        let action_key = broker_config::v5_action_sink_key(connector_id);
        action_metrics.get(&action_key)
    });
    if disabled.contains(connector_id) {
        counters.discarded.fetch_add(1, Ordering::Relaxed);
        if let Some(record) = per_action {
            record.matched.fetch_add(1, Ordering::Relaxed);
            record.dropped.fetch_add(1, Ordering::Relaxed);
            record
                .dropped_resource_stopped
                .fetch_add(1, Ordering::Relaxed);
        }
        return;
    }
    let rule_counters = RuleActionCounters::new(
        counters.success.clone(),
        counters.failed.clone(),
        counters.discarded.clone(),
    );
    let (outcome, owns_metrics) = match lookup.sink {
        Some(ref sink) => {
            let owns = sink.owns_action_metrics();
            let raw_bytes = raw_ingress_payload
                .map(Bytes::copy_from_slice)
                .unwrap_or_else(|| payload.clone());
            let res = with_rule_counters(
                rule_counters.clone(),
                broker_connectors::with_raw_payload(raw_bytes, sink.send(topic, payload, qos_cap)),
            )
            .await;
            (res, owns)
        }
        None => (
            Err(ConnectorError::UnknownConnector(connector_id.to_string())),
            false,
        ),
    };
    counters.total.fetch_add(1, Ordering::Relaxed);
    let deferred = rule_counters.is_deferred();
    if let Err(e) = outcome {
        if !deferred {
            counters.failed.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(record) = per_action {
            if !owns_metrics {
                record.total.fetch_add(1, Ordering::Relaxed);
                record.matched.fetch_add(1, Ordering::Relaxed);
                record.failed.fetch_add(1, Ordering::Relaxed);
            }
            if matches!(&e, ConnectorError::UnknownConnector(_)) {
                record.dropped.fetch_add(1, Ordering::Relaxed);
                record
                    .dropped_resource_not_found
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        if let Some(suppressed) =
            super::forward_failure_should_log(throttle, rule_id, connector_id, super::now_ms())
        {
            tracing::warn!(
                rule_id = %rule_id,
                connector = %connector_id,
                error = %e,
                suppressed = suppressed,
                "Rule connector forward failed; continuing with remaining actions"
            );
        }
    } else {
        if !deferred {
            counters.success.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(record) = per_action {
            if !owns_metrics {
                record.total.fetch_add(1, Ordering::Relaxed);
                record.matched.fetch_add(1, Ordering::Relaxed);
                record.success.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
