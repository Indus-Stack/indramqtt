//! Live observability, rate metrics, and alarm polling for the v5 REST API.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};

use crate::node_scope::resolve_node;
use crate::ApiState;

use crate::node_scope::local_node_name;

/// Live gauges for the current snapshot, read from the session
/// directory and lock-free metrics. Management-plane only.
fn live_counters(state: &ApiState) -> crate::v5::monitor::LiveCounters {
    let conns = state.metrics.connections_active().max(0) as u64;
    let active_ids = state.sessions.active_client_ids();
    let mut subs: u64 = 0;
    let mut topic_set = std::collections::HashSet::new();
    for cid in &active_ids {
        if let Some(s) = state.sessions.get(cid) {
            let map = s.subscriptions.read();
            subs = subs.saturating_add(map.len() as u64);
            for f in map.keys() {
                topic_set.insert(f.as_str().to_string());
            }
        }
    }
    crate::v5::monitor::LiveCounters {
        connections: conns,
        live_connections: conns,
        topics: topic_set.len() as u64,
        subscriptions: subs,
        received: state.metrics.messages_received(),
        sent: state.metrics.messages_forwarded(),
        dropped: state.metrics.messages_dropped(),
        rules_matched: state.metrics.rules_executed(),
    }
}

/// Documented `GET /monitor_current` snapshot: one object with the
/// current gauges and the message rates of the last sampling window.
///
/// Gauges (`connections`, `live_connections`, `topics`, `subscriptions`,
/// `cluster_sessions`, `retained_msg_count`) are read live from the
/// session directory, the lock-free metrics and the statistics store.
///
/// Each `*_rate` field is the change of one cumulative counter between the
/// two newest points of the monitor history, divided by the time between
/// the points. The sampler in the kernel writes a point on a timer, so the
/// rate covers one sampling window. Before two points exist, and after
/// `DELETE /monitor`, every rate reads zero because no window has passed.
/// Fields without kernel tracking stay out, never zero: durable gauges,
/// persistence, validation, transformation and action rates plus
/// `license_quota`, `shared_subscriptions` and `sessions_hist_hwmark`.
///
/// Never paged; always succeeds when the node is up. The query string is
/// not read, so unknown query parameters are ignored instead of rejected.
/// Management-plane only: one metrics snapshot, one bounded session-directory
/// scan and one short history lock per request; nothing here runs on the
/// per-message path and no new buffering is added to fan-out or fan-in.
pub async fn monitor_current(State(state): State<ApiState>) -> Response {
    (StatusCode::OK, Json(current_snapshot_value(&state))).into_response()
}

/// Shared snapshot read for `GET /monitor_current` and its node-scoped
/// twin below. Combines live gauges with the rates of the newest history
/// window in constant time; no sampling work is added to the message path.
fn current_snapshot_value(state: &ApiState) -> serde_json::Value {
    use crate::v5::monitor::rate_per_sec;
    let live = live_counters(state);
    let (newest, previous) = state.monitor.newest_two();
    let mut body = serde_json::Map::with_capacity(24);
    let mut put = |key: &str, value: u64| {
        body.insert(key.to_string(), serde_json::Value::from(value));
    };
    put("connections", live.connections);
    put("live_connections", live.live_connections);
    put("topics", live.topics);
    put("subscriptions", live.subscriptions);
    put("cluster_sessions", state.sessions.session_count() as u64);
    put("retained_msg_count", state.stats.snapshot().retained);
    // Rates need two points. Without them no window has passed.
    // Only tracked counters get a rate. Untracked fields stay out.
    let rate = |counter: fn(&crate::v5::monitor::MonitorSample) -> u64| -> u64 {
        match (&newest, &previous) {
            (Some(newer), Some(older)) => rate_per_sec(
                counter(newer),
                counter(older),
                newer.time_stamp.saturating_sub(older.time_stamp),
            ),
            _ => 0,
        }
    };
    put("received_msg_rate", rate(|s| s.received));
    put("sent_msg_rate", rate(|s| s.sent));
    put("dropped_msg_rate", rate(|s| s.dropped));
    put("rules_matched_rate", rate(|s| s.rules_matched));
    serde_json::Value::Object(body)
}

/// `GET /monitor_current/nodes/{node}`: node-scoped read of the same
/// snapshot as `GET /monitor_current`.
///
/// Single node, management-plane only: the named node is checked with the
/// shared [`resolve_node`] helper against the configured [`ApiState::node_id`]
/// (falling back to the [`local_node_name`] name the v5 rows render
/// today); an unknown name returns the helper's 404 `NOT_FOUND` shape
/// naming the node. A known name returns the same single-object shape as
/// [`monitor_current`] (same numeric fields, same history carry-over),
/// with one metrics snapshot, one bounded session-directory scan and one
/// short history lock per request and no work on the per-message path.
pub async fn monitor_current_node(
    State(state): State<ApiState>,
    Path(node): Path<String>,
) -> Response {
    if resolve_node(&state.node_id, &node).is_err()
        && resolve_node(local_node_name(), &node).is_err()
    {
        // Reuse the helper's error so the unknown-node shape stays exactly
        // the documented `{code: NOT_FOUND, message}` body.
        return resolve_node(&state.node_id, &node)
            .expect_err("node already checked as unknown")
            .into_response();
    }
    let mut body = current_snapshot_value(&state);
    if let Some(map) = body.as_object_mut() {
        map.insert(
            "node_uptime".to_string(),
            serde_json::Value::from(crate::v5::nodes::uptime_ms() / 1000),
        );
    }
    (StatusCode::OK, Json(body)).into_response()
}

/// Documented `GET /stats` snapshot: aggregated resource and session statistics.
///
/// Single node, management-plane only: copies the same gauge-plus-high-water-mark
/// store as `GET /nodes/{node}/stats` ([`stats_snapshot_value`], eight atomic loads)
/// and renders the documented stat names from that copy, so one read costs a bounded
/// copy of the gauge block and adds no work to the per-message path. All `set_*`
/// updates already happen at kernel lifecycle points; this read only copies.
/// Returned as a one-element array naming the local node, so the aggregated shape
/// carries the same documented names as the per-node read. Every stat value is
/// numeric and reflects live state.
/// Management-plane only; never touched on fan-out or fan-in.
pub async fn get_stats(State(state): State<ApiState>) -> Response {
    let mut snapshot = stats_snapshot_value(&state);
    if let Some(map) = snapshot.as_object_mut() {
        map.insert(
            "node".to_string(),
            serde_json::Value::from(local_node_name()),
        );
    }
    (StatusCode::OK, Json(vec![snapshot])).into_response()
}

/// Shared snapshot read for `GET /nodes/{node}/stats`.
///
/// Copies the gauge-plus-high-water-mark store once per request
/// ([`broker_observability::StatsStore::snapshot`], eight atomic loads)
/// and renders the documented per-node stat names from that copy, so one
/// read costs a bounded copy of the gauge block and adds no work to the
/// per-message path. All `set_*` updates already happen at kernel
/// lifecycle points; this read only copies.
///
/// Mapping follows the documented names: `connections`, `live_connections`,
/// `channels`, `sessions` and `cluster_sessions` all read the connection
/// gauge (single node: one channel and one session per bound connection);
/// `suboptions` reads the subscription gauge (one options record per
/// subscription). `subscribers.count` and `subscribers.max` are left out:
/// the kernel keeps no distinct-subscriber counter, and the session mirror
/// stores shared entries under their inner filter, so no live scan can
/// count distinct subscribers honestly. A constant would fake a
/// measurement. `delayed.count` reads the live wheel length from the delayed
/// scheduler. `delayed.max` and both `subscriptions.shared` keys are
/// left out: the kernel keeps no high water mark for either, and the
/// session mirror stores shared entries under their inner filter, so no
/// live scan can count them honestly. A constant would fake a
/// measurement. Management-plane only; never touched on fan-out or
/// fan-in.
fn stats_snapshot_value(state: &ApiState) -> serde_json::Value {
    let snap = state.stats.snapshot();
    let conns = snap.connections;
    let conns_max = snap.connections_max;
    let subs = snap.subscriptions;
    let subs_max = snap.subscriptions_max;
    let topics = snap.topics;
    let topics_max = snap.topics_max;
    let retained = snap.retained;
    let retained_max = snap.retained_max;
    let delayed = state.delayed.len() as u64;
    // Built as an explicit map instead of one large `json!` literal: the
    // macro recurses once per key and trips the compiler recursion limit
    // at this size, while a map insert per gauge stays flat.
    let mut body = serde_json::Map::with_capacity(19);
    body.insert("channels.count".to_string(), serde_json::Value::from(conns));
    body.insert(
        "channels.max".to_string(),
        serde_json::Value::from(conns_max),
    );
    body.insert(
        "connections.count".to_string(),
        serde_json::Value::from(conns),
    );
    body.insert(
        "connections.max".to_string(),
        serde_json::Value::from(conns_max),
    );
    // No high-water mark exists for delayed entries, so `delayed.max` stays out.
    body.insert(
        "delayed.count".to_string(),
        serde_json::Value::from(delayed),
    );
    body.insert(
        "live_connections.count".to_string(),
        serde_json::Value::from(conns),
    );
    body.insert(
        "live_connections.max".to_string(),
        serde_json::Value::from(conns_max),
    );
    body.insert(
        "cluster_sessions.count".to_string(),
        serde_json::Value::from(conns),
    );
    body.insert(
        "cluster_sessions.max".to_string(),
        serde_json::Value::from(conns_max),
    );
    body.insert(
        "retained.count".to_string(),
        serde_json::Value::from(retained),
    );
    body.insert(
        "retained.max".to_string(),
        serde_json::Value::from(retained_max),
    );
    body.insert("sessions.count".to_string(), serde_json::Value::from(conns));
    body.insert(
        "sessions.max".to_string(),
        serde_json::Value::from(conns_max),
    );
    body.insert(
        "suboptions.count".to_string(),
        serde_json::Value::from(subs),
    );
    body.insert(
        "suboptions.max".to_string(),
        serde_json::Value::from(subs_max),
    );
    // No distinct-subscriber counter exists, so both `subscribers` keys stay out.
    body.insert(
        "subscriptions.count".to_string(),
        serde_json::Value::from(subs),
    );
    body.insert(
        "subscriptions.max".to_string(),
        serde_json::Value::from(subs_max),
    );
    // Shared entries mirror under inner filters, so both shared keys stay out.
    body.insert("topics.count".to_string(), serde_json::Value::from(topics));
    body.insert(
        "topics.max".to_string(),
        serde_json::Value::from(topics_max),
    );
    serde_json::Value::Object(body)
}

/// `GET /nodes/{node}/stats`: node-scoped read of the documented
/// resource and session statistics.
///
/// Single node, management-plane only: the named node is checked with the
/// shared [`resolve_node`] helper against the configured [`ApiState::node_id`]
/// (falling back to the [`local_node_name`] name the v5 rows render
/// today); an unknown name returns the helper's 404 `NOT_FOUND` shape
/// naming the node. A known name returns the single-object snapshot from
/// [`stats_snapshot_value`] over the shared gauge-plus-high-water-mark
/// store (one constant-time copy per request, kept exact by the kernel
/// lifecycle points), with every value numeric and no work on the
/// per-message path.
pub async fn get_stats_node(State(state): State<ApiState>, Path(node): Path<String>) -> Response {
    if resolve_node(&state.node_id, &node).is_err()
        && resolve_node(local_node_name(), &node).is_err()
    {
        // Reuse the helper's error so the unknown-node shape stays exactly
        // the documented `{code: NOT_FOUND, message}` body.
        return resolve_node(&state.node_id, &node)
            .expect_err("node already checked as unknown")
            .into_response();
    }
    (StatusCode::OK, Json(stats_snapshot_value(&state))).into_response()
}

/// Shared snapshot read for `GET /metrics` and its node-scoped twin below.
///
/// Builds the documented flat object of named counters: every value is
/// numeric and counters only move forward within a run. Each field reads
/// a lock-free atomic (or a saturating sum of atomics) copied once per
/// request through the shared snapshot, so one scrape costs a bounded
/// copy of the counter block and adds no work to the per-message path.
/// All increments already happen on the message path; this read only copies.
///
/// Live rule-action fires: the sum of every rule's action counter.
/// Management-plane only: one bounded rule-list scan per request; the
/// fire path never touches this sum.
fn actions_executed_total(state: &ApiState) -> u64 {
    let mut total = 0u64;
    for rule in state.engine.list_rules() {
        total = total.saturating_add(
            rule.actions_total_cnt
                .load(std::sync::atomic::Ordering::Relaxed),
        );
    }
    total
}

/// Live transformation outcomes: the sums of every named step's
/// succeeded and failed counters. Management-plane only: one bounded
/// chain-map scan per request; the ingress path never touches this sum.
fn transformation_totals(state: &ApiState) -> (u64, u64) {
    let mut succeeded = 0u64;
    let mut failed = 0u64;
    for record in state.engine.transform_metrics_snapshot().values() {
        let (_, ok, err) = record.snapshot();
        succeeded = succeeded.saturating_add(ok);
        failed = failed.saturating_add(err);
    }
    (succeeded, failed)
}

/// Grouping follows the documented names: `bytes`, `packets`, `messages`,
/// `delivery`, `client`, `rules`, `actions` and transformation outcomes.
/// Every key reads a true kernel counter (lock-free atomics, the delayed
/// scheduler, or a bounded management-plane sum over rules and chain
/// steps). `messages.sent` reads transport admission (`messages_forwarded`)
/// while `messages.delivered` reads live deliveries (`delivered`), so the
/// two never share one value. `client.connect` reads cumulative CONNECT
/// packets while `client.connected` reads the current connection gauge.
/// Keys with no kernel tracking (QoS 2 acknowledgement flows,
/// unsubscribe/disconnect packet splits, retained writes, session and
/// authentication lifecycles, validation splits) are left out: every
/// documented field is optional, and a constant would fake a
/// measurement. Management-plane only; never touched on fan-out or
/// fan-in.
fn metrics_snapshot_value(state: &ApiState) -> serde_json::Value {
    let snap = state.metrics.snapshot();
    let packets_received = snap
        .connect_received
        .saturating_add(snap.publish_received)
        .saturating_add(snap.subscribe_received)
        .saturating_add(snap.pingreq_received);
    let packets_sent = snap
        .connack_sent
        .saturating_add(snap.publish_sent)
        .saturating_add(snap.suback_sent)
        .saturating_add(snap.pingresp_sent);
    let delivery_dropped = snap
        .overload_dropped
        .saturating_add(snap.unknown_conn_dropped)
        .saturating_add(snap.dead_mailbox_dropped)
        .saturating_add(snap.detached_clean_dropped)
        .saturating_add(snap.offline_queue_evicted)
        .saturating_add(snap.inflight_dropped)
        .saturating_add(snap.egress_qos0_shed)
        .saturating_add(snap.delivery_dropped_expired);
    let delivery_queue_full = snap
        .overload_dropped
        .saturating_add(snap.offline_queue_evicted)
        .saturating_add(snap.inflight_dropped);
    // Built as an explicit map instead of one large `json!` literal: the
    // macro recurses once per key and trips the compiler recursion limit
    // at this size, while a map insert per counter stays flat.
    let mut body = serde_json::Map::with_capacity(34);
    body.insert(
        "bytes.received".to_string(),
        serde_json::Value::from(snap.bytes_received),
    );
    body.insert(
        "bytes.sent".to_string(),
        serde_json::Value::from(snap.bytes_sent),
    );
    body.insert(
        "packets.received".to_string(),
        serde_json::Value::from(packets_received),
    );
    body.insert(
        "packets.sent".to_string(),
        serde_json::Value::from(packets_sent),
    );
    body.insert(
        "packets.connect.received".to_string(),
        serde_json::Value::from(snap.connect_received),
    );
    body.insert(
        "packets.connack.sent".to_string(),
        serde_json::Value::from(snap.connack_sent),
    );
    body.insert(
        "packets.connack.error".to_string(),
        serde_json::Value::from(snap.auth_failures),
    );
    body.insert(
        "packets.connack.auth_error".to_string(),
        serde_json::Value::from(snap.auth_failures),
    );
    body.insert(
        "packets.publish.received".to_string(),
        serde_json::Value::from(snap.publish_received),
    );
    body.insert(
        "packets.publish.sent".to_string(),
        serde_json::Value::from(snap.publish_sent),
    );
    body.insert(
        "packets.subscribe.received".to_string(),
        serde_json::Value::from(snap.subscribe_received),
    );
    body.insert(
        "packets.suback.sent".to_string(),
        serde_json::Value::from(snap.suback_sent),
    );
    body.insert(
        "packets.pingreq.received".to_string(),
        serde_json::Value::from(snap.pingreq_received),
    );
    body.insert(
        "packets.pingresp.sent".to_string(),
        serde_json::Value::from(snap.pingresp_sent),
    );
    body.insert(
        "messages.received".to_string(),
        serde_json::Value::from(snap.messages_received),
    );
    body.insert(
        "messages.sent".to_string(),
        serde_json::Value::from(snap.messages_forwarded),
    );
    body.insert(
        "messages.dropped".to_string(),
        serde_json::Value::from(snap.messages_dropped),
    );
    body.insert(
        "messages.delivered".to_string(),
        serde_json::Value::from(snap.delivered),
    );
    body.insert(
        "messages.delayed".to_string(),
        serde_json::Value::from(state.delayed.scheduled_count()),
    );
    body.insert(
        "messages.qos0.received".to_string(),
        serde_json::Value::from(snap.qos0_received),
    );
    body.insert(
        "messages.qos1.received".to_string(),
        serde_json::Value::from(snap.qos1_received),
    );
    body.insert(
        "messages.qos2.received".to_string(),
        serde_json::Value::from(snap.qos2_received),
    );
    body.insert(
        "delivery.dropped".to_string(),
        serde_json::Value::from(delivery_dropped),
    );
    body.insert(
        "delivery.dropped.expired".to_string(),
        serde_json::Value::from(snap.delivery_dropped_expired),
    );
    body.insert(
        "delivery.dropped.no_subscribers".to_string(),
        serde_json::Value::from(snap.detached_clean_dropped),
    );
    body.insert(
        "delivery.dropped.qos0_msg".to_string(),
        serde_json::Value::from(snap.egress_qos0_shed),
    );
    body.insert(
        "delivery.dropped.queue_full".to_string(),
        serde_json::Value::from(delivery_queue_full),
    );
    body.insert(
        "client.connect".to_string(),
        serde_json::Value::from(snap.connect_received),
    );
    body.insert(
        "client.connack".to_string(),
        serde_json::Value::from(snap.connack_sent),
    );
    body.insert(
        "client.connected".to_string(),
        serde_json::Value::from(snap.connections_active.max(0) as u64),
    );
    body.insert(
        "client.subscribe".to_string(),
        serde_json::Value::from(snap.subscribe_received),
    );
    body.insert(
        "rules.matched".to_string(),
        serde_json::Value::from(snap.rules_executed),
    );
    body.insert(
        "actions.executed".to_string(),
        serde_json::Value::from(actions_executed_total(state)),
    );
    let (transformed_ok, transformed_err) = transformation_totals(state);
    body.insert(
        "messages.transformation_succeeded".to_string(),
        serde_json::Value::from(transformed_ok),
    );
    body.insert(
        "messages.transformation_failed".to_string(),
        serde_json::Value::from(transformed_err),
    );
    body.insert(
        "messages.validation_succeeded".to_string(),
        serde_json::Value::from(snap.validation_succeeded),
    );
    body.insert(
        "messages.validation_failed".to_string(),
        serde_json::Value::from(snap.validation_failed),
    );
    serde_json::Value::Object(body)
}

/// Documented `GET /metrics` snapshot: a flat object of named counters.
///
/// Every value is numeric and counters only move forward within a run:
/// one scrape costs a bounded copy of the counter block through the
/// shared snapshot and adds no work to the per-message path.
/// Management-plane only; never touched on fan-out or fan-in.
pub async fn get_metrics(State(state): State<ApiState>) -> Response {
    (StatusCode::OK, Json(metrics_snapshot_value(&state))).into_response()
}

/// Metrics rows for the text exposition: the same object as
/// [`get_metrics`], as a map. Values stay identical by construction.
pub(crate) fn metrics_snapshot_for_exposition(
    state: &ApiState,
) -> serde_json::Map<String, serde_json::Value> {
    match metrics_snapshot_value(state) {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    }
}

/// Stats rows for the text exposition: the same object as
/// [`get_stats_node`], as a map. Values stay identical by construction.
pub(crate) fn stats_snapshot_for_exposition(
    state: &ApiState,
) -> serde_json::Map<String, serde_json::Value> {
    match stats_snapshot_value(state) {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    }
}

/// `GET /nodes/{node}/metrics`: node-scoped read of the same snapshot
/// as `GET /metrics`.
///
/// Single node, management-plane only: the named node is checked with the
/// shared [`resolve_node`] helper against the configured [`ApiState::node_id`]
/// (falling back to the [`local_node_name`] name the v5 rows render
/// today); an unknown name returns the helper's 404 `NOT_FOUND` shape
/// naming the node. A known name returns the same flat object of named
/// numeric counters as [`get_metrics`] (same documented names, same
/// monotonic counters), with one bounded counter-block copy per request
/// and no work on the per-message path.
pub async fn get_metrics_node(State(state): State<ApiState>, Path(node): Path<String>) -> Response {
    if resolve_node(&state.node_id, &node).is_err()
        && resolve_node(local_node_name(), &node).is_err()
    {
        // Reuse the helper's error so the unknown-node shape stays exactly
        // the documented `{code: NOT_FOUND, message}` body.
        return resolve_node(&state.node_id, &node)
            .expect_err("node already checked as unknown")
            .into_response();
    }
    (StatusCode::OK, Json(metrics_snapshot_value(&state))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ApiState;

    fn standalone_state() -> ApiState {
        let engine = std::sync::Arc::new(broker_rules::RuleEngine::new(
            16,
            broker_rules::BackpressurePolicy::DropOldest,
        ));
        ApiState::standalone(engine)
    }

    async fn snapshot_body(response: Response) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 256 * 1024)
            .await
            .expect("current snapshot body is small and readable");
        let body: serde_json::Value =
            serde_json::from_slice(&bytes).expect("current snapshot body is JSON");
        (status, body)
    }

    fn documented_fields() -> [&'static str; 10] {
        [
            "connections",
            "live_connections",
            "topics",
            "subscriptions",
            "cluster_sessions",
            "retained_msg_count",
            "received_msg_rate",
            "sent_msg_rate",
            "dropped_msg_rate",
            "rules_matched_rate",
        ]
    }

    fn omitted_fields() -> [&'static str; 11] {
        [
            "subscriptions_durable",
            "disconnected_durable_sessions",
            "persisted_rate",
            "actions_executed_rate",
            "actions_messages_rate",
            "validation_succeeded_rate",
            "validation_failed_rate",
            "transformation_succeeded_rate",
            "transformation_failed_rate",
            "license_quota",
            "shared_subscriptions",
        ]
    }

    #[tokio::test]
    async fn current_snapshot_has_documented_numeric_fields() {
        // Fresh state, no store writes: an empty broker honestly reads
        // zero for every gauge and every rate.
        let state = standalone_state();

        let (status, body) = snapshot_body(monitor_current(State(state)).await).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body.is_object(),
            "snapshot must be a single object, got: {body}"
        );
        for field in documented_fields() {
            assert!(body.get(field).is_some(), "missing field {field}: {body}");
            assert!(
                body[field].is_u64(),
                "field {field} must be numeric, got: {body}"
            );
        }
        assert_eq!(body["connections"], serde_json::json!(0));
        // The cumulative counters are not part of the documented shape.
        for field in ["received", "sent", "dropped", "time_stamp"] {
            assert!(body.get(field).is_none(), "unexpected field {field}");
        }
        // Fields without kernel tracking stay out, never zero.
        for field in omitted_fields() {
            assert!(body.get(field).is_none(), "untracked field {field}");
        }
    }

    #[tokio::test]
    async fn rates_are_zero_before_two_points_exist() {
        // Fresh state, no sampler writes: with no history window every
        // rate reads zero. Window math itself is proved by
        // `rate_per_sec_divides_delta_by_window` below, and the live
        // sampler path is proved in broker-node
        // `ap09_monitor_sampler_records_live_through_kernel_timer`.
        let state = standalone_state();
        let (_, empty) = snapshot_body(monitor_current(State(state)).await).await;
        assert_eq!(empty["received_msg_rate"], serde_json::json!(0));
        assert_eq!(empty["sent_msg_rate"], serde_json::json!(0));
        assert_eq!(empty["dropped_msg_rate"], serde_json::json!(0));
        assert_eq!(empty["rules_matched_rate"], serde_json::json!(0));
    }

    #[tokio::test]
    async fn rate_per_sec_divides_delta_by_window() {
        // Pure window math, no broker state: 500 events in 10 seconds
        // read as 50 per second, rounded to the nearest whole event.
        use crate::v5::monitor::rate_per_sec;
        assert_eq!(rate_per_sec(600, 100, 10), 50);
        assert_eq!(rate_per_sec(1200, 200, 10), 100);
        assert_eq!(rate_per_sec(5, 5, 7), 0);
        // A zero window counts as one second; a backwards counter
        // (owner restart) reads as no events.
        assert_eq!(rate_per_sec(30, 10, 0), 20);
        assert_eq!(rate_per_sec(10, 30, 5), 0);
    }

    #[tokio::test]
    async fn node_snapshot_returns_same_shape_as_global() {
        // Fresh state, no sampler writes: both routes read the same
        // live gauges and the same empty window.
        let state = standalone_state();
        let (_, global) = snapshot_body(monitor_current(State(state.clone())).await).await;
        for known in [local_node_name(), "indra-node-1"] {
            let response =
                monitor_current_node(State(state.clone()), Path(known.to_string())).await;
            let (status, body) = snapshot_body(response).await;
            assert_eq!(status, StatusCode::OK, "known node {known}");
            assert!(
                body.is_object(),
                "node snapshot must be a single object, got: {body}"
            );
            for field in documented_fields() {
                assert!(body.get(field).is_some(), "missing field {field}: {body}");
                assert!(
                    body[field].is_u64(),
                    "field {field} must be numeric, got: {body}"
                );
            }
            assert!(body["node_uptime"].is_u64(), "node route adds node_uptime");
            assert_eq!(body["received_msg_rate"], serde_json::json!(0));
            for field in documented_fields() {
                assert_eq!(body[field], global[field], "field {field}");
            }
        }
    }

    #[tokio::test]
    async fn node_snapshot_unknown_node_is_not_found() {
        let state = standalone_state();
        let response = monitor_current_node(State(state), Path("no-such-node".to_string())).await;
        let (status, body) = snapshot_body(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["code"], serde_json::json!("NOT_FOUND"));
        let message = body["message"].as_str().expect("message is a string");
        assert!(
            message.contains("no-such-node"),
            "message names the unknown node: {body}"
        );
    }

    fn documented_metric_names() -> [&'static str; 37] {
        [
            "bytes.received",
            "bytes.sent",
            "packets.received",
            "packets.sent",
            "packets.connect.received",
            "packets.connack.sent",
            "packets.connack.error",
            "packets.connack.auth_error",
            "packets.publish.received",
            "packets.publish.sent",
            "packets.subscribe.received",
            "packets.suback.sent",
            "packets.pingreq.received",
            "packets.pingresp.sent",
            "messages.received",
            "messages.sent",
            "messages.dropped",
            "messages.delivered",
            "messages.delayed",
            "messages.qos0.received",
            "messages.qos1.received",
            "messages.qos2.received",
            "delivery.dropped",
            "delivery.dropped.expired",
            "delivery.dropped.no_subscribers",
            "delivery.dropped.qos0_msg",
            "delivery.dropped.queue_full",
            "client.connect",
            "client.connack",
            "client.connected",
            "client.subscribe",
            "rules.matched",
            "actions.executed",
            "messages.transformation_succeeded",
            "messages.transformation_failed",
            "messages.validation_succeeded",
            "messages.validation_failed",
        ]
    }

    #[tokio::test]
    async fn node_metrics_match_global_names_and_stay_numeric() {
        // Fresh state, no counter writes: both routes read the same
        // snapshot, so every served key matches and stays numeric.
        let state = standalone_state();
        let (_, global) = snapshot_body(get_metrics(State(state.clone())).await).await;
        let global_map = global.as_object().expect("global metrics is a flat object");
        for known in [local_node_name(), "indra-node-1"] {
            let response = get_metrics_node(State(state.clone()), Path(known.to_string())).await;
            let (status, body) = snapshot_body(response).await;
            assert_eq!(status, StatusCode::OK, "known node {known}");
            let node_map = body.as_object().expect("node metrics is a flat object");
            assert!(
                body.get("data").is_none(),
                "node metrics is not paged: {body}"
            );
            for name in documented_metric_names() {
                let value = node_map
                    .get(name)
                    .unwrap_or_else(|| panic!("missing {name} for node {known}"));
                assert!(value.is_number(), "{name} is numeric: {value:?}");
                assert_eq!(
                    value, &global_map[name],
                    "{name} matches the global read for node {known}"
                );
            }
        }
    }

    #[tokio::test]
    async fn metrics_serve_true_counters_and_omit_untracked() {
        // Fresh state, no counter writes: every served key is present
        // and numeric (zero is the true count), and keys with no
        // kernel counter stay out, never as zero. Movement by true
        // amounts is proved through broker entries in
        // `metrics_and_stats_move_through_broker_entries` below, with
        // delivery and delayed scheduling proved in broker-node
        // `ap09_stats_and_metrics_read_true_broker_values` and in
        // `tests/api_conformance/cases/stats.json`.
        let state = standalone_state();
        let (status, body) = snapshot_body(get_metrics(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);
        for name in documented_metric_names() {
            let value = body
                .get(name)
                .unwrap_or_else(|| panic!("missing served key {name}: {body}"));
            assert!(value.is_number(), "{name} is numeric: {value:?}");
        }
        // Sums over an empty rule set read zero, honestly.
        assert_eq!(
            body["messages.transformation_succeeded"],
            serde_json::json!(0)
        );
        assert_eq!(body["messages.transformation_failed"], serde_json::json!(0));
        assert_eq!(body["messages.validation_succeeded"], serde_json::json!(0));
        assert_eq!(body["messages.validation_failed"], serde_json::json!(0));
        assert_eq!(body["actions.executed"], serde_json::json!(0));
        assert_eq!(body["messages.delayed"], serde_json::json!(0));
        // Keys with no kernel counter stay out, never as zero.
        for missing in [
            "packets.publish.error",
            "packets.publish.auth_error",
            "packets.puback.received",
            "packets.puback.sent",
            "packets.pubrec.received",
            "packets.pubrel.received",
            "packets.pubcomp.sent",
            "packets.unsubscribe.received",
            "packets.unsuback.sent",
            "packets.disconnect.received",
            "packets.disconnect.sent",
            "messages.acked",
            "messages.retained",
            "messages.qos0.sent",
            "messages.qos1.sent",
            "messages.qos2.sent",
            "client.disconnected",
            "client.unsubscribe",
            "session.created",
            "session.discarded",
            "session.resumed",
            "session.takenover",
            "session.terminated",
        ] {
            assert!(
                body.get(missing).is_none(),
                "{missing} must be omitted, got: {body}"
            );
        }
        // The node twin reads the same true values.
        let response = get_metrics_node(State(state), Path(local_node_name().to_string())).await;
        let (status, node) = snapshot_body(response).await;
        assert_eq!(status, StatusCode::OK);
        for name in documented_metric_names() {
            assert_eq!(&node[name], &body[name], "{name} matches the node read");
        }
    }

    async fn publish_entry(state: &ApiState, entry: serde_json::Value) -> Response {
        let body = bytes::Bytes::from(serde_json::to_vec(&entry).expect("publish body is JSON"));
        crate::v5::clients::publish_message(State(state.clone()), body).await
    }

    async fn subscribe_entry(state: &ApiState, client_id: &str, topic: &str) -> Response {
        let body = bytes::Bytes::from(
            serde_json::to_vec(&serde_json::json!({"topic": topic, "qos": 0}))
                .expect("subscribe body is JSON"),
        );
        crate::v5::clients::client_subscribe(
            State(state.clone()),
            Path(client_id.to_string()),
            body,
        )
        .await
    }

    /// Attach one live subscriber through the broker: a session from
    /// the session plane, a mailbox in the delivery table, and a
    /// subscription through the subscribe entry. Returns the state so
    /// the test then publishes through the publish entry.
    fn state_with_live_subscriber() -> (
        ApiState,
        tokio::sync::mpsc::UnboundedReceiver<brokerlink::BrokerFrame>,
    ) {
        let state = standalone_state();
        let (session, _) = state.sessions.get_or_create("ap09-mon-sub", false);
        state.sessions.bind_session(&session, 9101);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<brokerlink::BrokerFrame>();
        state.conns.register(9101, tx);
        (state, rx)
    }

    #[tokio::test]
    async fn metrics_and_stats_move_through_broker_entries() {
        // Goes through the broker, not only the store: one session
        // subscribes through the subscribe entry, two publishes go
        // through the publish entry, and the monitoring reads observe
        // the true amounts. No direct counter mutation here. Delivery
        // and delayed scheduling are proved in broker-node
        // `ap09_stats_and_metrics_read_true_broker_values` and in
        // `tests/api_conformance/cases/stats.json`.
        let (state, _rx) = state_with_live_subscriber();
        let response = subscribe_entry(&state, "ap09-mon-sub", "ap09/mon/#").await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = publish_entry(
            &state,
            serde_json::json!({
                "topic": "ap09/mon/data",
                "payload": "hello",
                "qos": 0,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = publish_entry(
            &state,
            serde_json::json!({
                "topic": "ap09/mon/kept",
                "payload": "hello",
                "qos": 0,
                "retain": true,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);

        let (status, after) = snapshot_body(get_metrics(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);
        // Both publishes drove ingress accounting by the true amount.
        assert_eq!(after["messages.received"], serde_json::json!(2));
        assert_eq!(after["packets.publish.received"], serde_json::json!(2));
        assert_eq!(after["messages.qos0.received"], serde_json::json!(2));
        // Both fanned out to the live subscriber, so sent and
        // delivered each moved by two, never sharing one value with
        // ingress by accident.
        assert_eq!(after["messages.sent"], serde_json::json!(2));
        assert_eq!(after["messages.delivered"], serde_json::json!(2));
        // Keys with no kernel counter stay out, never as zero.
        assert!(after.get("messages.acked").is_none());
        // The node twin reads the same true values.
        let response =
            get_metrics_node(State(state.clone()), Path(local_node_name().to_string())).await;
        let (status, node) = snapshot_body(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(node["messages.received"], serde_json::json!(2));
        assert_eq!(node["messages.sent"], serde_json::json!(2));
        assert_eq!(node["messages.delivered"], serde_json::json!(2));

        let (_, stats) = snapshot_body(
            get_stats_node(State(state.clone()), Path(local_node_name().to_string())).await,
        )
        .await;
        // The retained publish landed in the store through the entry,
        // so the gauge reads the true count.
        assert_eq!(stats["retained.count"], serde_json::json!(1));
        // Nothing scheduled a delayed entry through these entries, so
        // the live wheel honestly reads zero here; the delayed proof
        // lives in the broker-node test named above.
        assert_eq!(stats["delayed.count"], serde_json::json!(0));
        for missing in [
            "delayed.max",
            "subscribers.count",
            "subscribers.max",
            "subscriptions.shared.count",
            "subscriptions.shared.max",
        ] {
            assert!(
                stats.get(missing).is_none(),
                "{missing} must be omitted, got: {stats}"
            );
        }

        let (_, current) = snapshot_body(monitor_current(State(state)).await).await;
        // The gauges come from the live session directory: one bound
        // session with one subscription on one filter. No history
        // window exists yet, so every rate reads zero.
        assert_eq!(current["cluster_sessions"], serde_json::json!(1));
        assert_eq!(current["subscriptions"], serde_json::json!(1));
        assert_eq!(current["topics"], serde_json::json!(1));
        assert_eq!(current["received_msg_rate"], serde_json::json!(0));
    }

    #[tokio::test]
    async fn unmatched_publish_reports_no_match_and_sends_nothing() {
        // Goes through the broker with no subscriber: the publish
        // entry answers 202, ingress still counts the message, and
        // sent and delivered honestly stay at zero instead of
        // mirroring ingress.
        let state = standalone_state();
        let response = publish_entry(
            &state,
            serde_json::json!({
                "topic": "ap09/mgmt/one",
                "payload": "hello",
                "qos": 0,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let (status, after) = snapshot_body(get_metrics(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(after["messages.received"], serde_json::json!(1));
        assert_eq!(after["packets.publish.received"], serde_json::json!(1));
        assert_eq!(after["messages.qos0.received"], serde_json::json!(1));
        assert_eq!(after["messages.sent"], serde_json::json!(0));
        assert_eq!(after["messages.delivered"], serde_json::json!(0));
        assert!(after.get("messages.acked").is_none());
        // The node twin reads the same true values.
        let response = get_metrics_node(State(state), Path(local_node_name().to_string())).await;
        let (status, node) = snapshot_body(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(node["messages.received"], serde_json::json!(1));
        assert_eq!(node["messages.sent"], serde_json::json!(0));
        assert_eq!(node["messages.delivered"], serde_json::json!(0));
    }

    #[tokio::test]
    async fn node_metrics_unknown_node_is_not_found() {
        let state = standalone_state();
        let response = get_metrics_node(State(state), Path("no-such-node".to_string())).await;
        let (status, body) = snapshot_body(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["code"], serde_json::json!("NOT_FOUND"));
        let message = body["message"].as_str().expect("message is a string");
        assert!(
            message.contains("no-such-node"),
            "message names the unknown node: {body}"
        );
    }

    fn documented_stat_names() -> [&'static str; 19] {
        [
            "channels.count",
            "channels.max",
            "connections.count",
            "connections.max",
            "delayed.count",
            "live_connections.count",
            "live_connections.max",
            "cluster_sessions.count",
            "cluster_sessions.max",
            "retained.count",
            "retained.max",
            "sessions.count",
            "sessions.max",
            "suboptions.count",
            "suboptions.max",
            "subscriptions.count",
            "subscriptions.max",
            "topics.count",
            "topics.max",
        ]
    }

    #[tokio::test]
    async fn node_stats_returns_documented_numeric_fields() {
        // Fresh state, no gauge writes: every served key is present
        // and numeric, and keys with no kernel counter stay out.
        // Movement by true amounts is proved through broker entries
        // in `metrics_and_stats_move_through_broker_entries` and
        // `retained_maximum_holds_through_clear_entry`.
        let state = standalone_state();
        for known in [local_node_name(), "indra-node-1"] {
            let response = get_stats_node(State(state.clone()), Path(known.to_string())).await;
            let (status, body) = snapshot_body(response).await;
            assert_eq!(status, StatusCode::OK, "known node {known}");
            assert!(
                body.is_object(),
                "node stats must be a single object, got: {body}"
            );
            assert!(
                body.get("data").is_none(),
                "node stats is not paged: {body}"
            );
            for name in documented_stat_names() {
                let value = body
                    .get(name)
                    .unwrap_or_else(|| panic!("missing {name} for node {known}"));
                assert!(value.is_number(), "{name} is numeric: {value:?}");
            }
            // Keys with no kernel counter stay out, never as zero.
            for missing in [
                "delayed.max",
                "subscribers.count",
                "subscribers.max",
                "subscriptions.shared.count",
                "subscriptions.shared.max",
            ] {
                assert!(
                    body.get(missing).is_none(),
                    "{missing} must be omitted, got: {body}"
                );
            }
            // An empty broker honestly reads zero everywhere, and no
            // high-water mark sits below its gauge.
            assert_eq!(body["delayed.count"], serde_json::json!(0));
            // High-water marks come from the store and never sit below
            // their gauge.
            for (count, max) in [
                ("connections.count", "connections.max"),
                ("live_connections.count", "live_connections.max"),
                ("subscriptions.count", "subscriptions.max"),
                ("topics.count", "topics.max"),
                ("retained.count", "retained.max"),
            ] {
                let current = body[count].as_u64().expect("count numeric");
                let peak = body[max].as_u64().expect("max numeric");
                assert!(
                    peak >= current,
                    "{max} ({peak}) must cover {count} ({current}): {body}"
                );
            }
        }
    }

    #[tokio::test]
    async fn retained_maximum_holds_through_clear_entry() {
        // Goes through the broker, not only the store: a retained
        // publish through the publish entry sets the gauge and its
        // high-water mark, then an empty retained publish clears the
        // message while the mark holds the true peak. No direct gauge
        // writes here.
        let (state, _rx) = state_with_live_subscriber();
        let response = subscribe_entry(&state, "ap09-mon-sub", "ap09/mon/#").await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = publish_entry(
            &state,
            serde_json::json!({
                "topic": "ap09/mon/kept",
                "payload": "hello",
                "qos": 0,
                "retain": true,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let (_, full) = snapshot_body(
            get_stats_node(State(state.clone()), Path(local_node_name().to_string())).await,
        )
        .await;
        assert_eq!(full["retained.count"], serde_json::json!(1));
        assert_eq!(full["retained.max"], serde_json::json!(1));
        // An empty retained publish clears the stored message.
        let response = publish_entry(
            &state,
            serde_json::json!({
                "topic": "ap09/mon/kept",
                "payload": "",
                "qos": 0,
                "retain": true,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let (status, cleared) =
            snapshot_body(get_stats_node(State(state), Path(local_node_name().to_string())).await)
                .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cleared["retained.count"], serde_json::json!(0));
        assert_eq!(cleared["retained.max"], serde_json::json!(1));
    }

    #[tokio::test]
    async fn node_stats_unknown_node_is_not_found() {
        let state = standalone_state();
        let response = get_stats_node(State(state), Path("no-such-node".to_string())).await;
        let (status, body) = snapshot_body(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["code"], serde_json::json!("NOT_FOUND"));
        let message = body["message"].as_str().expect("message is a string");
        assert!(
            message.contains("no-such-node"),
            "message names the unknown node: {body}"
        );
    }

    #[tokio::test]
    async fn global_stats_returns_aggregated_numeric_fields() {
        // Fresh state, no gauge writes: one row, the local node name,
        // every served key numeric, untracked keys absent.
        let state = standalone_state();
        let (status, body) = snapshot_body(get_stats(State(state)).await).await;
        assert_eq!(status, StatusCode::OK);
        let rows = body.as_array().expect("global stats is an array");
        assert_eq!(rows.len(), 1, "aggregated snapshot has one row: {body}");
        let row = &rows[0];
        assert_eq!(row["node"], serde_json::json!(local_node_name()));
        for name in documented_stat_names() {
            let value = row
                .get(name)
                .unwrap_or_else(|| panic!("missing {name}: {body}"));
            assert!(value.is_number(), "{name} is numeric: {value:?}");
        }
        for missing in [
            "delayed.max",
            "subscribers.count",
            "subscribers.max",
            "subscriptions.shared.count",
            "subscriptions.shared.max",
        ] {
            assert!(
                row.get(missing).is_none(),
                "{missing} must be omitted, got: {body}"
            );
        }
        // An empty broker honestly reads zero everywhere.
        assert_eq!(row["delayed.count"], serde_json::json!(0));
        for (count, max) in [
            ("connections.count", "connections.max"),
            ("subscriptions.count", "subscriptions.max"),
            ("topics.count", "topics.max"),
            ("retained.count", "retained.max"),
        ] {
            let current = row[count].as_u64().expect("count numeric");
            let peak = row[max].as_u64().expect("max numeric");
            assert!(
                peak >= current,
                "{max} ({peak}) must cover {count} ({current}): {body}"
            );
        }
    }

    #[tokio::test]
    async fn global_stats_matches_node_stats_snapshot() {
        // Fresh state, no gauge writes: the aggregated row carries the
        // same documented names as the per-node read.
        let state = standalone_state();
        let (_, global) = snapshot_body(get_stats(State(state.clone())).await).await;
        let row = &global.as_array().expect("global stats is an array")[0];
        let (_, node) =
            snapshot_body(get_stats_node(State(state), Path(local_node_name().to_string())).await)
                .await;
        for name in documented_stat_names() {
            assert_eq!(&row[name], &node[name], "{name} matches the node read");
        }
    }
}
