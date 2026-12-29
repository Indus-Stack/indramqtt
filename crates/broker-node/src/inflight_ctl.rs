use super::{
    decode_puback_meta, decode_qos2_meta, decode_qos2_meta_with_reason, encode_pubrel_out, expiry,
    maybe_resume_replay_on_ack, qos2_reply, qos2_reply_with_reason, v5_props, Shared,
};
use broker_protocol::{QoS, Topic};
use broker_router::Subscription;
use broker_session::{QueuedMessage, Session, SessionManager};
use brokerlink::{BrokerFrame, OpCode};
use bytes::Bytes;
use std::sync::Arc;

const V5_RC_PROTOCOL_ERROR: u8 = 0x82;
const V5_RC_PACKET_ID_IN_USE: u8 = 0x91;
const MAX_CONNECTED_RETRIES: u8 = 10;
/// Fallback sweeper tick (ms) when connected retry is disabled (`retry_interval_ms == 0`),
/// so expired inflight entries still clear within half a second without busy-polling.
const SWEEPER_EXPIRY_ONLY_TICK_MS: u64 = 500;
/// Quarter-interval divisor so connected retries fire promptly after `retry_interval_ms` elapses.
const SWEEPER_RETRY_TICK_DIVISOR: u64 = 4;
/// Lower bound (ms) on the sweeper tick to avoid busy-waiting on small `retry_interval_ms` values.
const SWEEPER_MIN_TICK_MS: u64 = 25;
/// Upper bound (ms) on the sweeper tick so message-expiry cleanup runs at least once per second.
const SWEEPER_MAX_TICK_MS: u64 = 1000;

pub(crate) fn order_disconnect_reason(shared: &Shared, conn_id: u64, reason_code: u8) {
    if let Ok(close) = BrokerFrame::new(
        OpCode::ConnClose,
        conn_id,
        0,
        Bytes::from(vec![reason_code]),
        Bytes::new(),
    ) {
        let _ = shared.conns.order_close(conn_id, close);
    }
}

fn resolve_session(shared: &Shared, conn_id: u64) -> Option<Arc<Session>> {
    shared.sessions.session_for_conn(conn_id).or_else(|| {
        shared
            .sessions
            .client_id_for_conn(conn_id)
            .as_deref()
            .and_then(|p| shared.sessions.get(p))
    })
}

/// If `PUBACK` references a packet identifier currently in use by an
/// outbound QoS 2 delivery (awaiting PUBREC or PUBCOMP), close with `0x91`
/// (`Packet Identifier in use`) and return `true`.
pub(crate) fn puback_packet_id_in_use(frame: &BrokerFrame, shared: &Shared) -> bool {
    let Some(packet_id) = decode_puback_meta(&frame.metadata) else {
        return false;
    };
    let Some(session) = resolve_session(shared, frame.header.conn_id) else {
        return false;
    };
    if !session.has_qos1_inflight(packet_id) && session.has_qos2_outbound(packet_id) {
        order_disconnect_reason(shared, frame.header.conn_id, V5_RC_PACKET_ID_IN_USE);
        return true;
    }
    false
}

/// Handle `PubRecIn`:
/// - Outstanding QoS 1 packet id -> `DISCONNECT 0x82` (Protocol Error).
/// - Reason code >= 0x80 -> abort QoS 2 outbound and resume queued deliveries.
/// - `wait_rec` -> transition to `wait_comp` and send `PUBREL`.
/// - Already in `wait_comp` -> resend `PUBREL` (`[MQTT-4.3.3-1]`, `[MQTT-4.4.0-1]`).
/// - Unknown packet id -> drop safely.
pub(crate) fn handle_qos2_pubrec(frame: &BrokerFrame, shared: &Shared) -> Option<BrokerFrame> {
    let (packet_id, reason_code) = decode_qos2_meta_with_reason(&frame.metadata)?;
    let session = resolve_session(shared, frame.header.conn_id)?;
    if session.has_qos1_inflight(packet_id) {
        order_disconnect_reason(shared, frame.header.conn_id, V5_RC_PROTOCOL_ERROR);
        return None;
    }
    if reason_code >= 0x80 {
        if session.ack_qos2_pubcomp(packet_id) {
            maybe_resume_replay_on_ack(shared, &session, frame.header.conn_id);
        }
        return None;
    }
    if session.complete_qos2_pubrec(packet_id) || session.has_qos2_outbound(packet_id) {
        return qos2_reply(OpCode::PubRelOut, frame, packet_id);
    }
    None
}

/// Handle `PubCompIn`:
/// - Outstanding QoS 1 packet id -> `DISCONNECT 0x82` (Protocol Error).
/// - QoS 2 entry still in `wait_rec` -> `DISCONNECT 0x91` (Packet Identifier in use).
/// - QoS 2 entry in `wait_comp` -> complete and resume queued deliveries.
/// - Unknown packet id -> drop safely.
pub(crate) fn handle_qos2_pubcomp(frame: &BrokerFrame, shared: &Shared) {
    let Some(packet_id) = decode_qos2_meta(&frame.metadata) else {
        return;
    };
    let Some(session) = resolve_session(shared, frame.header.conn_id) else {
        return;
    };
    if session.has_qos1_inflight(packet_id) {
        order_disconnect_reason(shared, frame.header.conn_id, V5_RC_PROTOCOL_ERROR);
        return;
    }
    match session.qos2_outbound_rec_received(packet_id) {
        Some(false) => {
            order_disconnect_reason(shared, frame.header.conn_id, V5_RC_PACKET_ID_IN_USE);
        }
        Some(true) if session.ack_qos2_pubcomp(packet_id) => {
            maybe_resume_replay_on_ack(shared, &session, frame.header.conn_id);
        }
        Some(true) => {}
        None => {}
    }
}

fn publish_meta_dup(meta: &[u8]) -> bool {
    if meta.len() < 2 {
        return false;
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    meta.get(2 + topic_len + 4).copied().unwrap_or(0) != 0
}

/// Reply to a duplicate inbound QoS 2 `PUBLISH` whose packet id is already
/// awaiting `PUBREL`: `0x91` on MQTT 5.0 when `DUP=0` (packet id reused),
/// `0x00` when `DUP=1` (retransmission) or on v4.
pub(crate) fn qos2_duplicate_pubrec(
    frame: &BrokerFrame,
    session: &Session,
    packet_id: u16,
) -> Option<BrokerFrame> {
    let dup = publish_meta_dup(&frame.metadata);
    if session.protocol_version() == 5 && !dup {
        qos2_reply_with_reason(OpCode::PubRecOut, frame, packet_id, V5_RC_PACKET_ID_IN_USE)
    } else {
        qos2_reply(OpCode::PubRecOut, frame, packet_id)
    }
}

/// Check per-session `max_subscriptions` quota (`0` means unlimited).
pub(crate) fn subscribe_quota_exceeded(
    shared: &Shared,
    owner: Option<&Arc<Session>>,
    existed: bool,
) -> bool {
    if existed {
        return false;
    }
    let limit = shared.sessions.max_subscriptions();
    if limit == 0 {
        return false;
    }
    owner.is_some_and(|s| s.subscriptions.read().len() >= limit)
}

pub(crate) fn is_sub_live(sessions: &SessionManager, sub: &Subscription) -> bool {
    sessions
        .get_in_tenant(&sub.tenant, &sub.client_id)
        .is_some_and(|s| {
            (sub.session_id == 0 || s.id.0 == sub.session_id)
                && *s.connected.read()
                && s.conn_id.read().is_some()
        })
}

pub(crate) fn matches_in_tenant_live(
    router: &broker_router::Router,
    sessions: &SessionManager,
    topic: &Topic,
    publisher: Option<&str>,
    tenant: &str,
) -> (broker_router::SubscriptionSet, u64) {
    router
        .matches_in_tenant_counted_live(topic, publisher, tenant, |sub| is_sub_live(sessions, sub))
}

/// Buffer QoS 1/2 messages in the live per-session delivery queue (`mqueue`)
/// when the session's inflight window is full or messages are already queued.
/// Returns `true` if handled (either queued or shed with `inflight_dropped`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_enqueue_live_mqueue(
    sessions: &SessionManager,
    session: &Session,
    metrics: &broker_observability::Metrics,
    topic: &Topic,
    qos: QoS,
    retain: bool,
    payload: &Bytes,
    expiry: Option<u32>,
    v5_props: &broker_storage::StoredV5Props,
    shared_group: Option<&Arc<str>>,
) -> bool {
    let should_queue = session.has_pending_replay_or_offline()
        || (session.protocol_version() == 5
            && session.unacked_on_conn_len() >= session.effective_inflight_limit());
    if !should_queue {
        return false;
    }
    enqueue_live_mqueue_forced(
        sessions,
        session,
        metrics,
        topic,
        qos,
        retain,
        payload,
        expiry,
        v5_props,
        shared_group,
    );
    true
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn enqueue_live_mqueue_forced(
    sessions: &SessionManager,
    session: &Session,
    metrics: &broker_observability::Metrics,
    topic: &Topic,
    qos: QoS,
    retain: bool,
    payload: &Bytes,
    expiry: Option<u32>,
    v5_props: &broker_storage::StoredV5Props,
    shared_group: Option<&Arc<str>>,
) {
    let limit = sessions
        .max_offline_queue()
        .unwrap_or(broker_session::DEFAULT_MAX_OFFLINE_QUEUE);
    let queued = QueuedMessage {
        topic: topic.clone(),
        qos,
        retain,
        payload: payload.clone(),
        publish_at_ms: Some(broker_storage::now_ms()),
        message_expiry_interval: expiry,
        v5_props: v5_props.clone(),
        shared_group: shared_group.cloned(),
    };
    if !session.push_live_mqueue_with_limit(queued, limit) {
        metrics.inc_inflight_dropped();
    }
}

/// Redispatch unacknowledged QoS 1 and queued (not yet transmitted)
/// delivery-queue messages from a disconnecting shared-subscription member to
/// other active members of the same shared group (`[MQTT-4.8.2-4..5]`).
pub(crate) fn redispatch_shared_on_disconnect(
    shared: &Shared,
    session: &Arc<Session>,
    tenant: &str,
) {
    let disconnecting_id = session.id.0;
    let drained = session.take_shared_unacked(|_| true);
    if drained.is_empty() {
        return;
    }
    let mut topic_cache: std::collections::HashMap<(String, String), bool> =
        std::collections::HashMap::new();
    let mut deliveries = Vec::new();
    for (group, topic, qos, retain, payload, publish_at_ms, expiry, stored_v5) in drained {
        let cache_key = (group.to_string(), topic.as_str().to_string());
        let has_other = *topic_cache.entry(cache_key).or_insert_with(|| {
            shared
                .router
                .has_live_shared_member(&topic, tenant, &group, |sub| {
                    sub.session_id != disconnecting_id && is_sub_live(&shared.sessions, sub)
                })
        });
        if !has_other {
            if !session.drops_state_at_disconnect() {
                let limit = shared
                    .sessions
                    .max_offline_queue()
                    .unwrap_or(broker_session::DEFAULT_MAX_OFFLINE_QUEUE);
                let _ = session.push_live_mqueue_with_limit(
                    QueuedMessage {
                        topic,
                        qos,
                        retain,
                        payload,
                        publish_at_ms,
                        message_expiry_interval: expiry,
                        v5_props: stored_v5,
                        shared_group: Some(group),
                    },
                    limit,
                );
            }
            continue;
        }
        let (matched, _) =
            shared
                .router
                .matches_in_tenant_counted_live(&topic, None, tenant, |sub| {
                    sub.session_id != disconnecting_id && is_sub_live(&shared.sessions, sub)
                });
        for sub in matched {
            if sub.group.as_deref() != Some(group.as_ref()) {
                continue;
            }
            let Some(target) = shared.sessions.get_in_tenant(&sub.tenant, &sub.client_id) else {
                continue;
            };
            let conn_id_opt = *target.conn_id.read();
            let connected = *target.connected.read();
            if !connected {
                continue;
            }
            let Some(target_conn) = conn_id_opt else {
                continue;
            };
            let effective = u8::from(qos).min(u8::from(sub.qos));
            let props = v5_props::PublishV5Props::from_stored(&stored_v5, expiry);
            if effective == 0 {
                if let Some(frame) = v5_props::encode_publish_out_full_with_props(
                    target_conn,
                    topic.as_str(),
                    0,
                    0,
                    retain,
                    false,
                    0,
                    0,
                    &payload,
                    &props,
                ) {
                    deliveries.push((target_conn, frame));
                }
                continue;
            }
            if try_enqueue_live_mqueue(
                &shared.sessions,
                &target,
                &shared.metrics,
                &topic,
                QoS::try_from(effective).unwrap_or(QoS::AtLeastOnce),
                retain,
                &payload,
                expiry,
                &stored_v5,
                Some(&group),
            ) {
                continue;
            }
            let pid = if effective == 1 {
                let Some((pid, _)) = target.try_alloc_qos1_downlink_v5_checked_for_conn(
                    broker_session::Qos1DownlinkAlloc {
                        expected_conn_id: None,
                        topic: topic.clone(),
                        qos: QoS::AtLeastOnce,
                        retain,
                        payload: payload.clone(),
                        enqueued_at: std::time::Instant::now(),
                        message_expiry_interval: expiry,
                        v5_props: stored_v5.clone(),
                    },
                ) else {
                    enqueue_live_mqueue_forced(
                        &shared.sessions,
                        &target,
                        &shared.metrics,
                        &topic,
                        QoS::AtLeastOnce,
                        retain,
                        &payload,
                        expiry,
                        &stored_v5,
                        Some(&group),
                    );
                    continue;
                };
                pid
            } else {
                let Some((pid, _)) = target.try_alloc_qos2_outbound_v5_checked_alloc(
                    broker_session::Qos2OutboundAlloc {
                        expected_conn_id: None,
                        topic: topic.clone(),
                        retain,
                        payload: payload.clone(),
                        publish_at_ms,
                        message_expiry_interval: expiry,
                        v5_props: stored_v5.clone(),
                    },
                ) else {
                    enqueue_live_mqueue_forced(
                        &shared.sessions,
                        &target,
                        &shared.metrics,
                        &topic,
                        QoS::ExactlyOnce,
                        retain,
                        &payload,
                        expiry,
                        &stored_v5,
                        Some(&group),
                    );
                    continue;
                };
                pid
            };
            if effective == 1 {
                target.record_shared_inflight(pid, group.clone());
            }
            if let Some(frame) = v5_props::encode_publish_out_full_with_props(
                target_conn,
                topic.as_str(),
                pid,
                effective,
                retain,
                false,
                0,
                0,
                &payload,
                &props,
            ) {
                deliveries.push((target_conn, frame));
            }
        }
    }
    if !deliveries.is_empty() {
        let tc = shared.metrics.tenant_counters(tenant);
        crate::route_deliveries_counted(shared, deliveries, tc.as_deref(), true);
    }
}

/// Spawn the connected-session inflight retry and expiry cleanup sweeper.
pub(crate) fn spawn(shared: Shared) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        loop {
            let retry_ms = shared.sessions.retry_interval_ms();
            let tick_ms = if retry_ms == 0 {
                SWEEPER_EXPIRY_ONLY_TICK_MS
            } else {
                (retry_ms / SWEEPER_RETRY_TICK_DIVISOR)
                    .clamp(SWEEPER_MIN_TICK_MS, SWEEPER_MAX_TICK_MS)
            };
            tokio::time::sleep(std::time::Duration::from_millis(tick_ms)).await;
            let now_ms_val = broker_storage::now_ms();
            for (_tenant, session) in shared.sessions.connected_sessions() {
                let Some(conn_id) = *session.conn_id.read() else {
                    continue;
                };
                if session.inflight_total_len() == 0 && session.qos2_outbound_len() == 0 {
                    continue;
                }
                let (expired, due_qos1, due_qos2_pub, due_qos2_rel) = session
                    .collect_expired_and_due_retries(now_ms_val, retry_ms, MAX_CONNECTED_RETRIES);
                for (topic, qos) in &expired {
                    expiry::record_expired_drop(
                        &shared.metrics,
                        Some(session.as_ref()),
                        Some(shared.engine.as_ref()),
                        topic.as_str(),
                        *qos,
                    );
                }
                if !expired.is_empty() {
                    maybe_resume_replay_on_ack(&shared, &session, conn_id);
                }
                let is_v5 = session.protocol_version() == 5;
                let mut retry_count = 0u64;
                let mut retry_server_bytes = 0u64;
                let mut retry_tenant_bytes = 0u64;
                for msg in due_qos1 {
                    let props = v5_props::PublishV5Props::from_stored(
                        &msg.v5_props,
                        msg.remaining_expiry_secs(),
                    );
                    if let Some(frame) = v5_props::encode_publish_out_full_with_props(
                        conn_id,
                        msg.topic.as_str(),
                        msg.packet_id,
                        u8::from(msg.qos),
                        msg.retain,
                        true,
                        0,
                        0,
                        &msg.payload,
                        &props,
                    ) {
                        let server_len = frame.total_frame_len() as u64;
                        let data_len = v5_props::publish_out_data_bytes(&frame, is_v5);
                        if shared.conns.route(conn_id, frame) {
                            retry_count += 1;
                            retry_server_bytes += server_len;
                            retry_tenant_bytes += data_len;
                        }
                    }
                }
                for msg in due_qos2_pub {
                    let props = v5_props::PublishV5Props::from_stored(
                        &msg.v5_props,
                        msg.remaining_expiry_secs(),
                    );
                    if let Some(frame) = v5_props::encode_publish_out_full_with_props(
                        conn_id,
                        msg.topic.as_str(),
                        msg.packet_id,
                        2,
                        msg.retain,
                        true,
                        0,
                        0,
                        &msg.payload,
                        &props,
                    ) {
                        let server_len = frame.total_frame_len() as u64;
                        let data_len = v5_props::publish_out_data_bytes(&frame, is_v5);
                        if shared.conns.route(conn_id, frame) {
                            retry_count += 1;
                            retry_server_bytes += server_len;
                            retry_tenant_bytes += data_len;
                        }
                    }
                }
                if retry_count > 0 {
                    let tc = crate::resolve_session_tenant_counters(
                        &shared.metrics,
                        Some(session.as_ref()),
                    );
                    shared.metrics.record_publish_sent(
                        tc.as_deref(),
                        retry_count,
                        retry_server_bytes,
                        retry_tenant_bytes,
                        false,
                    );
                }
                for pid in due_qos2_rel {
                    if let Some(frame) = encode_pubrel_out(conn_id, pid) {
                        let _ = shared.conns.route(conn_id, frame);
                    }
                }
            }
        }
    });
}
