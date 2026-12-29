//! MQTT 5.0 publish properties encoding/decoding for the inbound and outbound BrokerLink paths.
//!
//! This module handles the X1-03 / DF-02 forwarded v5 properties section on
//! `PublishIn` and `PublishOut` frames, plus overlapping-subscription
//! `Subscription-Identifier` aggregation.

use crate::protocol_v5;
use brokerlink::BrokerFrame;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Largest v5 publish properties section accepted on the BrokerLink
/// publish path (bytes), aligned with `BrokerFrame` / `max_packet_size`.
pub(crate) const MAX_PUBLISH_V5_SECTION_LEN: usize = brokerlink::frame::DEFAULT_MAX_FRAME_SIZE;
/// Max user property pairs encodable in the 16-bit BrokerLink count field.
pub(crate) const MAX_PUBLISH_V5_USERS: usize = u16::MAX as usize;
/// Max length of a single v5 string property (MQTT 5.0 UTF-8 16-bit length cap).
pub(crate) const MAX_PUBLISH_V5_STRING: usize = u16::MAX as usize;
/// Max length of a single v5 binary property (MQTT 5.0 Binary 16-bit length cap).
pub(crate) const MAX_PUBLISH_V5_BINARY: usize = u16::MAX as usize;
/// Max number of `Subscription-Identifier`s forwarded on a single PUBLISH.
pub(crate) const MAX_PUBLISH_V5_SUB_IDS: usize = 64;

/// Failure reason when decoding an inbound `PublishIn` v5 property section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum V5PropsDecodeError {
    Malformed,
    Overflow,
}

static V5_PROPS_OVERFLOW_COUNT: AtomicU64 = AtomicU64::new(0);

const SENTINEL_CONTENT_TYPE: &[u8] = b"\xffct";
const SENTINEL_RESPONSE_TOPIC: &[u8] = b"\xffrt";
const SENTINEL_CORRELATION_DATA: &[u8] = b"\xffcd";

/// Outbound v5 publish properties forwarded to subscribers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PublishV5Props {
    pub(crate) format: u8,
    pub(crate) expiry: Option<u32>,
    pub(crate) users: Vec<(Vec<u8>, Vec<u8>)>,
}

impl PublishV5Props {
    pub(crate) fn from_parts(
        format: u8,
        expiry: Option<u32>,
        content_type: Option<String>,
        response_topic: Option<String>,
        correlation_data: Option<Vec<u8>>,
        mut users: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Self {
        if let Some(ct) = content_type {
            users.push((SENTINEL_CONTENT_TYPE.to_vec(), ct.into_bytes()));
        }
        if let Some(rt) = response_topic {
            users.push((SENTINEL_RESPONSE_TOPIC.to_vec(), rt.into_bytes()));
        }
        if let Some(cd) = correlation_data {
            users.push((SENTINEL_CORRELATION_DATA.to_vec(), cd));
        }
        Self {
            format,
            expiry,
            users,
        }
    }

    pub(crate) fn content_type(&self) -> Option<&str> {
        self.users
            .iter()
            .find(|(k, _)| k.as_slice() == SENTINEL_CONTENT_TYPE)
            .and_then(|(_, v)| std::str::from_utf8(v).ok())
    }

    pub(crate) fn response_topic(&self) -> Option<&str> {
        self.users
            .iter()
            .find(|(k, _)| k.as_slice() == SENTINEL_RESPONSE_TOPIC)
            .and_then(|(_, v)| std::str::from_utf8(v).ok())
    }

    pub(crate) fn correlation_data(&self) -> Option<&[u8]> {
        self.users
            .iter()
            .find(|(k, _)| k.as_slice() == SENTINEL_CORRELATION_DATA)
            .map(|(_, v)| v.as_slice())
    }

    fn user_props(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.users
            .iter()
            .filter(|(k, _)| !k.starts_with(b"\xff"))
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    fn user_prop_count(&self) -> usize {
        self.users
            .iter()
            .filter(|(k, _)| !k.starts_with(b"\xff"))
            .count()
    }

    fn is_empty(&self) -> bool {
        self.format == 0 && self.expiry.is_none() && self.users.is_empty()
    }

    /// Exact byte length of the MQTT 5.0 PUBLISH properties section for data-use
    /// accounting (WT-04), matching `broker_protocol::wire::encode_publish`.
    /// Returns 0 when no properties are present (including all MQTT 3.1.1 packets).
    pub(crate) fn encoded_mqtt_len(&self, alias: u16, sub_ids: &[u32]) -> usize {
        if alias == 0 && sub_ids.is_empty() && self.is_empty() {
            return 0;
        }
        let mut len = 0usize;
        if alias != 0 {
            len += 3;
        }
        for &sub_id in sub_ids {
            if sub_id != 0 && sub_id <= broker_router::MAX_SUBSCRIPTION_ID {
                len += 1 + mqtt_varint_len(sub_id as usize);
            }
        }
        if self.format != 0 {
            len += 2;
        }
        if self.expiry.is_some() {
            len += 5;
        }
        for (k, v) in &self.users {
            if k.as_slice() == SENTINEL_CONTENT_TYPE
                || k.as_slice() == SENTINEL_RESPONSE_TOPIC
                || k.as_slice() == SENTINEL_CORRELATION_DATA
            {
                len += 1 + 2 + v.len();
            } else {
                len += 1 + 2 + k.len() + 2 + v.len();
            }
        }
        len
    }

    /// Render outbound v5 properties as a JSON object for `$events/message_dropped` `pub_props`.
    /// Returns `None` when no v5 properties are set.
    pub(crate) fn to_pub_props_json(&self) -> Option<serde_json::Value> {
        if self.is_empty() {
            return None;
        }
        let mut map = serde_json::Map::new();
        if self.format != 0 {
            map.insert(
                "Payload-Format-Indicator".to_string(),
                serde_json::Value::Number(self.format.into()),
            );
        }
        if let Some(expiry) = self.expiry {
            map.insert(
                "Message-Expiry-Interval".to_string(),
                serde_json::Value::Number(expiry.into()),
            );
        }
        if let Some(ct) = self.content_type() {
            map.insert(
                "Content-Type".to_string(),
                serde_json::Value::String(ct.to_string()),
            );
        }
        if let Some(rt) = self.response_topic() {
            map.insert(
                "Response-Topic".to_string(),
                serde_json::Value::String(rt.to_string()),
            );
        }
        if let Some(cd) = self.correlation_data() {
            map.insert(
                "Correlation-Data".to_string(),
                serde_json::Value::String(String::from_utf8_lossy(cd).into_owned()),
            );
        }
        let mut user_map = serde_json::Map::new();
        for (k, v) in self.user_props() {
            user_map.insert(
                String::from_utf8_lossy(k).into_owned(),
                serde_json::Value::String(String::from_utf8_lossy(v).into_owned()),
            );
        }
        if !user_map.is_empty() {
            map.insert(
                "User-Property".to_string(),
                serde_json::Value::Object(user_map),
            );
        }
        if map.is_empty() {
            None
        } else {
            Some(serde_json::Value::Object(map))
        }
    }

    pub(crate) fn from_qos2_inbound(stored: &broker_session::Qos2InboundEntry) -> Self {
        Self {
            format: stored.v5_format,
            expiry: stored.v5_expiry,
            users: stored.v5_users.clone(),
        }
    }

    /// Snapshot properties into the storage/session persistence form while
    /// preserving User Property wire order.
    pub(crate) fn to_stored(&self) -> broker_storage::StoredV5Props {
        let user_properties = self
            .user_props()
            .filter_map(|(k, v)| {
                let key = std::str::from_utf8(k).ok()?.to_string();
                let val = std::str::from_utf8(v).ok()?.to_string();
                Some((key, val))
            })
            .collect();
        broker_storage::StoredV5Props {
            payload_format: self.format,
            content_type: self.content_type().map(str::to_string),
            response_topic: self.response_topic().map(str::to_string),
            correlation_data: self.correlation_data().map(<[u8]>::to_vec),
            user_properties,
        }
    }

    /// Rehydrate outbound v5 properties from persisted storage/session fields.
    pub(crate) fn from_stored(stored: &broker_storage::StoredV5Props, expiry: Option<u32>) -> Self {
        let users = stored
            .user_properties
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect();
        Self::from_parts(
            stored.payload_format,
            expiry,
            stored.content_type.clone(),
            stored.response_topic.clone(),
            stored.correlation_data.clone(),
            users,
        )
    }

    /// Convert a stored Will message's MQTT 5.0 properties into publish properties.
    pub(crate) fn from_stored_will(will: &broker_session::StoredWill) -> Self {
        let users = will
            .user_properties
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect();
        Self::from_parts(
            will.payload_format,
            will.message_expiry,
            will.content_type.clone(),
            will.response_topic.clone(),
            will.correlation_data.clone(),
            users,
        )
    }
}

/// One aggregated delivery target per `(tenant, client_id)` across all
/// overlapping subscriptions that matched a publish.
pub(crate) struct AggregatedSub<'a> {
    pub(crate) representative: &'a broker_router::Subscription,
    pub(crate) effective_qos: u8,
    pub(crate) delivered_retain: bool,
    pub(crate) subscription_ids: Vec<u32>,
}

/// Group matching subscriptions by client, applying `no_local`, max QoS, and
/// `retain_as_published`. Collects up to [`MAX_PUBLISH_V5_SUB_IDS`] distinct
/// `Subscription-Identifier`s per subscriber.
pub(crate) fn aggregate_matching_subs<'a>(
    matched: &'a broker_router::SubscriptionSet,
    qos_raw: u8,
    retain: bool,
    publisher: Option<&str>,
) -> Vec<AggregatedSub<'a>> {
    let mut out: Vec<AggregatedSub<'a>> = Vec::with_capacity(matched.len());
    if matched.len() <= 1 {
        for sub in matched {
            if sub.no_local && publisher == Some(sub.client_id.as_ref()) {
                continue;
            }
            let mut subscription_ids = Vec::new();
            if sub.subscription_id != 0 && sub.subscription_id <= broker_router::MAX_SUBSCRIPTION_ID
            {
                subscription_ids.push(sub.subscription_id);
            }
            out.push(AggregatedSub {
                representative: sub,
                effective_qos: std::cmp::min(qos_raw, u8::from(sub.qos)),
                delivered_retain: retain && sub.retain_as_published,
                subscription_ids,
            });
        }
        return out;
    }

    let mut by_client: HashMap<(&str, &str), usize> = HashMap::with_capacity(matched.len());
    for sub in matched {
        if sub.no_local && publisher == Some(sub.client_id.as_ref()) {
            continue;
        }
        let eff = std::cmp::min(qos_raw, u8::from(sub.qos));
        let rap = retain && sub.retain_as_published;
        let valid_sub_id = (sub.subscription_id != 0
            && sub.subscription_id <= broker_router::MAX_SUBSCRIPTION_ID)
            .then_some(sub.subscription_id);
        let key = (sub.tenant.as_ref(), sub.client_id.as_ref());
        if let Some(&idx) = by_client.get(&key) {
            let entry = &mut out[idx];
            if eff > entry.effective_qos {
                entry.effective_qos = eff;
                entry.representative = sub;
            }
            if rap {
                entry.delivered_retain = true;
            }
            if let Some(sub_id) = valid_sub_id {
                if !entry.subscription_ids.contains(&sub_id) {
                    if entry.subscription_ids.len() < MAX_PUBLISH_V5_SUB_IDS {
                        entry.subscription_ids.push(sub_id);
                    } else {
                        V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        } else {
            let idx = out.len();
            by_client.insert(key, idx);
            let mut subscription_ids = Vec::new();
            if let Some(sub_id) = valid_sub_id {
                subscription_ids.push(sub_id);
            }
            out.push(AggregatedSub {
                representative: sub,
                effective_qos: eff,
                delivered_retain: rap,
                subscription_ids,
            });
        }
    }
    for entry in &mut out {
        if entry.subscription_ids.len() > 1 {
            entry.subscription_ids.sort_unstable();
        }
    }
    out
}

fn bounded_sub_ids(sub_ids: &[u32]) -> Vec<u32> {
    let mut bounded = Vec::with_capacity(sub_ids.len().min(MAX_PUBLISH_V5_SUB_IDS));
    for &id in sub_ids {
        if id == 0 || id > broker_router::MAX_SUBSCRIPTION_ID {
            continue;
        }
        if !bounded.contains(&id) {
            if bounded.len() < MAX_PUBLISH_V5_SUB_IDS {
                bounded.push(id);
            } else {
                V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    bounded
}

fn v5_props_within_bounds(v5: &PublishV5Props) -> bool {
    if v5.format != 0 && v5.format != 1 {
        return false;
    }
    if v5.user_prop_count() > MAX_PUBLISH_V5_USERS {
        return false;
    }
    for (k, val) in v5.user_props() {
        if k.is_empty() || k.len() > MAX_PUBLISH_V5_STRING || val.len() > MAX_PUBLISH_V5_STRING {
            return false;
        }
        if std::str::from_utf8(k).is_err() || std::str::from_utf8(val).is_err() {
            return false;
        }
    }
    if let Some(ct) = v5.content_type() {
        if ct.len() > MAX_PUBLISH_V5_STRING {
            return false;
        }
    }
    if let Some(rt) = v5.response_topic() {
        if rt.len() > MAX_PUBLISH_V5_STRING || rt.contains(['+', '#']) {
            return false;
        }
    }
    if let Some(cd) = v5.correlation_data() {
        if cd.len() > MAX_PUBLISH_V5_BINARY {
            return false;
        }
    }
    true
}

fn push_opt_bytes(meta: &mut Vec<u8>, opt: Option<&[u8]>) {
    match opt {
        Some(bytes) => {
            meta.push(1u8);
            meta.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
            meta.extend_from_slice(bytes);
        }
        None => meta.push(0u8),
    }
}

enum OptBytesErr {
    Truncated,
    OverBound,
}

fn decode_opt_bytes<'a>(
    buf: &'a [u8],
    cursor: &mut usize,
    max_len: usize,
) -> Result<Option<&'a [u8]>, OptBytesErr> {
    if buf.len() < *cursor + 1 {
        return Err(OptBytesErr::Truncated);
    }
    let presence = buf[*cursor];
    *cursor += 1;
    match presence {
        0 => Ok(None),
        1 => {
            if buf.len() < *cursor + 2 {
                return Err(OptBytesErr::Truncated);
            }
            let len = u16::from_be_bytes([buf[*cursor], buf[*cursor + 1]]) as usize;
            *cursor += 2;
            if len > max_len {
                return Err(OptBytesErr::OverBound);
            }
            if buf.len() < *cursor + len {
                return Err(OptBytesErr::Truncated);
            }
            let slice = &buf[*cursor..*cursor + len];
            *cursor += len;
            Ok(Some(slice))
        }
        _ => Err(OptBytesErr::Truncated),
    }
}

/// Encode one `PublishOut` frame with a single subscription identifier
/// plus the forwarded v5 properties.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_publish_out_full_with_props(
    conn_id: u64,
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    dup: bool,
    alias: u16,
    sub_id: u32,
    payload: &Bytes,
    v5: &PublishV5Props,
) -> Option<BrokerFrame> {
    if sub_id == 0 {
        encode_publish_out_full_with_props_and_sub_ids(
            conn_id,
            topic,
            packet_id,
            qos,
            retain,
            dup,
            alias,
            &[],
            payload,
            v5,
        )
    } else {
        encode_publish_out_full_with_props_and_sub_ids(
            conn_id,
            topic,
            packet_id,
            qos,
            retain,
            dup,
            alias,
            &[sub_id],
            payload,
            v5,
        )
    }
}

/// Encode one `PublishOut` frame with multiple subscription identifiers
/// plus the forwarded v5 properties.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_publish_out_full_with_props_and_sub_ids(
    conn_id: u64,
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    dup: bool,
    alias: u16,
    sub_ids: &[u32],
    payload: &Bytes,
    v5: &PublishV5Props,
) -> Option<BrokerFrame> {
    let sub_ids = bounded_sub_ids(sub_ids);
    let first_sub_id = sub_ids.first().copied().unwrap_or(0);
    let has_extended = v5.content_type().is_some()
        || v5.response_topic().is_some()
        || v5.correlation_data().is_some()
        || sub_ids.len() > 1;

    if v5.is_empty() && !has_extended {
        if first_sub_id == 0 {
            return super::encode_publish_out_with_dup(
                conn_id, topic, packet_id, qos, retain, dup, alias, payload,
            );
        }
        let mut meta = Vec::with_capacity(2 + topic.len() + 2 + 3 + 2 + 4);
        meta.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        meta.extend_from_slice(topic.as_bytes());
        meta.extend_from_slice(&packet_id.to_be_bytes());
        meta.push(qos);
        meta.push(u8::from(retain));
        meta.push(u8::from(dup));
        meta.extend_from_slice(&protocol_v5::encode_topic_alias(alias));
        meta.extend_from_slice(&first_sub_id.to_be_bytes());
        let frame = BrokerFrame::new(
            super::OpCode::PublishOut,
            conn_id,
            0,
            Bytes::from(meta),
            payload.clone(),
        )
        .ok()?;
        debug_assert_eq!(decode_publish_out_alias(&frame.metadata), Some(alias));
        debug_assert_eq!(
            decode_publish_out_sub_id(&frame.metadata),
            Some(first_sub_id)
        );
        debug_assert_eq!(
            decode_publish_out_props(&frame.metadata),
            Some(PublishV5Props::default())
        );
        return Some(frame);
    }

    if !v5_props_within_bounds(v5) {
        V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    let mut v5_sec = Vec::with_capacity(16 + v5.users.len() * 8);
    v5_sec.push(v5.format);
    match v5.expiry {
        Some(e) => {
            v5_sec.push(1u8);
            v5_sec.extend_from_slice(&e.to_be_bytes());
        }
        None => {
            v5_sec.push(0u8);
        }
    }
    v5_sec.extend_from_slice(&(v5.user_prop_count() as u16).to_be_bytes());
    for (k, val) in v5.user_props() {
        v5_sec.extend_from_slice(&(k.len() as u16).to_be_bytes());
        v5_sec.extend_from_slice(k);
        v5_sec.extend_from_slice(&(val.len() as u16).to_be_bytes());
        v5_sec.extend_from_slice(val);
    }
    if has_extended {
        push_opt_bytes(&mut v5_sec, v5.content_type().map(str::as_bytes));
        push_opt_bytes(&mut v5_sec, v5.response_topic().map(str::as_bytes));
        push_opt_bytes(&mut v5_sec, v5.correlation_data());
        let extra = &sub_ids[sub_ids.len().min(1)..];
        v5_sec.extend_from_slice(&(extra.len() as u16).to_be_bytes());
        for &id in extra {
            v5_sec.extend_from_slice(&id.to_be_bytes());
        }
    }

    if v5_sec.len() > MAX_PUBLISH_V5_SECTION_LEN {
        V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
        return None;
    }

    let mut meta = Vec::with_capacity(2 + topic.len() + 2 + 3 + 2 + 4 + v5_sec.len());
    meta.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    meta.extend_from_slice(topic.as_bytes());
    meta.extend_from_slice(&packet_id.to_be_bytes());
    meta.push(qos);
    meta.push(u8::from(retain));
    meta.push(u8::from(dup));
    meta.extend_from_slice(&protocol_v5::encode_topic_alias(alias));
    meta.extend_from_slice(&first_sub_id.to_be_bytes());
    meta.extend_from_slice(&v5_sec);

    let frame = BrokerFrame::new(
        super::OpCode::PublishOut,
        conn_id,
        0,
        Bytes::from(meta),
        payload.clone(),
    )
    .ok()?;
    debug_assert_eq!(decode_publish_out_alias(&frame.metadata), Some(alias));
    debug_assert_eq!(
        decode_publish_out_sub_id(&frame.metadata),
        Some(first_sub_id)
    );
    debug_assert_eq!(decode_publish_out_props(&frame.metadata), Some(v5.clone()));
    Some(frame)
}

/// Advertised MQTT 5.0 CONNACK Receive Maximum (`[MQTT-3.3.4-7]`): capped by
/// the enforced inbound QoS 2 limit so clients never receive a higher promise
/// than the broker enforces.
pub(crate) fn advertised_receive_maximum(max_awaiting_rel: u32) -> u16 {
    max_awaiting_rel.clamp(1, u32::from(u16::MAX)) as u16
}

/// Trim a refused v5 binding's optional properties so the encoded CONNACK fits
/// within `client_max_packet_size` (`[MQTT-3.2.2-19..20]`): drop
/// `user_properties` first, then `reason`, and finally optional server limits.
pub(crate) fn trim_failure_binding_v5(
    rc: u8,
    client_max_packet_size: u32,
    alias_max: u16,
    v5: &mut super::SessionBindingV5,
) {
    if client_max_packet_size == 0 {
        return;
    }
    let limit = client_max_packet_size as usize;
    let fits = |binding: &super::SessionBindingV5| -> bool {
        let props = broker_protocol::wire::ConnackProperties {
            receive_maximum: (binding.server_recv_max >= 1).then_some(binding.server_recv_max),
            maximum_packet_size: (binding.server_max_pkt >= 1).then_some(binding.server_max_pkt),
            topic_alias_maximum: (alias_max >= 1).then_some(alias_max),
            reason_string: (!binding.reason.is_empty()).then_some(binding.reason.as_str()),
            user_properties: &binding.user_properties,
            ..broker_protocol::wire::ConnackProperties::default()
        };
        let mut buf = Vec::new();
        broker_protocol::wire::encode_connack_v5(false, rc, &props, &mut buf);
        buf.len() <= limit
    };
    if fits(v5) {
        return;
    }
    if !v5.user_properties.is_empty() {
        v5.user_properties.clear();
        if fits(v5) {
            return;
        }
    }
    if !v5.reason.is_empty() {
        v5.reason.clear();
        if fits(v5) {
            return;
        }
    }
    v5.server_recv_max = 0;
    v5.server_max_pkt = 0;
}

/// Return `true` when the exact encoded v5 live PUBLISH (including all v5
/// properties and Subscription Identifiers) exceeds the client's
/// `Maximum Packet Size` (`[MQTT-3.1.2-24..25]`).
pub(crate) fn live_publish_too_large(
    session: &broker_session::Session,
    topic: &str,
    qos: u8,
    retain: bool,
    sub_ids: &[u32],
    payload: &Bytes,
    v5: &PublishV5Props,
) -> bool {
    if session.protocol_version() != 5 || session.client_max_packet_size() == 0 {
        return false;
    }
    let probe_id = if qos == 0 { 0u16 } else { 1u16 };
    encode_publish_out_full_with_props_and_sub_ids(
        0, topic, probe_id, qos, retain, false, 0, sub_ids, payload, v5,
    )
    .is_some_and(|frame| super::v5_encoded_packet_too_large(session, &frame))
}

/// Build v5 CONNACK properties for an accepted bind.
pub(crate) fn success_binding_v5(
    granted_expiry: u32,
    expiry_clamped: bool,
    max_awaiting_rel: u32,
    server_max_pkt: u32,
    assigned_client_id: Option<String>,
) -> super::SessionBindingV5 {
    super::SessionBindingV5 {
        granted_expiry,
        expiry_clamped,
        server_recv_max: advertised_receive_maximum(max_awaiting_rel),
        server_max_pkt,
        reason: String::new(),
        user_properties: Vec::new(),
        assigned_client_id,
    }
}

/// Build v5 CONNACK properties for a refused bind, trimming `user_properties`
/// then `reason` to fit `req.max_packet_size` (`[MQTT-3.2.2-19..20]`).
pub(crate) fn failure_binding_v5(
    req: &super::BindRequest,
    rc: u8,
    server_recv_max: u16,
    server_max_pkt: u32,
    alias_max: u16,
) -> super::SessionBindingV5 {
    let reason = super::v5_reason_string(rc)
        .unwrap_or("Connection refused")
        .to_string();
    let mut users: Vec<(String, String)> = Vec::new();
    if let Some(map) = req.user_properties.as_ref() {
        let mut pairs: Vec<(&String, &String)> = map.iter().collect();
        pairs.sort_by(|a, b| a.0.cmp(b.0));
        for (k, v) in pairs.into_iter().take(super::MAX_V5_BIND_USERS) {
            if k.len() > super::MAX_V5_BIND_STRING
                || v.len() > super::MAX_V5_BIND_STRING
                || k.is_empty()
            {
                continue;
            }
            users.push((k.clone(), v.clone()));
        }
    }
    let mut binding = super::SessionBindingV5 {
        granted_expiry: 0,
        expiry_clamped: false,
        server_recv_max,
        server_max_pkt,
        reason,
        user_properties: users,
        assigned_client_id: None,
    };
    trim_failure_binding_v5(rc, req.max_packet_size, alias_max, &mut binding);
    binding
}

/// Encode a live outbound PUBLISH, dropping an optional Topic Alias if adding
/// it would exceed the client's `Maximum Packet Size`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_live_publish_capped(
    session: &broker_session::Session,
    conn_id: u64,
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    alias: u16,
    sub_ids: &[u32],
    payload: &Bytes,
    v5: &PublishV5Props,
) -> Option<BrokerFrame> {
    encode_publish_out_full_with_props_and_sub_ids(
        conn_id, topic, packet_id, qos, retain, false, alias, sub_ids, payload, v5,
    )
    .and_then(|frame| {
        if alias != 0 && super::v5_encoded_packet_too_large(session, &frame) {
            encode_publish_out_full_with_props_and_sub_ids(
                conn_id, topic, packet_id, qos, retain, false, 0, sub_ids, payload, v5,
            )
        } else {
            Some(frame)
        }
    })
}

/// Read the outbound alias out of a `PublishOut` downlink frame.
pub(crate) fn decode_publish_out_alias(meta: &[u8]) -> Option<u16> {
    if meta.len() < 7 {
        return None;
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    let old_len = 2 + topic_len + 2 + 3;
    if meta.len() == old_len {
        return Some(0);
    }
    if meta.len() >= old_len + 2 {
        let base = 2 + topic_len;
        if meta.len() < base + 7 {
            return None;
        }
        return Some(u16::from_be_bytes([meta[base + 5], meta[base + 6]]));
    }
    None
}

/// Read the primary X1-03 subscription identifier out of a `PublishOut` downlink frame.
pub(crate) fn decode_publish_out_sub_id(meta: &[u8]) -> Option<u32> {
    if meta.len() < 7 {
        return None;
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    let old_len = 2 + topic_len + 2 + 3;
    if meta.len() == old_len || meta.len() == old_len + 2 {
        return Some(0);
    }
    if meta.len() >= old_len + 2 + 4 {
        let base = 2 + topic_len;
        let raw = u32::from_be_bytes([
            meta[base + 7],
            meta[base + 8],
            meta[base + 9],
            meta[base + 10],
        ]);
        if raw > broker_router::MAX_SUBSCRIPTION_ID {
            return Some(0);
        }
        return Some(raw);
    }
    None
}

/// Read the forwarded v5 properties out of a `PublishOut` downlink frame.
pub(crate) fn decode_publish_out_props(meta: &[u8]) -> Option<PublishV5Props> {
    if meta.len() < 7 {
        return None;
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    let old_len = 2 + topic_len + 2 + 3;
    if meta.len() == old_len || meta.len() == old_len + 2 || meta.len() == old_len + 2 + 4 {
        return Some(PublishV5Props::default());
    }
    if meta.len() < old_len + 2 + 4 + 1 + 1 + 2 {
        return None;
    }
    if meta.len() > old_len + 2 + 4 + MAX_PUBLISH_V5_SECTION_LEN {
        return None;
    }
    let base = 2 + topic_len;
    let format = meta[base + 11];
    if format != 0 && format != 1 {
        return None;
    }
    let presence = meta[base + 12];
    let (expiry, uc_start) = match presence {
        0 => (None, base + 13),
        1 => {
            if meta.len() < base + 19 {
                return None;
            }
            (
                Some(u32::from_be_bytes([
                    meta[base + 13],
                    meta[base + 14],
                    meta[base + 15],
                    meta[base + 16],
                ])),
                base + 17,
            )
        }
        _ => return None,
    };
    let user_count = u16::from_be_bytes([meta[uc_start], meta[uc_start + 1]]) as usize;
    if user_count > MAX_PUBLISH_V5_USERS {
        return None;
    }
    let mut cursor = uc_start + 2;
    let mut users = Vec::with_capacity(user_count);
    for _ in 0..user_count {
        if meta.len() < cursor + 2 {
            return None;
        }
        let k_len = u16::from_be_bytes([meta[cursor], meta[cursor + 1]]) as usize;
        if k_len == 0 || k_len > MAX_PUBLISH_V5_STRING || meta.len() < cursor + 2 + k_len + 2 {
            return None;
        }
        let key = meta[cursor + 2..cursor + 2 + k_len].to_vec();
        if std::str::from_utf8(&key).is_err() {
            return None;
        }
        cursor += 2 + k_len;
        if meta.len() < cursor + 2 {
            return None;
        }
        let v_len = u16::from_be_bytes([meta[cursor], meta[cursor + 1]]) as usize;
        if v_len > MAX_PUBLISH_V5_STRING || meta.len() < cursor + 2 + v_len {
            return None;
        }
        let value = meta[cursor + 2..cursor + 2 + v_len].to_vec();
        if std::str::from_utf8(&value).is_err() {
            return None;
        }
        users.push((key, value));
        cursor += 2 + v_len;
    }
    let mut content_type = None;
    let mut response_topic = None;
    let mut correlation_data = None;
    if cursor < meta.len() {
        if let Some(bytes) = decode_opt_bytes(meta, &mut cursor, MAX_PUBLISH_V5_STRING).ok()? {
            content_type = Some(std::str::from_utf8(bytes).ok()?.to_string());
        }
        if let Some(bytes) = decode_opt_bytes(meta, &mut cursor, MAX_PUBLISH_V5_STRING).ok()? {
            response_topic = Some(std::str::from_utf8(bytes).ok()?.to_string());
        }
        if let Some(bytes) = decode_opt_bytes(meta, &mut cursor, MAX_PUBLISH_V5_BINARY).ok()? {
            correlation_data = Some(bytes.to_vec());
        }
        if meta.len() < cursor + 2 {
            return None;
        }
        let extra_cnt = u16::from_be_bytes([meta[cursor], meta[cursor + 1]]) as usize;
        cursor += 2;
        if extra_cnt >= MAX_PUBLISH_V5_SUB_IDS || meta.len() < cursor + extra_cnt * 4 {
            return None;
        }
        cursor += extra_cnt * 4;
    }
    if cursor != meta.len() {
        return None;
    }
    Some(PublishV5Props::from_parts(
        format,
        expiry,
        content_type,
        response_topic,
        correlation_data,
        users,
    ))
}

/// Parse one v5 `PublishIn` trailing section using [`MAX_PUBLISH_V5_SECTION_LEN`].
#[cfg(test)]
pub(crate) fn decode_publish_v5_section(
    meta: &[u8],
    topic_len: usize,
) -> Result<PublishV5Props, V5PropsDecodeError> {
    decode_publish_v5_section_with_limit(meta, topic_len, MAX_PUBLISH_V5_SECTION_LEN)
}

/// Parse one v5 `PublishIn` trailing section (`Alias:16be | Format:8 |
/// Expiry:32be | UserCount:16be | pairs | [ContentType | ResponseTopic |
/// CorrelationData]`) after the fixed publish head, failing explicitly on
/// section overflow rather than silently stripping properties.
#[cfg(test)]
pub(crate) fn decode_publish_v5_section_with_limit(
    meta: &[u8],
    topic_len: usize,
    max_section_len: usize,
) -> Result<PublishV5Props, V5PropsDecodeError> {
    decode_publish_v5_section_inner(meta, topic_len, max_section_len).map(|(v5, _)| v5)
}

fn decode_publish_v5_section_inner(
    meta: &[u8],
    topic_len: usize,
    max_section_len: usize,
) -> Result<(PublishV5Props, bool), V5PropsDecodeError> {
    let old_len = 2 + topic_len + 2 + 3;
    if meta.len() < old_len + 2 + 1 + 4 + 2 {
        return Err(V5PropsDecodeError::Malformed);
    }
    if meta.len() > old_len + 2 + max_section_len {
        V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
        return Err(V5PropsDecodeError::Overflow);
    }
    let base = 2 + topic_len;
    let format_byte = meta[base + 7];
    if format_byte & !0x07 != 0 {
        return Err(V5PropsDecodeError::Malformed);
    }
    let format = format_byte & 0x01;
    let expiry_present = (format_byte & 0x02) != 0;
    let format_present = (format_byte & 0x04) != 0 || format != 0;
    let raw_expiry = u32::from_be_bytes([
        meta[base + 8],
        meta[base + 9],
        meta[base + 10],
        meta[base + 11],
    ]);
    let expiry = (expiry_present || raw_expiry != 0).then_some(raw_expiry);
    let user_count = u16::from_be_bytes([meta[base + 12], meta[base + 13]]) as usize;
    if user_count > MAX_PUBLISH_V5_USERS {
        V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
        return Err(V5PropsDecodeError::Overflow);
    }
    let mut cursor = base + 14;
    let mut users = Vec::with_capacity(user_count.min(meta.len().saturating_sub(cursor) / 4));
    for _ in 0..user_count {
        if meta.len() < cursor + 2 {
            return Err(V5PropsDecodeError::Malformed);
        }
        let k_len = u16::from_be_bytes([meta[cursor], meta[cursor + 1]]) as usize;
        if k_len == 0 {
            return Err(V5PropsDecodeError::Malformed);
        }
        if k_len > MAX_PUBLISH_V5_STRING {
            V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
            return Err(V5PropsDecodeError::Overflow);
        }
        if meta.len() < cursor + 2 + k_len + 2 {
            return Err(V5PropsDecodeError::Malformed);
        }
        let key = meta[cursor + 2..cursor + 2 + k_len].to_vec();
        if std::str::from_utf8(&key).is_err() {
            return Err(V5PropsDecodeError::Malformed);
        }
        cursor += 2 + k_len;
        let v_len = u16::from_be_bytes([meta[cursor], meta[cursor + 1]]) as usize;
        if v_len > MAX_PUBLISH_V5_STRING {
            V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
            return Err(V5PropsDecodeError::Overflow);
        }
        if meta.len() < cursor + 2 + v_len {
            return Err(V5PropsDecodeError::Malformed);
        }
        let value = meta[cursor + 2..cursor + 2 + v_len].to_vec();
        if std::str::from_utf8(&value).is_err() {
            return Err(V5PropsDecodeError::Malformed);
        }
        users.push((key, value));
        cursor += 2 + v_len;
    }
    let mut content_type = None;
    let mut response_topic = None;
    let mut correlation_data = None;
    if cursor < meta.len() {
        match decode_opt_bytes(meta, &mut cursor, MAX_PUBLISH_V5_STRING) {
            Ok(Some(bytes)) => {
                content_type = Some(
                    std::str::from_utf8(bytes)
                        .map_err(|_| V5PropsDecodeError::Malformed)?
                        .to_string(),
                );
            }
            Ok(None) => {}
            Err(OptBytesErr::OverBound) => {
                V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
                return Err(V5PropsDecodeError::Overflow);
            }
            Err(OptBytesErr::Truncated) => return Err(V5PropsDecodeError::Malformed),
        }
        match decode_opt_bytes(meta, &mut cursor, MAX_PUBLISH_V5_STRING) {
            Ok(Some(bytes)) => {
                let rt = std::str::from_utf8(bytes)
                    .map_err(|_| V5PropsDecodeError::Malformed)?
                    .to_string();
                if rt.contains(['+', '#']) {
                    return Err(V5PropsDecodeError::Malformed);
                }
                response_topic = Some(rt);
            }
            Ok(None) => {}
            Err(OptBytesErr::OverBound) => {
                V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
                return Err(V5PropsDecodeError::Overflow);
            }
            Err(OptBytesErr::Truncated) => return Err(V5PropsDecodeError::Malformed),
        }
        match decode_opt_bytes(meta, &mut cursor, MAX_PUBLISH_V5_BINARY) {
            Ok(Some(bytes)) => {
                correlation_data = Some(bytes.to_vec());
            }
            Ok(None) => {}
            Err(OptBytesErr::OverBound) => {
                V5_PROPS_OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed);
                return Err(V5PropsDecodeError::Overflow);
            }
            Err(OptBytesErr::Truncated) => return Err(V5PropsDecodeError::Malformed),
        }
    }
    if cursor != meta.len() {
        return Err(V5PropsDecodeError::Malformed);
    }
    Ok((
        PublishV5Props::from_parts(
            format,
            expiry,
            content_type,
            response_topic,
            correlation_data,
            users,
        ),
        format_present,
    ))
}

/// Decoded inbound `PublishIn` metadata head plus MQTT 5.0 properties
/// and whether Payload Format Indicator was explicitly present on the wire.
pub(crate) type DecodedPublishMeta = (String, u16, u8, bool, u16, bool, PublishV5Props, bool);

/// Decode `PublishIn` metadata using the default BrokerLink section limit.
pub(crate) fn decode_publish_meta(meta: &[u8]) -> Option<DecodedPublishMeta> {
    decode_publish_meta_with_limit(meta, MAX_PUBLISH_V5_SECTION_LEN).ok()
}

/// Decode `PublishIn` metadata with an explicit v5 property section limit,
/// distinguishing section overflow from malformed frames.
pub(crate) fn decode_publish_meta_with_limit(
    meta: &[u8],
    max_section_len: usize,
) -> Result<DecodedPublishMeta, V5PropsDecodeError> {
    if meta.len() < 2 + 2 + 3 {
        return Err(V5PropsDecodeError::Malformed);
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    let old_len = 2 + topic_len + 2 + 3;
    let new_len = old_len + 2;
    let (v5, format_present) = if meta.len() > new_len {
        decode_publish_v5_section_inner(meta, topic_len, max_section_len)?
    } else if meta.len() != old_len && meta.len() != new_len {
        return Err(V5PropsDecodeError::Malformed);
    } else {
        (PublishV5Props::default(), false)
    };
    if meta.len() < old_len {
        return Err(V5PropsDecodeError::Malformed);
    }
    let topic = if topic_len == 0 {
        String::new()
    } else {
        std::str::from_utf8(&meta[2..2 + topic_len])
            .map_err(|_| V5PropsDecodeError::Malformed)?
            .to_string()
    };
    let base = 2 + topic_len;
    let packet_id = u16::from_be_bytes([meta[base], meta[base + 1]]);
    let qos = meta[base + 2];
    let retain = meta[base + 3] != 0;
    let (raw_alias, raw_present) = if meta.len() >= new_len {
        let raw = [meta[base + 5], meta[base + 6]];
        (
            protocol_v5::decode_topic_alias(&raw).unwrap_or(protocol_v5::NO_TOPIC_ALIAS),
            true,
        )
    } else {
        (protocol_v5::NO_TOPIC_ALIAS, false)
    };
    let has_v5_section = meta.len() > new_len;
    let (alias, alias_present) = if raw_present
        && raw_alias == protocol_v5::NO_TOPIC_ALIAS
        && has_v5_section
        && topic_len != 0
    {
        (protocol_v5::NO_TOPIC_ALIAS, false)
    } else {
        (raw_alias, raw_present)
    };
    if topic_len == 0 && !alias_present {
        return Err(V5PropsDecodeError::Malformed);
    }
    Ok((
        topic,
        packet_id,
        qos,
        retain,
        alias,
        alias_present,
        v5,
        format_present,
    ))
}

/// Extract `(packet_id, qos)` from the fixed head of a `PublishIn` frame so an
/// overflow rejection can answer QoS 1/2 with an explicit reason code.
pub(crate) fn publish_meta_head(meta: &[u8]) -> Option<(u16, u8)> {
    if meta.len() < 7 {
        return None;
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    let base = 2 + topic_len;
    if meta.len() < base + 3 {
        return None;
    }
    let packet_id = u16::from_be_bytes([meta[base], meta[base + 1]]);
    let qos = meta[base + 2];
    Some((packet_id, qos))
}

/// Fast check: returns `true` only when a `PublishOut` frame carries an
/// extended MQTT 5.0 metadata tail past the 7-byte fixed head (`topic_len +
/// topic + packet_id + qos + retain + dup`).
#[inline]
pub(crate) fn publish_out_has_v5_props(frame: &BrokerFrame) -> bool {
    let meta = &frame.metadata;
    if meta.len() < 7 {
        return false;
    }
    let topic_len = usize::from(u16::from_be_bytes([meta[0], meta[1]]));
    meta.len() > 2 + topic_len + 5
}

/// Zero-allocation exact customer data-use bytes (`topic.len() + encoded MQTT
/// properties len + payload.len()`) for an outbound `PublishOut` frame (WT-04).
///
/// When `is_v5` is `false` (MQTT 3.1/3.1.1 subscriber) or the frame carries no
/// v5 property tail, this executes in O(1) with zero allocation and returns
/// `topic.len() + payload.len()`.
pub(crate) fn publish_out_data_bytes(frame: &BrokerFrame, is_v5: bool) -> u64 {
    let meta = &frame.metadata;
    if meta.len() < 7 {
        return frame.payload.len() as u64;
    }
    let topic_len = usize::from(u16::from_be_bytes([meta[0], meta[1]]));
    let head = 2 + topic_len + 5;
    if !is_v5 || meta.len() <= head {
        return (topic_len + frame.payload.len()) as u64;
    }
    let props_len = publish_out_v5_props_wire_len(&meta[head..]);
    (topic_len + props_len + frame.payload.len()) as u64
}

fn publish_out_v5_props_wire_len(mut rest: &[u8]) -> usize {
    let mut len = 0usize;
    if rest.len() < 2 {
        return len;
    }
    let alias = u16::from_be_bytes([rest[0], rest[1]]);
    if alias != 0 {
        len += 3;
    }
    rest = &rest[2..];
    if rest.len() < 4 {
        return len;
    }
    let first_sub_id = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
    if first_sub_id != 0 && first_sub_id <= broker_router::MAX_SUBSCRIPTION_ID {
        len += 1 + mqtt_varint_len(first_sub_id as usize);
    }
    rest = &rest[4..];
    if rest.len() < 2 {
        return len;
    }
    let payload_format = rest[0];
    if payload_format != 0 {
        len += 2;
    }
    let expiry_present = rest[1];
    match expiry_present {
        0 => rest = &rest[2..],
        1 => {
            if rest.len() < 6 {
                return len;
            }
            len += 5;
            rest = &rest[6..];
        }
        _ => return len,
    }
    if rest.len() < 2 {
        return len;
    }
    let user_count = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
    rest = &rest[2..];
    for _ in 0..user_count {
        if rest.len() < 2 {
            return len;
        }
        let k_len = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
        if rest.len() < 2 + k_len + 2 {
            return len;
        }
        rest = &rest[2 + k_len..];
        let v_len = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
        if rest.len() < 2 + v_len {
            return len;
        }
        rest = &rest[2 + v_len..];
        len += 1 + 2 + k_len + 2 + v_len;
    }
    if rest.is_empty() {
        return len;
    }
    // Optional content_type, response_topic, correlation_data
    for _ in 0..3 {
        if rest.is_empty() {
            return len;
        }
        let presence = rest[0];
        rest = &rest[1..];
        match presence {
            0 => {}
            1 => {
                if rest.len() < 2 {
                    return len;
                }
                let field_len = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
                rest = &rest[2..];
                if rest.len() < field_len {
                    return len;
                }
                rest = &rest[field_len..];
                len += 1 + 2 + field_len;
            }
            _ => return len,
        }
    }
    if rest.len() < 2 {
        return len;
    }
    let extra_cnt = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
    rest = &rest[2..];
    if extra_cnt >= MAX_PUBLISH_V5_SUB_IDS || rest.len() < extra_cnt * 4 {
        return len;
    }
    for _ in 0..extra_cnt {
        let id = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
        rest = &rest[4..];
        if id != 0 && id <= broker_router::MAX_SUBSCRIPTION_ID {
            len += 1 + mqtt_varint_len(id as usize);
        }
    }
    len
}

#[inline]
fn mqtt_varint_len(value: usize) -> usize {
    if value < 128 {
        1
    } else if value < 16_384 {
        2
    } else if value < 2_097_152 {
        3
    } else {
        4
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_publish_in_meta(
        topic: &str,
        users: &[(&[u8], &[u8])],
        content_type: Option<&[u8]>,
        response_topic: Option<&[u8]>,
        correlation_data: Option<&[u8]>,
    ) -> Vec<u8> {
        let mut meta = Vec::new();
        meta.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        meta.extend_from_slice(topic.as_bytes());
        meta.extend_from_slice(&1u16.to_be_bytes());
        meta.push(0);
        meta.push(0);
        meta.push(0);
        meta.extend_from_slice(&0u16.to_be_bytes());
        meta.push(0);
        meta.extend_from_slice(&0u32.to_be_bytes());
        meta.extend_from_slice(&(users.len() as u16).to_be_bytes());
        for (k, v) in users {
            meta.extend_from_slice(&(k.len() as u16).to_be_bytes());
            meta.extend_from_slice(k);
            meta.extend_from_slice(&(v.len() as u16).to_be_bytes());
            meta.extend_from_slice(v);
        }
        if content_type.is_some() || response_topic.is_some() || correlation_data.is_some() {
            push_opt_bytes(&mut meta, content_type);
            push_opt_bytes(&mut meta, response_topic);
            push_opt_bytes(&mut meta, correlation_data);
        }
        meta
    }

    #[test]
    fn inbound_large_props_preserved_and_overflow_rejected_explicitly() {
        let before = V5_PROPS_OVERFLOW_COUNT.load(Ordering::Relaxed);

        let big_val = vec![b'a'; 2048];
        let many_users: Vec<(&[u8], &[u8])> = (0..20)
            .map(|_| (b"k".as_slice(), big_val.as_slice()))
            .collect();
        let meta = build_publish_in_meta(
            "t",
            &many_users,
            Some(&big_val),
            Some(b"resp/topic"),
            Some(&big_val),
        );
        let decoded = decode_publish_v5_section(&meta, 1).expect("large props decode intact");
        assert_eq!(decoded.user_prop_count(), 20);
        assert_eq!(decoded.content_type().map(str::len), Some(2048));
        assert_eq!(decoded.response_topic(), Some("resp/topic"));
        assert_eq!(decoded.correlation_data().map(<[u8]>::len), Some(2048));

        assert_eq!(
            decode_publish_v5_section_with_limit(&meta, 1, 4096),
            Err(V5PropsDecodeError::Overflow)
        );

        let after = V5_PROPS_OVERFLOW_COUNT.load(Ordering::Relaxed);
        assert!(after > before);
    }

    #[test]
    fn outbound_large_props_preserved_and_invalid_props_rejected() {
        let before = V5_PROPS_OVERFLOW_COUNT.load(Ordering::Relaxed);
        let sub_ids: Vec<u32> = (1..=70).collect();
        let bounded = bounded_sub_ids(&sub_ids);
        assert_eq!(bounded.len(), MAX_PUBLISH_V5_SUB_IDS);

        let chunk = vec![b'x'; 2048];
        let v5 = PublishV5Props {
            format: 1,
            expiry: Some(0),
            users: (0..20)
                .map(|i| (format!("k{i}").into_bytes(), chunk.clone()))
                .collect(),
        };
        let frame = encode_publish_out_full_with_props_and_sub_ids(
            1,
            "t",
            0,
            0,
            false,
            false,
            0,
            &sub_ids,
            &Bytes::from_static(b"ok"),
            &v5,
        )
        .expect("large props frame encodes intact");
        assert_eq!(decode_publish_out_props(&frame.metadata), Some(v5));

        let invalid = PublishV5Props {
            format: 2,
            expiry: None,
            users: Vec::new(),
        };
        assert!(encode_publish_out_full_with_props_and_sub_ids(
            1,
            "t",
            0,
            0,
            false,
            false,
            0,
            &[],
            &Bytes::from_static(b"ok"),
            &invalid,
        )
        .is_none());

        let after = V5_PROPS_OVERFLOW_COUNT.load(Ordering::Relaxed);
        assert!(after > before);
    }

    #[test]
    fn to_pub_props_json_formats_all_fields_and_last_write_wins() {
        assert_eq!(PublishV5Props::default().to_pub_props_json(), None);

        let props = PublishV5Props::from_parts(
            1,
            Some(45),
            Some("application/json".to_string()),
            Some("reply/topic".to_string()),
            Some(b"corr-123".to_vec()),
            vec![
                (b"dup".to_vec(), b"first".to_vec()),
                (b"dup".to_vec(), b"second".to_vec()),
                (b"only".to_vec(), b"val".to_vec()),
            ],
        );
        let json = props.to_pub_props_json().expect("non-empty pub_props");
        assert_eq!(
            json,
            serde_json::json!({
                "Payload-Format-Indicator": 1,
                "Message-Expiry-Interval": 45,
                "Content-Type": "application/json",
                "Response-Topic": "reply/topic",
                "Correlation-Data": "corr-123",
                "User-Property": {
                    "dup": "second",
                    "only": "val",
                }
            })
        );

        let zero_format = PublishV5Props::from_parts(0, Some(0), None, None, None, Vec::new());
        assert_eq!(
            zero_format.to_pub_props_json(),
            Some(serde_json::json!({"Message-Expiry-Interval": 0}))
        );
    }
}
