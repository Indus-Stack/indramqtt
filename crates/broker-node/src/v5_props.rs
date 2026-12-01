//! MQTT 5.0 publish properties encoding/decoding for the outbound (kernel->edge) path.
//!
//! This module handles the X1-03 forwarded v5 properties section that is appended
//! to `PublishOut` downlink frames. The format is:
//! `Format:8 | ExpiryPresence:8 | Expiry?:32be | UserCount:16be | pairs`.

use crate::protocol_v5;
use brokerlink::BrokerFrame;
use bytes::Bytes;

/// Largest v5 publish user-properties section accepted on the
/// BrokerLink publish path (X1-03, bytes). Reason: one publish section
/// must leave room for the topic, ids and alias inside the 65535-byte
/// BrokerLink meta cap; 4 KiB covers realistic inbound properties while
/// failing oversized blocks closed instead of routing half a publish.
pub(crate) const MAX_PUBLISH_V5_SECTION_LEN: usize = 4096;
/// At most 16 pairs (mirrors the edge `MAX_V5_USER_PROPS` bound).
pub(crate) const MAX_PUBLISH_V5_USERS: usize = 16;
/// Max length of a single user property key or value string.
pub(crate) const MAX_PUBLISH_V5_STRING: usize = 1024;

/// X1-03 outbound v5 publish properties forwarded to subscribers.
/// `format` is the payload-format indicator (0|1), `expiry` the
/// message-expiry interval (seconds, carried without enforcement: the
/// task scope is decode-and-forward), and `users` the bounded
/// user-property pairs.
/// Reason: the specification requires decode/forward of these
/// properties; they ride the `PublishOut` meta trailing section so a
/// version-5 subscriber observes what the publisher sent, while
/// version-4 deliveries omit them (bytes identical).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PublishV5Props {
    pub(crate) format: u8,
    pub(crate) expiry: Option<u32>,
    pub(crate) users: Vec<(Vec<u8>, Vec<u8>)>,
}

impl PublishV5Props {
    fn is_empty(&self) -> bool {
        self.format == 0 && self.expiry.is_none() && self.users.is_empty()
    }
}

/// Encode one `PublishOut` frame with its X1-03 subscription identifier
/// plus the forwarded v5 properties (payload format, message expiry,
/// user properties). Empty properties encode exactly like
/// [`encode_publish_out_full`] (bytes identical); non-empty properties
/// append `Format:8 | ExpiryPresence:8 | Expiry?:32be | UserCount:16be | pairs`
/// after the `SubId:32be` trailer. The edge omits the whole section toward
/// version-4 sockets so 3.1.1 bytes stay identical, and version-5
/// sockets observe what the publisher sent. User pairs are bounded by
/// [`MAX_PUBLISH_V5_USERS`] / [`MAX_PUBLISH_V5_STRING`] (fail closed:
/// over-bound properties fall back to no properties, never half a
/// section).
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
    if v5.is_empty() {
        if sub_id == 0 || sub_id > broker_router::MAX_SUBSCRIPTION_ID {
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
        meta.extend_from_slice(&sub_id.to_be_bytes());
        let frame = BrokerFrame::new(
            super::OpCode::PublishOut,
            conn_id,
            0,
            Bytes::from(meta),
            payload.clone(),
        )
        .ok()?;
        debug_assert_eq!(decode_publish_out_alias(&frame.metadata), Some(alias));
        debug_assert_eq!(decode_publish_out_sub_id(&frame.metadata), Some(sub_id));
        debug_assert_eq!(
            decode_publish_out_props(&frame.metadata),
            Some(PublishV5Props::default())
        );
        return Some(frame);
    }
    if v5.format != 0 && v5.format != 1 {
        return encode_publish_out_full(
            conn_id, topic, packet_id, qos, retain, dup, alias, sub_id, payload,
        );
    }
    if v5.users.len() > MAX_PUBLISH_V5_USERS {
        return encode_publish_out_full(
            conn_id, topic, packet_id, qos, retain, dup, alias, sub_id, payload,
        );
    }
    for (k, val) in &v5.users {
        if k.is_empty() || k.len() > MAX_PUBLISH_V5_STRING || val.len() > MAX_PUBLISH_V5_STRING {
            return encode_publish_out_full(
                conn_id, topic, packet_id, qos, retain, dup, alias, sub_id, payload,
            );
        }
        if std::str::from_utf8(k).is_err() || std::str::from_utf8(val).is_err() {
            return encode_publish_out_full(
                conn_id, topic, packet_id, qos, retain, dup, alias, sub_id, payload,
            );
        }
    }
    let mut meta =
        Vec::with_capacity(2 + topic.len() + 2 + 3 + 2 + 4 + 1 + 1 + 4 + 2 + v5.users.len() * 8);
    meta.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    meta.extend_from_slice(topic.as_bytes());
    meta.extend_from_slice(&packet_id.to_be_bytes());
    meta.push(qos);
    meta.push(u8::from(retain));
    meta.push(u8::from(dup));
    meta.extend_from_slice(&protocol_v5::encode_topic_alias(alias));
    let stored_sub = if sub_id == 0 || sub_id > broker_router::MAX_SUBSCRIPTION_ID {
        0u32
    } else {
        sub_id
    };
    meta.extend_from_slice(&stored_sub.to_be_bytes());
    meta.push(v5.format);
    match v5.expiry {
        Some(e) => {
            meta.push(1u8);
            meta.extend_from_slice(&e.to_be_bytes());
        }
        None => {
            meta.push(0u8);
        }
    }
    meta.extend_from_slice(&(v5.users.len() as u16).to_be_bytes());
    for (k, val) in &v5.users {
        meta.extend_from_slice(&(k.len() as u16).to_be_bytes());
        meta.extend_from_slice(k);
        meta.extend_from_slice(&(val.len() as u16).to_be_bytes());
        meta.extend_from_slice(val);
    }
    let frame = BrokerFrame::new(
        super::OpCode::PublishOut,
        conn_id,
        0,
        Bytes::from(meta),
        payload.clone(),
    )
    .ok()?;
    debug_assert_eq!(decode_publish_out_alias(&frame.metadata), Some(alias));
    debug_assert_eq!(decode_publish_out_sub_id(&frame.metadata), Some(stored_sub));
    debug_assert_eq!(decode_publish_out_props(&frame.metadata), Some(v5.clone()));
    Some(frame)
}

/// Encode one `PublishOut` frame without v5 properties (fallback for
/// empty or invalid properties).
#[allow(clippy::too_many_arguments)]
fn encode_publish_out_full(
    conn_id: u64,
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    dup: bool,
    alias: u16,
    sub_id: u32,
    payload: &Bytes,
) -> Option<BrokerFrame> {
    let empty = PublishV5Props::default();
    encode_publish_out_full_with_props(
        conn_id, topic, packet_id, qos, retain, dup, alias, sub_id, payload, &empty,
    )
}

/// Read the outbound alias out of a `PublishOut` downlink frame.
/// Pre-alias frames (old length) read as alias 0. Read by the edge on
/// delivery, verified by the kernel write path (`encode_publish_out_with_dup`
/// round-trips it back here), and by the B4-05 tests. X1-03 frames carry
/// a trailing subscription identifier (`old_len + 2 + 4`) and read the
/// same alias bytes; X1-03 forwarded-property frames carry a further
/// v5 section and read the same alias bytes.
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
        if meta.len() < old_len + 2 {
            return None;
        }
        let base = 2 + topic_len;
        if meta.len() < base + 7 {
            return None;
        }
        return Some(u16::from_be_bytes([meta[base + 5], meta[base + 6]]));
    }
    None
}

/// Read the X1-03 subscription identifier out of a `PublishOut`
/// downlink frame. Pre-alias and alias-only frames read as 0 (absent,
/// so version-4 sockets observe no property). Over-maximum values read
/// as 0 (fail closed, never a stored invalid identifier). Forwarded
/// v5-property frames read the same trailer bytes.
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

/// Read the X1-03 forwarded v5 properties out of a `PublishOut`
/// downlink frame. Pre-alias, alias-only and alias-plus-sub-id frames
/// read as the default (no properties). Forwarded frames carry
/// `Format:8 | ExpiryPresence:8 | Expiry?:32be | UserCount:16be | pairs' after the
/// `SubId:32be` trailer; truncation or over-bound values fail the
/// frame (`None`).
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
    if cursor != meta.len() {
        return None;
    }
    Some(PublishV5Props {
        format,
        expiry,
        users,
    })
}
