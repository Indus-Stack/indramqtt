use broker_session::SessionManager;
use brokerlink::{BrokerFrame, OpCode};
use bytes::Bytes;

const V5_RC_PROTOCOL_ERROR: u8 = 0x82;

/// Decode the optional `new_expiry: u32` from `UnbindConnection` metadata
/// when a v5 DISCONNECT carried a non-zero Session Expiry Interval.
/// Layout: `IdLen:16be | ClientId | Reason:8 | new_expiry:32be`.
/// Returns `None` when no expiry is present.
pub(crate) fn decode_unbind_expiry(meta: &[u8]) -> Option<u32> {
    if meta.len() < 2 {
        return None;
    }
    let id_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    if meta.len() != 2 + id_len + 1 + 4 {
        return None;
    }
    Some(u32::from_be_bytes([
        meta[2 + id_len + 1],
        meta[2 + id_len + 2],
        meta[2 + id_len + 3],
        meta[2 + id_len + 4],
    ]))
}

/// Apply an optional `new_expiry` from `UnbindConnection` metadata to the
/// owning session, clamped to the configured session-expiry cap.
pub(crate) fn apply_unbind_expiry(frame: &BrokerFrame, client_id: &str, sessions: &SessionManager) {
    let Some(new_expiry) = decode_unbind_expiry(&frame.metadata) else {
        return;
    };
    let conn_id = frame.header.conn_id;
    let session = match sessions.key_for_conn(conn_id) {
        Some(key) => sessions.get_in_tenant(&key.tenant, &key.client_id),
        None => sessions.get(client_id),
    };
    if let Some(session) = session {
        if *session.conn_id.read() == Some(conn_id) {
            session.set_session_expiry(sessions.cap_session_expiry(new_expiry));
        }
    }
}

/// Build a `ConnClose` frame with MQTT 5.0 Protocol Error (`0x82`).
pub(crate) fn protocol_error_close(frame: &BrokerFrame) -> Option<BrokerFrame> {
    // MQTT 3.1.1: QoS outside 0..=2 closes the connection with no SUBACK.
    BrokerFrame::new(
        OpCode::ConnClose,
        frame.header.conn_id,
        frame.header.sequence_no,
        Bytes::from(vec![V5_RC_PROTOCOL_ERROR]),
        Bytes::new(),
    )
    .ok()
}

/// Build a `PubCompOut` reply with MQTT 5.0 Packet Identifier Not Found (`0x92`).
pub(crate) fn pubcomp_not_found(
    frame: &BrokerFrame,
    packet_id: u16,
) -> (Option<BrokerFrame>, Vec<(u64, BrokerFrame)>) {
    if packet_id == 0 {
        return (None, Vec::new());
    }
    let mut meta = Vec::with_capacity(3);
    meta.extend_from_slice(&packet_id.to_be_bytes());
    meta.push(0x92);
    let reply = BrokerFrame::new(
        OpCode::PubCompOut,
        frame.header.conn_id,
        frame.header.sequence_no,
        Bytes::from(meta),
        Bytes::new(),
    )
    .ok();
    (reply, Vec::new())
}

/// Decode `UnbindMeta` into `client_id`.
pub(crate) fn decode_unbind_meta(meta: &[u8]) -> Option<String> {
    decode_unbind_meta_full(meta).map(|(client_id, _)| client_id)
}

/// Decode `UnbindMeta` into `(client_id, v5_reason)`. Layout
/// `IdLen:16be | ClientId` (version-4, bytes unchanged) optionally
/// followed by one v5 DISCONNECT reason byte (`Reason:8`) and optional
/// `new_expiry:32be`.
pub(crate) fn decode_unbind_meta_full(meta: &[u8]) -> Option<(String, Option<u8>)> {
    if meta.len() < 2 {
        return None;
    }
    let id_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    if meta.len() != 2 + id_len && meta.len() != 2 + id_len + 1 && meta.len() != 2 + id_len + 1 + 4
    {
        return None;
    }
    let client_id = std::str::from_utf8(&meta[2..2 + id_len]).ok()?.to_string();
    let reason = if meta.len() > 2 + id_len {
        Some(meta[2 + id_len])
    } else {
        None
    };
    Some((client_id, reason))
}

/// Decode the v5 DISCONNECT reason out of an unbind frame, if present.
pub(crate) fn decode_unbind_reason(meta: &[u8]) -> Option<u8> {
    decode_unbind_meta_full(meta).and_then(|(_, reason)| reason)
}
