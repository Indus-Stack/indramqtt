//! CoAP (RFC 7252) Protocol Gateway for IndraMQTT.
//!
//! Provides zero-copy CoAP frame parsing, serialization, and translation between
//! CoAP publish/subscribe requests and internal MQTT topics.

use broker_protocol::{Topic, TopicFilter};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use thiserror::Error;
use tokio::net::UdpSocket;

#[derive(Error, Debug, PartialEq, Eq)]
pub enum CoapError {
    #[error("CoAP packet too short (less than 4-byte header)")]
    PacketTooShort,
    #[error("Unsupported CoAP version: {0}")]
    UnsupportedVersion(u8),
    #[error("Invalid token length: {0} (max is 8)")]
    InvalidTokenLength(u8),
    #[error("Malformed CoAP option delta or length")]
    MalformedOption,
    #[error("Malformed payload marker (expected 0xFF)")]
    MalformedPayloadMarker,
    #[error("Invalid path or topic: {0}")]
    InvalidTopic(String),
    #[error("Empty message with data after message ID")]
    EmptyMessageWithData,
    #[error("Reserved CoAP code class: {0}")]
    ReservedCodeClass(u8),
    #[error("Bad option: type={message_type:?} code={code:?} mid={message_id} token={token:02x?}")]
    BadOption {
        message_type: CoapType,
        code: CoapCode,
        message_id: u16,
        token: Bytes,
    },
}

/// CoAP message type (2 bits)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoapType {
    Confirmable = 0,
    NonConfirmable = 1,
    Acknowledgement = 2,
    Reset = 3,
}

impl CoapType {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            0 => Some(Self::Confirmable),
            1 => Some(Self::NonConfirmable),
            2 => Some(Self::Acknowledgement),
            3 => Some(Self::Reset),
            _ => None,
        }
    }
}

/// CoAP message code (Class.Detail in single u8: class << 5 | detail)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoapCode(pub u8);

impl CoapCode {
    pub const EMPTY: Self = Self(0);
    pub const GET: Self = Self(1);
    pub const POST: Self = Self(2);
    pub const PUT: Self = Self(3);
    pub const DELETE: Self = Self(4);

    // 2.xx Success
    pub const CREATED: Self = Self((2 << 5) | 1); // 65
    pub const DELETED: Self = Self((2 << 5) | 2); // 66
    pub const VALID: Self = Self((2 << 5) | 3); // 67
    pub const CHANGED: Self = Self((2 << 5) | 4); // 68
    pub const CONTENT: Self = Self((2 << 5) | 5); // 69

    // 4.xx Client Error
    pub const BAD_REQUEST: Self = Self(4 << 5); // 128
    pub const UNAUTHORIZED: Self = Self((4 << 5) | 1); // 129
    pub const BAD_OPTION: Self = Self((4 << 5) | 2); // 130
    pub const NOT_FOUND: Self = Self((4 << 5) | 4); // 132
    pub const METHOD_NOT_ALLOWED: Self = Self((4 << 5) | 5); // 133

    // 5.xx Server Error
    pub const INTERNAL_SERVER_ERROR: Self = Self(5 << 5); // 160
    pub const SERVICE_UNAVAILABLE: Self = Self((5 << 5) | 3); // 163

    pub fn class(&self) -> u8 {
        self.0 >> 5
    }

    pub fn detail(&self) -> u8 {
        self.0 & 0x1F
    }

    pub fn is_request(&self) -> bool {
        self.class() == 0 && self.detail() > 0
    }

    pub fn is_response(&self) -> bool {
        self.class() >= 2
    }
}

/// CoAP Option numbers
pub mod option_number {
    pub const IF_MATCH: u16 = 1;
    pub const OBSERVE: u16 = 6;
    pub const URI_PORT: u16 = 7;
    pub const URI_PATH: u16 = 11;
    pub const CONTENT_FORMAT: u16 = 12;
    pub const MAX_AGE: u16 = 14;
    pub const URI_QUERY: u16 = 15;
    pub const URI_HOST: u16 = 3;
    pub const IF_NONE_MATCH: u16 = 5;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoapOption {
    pub number: u16,
    pub value: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoapMessage {
    pub message_type: CoapType,
    pub code: CoapCode,
    pub message_id: u16,
    pub token: Bytes,
    pub options: Vec<CoapOption>,
    pub payload: Bytes,
}

/// Whether an option number may occur more than once in one CoAP message.
///
/// RFC 7252 marks If-Match (1), Uri-Path (11) and Uri-Query (15) as
/// repeatable; every other critical (odd) option number must be unique.
const fn is_repeatable_option(number: u16) -> bool {
    number == option_number::IF_MATCH
        || number == option_number::URI_PATH
        || number == option_number::URI_QUERY
}

impl CoapMessage {
    /// Decode a raw CoAP UDP datagram.
    pub fn decode(mut src: &[u8]) -> Result<Self, CoapError> {
        if src.len() < 4 {
            return Err(CoapError::PacketTooShort);
        }

        let first = src.get_u8();
        let ver = (first >> 6) & 0x03;
        if ver != 1 {
            return Err(CoapError::UnsupportedVersion(ver));
        }

        let type_raw = (first >> 4) & 0x03;
        let message_type =
            CoapType::from_u8(type_raw).ok_or(CoapError::UnsupportedVersion(type_raw))?;
        let token_len = (first & 0x0F) as usize;
        if token_len > 8 {
            return Err(CoapError::InvalidTokenLength(token_len as u8));
        }

        let code = CoapCode(src.get_u8());
        let message_id = src.get_u16();

        if code.class() == 1 || code.class() == 6 || code.class() == 7 {
            return Err(CoapError::ReservedCodeClass(code.class()));
        }

        if code == CoapCode::EMPTY && !src.is_empty() {
            return Err(CoapError::EmptyMessageWithData);
        }

        if src.len() < token_len {
            return Err(CoapError::PacketTooShort);
        }
        let token = Bytes::copy_from_slice(&src[..token_len]);
        src.advance(token_len);

        let mut options = Vec::new();
        let mut current_option_num = 0u16;
        let mut seen_critical: std::collections::HashSet<u16> = std::collections::HashSet::new();

        while !src.is_empty() {
            if src[0] == 0xFF {
                // Payload marker: must be followed by at least one payload byte.
                src.advance(1);
                if src.is_empty() {
                    return Err(CoapError::MalformedPayloadMarker);
                }
                break;
            }

            let opt_header = src.get_u8();
            let mut delta = ((opt_header >> 4) & 0x0F) as u16;
            let mut length = (opt_header & 0x0F) as usize;

            if delta == 13 {
                if src.is_empty() {
                    return Err(CoapError::MalformedOption);
                }
                delta = src.get_u8() as u16 + 13;
            } else if delta == 14 {
                if src.len() < 2 {
                    return Err(CoapError::MalformedOption);
                }
                delta = src
                    .get_u16()
                    .checked_add(269)
                    .ok_or(CoapError::MalformedOption)?;
            } else if delta == 15 {
                return Err(CoapError::MalformedOption);
            }

            if length == 13 {
                if src.is_empty() {
                    return Err(CoapError::MalformedOption);
                }
                length = src.get_u8() as usize + 13;
            } else if length == 14 {
                if src.len() < 2 {
                    return Err(CoapError::MalformedOption);
                }
                length = src.get_u16() as usize + 269;
            } else if length == 15 {
                return Err(CoapError::MalformedOption);
            }

            if src.len() < length {
                return Err(CoapError::MalformedOption);
            }

            current_option_num = current_option_num
                .checked_add(delta)
                .ok_or(CoapError::MalformedOption)?;

            let val = Bytes::copy_from_slice(&src[..length]);
            src.advance(length);

            options.push(CoapOption {
                number: current_option_num,
                value: val,
            });
        }

        // Semantic option checks run after full wire-format parsing so wire errors
        // take precedence over 4.02 Bad Option.
        for opt in &options {
            let is_critical = (opt.number & 0x01) == 1;
            if is_critical && !is_repeatable_option(opt.number) && !seen_critical.insert(opt.number)
            {
                return Err(CoapError::BadOption {
                    message_type,
                    code,
                    message_id,
                    token,
                });
            }
            if opt.number == option_number::IF_NONE_MATCH && !opt.value.is_empty() {
                return Err(CoapError::BadOption {
                    message_type,
                    code,
                    message_id,
                    token,
                });
            }
        }

        let payload = Bytes::copy_from_slice(src);

        Ok(Self {
            message_type,
            code,
            message_id,
            token,
            options,
            payload,
        })
    }

    /// Encode the message into a CoAP datagram bytes buffer.
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(64 + self.payload.len());

        let token_len = self.token.len().min(8) as u8;
        let first = (1 << 6) | ((self.message_type as u8) << 4) | token_len;
        buf.put_u8(first);
        buf.put_u8(self.code.0);
        buf.put_u16(self.message_id);

        if token_len > 0 {
            buf.put_slice(&self.token[..token_len as usize]);
        }

        // Options must be sorted by option number
        let mut sorted_opts = self.options.clone();
        sorted_opts.sort_by_key(|o| o.number);

        let mut prev_num = 0u16;
        for opt in sorted_opts {
            let delta = opt.number.saturating_sub(prev_num);
            prev_num = opt.number;
            let len = opt.value.len();

            let (d_nibble, d_ext) = if delta < 13 {
                (delta as u8, None)
            } else if delta < 269 {
                (13, Some(delta - 13))
            } else {
                (14, Some(delta - 269))
            };

            let (l_nibble, l_ext) = if len < 13 {
                (len as u8, None)
            } else if len < 269 {
                (13, Some((len - 13) as u16))
            } else {
                (14, Some((len - 269) as u16))
            };

            buf.put_u8((d_nibble << 4) | l_nibble);

            if d_nibble == 13 {
                // INVARIANT: d_nibble of 13 guarantees d_ext is Some.
                #[allow(clippy::unwrap_used)]
                buf.put_u8(d_ext.unwrap() as u8);
            } else if d_nibble == 14 {
                // INVARIANT: d_nibble of 14 guarantees d_ext is Some.
                #[allow(clippy::unwrap_used)]
                buf.put_u16(d_ext.unwrap());
            }

            if l_nibble == 13 {
                // INVARIANT: l_nibble of 13 guarantees l_ext is Some.
                #[allow(clippy::unwrap_used)]
                buf.put_u8(l_ext.unwrap() as u8);
            } else if l_nibble == 14 {
                // INVARIANT: l_nibble of 14 guarantees l_ext is Some.
                #[allow(clippy::unwrap_used)]
                buf.put_u16(l_ext.unwrap());
            }

            buf.put_slice(&opt.value);
        }

        if !self.payload.is_empty() {
            buf.put_u8(0xFF); // Payload marker
            buf.put_slice(&self.payload);
        }

        buf.freeze()
    }

    /// Extract URI path by concatenating all Uri-Path options.
    pub fn uri_path(&self) -> String {
        let segments: Vec<&str> = self
            .options
            .iter()
            .filter(|o| o.number == option_number::URI_PATH)
            .filter_map(|o| std::str::from_utf8(&o.value).ok())
            .collect();
        segments.join("/")
    }

    /// Extract URI query parameters from all Uri-Query options.
    ///
    /// Parses key-value pairs from all option 15 entries, splitting on `&`
    /// and `=`. Bounded by the incoming options list.
    pub fn query_params(&self) -> HashMap<String, String> {
        let mut params = HashMap::new();
        for opt in self
            .options
            .iter()
            .filter(|o| o.number == option_number::URI_QUERY)
        {
            if let Ok(query_str) = std::str::from_utf8(&opt.value) {
                for pair in query_str.split('&') {
                    if let Some((k, v)) = pair.split_once('=') {
                        params.insert(k.to_string(), v.to_string());
                    } else if !pair.is_empty() {
                        params.insert(pair.to_string(), String::new());
                    }
                }
            }
        }
        params
    }

    /// Retrieve a single query parameter value by key without full map allocation.
    pub fn query_param(&self, key: &str) -> Option<&str> {
        for opt in self
            .options
            .iter()
            .filter(|o| o.number == option_number::URI_QUERY)
        {
            if let Ok(query_str) = std::str::from_utf8(&opt.value) {
                for pair in query_str.split('&') {
                    if let Some((k, v)) = pair.split_once('=') {
                        if k == key {
                            return Some(v);
                        }
                    } else if pair == key {
                        return Some("");
                    }
                }
            }
        }
        None
    }

    /// Whether this request targets the connection endpoint `/mqtt/connection`.
    pub fn is_connection_path(&self) -> bool {
        self.uri_path() == "mqtt/connection"
    }

    /// Create an Acknowledgement (ACK) response with given code and payload.
    pub fn make_ack(&self, code: CoapCode, payload: Bytes) -> Self {
        Self {
            message_type: CoapType::Acknowledgement,
            code,
            message_id: self.message_id,
            token: self.token.clone(),
            options: Vec::new(),
            payload,
        }
    }

    /// Create a Reset (RST) message with the given message ID.
    pub fn reset(message_id: u16) -> Self {
        Self {
            message_type: CoapType::Reset,
            code: CoapCode::EMPTY,
            message_id,
            token: Bytes::new(),
            options: Vec::new(),
            payload: Bytes::new(),
        }
    }

    /// Create a reply message matching the request type.
    /// For Confirmable requests, returns Acknowledgement.
    /// For NonConfirmable requests, returns NonConfirmable.
    /// For other types, returns None.
    pub fn make_reply(&self, code: CoapCode, payload: Bytes) -> Option<Self> {
        let message_type = match self.message_type {
            CoapType::Confirmable => CoapType::Acknowledgement,
            CoapType::NonConfirmable => CoapType::NonConfirmable,
            _ => return None,
        };
        Some(Self {
            message_type,
            code,
            message_id: self.message_id,
            token: self.token.clone(),
            options: Vec::new(),
            payload,
        })
    }

    /// Try to encode the message, returning an error if token length exceeds 8.
    pub fn try_encode(&self) -> Result<Bytes, CoapError> {
        if self.token.len() > 8 {
            return Err(CoapError::InvalidTokenLength(
                u8::try_from(self.token.len()).unwrap_or(u8::MAX),
            ));
        }
        Ok(self.encode())
    }
}

/// CoAP PubSub Translation Engine:
/// Translates CoAP URI path requests (`/ps/<topic>`) into MQTT publish/read actions.
///
/// The handler is stateless with respect to message payloads: retained
/// reads and writes live in the kernel (`broker-storage` retained store)
/// and fan-out goes through the kernel router, so every CoAP publish
/// reaches ordinary MQTT subscribers. This handler only validates the
/// `/ps/<topic>` mapping and tracks CoAP observe registrations (bounded
/// below). The previous in-crate `retained_messages` map has been
/// deleted; a GET served without the kernel always answers NOT FOUND and
/// the kernel replaces it with CONTENT when retained state exists.
pub struct CoapGatewayHandler {
    observers: parking_lot::RwLock<HashMap<String, Vec<CoapObserver>>>,
    wildcard_lock: parking_lot::RwLock<WildcardState>,
    total_observers: std::sync::atomic::AtomicUsize,
    observe_seq: std::sync::atomic::AtomicU32,
    has_wildcards: std::sync::atomic::AtomicBool,
    notify_mid: std::sync::atomic::AtomicU16,
    next_reg_id: std::sync::atomic::AtomicU64,
    notify_index: parking_lot::Mutex<NotifyIndex>,
}

/// One CoAP observer waiting for notifications on a topic.
///
/// Bounded by [`MAX_OBSERVERS_PER_TOPIC`] per topic and
/// [`MAX_OBSERVED_TOPICS`] topics: both caps are checked on registration,
/// so the table cannot grow without bound on the message path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoapObserver {
    pub peer: SocketAddr,
    pub token: Bytes,
    /// Connection-mode session (`clientid`, `token`) of the registration,
    /// when it had one. The kernel rechecks it before each notification
    /// (PR #124 review, finding 6).
    pub session: Option<(String, String)>,
    /// Gateway authentication policy generation at registration.
    pub generation: u64,
}

/// Secondary state guarded by its own `RwLock`, always acquired after
/// `observers`. Holds wildcard observer buckets and registration IDs.
#[derive(Debug, Default, Clone)]
pub struct WildcardState {
    pub wildcard_observers: Vec<(String, TopicFilter, Vec<CoapObserver>)>,
    pub reg_ids: HashMap<String, Vec<(SocketAddr, Bytes, u64)>>,
}

/// Notification correlation reference for Reset handling.
#[derive(Debug, Clone)]
pub struct NotifyRef {
    pub filter_key: String,
    pub token: Bytes,
    pub reg_id: u64,
}

/// Bounded notification index: FIFO queue with eviction at capacity.
#[derive(Debug, Default)]
pub struct NotifyIndex {
    map: HashMap<(SocketAddr, u16), (NotifyRef, u64)>,
    queue: VecDeque<(SocketAddr, u16, u64)>,
    next_entry_id: u64,
}

impl NotifyIndex {
    fn record(&mut self, peer: SocketAddr, message_id: u16, ref_: NotifyRef) {
        while self.queue.len() >= MAX_NOTIFY_INDEX {
            if let Some((old_peer, old_mid, old_id)) = self.queue.pop_front() {
                if self
                    .map
                    .get(&(old_peer, old_mid))
                    .is_some_and(|(_, id)| *id == old_id)
                {
                    self.map.remove(&(old_peer, old_mid));
                }
            }
        }
        self.next_entry_id = self.next_entry_id.wrapping_add(1);
        let entry_id = self.next_entry_id;
        self.map.insert((peer, message_id), (ref_, entry_id));
        self.queue.push_back((peer, message_id, entry_id));
    }

    fn take(&mut self, peer: &SocketAddr, message_id: u16) -> Option<NotifyRef> {
        self.map.remove(&(*peer, message_id)).map(|(r, _)| r)
    }
}

/// Maximum observers kept per observed topic.
///
/// 32 observers cover constrained-device fan-out while keeping per-publish
/// notify work to at most 32 small UDP datagrams, spawned off the hot
/// path by the kernel.
pub const MAX_OBSERVERS_PER_TOPIC: usize = 32;

/// Maximum distinct topics with at least one observer.
///
/// 2048 topics bound the table to at most
/// `2048 * 32` observer entries (each under 100 bytes), well within the
/// 12 GB test-host budget and never on the fan-out fast path.
pub const MAX_OBSERVED_TOPICS: usize = 2048;

/// Maximum total observer entries across all topics.
///
/// Bounded to 65536 entries (MAX_OBSERVED_TOPICS * MAX_OBSERVERS_PER_TOPIC)
/// to prevent unbounded memory growth on the message path.
pub const MAX_COAP_OBSERVERS: usize = 65536;

/// Maximum notify index entries for FIFO eviction.
pub const MAX_NOTIFY_INDEX: usize = 65536;

/// CoAP publish options parsed from request options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoapPublishOptions {
    pub qos: crate::QoS,
    pub retain: bool,
    pub message_expiry_secs: Option<u32>,
}

impl Default for CoapPublishOptions {
    fn default() -> Self {
        Self {
            qos: crate::QoS::AtMostOnce,
            retain: true,
            message_expiry_secs: None,
        }
    }
}

/// Observe action parsed from a CoAP GET request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObserveAction {
    None,
    Register,
    Deregister,
}

/// Parse publish options (`retain`, `qos`, `expiry`) from `Uri-Query` options.
///
/// Rejects non-UTF-8 `Uri-Query`, duplicate `retain`/`qos`/`expiry` keys,
/// bare `retain`/`qos`/`expiry` keys without `=`, and invalid values.
/// Unknown query keys and authentication keys are ignored.
pub fn parse_publish_options(req: &CoapMessage) -> Result<CoapPublishOptions, CoapError> {
    let mut opts = CoapPublishOptions::default();
    let mut seen_retain = false;
    let mut seen_qos = false;
    let mut seen_expiry = false;

    for o in &req.options {
        if o.number != option_number::URI_QUERY {
            continue;
        }
        let query_str = std::str::from_utf8(&o.value)
            .map_err(|_| CoapError::InvalidTopic("Invalid UTF-8 in Uri-Query".to_string()))?;
        for pair in query_str.split('&') {
            if pair.is_empty() {
                continue;
            }
            if let Some((k, v)) = pair.split_once('=') {
                match k {
                    "retain" => {
                        if seen_retain {
                            return Err(CoapError::InvalidTopic(
                                "Duplicate retain query parameter".to_string(),
                            ));
                        }
                        seen_retain = true;
                        opts.retain = match v {
                            "true" | "1" => true,
                            "false" | "0" => false,
                            _ => {
                                return Err(CoapError::InvalidTopic(
                                    "Invalid retain query parameter".to_string(),
                                ))
                            }
                        };
                    }
                    "qos" => {
                        if seen_qos {
                            return Err(CoapError::InvalidTopic(
                                "Duplicate qos query parameter".to_string(),
                            ));
                        }
                        seen_qos = true;
                        opts.qos = match v {
                            "0" => crate::QoS::AtMostOnce,
                            "1" => crate::QoS::AtLeastOnce,
                            "2" => crate::QoS::ExactlyOnce,
                            _ => {
                                return Err(CoapError::InvalidTopic(
                                    "Invalid qos query parameter".to_string(),
                                ))
                            }
                        };
                    }
                    "expiry" => {
                        if seen_expiry {
                            return Err(CoapError::InvalidTopic(
                                "Duplicate expiry query parameter".to_string(),
                            ));
                        }
                        seen_expiry = true;
                        let secs = v.parse::<u32>().map_err(|_| {
                            CoapError::InvalidTopic("Invalid expiry query parameter".to_string())
                        })?;
                        opts.message_expiry_secs = Some(secs);
                    }
                    _ => {}
                }
            } else if matches!(pair, "retain" | "qos" | "expiry") {
                return Err(CoapError::InvalidTopic(
                    "Bare publish query parameter without value".to_string(),
                ));
            }
        }
    }
    Ok(opts)
}

/// Classify the observe action for a GET request.
/// Returns:
/// - 0: No observe option
/// - 1: Register (Observe=0 or empty)
/// - 2: Cancel (Observe=1)
/// - 3: Invalid (duplicate, > 3 bytes, or value > 1)
pub fn classify_observe(req: &CoapMessage) -> u8 {
    let mut observe_seen = 0u8;
    let mut result = 0u8;
    for o in &req.options {
        if o.number == option_number::OBSERVE {
            observe_seen = observe_seen.saturating_add(1);
            if observe_seen > 1 || o.value.len() > 3 {
                return 3;
            }
            let val = o.value.iter().fold(0u32, |acc, &b| (acc << 8) | b as u32);
            result = match val {
                0 => 1,
                1 => 2,
                _ => return 3,
            };
        }
    }
    result
}

/// Whether this GET requests observe deregistration (Observe=1).
pub fn is_observe_deregister(req: &CoapMessage) -> bool {
    classify_observe(req) == 2
}

/// Validate that all critical (odd) options in a request are supported.
///
/// Supported critical options: {1 (If-Match), 3 (Uri-Host), 5 (If-None-Match),
/// 7 (Uri-Port), 11 (Uri-Path), 15 (Uri-Query)}.
pub fn validate_request_options(req: &CoapMessage) -> Result<(), CoapError> {
    for o in &req.options {
        if (o.number & 0x01) == 1
            && !matches!(
                o.number,
                option_number::IF_MATCH
                    | option_number::URI_HOST
                    | option_number::IF_NONE_MATCH
                    | option_number::URI_PORT
                    | option_number::URI_PATH
                    | option_number::URI_QUERY
            )
        {
            return Err(CoapError::BadOption {
                message_type: req.message_type,
                code: req.code,
                message_id: req.message_id,
                token: req.token.clone(),
            });
        }
    }
    Ok(())
}

/// Build the RFC 7252 UDP error reply for a decode or option-validation failure.
///
/// Returns None when the datagram must be silently ignored.
pub fn format_error_reply(raw: &[u8], err: &CoapError) -> Option<CoapMessage> {
    if matches!(err, CoapError::UnsupportedVersion(_)) || raw.len() < 4 {
        return None;
    }
    let first = raw[0];
    let ver = (first >> 6) & 0x03;
    if ver != 1 {
        return None;
    }
    let msg_type = CoapType::from_u8((first >> 4) & 0x03)?;
    let mid = u16::from_be_bytes([raw[2], raw[3]]);

    match err {
        CoapError::BadOption {
            message_type,
            code,
            message_id,
            token,
        } => {
            if code.is_request() {
                let reply_type = match message_type {
                    CoapType::Confirmable => CoapType::Acknowledgement,
                    CoapType::NonConfirmable => CoapType::NonConfirmable,
                    _ => return None,
                };
                Some(CoapMessage {
                    message_type: reply_type,
                    code: CoapCode::BAD_OPTION,
                    message_id: *message_id,
                    token: token.clone(),
                    options: Vec::new(),
                    payload: Bytes::new(),
                })
            } else if *message_type == CoapType::Confirmable {
                Some(CoapMessage::reset(*message_id))
            } else {
                None
            }
        }
        _ => {
            if msg_type == CoapType::Confirmable {
                Some(CoapMessage::reset(mid))
            } else {
                None
            }
        }
    }
}

impl Default for CoapGatewayHandler {
    fn default() -> Self {
        Self::new()
    }
}

impl CoapGatewayHandler {
    pub fn new() -> Self {
        Self {
            observers: parking_lot::RwLock::new(HashMap::new()),
            wildcard_lock: parking_lot::RwLock::new(WildcardState::default()),
            total_observers: std::sync::atomic::AtomicUsize::new(0),
            observe_seq: std::sync::atomic::AtomicU32::new(0),
            has_wildcards: std::sync::atomic::AtomicBool::new(false),
            notify_mid: std::sync::atomic::AtomicU16::new(0),
            next_reg_id: std::sync::atomic::AtomicU64::new(0),
            notify_index: parking_lot::Mutex::new(NotifyIndex::default()),
        }
    }

    /// Extract the MQTT topic for a `/ps/<topic>` request.
    ///
    /// Returns `Some(topic)` only when the URI path is exactly
    /// `ps/<topic>` with a non-empty `<topic>`; any other path
    /// (including bare `ps`) yields `None` so the caller answers
    /// BAD REQUEST instead of routing a malformed topic.
    pub fn coap_topic(req: &CoapMessage) -> Option<String> {
        let path = req.uri_path();
        path.strip_prefix("ps/")
            .filter(|stripped| !stripped.is_empty())
            .map(str::to_string)
    }

    /// Whether this GET registers a CoAP observe relationship (RFC 7641).
    ///
    /// True when an Observe option (number 6) is present with an empty
    /// value or a zero value, the registration encoding used by
    /// constrained clients. Cancellation (Observe: 1) is handled
    /// separately via `classify_observe` and `remove_observer`.
    pub fn is_observe_register(req: &CoapMessage) -> bool {
        req.options
            .iter()
            .filter(|o| o.number == option_number::OBSERVE)
            .any(|o| o.value.is_empty() || o.value.iter().all(|b| *b == 0))
    }

    /// Minimal big-endian encoding of an observe sequence number.
    fn encode_observe_seq(seq: u32) -> Bytes {
        let seq = seq & 0x00FF_FFFF;
        if seq < 256 {
            Bytes::copy_from_slice(&[seq as u8])
        } else if seq < 65536 {
            Bytes::copy_from_slice(&[(seq >> 8) as u8, seq as u8])
        } else {
            Bytes::copy_from_slice(&[(seq >> 16) as u8, (seq >> 8) as u8, seq as u8])
        }
    }

    /// Next observe sequence number (wraps at 24 bits per RFC 7641).
    pub fn next_observe_seq(&self) -> u32 {
        self.observe_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            & 0x00FF_FFFF
    }

    /// Register `peer`/`token` as an observer of `topic`.
    ///
    /// Bounded: false when the per-topic cap or the distinct-topic cap
    /// is hit, or when `topic` is empty. Duplicate `(peer, token)` pairs
    /// refresh in place instead of growing the list. Short write lock
    /// only on the registration path, never on fan-out.
    fn upsert_reg_id_locked(
        &self,
        wl: &mut WildcardState,
        filter_key: &str,
        peer: SocketAddr,
        token: &Bytes,
    ) -> u64 {
        let reg_id = self
            .next_reg_id
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        let list = wl.reg_ids.entry(filter_key.to_string()).or_default();
        if let Some(entry) = list.iter_mut().find(|(p, t, _)| *p == peer && t == token) {
            entry.2 = reg_id;
        } else {
            list.push((peer, token.clone(), reg_id));
        }
        reg_id
    }

    fn remove_reg_id_locked(
        wl: &mut WildcardState,
        filter_key: &str,
        peer: SocketAddr,
        token: &Bytes,
    ) {
        if let Some(ids) = wl.reg_ids.get_mut(filter_key) {
            ids.retain(|(p, t, _)| !(*p == peer && t == token));
            if ids.is_empty() {
                wl.reg_ids.remove(filter_key);
            }
        }
    }

    pub fn register_observer(
        &self,
        topic: &str,
        peer: SocketAddr,
        token: Bytes,
        session: Option<(String, String)>,
        generation: u64,
    ) -> bool {
        if topic.is_empty() || token.len() > 8 {
            return false;
        }
        let is_wildcard = topic.contains('#') || topic.contains('+');
        if is_wildcard {
            return self.register_wildcard_observer(topic, peer, token, session, generation);
        }
        let mut table = self.observers.write();
        let mut wl = self.wildcard_lock.write();
        if let Some(list) = table.get_mut(topic) {
            if let Some(existing) = list.iter_mut().find(|o| o.peer == peer && o.token == token) {
                existing.session = session;
                existing.generation = generation;
                self.upsert_reg_id_locked(&mut wl, topic, peer, &token);
                return true;
            }
            if list.len() >= MAX_OBSERVERS_PER_TOPIC {
                return false;
            }
        } else if table.len() + wl.wildcard_observers.len() >= MAX_OBSERVED_TOPICS {
            return false;
        }
        if self.total_observers.load(Ordering::Relaxed) >= MAX_COAP_OBSERVERS {
            return false;
        }
        self.upsert_reg_id_locked(&mut wl, topic, peer, &token);
        let observer = CoapObserver {
            peer,
            token,
            session,
            generation,
        };
        if let Some(list) = table.get_mut(topic) {
            list.push(observer);
        } else {
            table.insert(topic.to_string(), vec![observer]);
        }
        self.total_observers.fetch_add(1, Ordering::Release);
        true
    }

    /// Register a wildcard observer under `topic` (e.g. `abc/+`).
    fn register_wildcard_observer(
        &self,
        topic: &str,
        peer: SocketAddr,
        token: Bytes,
        session: Option<(String, String)>,
        generation: u64,
    ) -> bool {
        let Ok(filter) = TopicFilter::new(topic) else {
            return false;
        };
        let table = self.observers.read();
        let mut wl = self.wildcard_lock.write();
        if let Some((_, _, list)) = wl
            .wildcard_observers
            .iter_mut()
            .find(|(ref f, _, _)| f == topic)
        {
            if let Some(existing) = list.iter_mut().find(|o| o.peer == peer && o.token == token) {
                existing.session = session;
                existing.generation = generation;
                self.upsert_reg_id_locked(&mut wl, topic, peer, &token);
                return true;
            }
            if list.len() >= MAX_OBSERVERS_PER_TOPIC {
                return false;
            }
        } else if table.len() + wl.wildcard_observers.len() >= MAX_OBSERVED_TOPICS {
            return false;
        }
        if self.total_observers.load(Ordering::Relaxed) >= MAX_COAP_OBSERVERS {
            return false;
        }
        self.upsert_reg_id_locked(&mut wl, topic, peer, &token);
        let observer = CoapObserver {
            peer,
            token,
            session,
            generation,
        };
        if let Some((_, _, list)) = wl
            .wildcard_observers
            .iter_mut()
            .find(|(ref f, _, _)| f == topic)
        {
            list.push(observer);
        } else {
            wl.wildcard_observers
                .push((topic.to_string(), filter, vec![observer]));
        }
        self.total_observers.fetch_add(1, Ordering::Release);
        self.has_wildcards.store(true, Ordering::Release);
        true
    }

    /// Remove one observer of `topic`; drop the topic when it has none left.
    pub fn remove_observer(&self, topic: &str, peer: SocketAddr, token: &Bytes) -> bool {
        let is_wildcard = topic.contains('#') || topic.contains('+');
        if is_wildcard {
            return self.remove_wildcard_observer(topic, peer, token);
        }
        let mut table = self.observers.write();
        let Some(list) = table.get_mut(topic) else {
            return false;
        };
        let before = list.len();
        list.retain(|o| !(o.peer == peer && o.token == *token));
        let removed_count = before - list.len();
        if list.is_empty() {
            table.remove(topic);
        }
        if removed_count > 0 {
            let mut wl = self.wildcard_lock.write();
            Self::remove_reg_id_locked(&mut wl, topic, peer, token);
            self.total_observers
                .fetch_sub(removed_count, Ordering::Release);
        }
        removed_count > 0
    }

    /// Remove one wildcard observer of `topic`.
    fn remove_wildcard_observer(&self, topic: &str, peer: SocketAddr, token: &Bytes) -> bool {
        let mut wl = self.wildcard_lock.write();
        let Some(idx) = wl
            .wildcard_observers
            .iter()
            .position(|(ref f, _, _)| f == topic)
        else {
            return false;
        };
        let removed_count = {
            let (_, _, list) = &mut wl.wildcard_observers[idx];
            let before = list.len();
            list.retain(|o| !(o.peer == peer && o.token == *token));
            before - list.len()
        };
        if removed_count > 0 {
            Self::remove_reg_id_locked(&mut wl, topic, peer, token);
            self.total_observers
                .fetch_sub(removed_count, Ordering::Release);
            let (_, _, list) = &wl.wildcard_observers[idx];
            if list.is_empty() {
                wl.wildcard_observers.remove(idx);
                if wl.wildcard_observers.is_empty() {
                    self.has_wildcards.store(false, Ordering::Release);
                }
            }
        }
        removed_count > 0
    }

    /// Remove every observer that registered with the session
    /// (client_id, `token`). Returns the count removed.
    pub fn remove_session_observers(&self, client_id: &str, token: &str) -> usize {
        let mut table = self.observers.write();
        let mut wl = self.wildcard_lock.write();
        let mut removed = 0;
        let mut removed_keys: Vec<(String, SocketAddr, Bytes)> = Vec::new();
        table.retain(|topic, list| {
            let before = list.len();
            list.retain(|o| {
                let drop_it = matches!(&o.session, Some((c, t)) if c == client_id && t == token);
                if drop_it {
                    removed_keys.push((topic.clone(), o.peer, o.token.clone()));
                }
                !drop_it
            });
            removed += before - list.len();
            !list.is_empty()
        });
        let mut idx = 0;
        while idx < wl.wildcard_observers.len() {
            let (filter_key, _, list) = &mut wl.wildcard_observers[idx];
            let fk = filter_key.clone();
            let before = list.len();
            list.retain(|o| {
                let drop_it = matches!(&o.session, Some((c, t)) if c == client_id && t == token);
                if drop_it {
                    removed_keys.push((fk.clone(), o.peer, o.token.clone()));
                }
                !drop_it
            });
            removed += before - list.len();
            if list.is_empty() {
                wl.wildcard_observers.remove(idx);
            } else {
                idx += 1;
            }
        }
        for (fk, peer, tok) in &removed_keys {
            Self::remove_reg_id_locked(&mut wl, fk, *peer, tok);
        }
        if removed > 0 {
            self.total_observers.fetch_sub(removed, Ordering::Release);
        }
        if wl.wildcard_observers.is_empty() {
            self.has_wildcards.store(false, Ordering::Release);
        }
        removed
    }

    /// Snapshot the observers of one topic for a notify round.
    pub fn observers_for(&self, topic: &str) -> Vec<CoapObserver> {
        self.matched_observers_for(topic)
            .into_iter()
            .map(|(_, observer, _)| observer)
            .collect()
    }

    fn lookup_reg_id(wl: &WildcardState, filter_key: &str, peer: SocketAddr, token: &Bytes) -> u64 {
        wl.reg_ids
            .get(filter_key)
            .and_then(|ids| {
                ids.iter()
                    .find(|(p, t, _)| *p == peer && t == token)
                    .map(|(_, _, id)| *id)
            })
            .unwrap_or(0)
    }

    /// Match exact and wildcard observers for `topic`, deduplicated per
    /// (peer, token) keeping the first matched `filter_key` (exact first,
    /// then wildcard order).
    pub fn matched_observers_for(&self, topic: &str) -> Vec<(String, CoapObserver, u64)> {
        if !self.has_wildcards.load(Ordering::Acquire) {
            let table = self.observers.read();
            let Some(list) = table.get(topic) else {
                return Vec::new();
            };
            let wl = self.wildcard_lock.read();
            return list
                .iter()
                .map(|o| {
                    let reg_id = Self::lookup_reg_id(&wl, topic, o.peer, &o.token);
                    (topic.to_string(), o.clone(), reg_id)
                })
                .collect();
        }
        let mut seen: HashMap<(SocketAddr, Bytes), String> = HashMap::new();
        let mut result: Vec<(String, CoapObserver, u64)> = Vec::new();
        let table = self.observers.read();
        let wl = self.wildcard_lock.read();
        // Exact matches first.
        if let Some(list) = table.get(topic) {
            for o in list {
                let key = (o.peer, o.token.clone());
                if seen.insert(key, topic.to_string()).is_none() {
                    let reg_id = Self::lookup_reg_id(&wl, topic, o.peer, &o.token);
                    result.push((topic.to_string(), o.clone(), reg_id));
                }
            }
        }
        // Wildcard matches.
        if let Ok(topic_obj) = Topic::new(topic) {
            for (filter_key, filter, list) in &wl.wildcard_observers {
                if !filter.matches(&topic_obj) {
                    continue;
                }
                for o in list {
                    let key = (o.peer, o.token.clone());
                    if seen.insert(key, filter_key.clone()).is_none() {
                        let reg_id = Self::lookup_reg_id(&wl, filter_key, o.peer, &o.token);
                        result.push((filter_key.clone(), o.clone(), reg_id));
                    }
                }
            }
        }
        result
    }

    /// Cheap empty check for the publish hot path: atomic load with no lock.
    pub fn has_observers(&self) -> bool {
        self.total_observers.load(Ordering::Acquire) > 0
    }

    /// Total observer entries (for tests and observability).
    pub fn observer_count(&self) -> usize {
        self.total_observers.load(Ordering::Acquire)
    }

    /// Build the response for an observe registration carrying payload.
    /// Uses NonConfirmable for NonConfirmable requests, Acknowledgement otherwise.
    pub fn make_observe_response(
        &self,
        req: &CoapMessage,
        payload: Bytes,
        seq: u32,
    ) -> CoapMessage {
        let message_type = match req.message_type {
            CoapType::NonConfirmable => CoapType::NonConfirmable,
            _ => CoapType::Acknowledgement,
        };
        CoapMessage {
            message_type,
            code: CoapCode::CONTENT,
            message_id: req.message_id,
            token: req.token.clone(),
            options: vec![CoapOption {
                number: option_number::OBSERVE,
                value: Self::encode_observe_seq(seq),
            }],
            payload,
        }
    }

    /// Build one NON notification for observer carrying payload with a
    /// distinct 16-bit message ID.
    pub fn build_notify_with_mid(
        &self,
        observer: &CoapObserver,
        payload: Bytes,
        seq: u32,
        mid: u16,
    ) -> CoapMessage {
        CoapMessage {
            message_type: CoapType::NonConfirmable,
            code: CoapCode::CONTENT,
            message_id: mid,
            token: observer.token.clone(),
            options: vec![CoapOption {
                number: option_number::OBSERVE,
                value: Self::encode_observe_seq(seq),
            }],
            payload,
        }
    }

    /// Thin wrapper that calls `build_notify_with_mid` with the next
    /// notification message ID.
    pub fn build_notify(&self, observer: &CoapObserver, payload: Bytes, seq: u32) -> CoapMessage {
        self.build_notify_with_mid(observer, payload, seq, self.next_notify_message_id())
    }

    /// Encode every observer notification for `topic` (pure, for tests).
    /// Iterates matched_observers_for with distinct message IDs and
    /// records each notification in the bounded index.
    pub fn notify_encodings(
        &self,
        topic: &str,
        payload: &Bytes,
        seq: u32,
    ) -> Vec<(SocketAddr, Bytes)> {
        let matches = self.matched_observers_for(topic);
        let mut encodings = Vec::with_capacity(matches.len());
        let mut index = self.notify_index.lock();
        for (filter_key, observer, reg_id) in &matches {
            let mid = self.next_notify_message_id();
            let ref_ = NotifyRef {
                filter_key: filter_key.clone(),
                token: observer.token.clone(),
                reg_id: *reg_id,
            };
            index.record(observer.peer, mid, ref_);
            let msg = self.build_notify_with_mid(observer, payload.clone(), seq, mid);
            encodings.push((observer.peer, msg.encode()));
        }
        encodings
    }

    /// Next distinct 16-bit notification message ID.
    pub fn next_notify_message_id(&self) -> u16 {
        self.notify_mid
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
    }

    /// Record a notification for correlation on Reset.
    pub fn record_notification(
        &self,
        peer: SocketAddr,
        message_id: u16,
        filter_key: String,
        token: Bytes,
        reg_id: u64,
    ) {
        let mut index = self.notify_index.lock();
        let ref_ = NotifyRef {
            filter_key,
            token,
            reg_id,
        };
        index.record(peer, message_id, ref_);
    }

    /// Handle an inbound Reset: cancels the observation for (peer,
    /// message_id) only if it belongs to the registration that sent
    /// that notification.
    pub fn handle_reset(&self, peer: SocketAddr, message_id: u16) {
        let ref_ = {
            let mut index = self.notify_index.lock();
            index.take(&peer, message_id)
        };
        let Some(ref_) = ref_ else {
            return;
        };
        let current_reg_id = {
            let wl = self.wildcard_lock.read();
            Self::lookup_reg_id(&wl, &ref_.filter_key, peer, &ref_.token)
        };
        if current_reg_id != 0 && current_reg_id == ref_.reg_id {
            self.remove_observer(&ref_.filter_key, peer, &ref_.token);
        }
    }

    /// Validate a received CoAP message and produce the immediate response.
    pub fn handle_message(&self, req: &CoapMessage) -> Result<Option<CoapMessage>, CoapError> {
        if req.message_type == CoapType::Confirmable && req.code == CoapCode::EMPTY {
            return Ok(Some(CoapMessage::reset(req.message_id)));
        }
        if !req.code.is_request() {
            return Ok(None);
        }
        if validate_request_options(req).is_err() {
            return Ok(req.make_reply(CoapCode::BAD_OPTION, Bytes::from_static(b"Bad Option")));
        }

        match req.code {
            CoapCode::POST | CoapCode::PUT => {
                let Some(topic_str) = Self::coap_topic(req) else {
                    return Ok(req.make_reply(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Topic cannot be empty"),
                    ));
                };
                if Topic::new(&topic_str).is_err() {
                    return Ok(
                        req.make_reply(CoapCode::BAD_REQUEST, Bytes::from_static(b"Invalid topic"))
                    );
                }
                if parse_publish_options(req).is_err() {
                    return Ok(req.make_reply(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Invalid publish options"),
                    ));
                }
                Ok(req.make_reply(CoapCode::CHANGED, Bytes::new()))
            }
            CoapCode::GET => {
                let Some(topic_str) = Self::coap_topic(req) else {
                    return Ok(req.make_reply(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Bad Request: invalid topic"),
                    ));
                };
                let observe_class = classify_observe(req);
                if observe_class == 3 {
                    return Ok(req.make_reply(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Bad Request: invalid observe"),
                    ));
                }
                if TopicFilter::new(&topic_str).is_err() {
                    return Ok(
                        req.make_reply(CoapCode::BAD_REQUEST, Bytes::from_static(b"Invalid topic"))
                    );
                }
                Ok(req.make_reply(CoapCode::NOT_FOUND, Bytes::from_static(b"Not Found")))
            }
            CoapCode::DELETE => {
                let Some(topic_str) = Self::coap_topic(req) else {
                    return Ok(req.make_reply(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Topic cannot be empty"),
                    ));
                };
                if Topic::new(&topic_str).is_err() {
                    return Ok(
                        req.make_reply(CoapCode::BAD_REQUEST, Bytes::from_static(b"Invalid topic"))
                    );
                }
                Ok(req.make_reply(CoapCode::DELETED, Bytes::new()))
            }
            _ => Ok(req.make_reply(CoapCode::METHOD_NOT_ALLOWED, Bytes::new())),
        }
    }
}

/// UDP CoAP Gateway Listener
pub struct CoapListener {
    socket: Arc<UdpSocket>,
    handler: Arc<CoapGatewayHandler>,
}

impl CoapListener {
    pub async fn bind(addr: SocketAddr) -> std::io::Result<Self> {
        let socket = UdpSocket::bind(addr).await?;
        Ok(Self {
            socket: Arc::new(socket),
            handler: Arc::new(CoapGatewayHandler::new()),
        })
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn handler(&self) -> &Arc<CoapGatewayHandler> {
        &self.handler
    }

    /// Receive one datagram, decode it, validate options, and send the reply.
    /// Returns `(peer, Some(encoded_reply))` when a reply was sent, or
    /// `(peer, None)` when the datagram was silently discarded (or handled
    /// without a reply, such as `Reset` or non-request frames).
    pub async fn receive_and_process_one(&self) -> Result<(SocketAddr, Option<Bytes>), CoapError> {
        let mut buf = [0u8; 2048];
        let (len, peer) = self
            .socket
            .recv_from(&mut buf)
            .await
            .map_err(|_| CoapError::PacketTooShort)?;
        let raw = &buf[..len];

        let msg = match CoapMessage::decode(raw) {
            Ok(msg) => msg,
            Err(err) => {
                if let Some(reply) = format_error_reply(raw, &err) {
                    let encoded = reply.encode();
                    let _ = self.socket.send_to(&encoded, peer).await;
                    return Ok((peer, Some(encoded)));
                }
                return Err(err);
            }
        };

        if msg.message_type == CoapType::Confirmable && msg.code == CoapCode::EMPTY {
            let reply = CoapMessage::reset(msg.message_id);
            let encoded = reply.encode();
            let _ = self.socket.send_to(&encoded, peer).await;
            return Ok((peer, Some(encoded)));
        }

        if msg.message_type == CoapType::Reset {
            self.handler.handle_reset(peer, msg.message_id);
            return Ok((peer, None));
        }

        if !msg.code.is_request() {
            return Ok((peer, None));
        }

        if let Err(err) = validate_request_options(&msg) {
            if let Some(reply) = format_error_reply(raw, &err) {
                let encoded = reply.encode();
                let _ = self.socket.send_to(&encoded, peer).await;
                return Ok((peer, Some(encoded)));
            }
            return Ok((peer, None));
        }

        let response = if msg.code == CoapCode::GET {
            let obs_class = classify_observe(&msg);
            if obs_class == 1 || obs_class == 2 {
                if let Some(topic) = CoapGatewayHandler::coap_topic(&msg) {
                    if TopicFilter::new(&topic).is_ok() {
                        if obs_class == 1 {
                            if self.handler.register_observer(
                                &topic,
                                peer,
                                msg.token.clone(),
                                None,
                                0,
                            ) {
                                let seq = self.handler.next_observe_seq();
                                Some(self.handler.make_observe_response(&msg, Bytes::new(), seq))
                            } else {
                                msg.make_reply(
                                    CoapCode::NOT_FOUND,
                                    Bytes::from_static(b"Not Found"),
                                )
                            }
                        } else {
                            self.handler.remove_observer(&topic, peer, &msg.token);
                            msg.make_reply(CoapCode::NOT_FOUND, Bytes::from_static(b"Not Found"))
                        }
                    } else {
                        self.handler.handle_message(&msg)?
                    }
                } else {
                    self.handler.handle_message(&msg)?
                }
            } else {
                self.handler.handle_message(&msg)?
            }
        } else {
            self.handler.handle_message(&msg)?
        };

        if let Some(resp_msg) = response {
            let encoded = resp_msg.encode();
            let _ = self.socket.send_to(&encoded, peer).await;
            Ok((peer, Some(encoded)))
        } else {
            Ok((peer, None))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coap_encode_decode_roundtrip() {
        let msg = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::POST,
            message_id: 0x1A2B,
            token: Bytes::from_static(b"tok1"),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"sensors"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"temp"),
                },
            ],
            payload: Bytes::from_static(b"{\"temp\": 24.5}"),
        };

        let encoded = msg.encode();
        let decoded = CoapMessage::decode(&encoded).expect("decode CoAP");

        assert_eq!(decoded.message_type, CoapType::Confirmable);
        assert_eq!(decoded.code, CoapCode::POST);
        assert_eq!(decoded.message_id, 0x1A2B);
        assert_eq!(decoded.token, Bytes::from_static(b"tok1"));
        assert_eq!(decoded.uri_path(), "ps/sensors/temp");
        assert_eq!(decoded.payload, Bytes::from_static(b"{\"temp\": 24.5}"));
    }

    #[test]
    fn test_coap_pubsub_handler_is_stateless() {
        let handler = CoapGatewayHandler::new();

        // 1. Publish (PUT /ps/factory/temp) validates and answers CHANGED
        // without storing: retained lives in the kernel.
        let put_req = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::PUT,
            message_id: 101,
            token: Bytes::from_static(b"t1"),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"factory"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"temp"),
                },
            ],
            payload: Bytes::from_static(b"42.8"),
        };

        assert_eq!(
            CoapGatewayHandler::coap_topic(&put_req).as_deref(),
            Some("factory/temp")
        );
        let resp = handler.handle_message(&put_req).unwrap().unwrap();
        assert_eq!(resp.code, CoapCode::CHANGED);
        assert_eq!(resp.message_id, 101);

        // 2. Empty topic is BAD REQUEST, never routed.
        let bad_req = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::PUT,
            message_id: 103,
            token: Bytes::from_static(b"t3"),
            options: vec![CoapOption {
                number: option_number::URI_PATH,
                value: Bytes::from_static(b"ps"),
            }],
            payload: Bytes::from_static(b"42.8"),
        };
        assert_eq!(CoapGatewayHandler::coap_topic(&bad_req), None);
        let bad_resp = handler.handle_message(&bad_req).unwrap().unwrap();
        assert_eq!(bad_resp.code, CoapCode::BAD_REQUEST);

        // 3. Read (GET /ps/factory/temp) answers NOT FOUND here: the
        // kernel replaces it with CONTENT when retained state exists.
        let get_req = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::GET,
            message_id: 102,
            token: Bytes::from_static(b"t2"),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"factory"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"temp"),
                },
            ],
            payload: Bytes::new(),
        };

        let get_resp = handler.handle_message(&get_req).unwrap().unwrap();
        assert_eq!(get_resp.code, CoapCode::NOT_FOUND);
        assert!(!CoapGatewayHandler::is_observe_register(&get_req));
    }

    #[test]
    fn test_coap_observe_registers_and_notifies() {
        let handler = CoapGatewayHandler::new();
        assert!(!handler.has_observers());
        let peer: SocketAddr = "127.0.0.1:5683".parse().unwrap();

        let observe_req = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::GET,
            message_id: 201,
            token: Bytes::from_static(b"obs1"),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"ps"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"sensors/temp"),
                },
                CoapOption {
                    number: option_number::OBSERVE,
                    value: Bytes::from_static(b"\x00"),
                },
            ],
            payload: Bytes::new(),
        };
        assert!(CoapGatewayHandler::is_observe_register(&observe_req));
        assert_eq!(
            CoapGatewayHandler::coap_topic(&observe_req).as_deref(),
            Some("sensors/temp")
        );
        assert!(handler.register_observer(
            "sensors/temp",
            peer,
            Bytes::from_static(b"obs1"),
            None,
            0
        ));
        assert!(handler.has_observers());
        assert_eq!(handler.observer_count(), 1);

        // Duplicate registration refreshes instead of growing.
        assert!(handler.register_observer(
            "sensors/temp",
            peer,
            Bytes::from_static(b"obs1"),
            None,
            0
        ));
        assert_eq!(handler.observer_count(), 1);

        let payload = Bytes::from_static(b"21.5");
        let seq = handler.next_observe_seq();
        let encodings = handler.notify_encodings("sensors/temp", &payload, seq);
        assert_eq!(encodings.len(), 1);
        assert_eq!(encodings[0].0, peer);
        let decoded = CoapMessage::decode(&encodings[0].1).expect("decode notify");
        assert_eq!(decoded.code, CoapCode::CONTENT);
        assert_eq!(decoded.token, Bytes::from_static(b"obs1"));
        assert_eq!(decoded.payload, payload);
        assert!(
            decoded
                .options
                .iter()
                .any(|o| o.number == option_number::OBSERVE),
            "notify must carry the Observe option"
        );

        // Unrelated topics notify nobody.
        assert!(handler
            .notify_encodings("other/topic", &payload, seq)
            .is_empty());
    }

    #[test]
    fn test_coap_observer_table_is_bounded() {
        let handler = CoapGatewayHandler::new();
        let base: SocketAddr = "127.0.0.1:5683".parse().unwrap();
        // Per-topic cap holds.
        for i in 0..(MAX_OBSERVERS_PER_TOPIC + 8) {
            let peer = SocketAddr::new(base.ip(), base.port().wrapping_add(i as u16).max(1024));
            let token = Bytes::copy_from_slice(format!("t{i:04}").as_bytes());
            let ok = handler.register_observer("bounded/topic", peer, token, None, 0);
            if i < MAX_OBSERVERS_PER_TOPIC {
                assert!(ok, "first {MAX_OBSERVERS_PER_TOPIC} registrations fit");
            } else {
                assert!(!ok, "registrations past the per-topic cap refuse");
            }
        }
        assert_eq!(handler.observer_count(), MAX_OBSERVERS_PER_TOPIC);
    }

    #[test]
    fn test_coap_observer_total_capacity_is_bounded() {
        let handler = CoapGatewayHandler::new();
        let base = SocketAddr::from(([127, 0, 0, 1], 5683));
        {
            let mut table = handler.observers.write();
            for t in 0..MAX_OBSERVED_TOPICS {
                let topic = format!("t/{t}");
                let list = (0..MAX_OBSERVERS_PER_TOPIC)
                    .map(|i| CoapObserver {
                        session: None,
                        generation: 0,
                        peer: SocketAddr::new(
                            base.ip(),
                            base.port().wrapping_add(i as u16).max(1024),
                        ),
                        token: Bytes::from_static(b"tok"),
                    })
                    .collect();
                table.insert(topic, list);
            }
            handler
                .total_observers
                .store(MAX_COAP_OBSERVERS, Ordering::Release);
        }
        assert_eq!(handler.observer_count(), MAX_COAP_OBSERVERS);
        let next_peer = SocketAddr::from(([127, 0, 0, 1], 9999));
        assert!(!handler.register_observer(
            "t/0",
            next_peer,
            Bytes::from_static(b"extra"),
            None,
            0
        ));
        assert!(!handler.register_observer(
            "t/new",
            next_peer,
            Bytes::from_static(b"extra"),
            None,
            0
        ));
    }

    #[test]
    fn test_coap_query_params_and_connection_path() {
        let msg = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::POST,
            message_id: 1,
            token: Bytes::from_static(b"tok"),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"mqtt"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"connection"),
                },
                CoapOption {
                    number: option_number::URI_QUERY,
                    value: Bytes::from_static(b"clientid=client1"),
                },
                CoapOption {
                    number: option_number::URI_QUERY,
                    value: Bytes::from_static(b"username=admin&password=public"),
                },
            ],
            payload: Bytes::new(),
        };

        assert!(msg.is_connection_path());

        let params = msg.query_params();
        assert_eq!(params.get("clientid").map(String::as_str), Some("client1"));
        assert_eq!(params.get("username").map(String::as_str), Some("admin"));
        assert_eq!(params.get("password").map(String::as_str), Some("public"));
        assert_eq!(msg.query_param("clientid"), Some("client1"));

        assert_eq!(CoapCode::SERVICE_UNAVAILABLE.0, 163);

        let encoded = msg.encode();
        let decoded = CoapMessage::decode(&encoded).expect("decode message");
        assert!(decoded.is_connection_path());
        let dec_params = decoded.query_params();
        assert_eq!(
            dec_params.get("clientid").map(String::as_str),
            Some("client1")
        );
        assert_eq!(
            dec_params.get("username").map(String::as_str),
            Some("admin")
        );
        assert_eq!(
            dec_params.get("password").map(String::as_str),
            Some("public")
        );
    }

    #[test]
    fn test_observer_count_stays_exact_across_mutations() {
        let handler = CoapGatewayHandler::new();
        assert!(!handler.has_observers());
        assert_eq!(handler.observer_count(), 0);

        let peer1: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let peer2: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let sess = Some(("c1".to_string(), "tok1".to_string()));

        // Exact register + duplicate refresh
        assert!(handler.register_observer(
            "a/b",
            peer1,
            Bytes::from_static(b"t1"),
            sess.clone(),
            1
        ));
        assert!(handler.has_observers());
        assert_eq!(handler.observer_count(), 1);
        assert!(handler.register_observer(
            "a/b",
            peer1,
            Bytes::from_static(b"t1"),
            sess.clone(),
            2
        ));
        assert_eq!(handler.observer_count(), 1);

        // Wildcard register + duplicate refresh
        assert!(handler.register_observer("a/+", peer2, Bytes::from_static(b"t2"), None, 1));
        assert_eq!(handler.observer_count(), 2);
        assert!(handler.register_observer("a/+", peer2, Bytes::from_static(b"t2"), None, 2));
        assert_eq!(handler.observer_count(), 2);

        // Reset cancellation decrements count
        let matched = handler.matched_observers_for("a/b");
        let wild_reg = matched.iter().find(|(k, _, _)| k == "a/+").unwrap().2;
        handler.record_notification(
            peer2,
            42,
            "a/+".to_string(),
            Bytes::from_static(b"t2"),
            wild_reg,
        );
        handler.handle_reset(peer2, 42);
        assert_eq!(handler.observer_count(), 1);

        // Session removal decrements count
        assert_eq!(handler.remove_session_observers("c1", "tok1"), 1);
        assert_eq!(handler.observer_count(), 0);
        assert!(!handler.has_observers());

        // Direct remove on empty returns false and keeps 0
        assert!(!handler.remove_observer("a/b", peer1, &Bytes::from_static(b"t1")));
        assert_eq!(handler.observer_count(), 0);
    }
}

#[cfg(test)]
mod observer_session_tests {
    use super::*;

    #[test]
    fn logout_removes_the_observers_of_that_session_only() {
        // PR #124 review, finding 6.
        let handler = CoapGatewayHandler::new();
        let peer: SocketAddr = "127.0.0.1:40001".parse().expect("addr");
        let other: SocketAddr = "127.0.0.1:40002".parse().expect("addr");
        let session = Some(("dev1".to_string(), "tok1".to_string()));
        assert!(handler.register_observer(
            "a/b",
            peer,
            Bytes::from_static(b"o1"),
            session.clone(),
            3
        ));
        assert!(handler.register_observer("c/d", peer, Bytes::from_static(b"o2"), session, 3));
        assert!(handler.register_observer(
            "a/b",
            other,
            Bytes::from_static(b"o3"),
            Some(("dev2".to_string(), "tok2".to_string())),
            3
        ));
        assert_eq!(handler.remove_session_observers("dev1", "tok1"), 2);
        assert_eq!(handler.observer_count(), 1);
        assert!(handler.observers_for("c/d").is_empty());
        assert!(handler.remove_observer("a/b", other, &Bytes::from_static(b"o3")));
        assert!(!handler.has_observers());
    }

    #[test]
    fn test_coap_query_params_and_connection_path() {
        let msg = CoapMessage {
            message_type: CoapType::Confirmable,
            code: CoapCode::POST,
            message_id: 1,
            token: Bytes::from_static(b"tok"),
            options: vec![
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"mqtt"),
                },
                CoapOption {
                    number: option_number::URI_PATH,
                    value: Bytes::from_static(b"connection"),
                },
                CoapOption {
                    number: option_number::URI_QUERY,
                    value: Bytes::from_static(b"clientid=client1"),
                },
                CoapOption {
                    number: option_number::URI_QUERY,
                    value: Bytes::from_static(b"username=admin&password=public"),
                },
            ],
            payload: Bytes::new(),
        };

        assert!(msg.is_connection_path());

        let params = msg.query_params();
        assert_eq!(params.get("clientid").map(String::as_str), Some("client1"));
        assert_eq!(params.get("username").map(String::as_str), Some("admin"));
        assert_eq!(params.get("password").map(String::as_str), Some("public"));
        assert_eq!(msg.query_param("clientid"), Some("client1"));

        assert_eq!(CoapCode::SERVICE_UNAVAILABLE.0, 163);

        let encoded = msg.encode();
        let decoded = CoapMessage::decode(&encoded).expect("decode message");
        assert!(decoded.is_connection_path());
        let dec_params = decoded.query_params();
        assert_eq!(
            dec_params.get("clientid").map(String::as_str),
            Some("client1")
        );
        assert_eq!(
            dec_params.get("username").map(String::as_str),
            Some("admin")
        );
        assert_eq!(
            dec_params.get("password").map(String::as_str),
            Some("public")
        );
    }
}
