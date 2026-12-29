//! MQTT wire codec for protocol levels 4 (3.1.1) and 5.
//!
//! The kernel uses this codec for the connections that it owns. The
//! decoders borrow from the input where that is possible, and the
//! encoders append to a caller buffer, thus one publish does not need
//! an allocation for its topic or its payload.
//!
//! Bounds: a property section holds at most [`MAX_USER_PROPS`] user
//! properties, and each key or value has at most [`MAX_PROP_STRING`]
//! bytes. These are the same bounds that the edge codec uses.

use std::fmt;

/// Largest remaining length that the fixed header can carry.
pub const MAX_REMAINING: usize = 268_435_455;
/// Largest number of user properties in one property section.
pub const MAX_USER_PROPS: usize = 16;
/// Largest key or value of a user property, in bytes.
pub const MAX_PROP_STRING: usize = 1024;
/// Largest subscription identifier (variable byte integer maximum).
pub const MAX_SUB_ID: u32 = 268_435_455;

/// Packet types (the high four bits of the first byte).
pub mod kind {
    pub const CONNECT: u8 = 1;
    pub const CONNACK: u8 = 2;
    pub const PUBLISH: u8 = 3;
    pub const PUBACK: u8 = 4;
    pub const PUBREC: u8 = 5;
    pub const PUBREL: u8 = 6;
    pub const PUBCOMP: u8 = 7;
    pub const SUBSCRIBE: u8 = 8;
    pub const SUBACK: u8 = 9;
    pub const UNSUBSCRIBE: u8 = 10;
    pub const UNSUBACK: u8 = 11;
    pub const PINGREQ: u8 = 12;
    pub const PINGRESP: u8 = 13;
    pub const DISCONNECT: u8 = 14;
    pub const AUTH: u8 = 15;
}

/// Property identifiers used by this codec.
pub mod prop {
    pub const PAYLOAD_FORMAT: u32 = 1;
    pub const MESSAGE_EXPIRY: u32 = 2;
    pub const CONTENT_TYPE: u32 = 3;
    pub const RESPONSE_TOPIC: u32 = 8;
    pub const CORRELATION_DATA: u32 = 9;
    pub const SUBSCRIPTION_ID: u32 = 11;
    pub const SESSION_EXPIRY: u32 = 17;
    pub const ASSIGNED_CLIENT_ID: u32 = 18;
    pub const SERVER_KEEP_ALIVE: u32 = 19;
    pub const WILL_DELAY_INTERVAL: u32 = 24;
    pub const AUTH_METHOD: u32 = 21;
    pub const AUTH_DATA: u32 = 22;
    pub const REQUEST_PROBLEM_INFO: u32 = 23;
    pub const REQUEST_RESPONSE_INFO: u32 = 25;
    pub const RESPONSE_INFORMATION: u32 = 26;
    pub const SERVER_REFERENCE: u32 = 28;
    pub const REASON_STRING: u32 = 31;
    pub const RECEIVE_MAXIMUM: u32 = 33;
    pub const TOPIC_ALIAS_MAXIMUM: u32 = 34;
    pub const TOPIC_ALIAS: u32 = 35;
    pub const MAXIMUM_QOS: u32 = 36;
    pub const RETAIN_AVAILABLE: u32 = 37;
    pub const USER_PROPERTY: u32 = 38;
    pub const MAXIMUM_PACKET_SIZE: u32 = 39;
    pub const WILDCARD_SUBSCRIPTION_AVAILABLE: u32 = 40;
    pub const SUBSCRIPTION_IDENTIFIERS_AVAILABLE: u32 = 41;
    pub const SHARED_SUBSCRIPTION_AVAILABLE: u32 = 42;
}

/// MQTT 5.0 DISCONNECT reason code requesting will publication after the
/// configured Will Delay Interval.
pub const DISCONNECT_WITH_WILL: u8 = 0x04;

/// A packet that the codec cannot accept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    /// The bytes do not agree with the specification.
    Malformed(&'static str),
    /// The bytes violate a protocol rule.
    Protocol(&'static str),
    /// The packet is correct, but this broker does not accept it.
    Unsupported(&'static str),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WireError::Malformed(what) => write!(f, "malformed packet: {what}"),
            WireError::Protocol(what) => write!(f, "protocol error: {what}"),
            WireError::Unsupported(what) => write!(f, "unsupported packet: {what}"),
        }
    }
}

impl std::error::Error for WireError {}

type Result<T> = std::result::Result<T, WireError>;

/// Decodes a variable byte integer. `Ok(None)` means that more bytes
/// are necessary.
pub fn decode_varint(buf: &[u8]) -> Result<Option<(u32, usize)>> {
    let mut value: u32 = 0;
    for (index, byte) in buf.iter().enumerate().take(4) {
        value |= u32::from(byte & 0x7F) << (7 * index);
        if byte & 0x80 == 0 {
            if index > 0 && *byte == 0 {
                return Err(WireError::Malformed("non-minimal variable byte integer"));
            }
            return Ok(Some((value, index + 1)));
        }
    }
    if buf.len() >= 4 {
        return Err(WireError::Malformed("variable byte integer is too long"));
    }
    Ok(None)
}

/// Appends a variable byte integer. The value must not be larger than
/// [`MAX_REMAINING`].
pub fn encode_varint(mut value: u32, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

/// The fixed header of one packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedHeader {
    pub kind: u8,
    pub flags: u8,
    /// Length of the fixed header in bytes.
    pub header_len: usize,
    /// Length of the packet body in bytes.
    pub remaining: usize,
}

impl FixedHeader {
    /// Length of the full packet in bytes.
    pub fn packet_len(&self) -> usize {
        self.header_len + self.remaining
    }
}

/// Reads the fixed header at the start of `buf` using MQTT 3.1.1/5.0 flag
/// rules. `Ok(None)` means that more bytes are necessary. The flags of each
/// packet type other than PUBLISH are examined here.
pub fn fixed_header(buf: &[u8]) -> Result<Option<FixedHeader>> {
    fixed_header_for_level(buf, 4)
}

/// Reads the fixed header at the start of `buf`, validating fixed-header flags
/// according to the negotiated MQTT protocol `level` (3, 4, or 5).
///
/// MQTT 3.1 (level 3) allows `DUP=1` (`0x0A`) in addition to `0x02` on
/// `PUBREL`, `SUBSCRIBE`, and `UNSUBSCRIBE`.
pub fn fixed_header_for_level(buf: &[u8], level: u8) -> Result<Option<FixedHeader>> {
    let Some(&first) = buf.first() else {
        return Ok(None);
    };
    let Some((remaining, used)) = decode_varint(&buf[1..])? else {
        return Ok(None);
    };
    let kind = first >> 4;
    let flags = first & 0x0F;
    let valid = match kind {
        kind::PUBLISH => true,
        kind::PUBREL | kind::SUBSCRIBE | kind::UNSUBSCRIBE => {
            if level == 3 {
                (flags & 0x07) == 0x02
            } else {
                flags == 0x02
            }
        }
        kind::CONNECT
        | kind::CONNACK
        | kind::PUBACK
        | kind::PUBREC
        | kind::PUBCOMP
        | kind::SUBACK
        | kind::UNSUBACK
        | kind::PINGREQ
        | kind::PINGRESP
        | kind::DISCONNECT
        | kind::AUTH => flags == 0x00,
        _ => return Err(WireError::Malformed("packet type 0 is reserved")),
    };
    if !valid {
        return Err(WireError::Protocol("incorrect fixed header flags"));
    }
    Ok(Some(FixedHeader {
        kind,
        flags,
        header_len: 1 + used,
        remaining: remaining as usize,
    }))
}

/// A cursor on a packet body.
struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        if self.buf.len() < len {
            return Err(WireError::Malformed("packet is truncated"));
        }
        let (head, tail) = self.buf.split_at(len);
        self.buf = tail;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        let bytes = self.take(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn u32(&mut self) -> Result<u32> {
        let bytes = self.take(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn varint(&mut self) -> Result<u32> {
        match decode_varint(self.buf)? {
            Some((value, used)) => {
                self.buf = &self.buf[used..];
                Ok(value)
            }
            None => Err(WireError::Malformed("packet is truncated")),
        }
    }

    fn binary(&mut self) -> Result<&'a [u8]> {
        let len = self.u16()? as usize;
        self.take(len)
    }

    fn utf8(&mut self) -> Result<&'a str> {
        let bytes = self.binary()?;
        let text =
            std::str::from_utf8(bytes).map_err(|_| WireError::Malformed("string is not UTF-8"))?;
        if text.contains('\0') {
            return Err(WireError::Malformed("string contains a null character"));
        }
        if text.chars().any(is_forbidden_mqtt_utf8_char) {
            return Err(WireError::Malformed(
                "string contains a forbidden control or non-character",
            ));
        }
        Ok(text)
    }

    /// Takes one property section: a variable byte integer length and
    /// that number of bytes.
    fn properties(&mut self) -> Result<&'a [u8]> {
        let len = self.varint()? as usize;
        self.take(len)
    }
}

/// Returns `true` when `ch` is a C0/C1 control character (`U+0001..=U+001F`,
/// `U+007F..=U+009F`) or a Unicode non-character (`U+FDD0..=U+FDEF`, or any
/// code point whose low 16 bits are `0xFFFE` or `0xFFFF` across planes
/// `0x00..=0x10`), disallowed in MQTT UTF-8 strings per MQTT-1.5.4-3.
fn is_forbidden_mqtt_utf8_char(ch: char) -> bool {
    let cp = ch as u32;
    (0x0001..=0x001F).contains(&cp)
        || (0x007F..=0x009F).contains(&cp)
        || (0xFDD0..=0xFDEF).contains(&cp)
        || (cp & 0xFFFF) == 0xFFFE
        || (cp & 0xFFFF) == 0xFFFF
}

/// One property value.
enum PropValue<'a> {
    Byte(u8),
    U16(u16),
    U32(u32),
    Varint(u32),
    Text(&'a str),
    /// Binary data. Authentication data is the only caller that reads it.
    Binary(&'a [u8]),
    Pair(&'a str, &'a str),
}

/// Calls `visit` for each property of one section. An identifier that
/// the specification does not define is an error. The number and the
/// size of the user properties have a limit.
fn walk_properties<'a>(
    section: &'a [u8],
    visit: impl FnMut(u32, PropValue<'a>) -> Result<()>,
) -> Result<()> {
    walk_properties_inner(section, true, visit)
}

fn walk_properties_inner<'a>(
    section: &'a [u8],
    enforce_user_bounds: bool,
    mut visit: impl FnMut(u32, PropValue<'a>) -> Result<()>,
) -> Result<()> {
    let mut reader = Reader::new(section);
    let mut users = 0usize;
    while !reader.is_empty() {
        let id = reader.varint()?;
        let value = match id {
            1 | 23 | 25 | 36 | 37 | 40 | 41 | 42 => PropValue::Byte(reader.u8()?),
            19 | 33 | 34 | 35 => PropValue::U16(reader.u16()?),
            2 | 17 | 39 => PropValue::U32(reader.u32()?),
            24 => PropValue::U32(
                reader
                    .u32()
                    .map_err(|_| WireError::Malformed("truncated will delay interval"))?,
            ),
            11 => PropValue::Varint(reader.varint()?),
            3 | 8 | 18 | 21 | 26 | 28 | 31 => PropValue::Text(reader.utf8()?),
            9 | 22 => PropValue::Binary(reader.binary()?),
            38 => {
                let key = reader.utf8()?;
                let value = reader.utf8()?;
                users += 1;
                if enforce_user_bounds {
                    if users > MAX_USER_PROPS {
                        return Err(WireError::Unsupported("too many user properties"));
                    }
                    if key.len() > MAX_PROP_STRING || value.len() > MAX_PROP_STRING {
                        return Err(WireError::Unsupported("user property is too large"));
                    }
                }
                PropValue::Pair(key, value)
            }
            _ => return Err(WireError::Malformed("unknown property identifier")),
        };
        visit(id, value)?;
    }
    Ok(())
}

/// Sets `slot` one time. A property that is not a user property must
/// not appear more than once in a section (MQTT 5.0 Protocol Error).
fn set_once<T>(slot: &mut Option<T>, value: T) -> Result<()> {
    if slot.is_some() {
        return Err(WireError::Protocol("property is in the section two times"));
    }
    *slot = Some(value);
    Ok(())
}

/// The will of a CONNECT packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Will {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
    pub will_delay_interval: u32,
    pub payload_format: u8,
    pub message_expiry: Option<u32>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
    pub user_properties: Vec<(String, String)>,
}

/// The properties of an MQTT 5 CONNECT packet. `None` means that the
/// client did not send the property.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectProperties {
    pub session_expiry: Option<u32>,
    pub receive_maximum: Option<u16>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: Option<u16>,
    pub request_response_info: Option<u8>,
    pub request_problem_info: Option<u8>,
    pub auth_method: Option<String>,
    pub auth_data: Option<Vec<u8>>,
    pub user_properties: Vec<(String, String)>,
}

/// A decoded CONNECT packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connect {
    /// Protocol level: 3 (3.1), 4 (3.1.1) or 5.
    pub level: u8,
    pub clean_start: bool,
    pub keepalive: u16,
    pub client_id: String,
    pub will: Option<Will>,
    pub username: Option<String>,
    pub password: Option<Vec<u8>>,
    /// `Some` only for protocol level 5.
    pub properties: Option<ConnectProperties>,
}

/// Decodes the body of a CONNECT packet.
pub fn decode_connect(body: &[u8]) -> Result<Connect> {
    let mut reader = Reader::new(body);
    let name = reader.binary()?;
    let level = reader.u8()?;
    match (name, level) {
        (b"MQTT", 4) | (b"MQTT", 5) | (b"MQIsdp", 3) => {}
        (b"MQTT", _) | (b"MQIsdp", _) => {
            return Err(WireError::Unsupported("protocol level"));
        }
        _ => return Err(WireError::Malformed("protocol name")),
    }
    let flags = reader.u8()?;
    if level != 3 && flags & 0x01 != 0 {
        return Err(WireError::Malformed("reserved connect flag is set"));
    }
    let clean_start = flags & 0x02 != 0;
    let will_flag = flags & 0x04 != 0;
    let will_qos = (flags >> 3) & 0x03;
    let will_retain = flags & 0x20 != 0;
    let has_password = flags & 0x40 != 0;
    let has_username = flags & 0x80 != 0;
    if (will_flag && will_qos > 2) || (level != 3 && !will_flag && (will_qos != 0 || will_retain)) {
        return Err(WireError::Malformed("will flags"));
    }
    if level < 5 && has_password && !has_username {
        return Err(WireError::Malformed("password without a user name"));
    }
    let keepalive = reader.u16()?;
    let properties = if level == 5 {
        let section = reader.properties()?;
        let mut props = ConnectProperties::default();
        walk_properties(section, |id, value| match (id, value) {
            (prop::SESSION_EXPIRY, PropValue::U32(v)) => set_once(&mut props.session_expiry, v),
            (prop::RECEIVE_MAXIMUM, PropValue::U16(v)) => {
                if v == 0 {
                    return Err(WireError::Protocol("receive maximum is 0"));
                }
                set_once(&mut props.receive_maximum, v)
            }
            (prop::MAXIMUM_PACKET_SIZE, PropValue::U32(v)) => {
                if v == 0 {
                    return Err(WireError::Protocol("maximum packet size is 0"));
                }
                set_once(&mut props.maximum_packet_size, v)
            }
            (prop::TOPIC_ALIAS_MAXIMUM, PropValue::U16(v)) => {
                set_once(&mut props.topic_alias_maximum, v)
            }
            (prop::REQUEST_RESPONSE_INFO, PropValue::Byte(v)) => {
                if v > 1 {
                    return Err(WireError::Protocol(
                        "request response information is not 0 or 1",
                    ));
                }
                set_once(&mut props.request_response_info, v)
            }
            (prop::REQUEST_PROBLEM_INFO, PropValue::Byte(v)) => {
                if v > 1 {
                    return Err(WireError::Protocol(
                        "request problem information is not 0 or 1",
                    ));
                }
                set_once(&mut props.request_problem_info, v)
            }
            (prop::AUTH_METHOD, PropValue::Text(v)) => {
                set_once(&mut props.auth_method, v.to_string())
            }
            (prop::AUTH_DATA, PropValue::Binary(v)) => set_once(&mut props.auth_data, v.to_vec()),
            (prop::USER_PROPERTY, PropValue::Pair(k, v)) => {
                props.user_properties.push((k.to_string(), v.to_string()));
                Ok(())
            }
            _ => Err(WireError::Malformed("property is not permitted in CONNECT")),
        })?;
        if props.auth_data.is_some() && props.auth_method.is_none() {
            return Err(WireError::Protocol("authentication data without a method"));
        }
        Some(props)
    } else {
        None
    };
    let client_id = reader.utf8()?.to_string();
    let will = if will_flag {
        let mut will_delay_interval = None;
        let mut payload_format = None;
        let mut message_expiry = None;
        let mut content_type = None;
        let mut correlation_data = None;
        let mut response_topic = None;
        let mut user_properties = Vec::new();
        if level == 5 {
            let section = reader.properties()?;
            walk_properties_inner(section, false, |id, value| match (id, value) {
                (prop::WILL_DELAY_INTERVAL, PropValue::U32(v)) => {
                    if will_delay_interval.is_some() {
                        return Err(WireError::Protocol("duplicate will delay interval"));
                    }
                    will_delay_interval = Some(v);
                    Ok(())
                }
                (prop::PAYLOAD_FORMAT, PropValue::Byte(v)) if v <= 1 => {
                    set_once(&mut payload_format, v)
                }
                (prop::PAYLOAD_FORMAT, PropValue::Byte(_)) => Err(WireError::Malformed(
                    "will payload format indicator is not 0 or 1",
                )),
                (prop::MESSAGE_EXPIRY, PropValue::U32(v)) => set_once(&mut message_expiry, v),
                (prop::CONTENT_TYPE, PropValue::Text(v)) => {
                    set_once(&mut content_type, v.to_string())
                }
                (prop::CORRELATION_DATA, PropValue::Binary(v)) => {
                    set_once(&mut correlation_data, v.to_vec())
                }
                (prop::RESPONSE_TOPIC, PropValue::Text(v)) => {
                    set_once(&mut response_topic, v.to_string())?;
                    if v.is_empty() {
                        return Err(WireError::Malformed("will response topic is empty"));
                    }
                    if v.contains(['+', '#']) {
                        return Err(WireError::Malformed(
                            "will response topic contains a wildcard",
                        ));
                    }
                    Ok(())
                }
                (prop::USER_PROPERTY, PropValue::Pair(k, v)) => {
                    user_properties.push((k.to_string(), v.to_string()));
                    Ok(())
                }
                _ => Err(WireError::Malformed(
                    "property is not permitted in Will Properties",
                )),
            })?;
        }
        let topic = reader.utf8()?.to_string();
        if topic.is_empty() || topic.contains(['+', '#']) {
            return Err(WireError::Protocol("invalid will topic"));
        }
        let payload = reader.binary()?.to_vec();
        Some(Will {
            topic,
            payload,
            qos: will_qos,
            retain: will_retain,
            will_delay_interval: will_delay_interval.unwrap_or(0),
            payload_format: payload_format.unwrap_or(0),
            message_expiry,
            content_type,
            response_topic,
            correlation_data,
            user_properties,
        })
    } else {
        None
    };
    let username = if has_username && (level != 3 || !reader.is_empty()) {
        Some(reader.utf8()?.to_string())
    } else {
        None
    };
    let password = if has_password && (level != 3 || !reader.is_empty()) {
        Some(reader.binary()?.to_vec())
    } else {
        None
    };
    if !reader.is_empty() {
        return Err(WireError::Malformed("bytes after the CONNECT payload"));
    }
    Ok(Connect {
        level,
        clean_start,
        keepalive,
        client_id,
        will,
        username,
        password,
        properties,
    })
}

/// A decoded PUBLISH packet. The topic and the payload borrow from the
/// input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish<'a> {
    pub dup: bool,
    pub qos: u8,
    pub retain: bool,
    /// Empty only when `alias` is `Some` (MQTT 5 alias by reference).
    pub topic: &'a str,
    /// 0 for QoS 0.
    pub packet_id: u16,
    /// The Topic Alias property. `Some(0)` is an error that the caller
    /// reports with reason code 0x94.
    pub alias: Option<u16>,
    /// Payload Format Indicator (0 when absent).
    pub payload_format: u8,
    /// True when Payload Format Indicator was explicitly present on the wire.
    pub payload_format_present: bool,
    /// Message Expiry Interval in seconds (0 when absent).
    pub message_expiry: u32,
    /// True when Message Expiry Interval was explicitly present on the wire.
    pub message_expiry_present: bool,
    /// Content-Type property (UTF-8 string, when present).
    pub content_type: Option<&'a str>,
    /// Response-Topic property (UTF-8 string without wildcards, when present).
    pub response_topic: Option<&'a str>,
    /// Correlation-Data property (binary data, when present).
    pub correlation_data: Option<&'a [u8]>,
    pub user_properties: Vec<(&'a str, &'a str)>,
    pub payload: &'a [u8],
}

/// Decodes the body of a PUBLISH packet. `flags` are the low four bits
/// of the first byte.
pub fn decode_publish(flags: u8, body: &[u8], level: u8) -> Result<Publish<'_>> {
    let dup = flags & 0x08 != 0;
    let qos = (flags >> 1) & 0x03;
    let retain = flags & 0x01 != 0;
    if qos > 2 {
        return Err(WireError::Malformed("QoS 3"));
    }
    if level != 3 && qos == 0 && dup {
        return Err(WireError::Protocol("DUP with QoS 0"));
    }
    let dup = dup && (level != 3 || qos != 0);
    let mut reader = Reader::new(body);
    let topic = reader.utf8()?;
    let packet_id = if qos > 0 {
        let id = reader.u16()?;
        if id == 0 {
            return Err(WireError::Malformed("packet identifier is 0"));
        }
        id
    } else {
        0
    };
    let mut alias = None;
    let mut format = None;
    let mut expiry = None;
    let mut content_type = None;
    let mut response_topic = None;
    let mut correlation_data = None;
    let mut users = Vec::new();
    if level == 5 {
        let section = reader.properties()?;
        walk_properties_inner(section, false, |id, value| match (id, value) {
            (prop::TOPIC_ALIAS, PropValue::U16(v)) => set_once(&mut alias, v),
            (prop::PAYLOAD_FORMAT, PropValue::Byte(v)) if v <= 1 => set_once(&mut format, v),
            (prop::MESSAGE_EXPIRY, PropValue::U32(v)) => set_once(&mut expiry, v),
            (prop::CONTENT_TYPE, PropValue::Text(v)) => set_once(&mut content_type, v),
            (prop::RESPONSE_TOPIC, PropValue::Text(v)) => set_once(&mut response_topic, v),
            (prop::CORRELATION_DATA, PropValue::Binary(v)) => set_once(&mut correlation_data, v),
            (prop::USER_PROPERTY, PropValue::Pair(k, v)) => {
                users.push((k, v));
                Ok(())
            }
            // A client must not send a subscription identifier.
            (prop::SUBSCRIPTION_ID, _) => {
                Err(WireError::Protocol("subscription identifier from a client"))
            }
            _ => Err(WireError::Malformed("property is not permitted in PUBLISH")),
        })?;
    }
    if topic.is_empty() && alias.is_none() {
        return Err(WireError::Protocol("empty topic without an alias"));
    }
    if topic.contains(['+', '#']) {
        return Err(WireError::Protocol("wildcard in a topic name"));
    }
    if let Some(rt) = response_topic {
        if rt.contains(['+', '#']) {
            return Err(WireError::Protocol("wildcard in response topic"));
        }
    }
    Ok(Publish {
        dup,
        qos,
        retain,
        topic,
        packet_id,
        alias,
        payload_format: format.unwrap_or(0),
        payload_format_present: format.is_some(),
        message_expiry: expiry.unwrap_or(0),
        message_expiry_present: expiry.is_some(),
        content_type,
        response_topic,
        correlation_data,
        user_properties: users,
        payload: reader.buf,
    })
}

/// A decoded SUBSCRIBE packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe<'a> {
    pub packet_id: u16,
    /// Subscription identifier of the packet (0 when absent).
    pub subscription_id: u32,
    /// Each filter with its raw options byte. For protocol level 4 the
    /// byte is the requested QoS. For protocol level 5, invalid QoS,
    /// non-zero reserved bits, and Retain Handling = 3 are rejected at
    /// decode time.
    pub filters: Vec<(&'a str, u8)>,
}

/// Decodes the body of a SUBSCRIBE packet.
pub fn decode_subscribe(body: &[u8], level: u8) -> Result<Subscribe<'_>> {
    let mut reader = Reader::new(body);
    let packet_id = reader.u16()?;
    if packet_id == 0 {
        return Err(WireError::Malformed("packet identifier is 0"));
    }
    let mut subscription_id = None;
    if level == 5 {
        let section = reader.properties()?;
        walk_properties(section, |id, value| match (id, value) {
            (prop::SUBSCRIPTION_ID, PropValue::Varint(v)) => {
                if v == 0 {
                    return Err(WireError::Protocol("subscription identifier is 0"));
                }
                set_once(&mut subscription_id, v)
            }
            (prop::USER_PROPERTY, PropValue::Pair(_, _)) => Ok(()),
            _ => Err(WireError::Malformed(
                "property is not permitted in SUBSCRIBE",
            )),
        })?;
    }
    let mut filters = Vec::new();
    while !reader.is_empty() {
        let filter = reader.utf8()?;
        if filter.is_empty() {
            return Err(WireError::Protocol("empty topic filter"));
        }
        let options = reader.u8()?;
        if (level == 4 && options > 2) || ((level == 3 || level == 5) && (options & 0x03) == 3) {
            return Err(WireError::Malformed("subscribe QoS is higher than 2"));
        }
        if level == 5 {
            if options & 0xC0 != 0 {
                return Err(WireError::Malformed(
                    "SUBSCRIBE reserved option bits must be 0",
                ));
            }
            if (options >> 4) & 0x03 == 3 {
                return Err(WireError::Protocol("SUBSCRIBE retain handling value 3"));
            }
        }
        let stored = if level == 3 { options & 0x03 } else { options };
        filters.push((filter, stored));
    }
    if filters.is_empty() {
        return Err(WireError::Protocol("SUBSCRIBE without a topic filter"));
    }
    Ok(Subscribe {
        packet_id,
        subscription_id: subscription_id.unwrap_or(0),
        filters,
    })
}

/// A decoded UNSUBSCRIBE packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsubscribe<'a> {
    pub packet_id: u16,
    pub filters: Vec<&'a str>,
}

/// Decodes the body of an UNSUBSCRIBE packet.
pub fn decode_unsubscribe(body: &[u8], level: u8) -> Result<Unsubscribe<'_>> {
    let mut reader = Reader::new(body);
    let packet_id = reader.u16()?;
    if packet_id == 0 {
        return Err(WireError::Malformed("packet identifier is 0"));
    }
    if level == 5 {
        let section = reader.properties()?;
        walk_properties(section, |id, value| match (id, value) {
            (prop::USER_PROPERTY, PropValue::Pair(_, _)) => Ok(()),
            _ => Err(WireError::Malformed(
                "property is not permitted in UNSUBSCRIBE",
            )),
        })?;
    }
    let mut filters = Vec::new();
    while !reader.is_empty() {
        let filter = reader.utf8()?;
        if filter.is_empty() {
            return Err(WireError::Malformed("empty topic filter"));
        }
        filters.push(filter);
    }
    if filters.is_empty() {
        return Err(WireError::Protocol("UNSUBSCRIBE without a topic filter"));
    }
    Ok(Unsubscribe { packet_id, filters })
}

/// Whether an MQTT 5.0 acknowledgement reason code is valid for `packet_kind`.
fn valid_ack_reason(packet_kind: u8, reason: u8) -> bool {
    match packet_kind {
        kind::PUBACK | kind::PUBREC => matches!(
            reason,
            0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
        ),
        kind::PUBREL | kind::PUBCOMP => matches!(reason, 0x00 | 0x92),
        _ => false,
    }
}

/// Decodes the body of PUBACK, PUBREC, PUBREL or PUBCOMP into the
/// packet identifier and the reason code. The reason code is 0 when the
/// packet does not carry one.
pub fn decode_ack(packet_kind: u8, body: &[u8], level: u8) -> Result<(u16, u8)> {
    let mut reader = Reader::new(body);
    let packet_id = reader.u16()?;
    if packet_id == 0 {
        return Err(WireError::Malformed("packet identifier is 0"));
    }
    if reader.is_empty() {
        return Ok((packet_id, 0));
    }
    if level != 5 {
        return Err(WireError::Malformed("bytes after the packet identifier"));
    }
    let reason = reader.u8()?;
    if !valid_ack_reason(packet_kind, reason) {
        return Err(WireError::Protocol("invalid acknowledgement reason code"));
    }
    if !reader.is_empty() {
        let section = reader.properties()?;
        let mut reason_string = None;
        walk_properties(section, |id, value| match (id, value) {
            (prop::REASON_STRING, PropValue::Text(v)) => set_once(&mut reason_string, v),
            (prop::USER_PROPERTY, PropValue::Pair(_, _)) => Ok(()),
            _ => Err(WireError::Malformed(
                "property is not permitted in an acknowledgement",
            )),
        })?;
        if !reader.is_empty() {
            return Err(WireError::Malformed("bytes after the properties"));
        }
    }
    Ok((packet_id, reason))
}

/// The decoded result of an MQTT 5 DISCONNECT packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Disconnect {
    pub reason: u8,
    pub session_expiry: Option<u32>,
}

/// Whether a DISCONNECT reason code is valid per MQTT 5.0.
fn valid_disconnect_reason(reason: u8) -> bool {
    matches!(
        reason,
        0x00
            | 0x04
            | 0x80..=0x83
            | 0x87
            | 0x89
            | 0x8B
            | 0x8D..=0x90
            | 0x93..=0xA2
    )
}

/// Decodes the body of a client DISCONNECT packet. For protocol level 4
/// the body must be empty. For protocol level 5 the reason code is
/// validated, `SESSION_EXPIRY` and `REASON_STRING` may each appear at
/// most once, and `SERVER_REFERENCE` is rejected as a protocol error.
pub fn decode_disconnect(body: &[u8], level: u8) -> Result<Disconnect> {
    if body.is_empty() {
        return Ok(Disconnect {
            reason: 0,
            session_expiry: None,
        });
    }
    if level != 5 {
        return Err(WireError::Malformed("DISCONNECT with a body"));
    }
    let mut reader = Reader::new(body);
    let reason = reader.u8()?;
    if !valid_disconnect_reason(reason) {
        return Err(WireError::Protocol("invalid DISCONNECT reason code"));
    }
    let mut session_expiry = None;
    let mut reason_string = None;
    if !reader.is_empty() {
        let section = reader.properties()?;
        walk_properties(section, |id, value| match (id, value) {
            (prop::SESSION_EXPIRY, PropValue::U32(v)) => set_once(&mut session_expiry, v),
            (prop::REASON_STRING, PropValue::Text(v)) => set_once(&mut reason_string, v),
            // MQTT 5.0 section 3.14.2.2.5: Server Reference is server-to-client only.
            (prop::SERVER_REFERENCE, PropValue::Text(_)) => Err(WireError::Protocol(
                "server reference is not permitted from a client",
            )),
            (prop::USER_PROPERTY, PropValue::Pair(_, _)) => Ok(()),
            _ => Err(WireError::Malformed(
                "property is not permitted in DISCONNECT",
            )),
        })?;
        if !reader.is_empty() {
            return Err(WireError::Malformed("bytes after the properties"));
        }
    }
    Ok(Disconnect {
        reason,
        session_expiry,
    })
}

/// The properties of an MQTT 5 AUTH packet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthProperties {
    pub auth_method: Option<String>,
    pub auth_data: Option<Vec<u8>>,
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

/// A decoded MQTT 5 AUTH packet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Auth {
    pub reason: u8,
    pub properties: AuthProperties,
}

/// Decodes the body of an AUTH packet. A body with no reason code is
/// reason code 0. Only protocol level 5 carries AUTH.
pub fn decode_auth(body: &[u8], level: u8) -> Result<Auth> {
    if level != 5 {
        return Err(WireError::Unsupported("AUTH is an MQTT 5 packet"));
    }
    if body.is_empty() {
        return Ok(Auth::default());
    }
    let mut reader = Reader::new(body);
    let reason = reader.u8()?;
    if !matches!(reason, 0x00 | 0x18 | 0x19) {
        return Err(WireError::Protocol("invalid AUTH reason code"));
    }
    let mut properties = AuthProperties::default();
    if !reader.is_empty() {
        let section = reader.properties()?;
        walk_properties(section, |id, value| match (id, value) {
            (prop::AUTH_METHOD, PropValue::Text(v)) => {
                set_once(&mut properties.auth_method, v.to_string())
            }
            (prop::AUTH_DATA, PropValue::Binary(v)) => {
                set_once(&mut properties.auth_data, v.to_vec())
            }
            (prop::REASON_STRING, PropValue::Text(v)) => {
                set_once(&mut properties.reason_string, v.to_string())
            }
            (prop::USER_PROPERTY, PropValue::Pair(k, v)) => {
                properties
                    .user_properties
                    .push((k.to_string(), v.to_string()));
                Ok(())
            }
            _ => Err(WireError::Malformed("property is not permitted in AUTH")),
        })?;
        if !reader.is_empty() {
            return Err(WireError::Malformed("bytes after the properties"));
        }
    }
    Ok(Auth { reason, properties })
}

fn put_fixed_header(first: u8, remaining: usize, out: &mut Vec<u8>) {
    debug_assert!(remaining <= MAX_REMAINING);
    out.push(first);
    encode_varint(remaining as u32, out);
}

fn varint_len(value: usize) -> usize {
    match value {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    }
}

fn put_binary(bytes: &[u8], out: &mut Vec<u8>) {
    debug_assert!(bytes.len() <= usize::from(u16::MAX));
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Appends a CONNACK for protocol level 3 or 4.
/// MQTT 3.1 (level 3) reserves byte 1 as `0x00` (no Session Present flag).
pub fn encode_connack(session_present: bool, return_code: u8, level: u8, out: &mut Vec<u8>) {
    let flags = if level == 3 {
        0x00
    } else {
        u8::from(session_present)
    };
    out.extend_from_slice(&[0x20, 0x02, flags, return_code]);
}

/// The properties that the broker can put in an MQTT 5 CONNACK. `None`
/// means that the property is not sent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnackProperties<'a> {
    pub session_expiry: Option<u32>,
    pub receive_maximum: Option<u16>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: Option<u16>,
    pub server_keep_alive: Option<u16>,
    pub assigned_client_id: Option<&'a str>,
    pub response_information: Option<&'a str>,
    pub maximum_qos: Option<u8>,
    pub retain_available: Option<bool>,
    pub wildcard_subscription_available: Option<bool>,
    pub subscription_identifiers_available: Option<bool>,
    pub shared_subscription_available: Option<bool>,
    pub server_reference: Option<&'a str>,
    pub reason_string: Option<&'a str>,
    pub auth_method: Option<&'a str>,
    pub auth_data: Option<&'a [u8]>,
    pub user_properties: &'a [(String, String)],
}

/// Appends an MQTT 5 CONNACK.
pub fn encode_connack_v5(
    session_present: bool,
    reason: u8,
    props: &ConnackProperties<'_>,
    out: &mut Vec<u8>,
) {
    let mut section = Vec::new();
    if let Some(v) = props.session_expiry {
        section.push(prop::SESSION_EXPIRY as u8);
        section.extend_from_slice(&v.to_be_bytes());
    }
    if let Some(v) = props.receive_maximum {
        section.push(prop::RECEIVE_MAXIMUM as u8);
        section.extend_from_slice(&v.to_be_bytes());
    }
    if let Some(v) = props.maximum_packet_size {
        section.push(prop::MAXIMUM_PACKET_SIZE as u8);
        section.extend_from_slice(&v.to_be_bytes());
    }
    if let Some(v) = props.topic_alias_maximum {
        section.push(prop::TOPIC_ALIAS_MAXIMUM as u8);
        section.extend_from_slice(&v.to_be_bytes());
    }
    if let Some(v) = props.server_keep_alive {
        section.push(prop::SERVER_KEEP_ALIVE as u8);
        section.extend_from_slice(&v.to_be_bytes());
    }
    if let Some(v) = props.assigned_client_id {
        section.push(prop::ASSIGNED_CLIENT_ID as u8);
        put_binary(v.as_bytes(), &mut section);
    }
    if let Some(v) = props.response_information {
        section.push(prop::RESPONSE_INFORMATION as u8);
        put_binary(v.as_bytes(), &mut section);
    }
    // [MQTT-3.2.2-9]: Maximum QoS must be 0 or 1; omit when QoS 2 is supported.
    if let Some(v) = props.maximum_qos.filter(|&q| q <= 1) {
        section.push(prop::MAXIMUM_QOS as u8);
        section.push(v);
    }
    if let Some(v) = props.retain_available {
        section.push(prop::RETAIN_AVAILABLE as u8);
        section.push(u8::from(v));
    }
    if let Some(v) = props.wildcard_subscription_available {
        section.push(prop::WILDCARD_SUBSCRIPTION_AVAILABLE as u8);
        section.push(u8::from(v));
    }
    if let Some(v) = props.subscription_identifiers_available {
        section.push(prop::SUBSCRIPTION_IDENTIFIERS_AVAILABLE as u8);
        section.push(u8::from(v));
    }
    if let Some(v) = props.shared_subscription_available {
        section.push(prop::SHARED_SUBSCRIPTION_AVAILABLE as u8);
        section.push(u8::from(v));
    }
    if let Some(v) = props.server_reference {
        section.push(prop::SERVER_REFERENCE as u8);
        put_binary(v.as_bytes(), &mut section);
    }
    if let Some(v) = props.reason_string {
        section.push(prop::REASON_STRING as u8);
        put_binary(v.as_bytes(), &mut section);
    }
    if let Some(v) = props.auth_method {
        section.push(prop::AUTH_METHOD as u8);
        put_binary(v.as_bytes(), &mut section);
    }
    if let Some(v) = props.auth_data {
        section.push(prop::AUTH_DATA as u8);
        put_binary(v, &mut section);
    }
    for (key, value) in props.user_properties {
        section.push(prop::USER_PROPERTY as u8);
        put_binary(key.as_bytes(), &mut section);
        put_binary(value.as_bytes(), &mut section);
    }
    put_fixed_header(0x20, 2 + varint_len(section.len()) + section.len(), out);
    out.push(u8::from(session_present));
    out.push(reason);
    encode_varint(section.len() as u32, out);
    out.extend_from_slice(&section);
}

/// Appends an MQTT 5 CONNACK that respects the client `Maximum Packet Size`.
/// When `client_max_packet_size > 0` and the encoded packet exceeds it, omit
/// `user_properties` first and then `reason_string` (`[MQTT-3.2.2-19..20]`).
pub fn encode_connack_v5_bounded(
    session_present: bool,
    reason: u8,
    props: &ConnackProperties<'_>,
    client_max_packet_size: u32,
    out: &mut Vec<u8>,
) {
    if client_max_packet_size == 0 {
        encode_connack_v5(session_present, reason, props, out);
        return;
    }
    let limit = client_max_packet_size as usize;
    let mut buf = Vec::new();
    encode_connack_v5(session_present, reason, props, &mut buf);
    if buf.len() <= limit {
        out.extend_from_slice(&buf);
        return;
    }
    let mut trimmed = props.clone();
    if !trimmed.user_properties.is_empty() {
        trimmed.user_properties = &[];
        buf.clear();
        encode_connack_v5(session_present, reason, &trimmed, &mut buf);
        if buf.len() <= limit {
            out.extend_from_slice(&buf);
            return;
        }
    }
    if trimmed.reason_string.is_some() {
        trimmed.reason_string = None;
        buf.clear();
        encode_connack_v5(session_present, reason, &trimmed, &mut buf);
        if buf.len() <= limit {
            out.extend_from_slice(&buf);
            return;
        }
    }
    if reason != 0 {
        buf.clear();
        encode_connack_v5(
            session_present,
            reason,
            &ConnackProperties::default(),
            &mut buf,
        );
    }
    out.extend_from_slice(&buf);
}

/// One PUBLISH to send to a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishOut<'a> {
    pub dup: bool,
    pub qos: u8,
    pub retain: bool,
    pub topic: &'a str,
    /// Used only when `qos` is 1 or 2.
    pub packet_id: u16,
    /// Topic alias (0 = none). Sent only for protocol level 5.
    pub alias: u16,
    /// Subscription identifier (0 = none). Sent only for protocol level 5.
    pub subscription_id: u32,
    /// Multiple subscription identifiers (when overlapping subscriptions match). Sent only for protocol level 5.
    pub subscription_ids: &'a [u32],
    /// Payload Format Indicator (0 = not sent).
    pub payload_format: u8,
    /// Message Expiry Interval (`None` = not sent; `Some(0)` encodes explicit 0).
    pub message_expiry: Option<u32>,
    /// Content-Type property (UTF-8). Sent only for protocol level 5.
    pub content_type: Option<&'a str>,
    /// Response-Topic property (UTF-8). Sent only for protocol level 5.
    pub response_topic: Option<&'a str>,
    /// Correlation-Data property (binary). Sent only for protocol level 5.
    pub correlation_data: Option<&'a [u8]>,
    /// User properties as raw UTF-8 pairs. Sent only for protocol level 5.
    pub user_properties: &'a [(Vec<u8>, Vec<u8>)],
    pub payload: &'a [u8],
}

/// Appends a PUBLISH. For protocol level 5 the packet always has the
/// property length, also when there are no properties.
pub fn encode_publish(publish: &PublishOut<'_>, level: u8, out: &mut Vec<u8>) -> Result<()> {
    let first = 0x30
        | (u8::from(publish.dup) << 3)
        | ((publish.qos & 0x03) << 1)
        | u8::from(publish.retain);
    let id_len = if publish.qos > 0 { 2 } else { 0 };
    let mut section_len = 0usize;
    if level == 5 {
        if publish.alias != 0 {
            section_len += 3;
        }
        if !publish.subscription_ids.is_empty() {
            for &sub_id in publish.subscription_ids {
                if sub_id != 0 && sub_id <= MAX_SUB_ID {
                    section_len += 1 + varint_len(sub_id as usize);
                }
            }
        } else if publish.subscription_id != 0 && publish.subscription_id <= MAX_SUB_ID {
            section_len += 1 + varint_len(publish.subscription_id as usize);
        }
        if publish.payload_format != 0 {
            section_len += 2;
        }
        if publish.message_expiry.is_some() {
            section_len += 5;
        }
        if let Some(ct) = publish.content_type {
            section_len += 1 + 2 + ct.len();
        }
        if let Some(rt) = publish.response_topic {
            section_len += 1 + 2 + rt.len();
        }
        if let Some(cd) = publish.correlation_data {
            section_len += 1 + 2 + cd.len();
        }
        for (key, value) in publish.user_properties {
            section_len += 1 + 2 + key.len() + 2 + value.len();
        }
    }
    let props_len = if level == 5 {
        varint_len(section_len) + section_len
    } else {
        0
    };
    let remaining = 2usize
        .saturating_add(publish.topic.len())
        .saturating_add(id_len)
        .saturating_add(props_len)
        .saturating_add(publish.payload.len());
    if remaining > MAX_REMAINING {
        return Err(WireError::Malformed(
            "publish remaining length exceeds maximum",
        ));
    }
    out.reserve(1 + 4 + remaining);
    put_fixed_header(first, remaining, out);
    put_binary(publish.topic.as_bytes(), out);
    if publish.qos > 0 {
        out.extend_from_slice(&publish.packet_id.to_be_bytes());
    }
    if level == 5 {
        encode_varint(section_len as u32, out);
        if publish.alias != 0 {
            out.push(prop::TOPIC_ALIAS as u8);
            out.extend_from_slice(&publish.alias.to_be_bytes());
        }
        if !publish.subscription_ids.is_empty() {
            for &sub_id in publish.subscription_ids {
                if sub_id != 0 && sub_id <= MAX_SUB_ID {
                    out.push(prop::SUBSCRIPTION_ID as u8);
                    encode_varint(sub_id, out);
                }
            }
        } else if publish.subscription_id != 0 && publish.subscription_id <= MAX_SUB_ID {
            out.push(prop::SUBSCRIPTION_ID as u8);
            encode_varint(publish.subscription_id, out);
        }
        if publish.payload_format != 0 {
            out.push(prop::PAYLOAD_FORMAT as u8);
            out.push(publish.payload_format);
        }
        if let Some(expiry) = publish.message_expiry {
            out.push(prop::MESSAGE_EXPIRY as u8);
            out.extend_from_slice(&expiry.to_be_bytes());
        }
        if let Some(ct) = publish.content_type {
            out.push(prop::CONTENT_TYPE as u8);
            put_binary(ct.as_bytes(), out);
        }
        if let Some(rt) = publish.response_topic {
            out.push(prop::RESPONSE_TOPIC as u8);
            put_binary(rt.as_bytes(), out);
        }
        if let Some(cd) = publish.correlation_data {
            out.push(prop::CORRELATION_DATA as u8);
            put_binary(cd, out);
        }
        for (key, value) in publish.user_properties {
            out.push(prop::USER_PROPERTY as u8);
            put_binary(key, out);
            put_binary(value, out);
        }
    }
    out.extend_from_slice(publish.payload);
    Ok(())
}

/// Optional Reason String and User Properties for MQTT 5 response packets.
/// Suppressed on packets other than PUBLISH, CONNACK, and DISCONNECT when
/// `Request Problem Information` is 0 (`[MQTT-3.1.2-29]`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProblemInfo<'a> {
    pub reason_string: Option<&'a str>,
    pub user_properties: &'a [(String, String)],
}

fn encode_problem_section(
    problem: &ProblemInfo<'_>,
    allow_problem_info: bool,
    section: &mut Vec<u8>,
) {
    if !allow_problem_info {
        return;
    }
    if let Some(reason) = problem.reason_string {
        section.push(prop::REASON_STRING as u8);
        put_binary(reason.as_bytes(), section);
    }
    for (key, value) in problem.user_properties {
        section.push(prop::USER_PROPERTY as u8);
        put_binary(key.as_bytes(), section);
        put_binary(value.as_bytes(), section);
    }
}

/// Appends an MQTT 5 SUBACK, omitting problem information when
/// `allow_problem_info` is `false` (`[MQTT-3.1.2-29]`).
pub fn encode_suback_v5(
    packet_id: u16,
    codes: &[u8],
    problem: &ProblemInfo<'_>,
    allow_problem_info: bool,
    out: &mut Vec<u8>,
) {
    let mut section = Vec::new();
    encode_problem_section(problem, allow_problem_info, &mut section);
    put_fixed_header(
        0x90,
        2 + varint_len(section.len()) + section.len() + codes.len(),
        out,
    );
    out.extend_from_slice(&packet_id.to_be_bytes());
    encode_varint(section.len() as u32, out);
    out.extend_from_slice(&section);
    out.extend_from_slice(codes);
}

/// Appends a SUBACK. `codes` has one byte for each filter.
/// MQTT 3.1 (level 3) masks the upper 6 reserved bits to `0` and clamps
/// granted QoS to `0..=2` (no `0x80` failure code exists in 3.1).
pub fn encode_suback(packet_id: u16, codes: &[u8], level: u8, out: &mut Vec<u8>) {
    if level == 5 {
        encode_suback_v5(packet_id, codes, &ProblemInfo::default(), true, out);
        return;
    }
    put_fixed_header(0x90, 2 + codes.len(), out);
    out.extend_from_slice(&packet_id.to_be_bytes());
    if level == 3 {
        for &code in codes {
            out.push((code & 0x03).min(2));
        }
    } else {
        out.extend_from_slice(codes);
    }
}

/// Appends an MQTT 5 UNSUBACK, omitting problem information when
/// `allow_problem_info` is `false` (`[MQTT-3.1.2-29]`).
pub fn encode_unsuback_v5(
    packet_id: u16,
    codes: &[u8],
    problem: &ProblemInfo<'_>,
    allow_problem_info: bool,
    out: &mut Vec<u8>,
) {
    let mut section = Vec::new();
    encode_problem_section(problem, allow_problem_info, &mut section);
    put_fixed_header(
        0xB0,
        2 + varint_len(section.len()) + section.len() + codes.len(),
        out,
    );
    out.extend_from_slice(&packet_id.to_be_bytes());
    encode_varint(section.len() as u32, out);
    out.extend_from_slice(&section);
    out.extend_from_slice(codes);
}

/// Appends an UNSUBACK. For protocol level 5, `codes` has one reason
/// code for each filter. Protocol level 4 has no codes.
pub fn encode_unsuback(packet_id: u16, codes: &[u8], level: u8, out: &mut Vec<u8>) {
    if level == 5 {
        encode_unsuback_v5(packet_id, codes, &ProblemInfo::default(), true, out);
    } else {
        out.extend_from_slice(&[0xB0, 0x02]);
        out.extend_from_slice(&packet_id.to_be_bytes());
    }
}

/// Appends an MQTT 5 PUBACK, PUBREC, PUBREL, or PUBCOMP, omitting problem
/// information when `allow_problem_info` is `false` (`[MQTT-3.1.2-29]`).
pub fn encode_ack_v5(
    packet_kind: u8,
    packet_id: u16,
    reason: u8,
    problem: &ProblemInfo<'_>,
    allow_problem_info: bool,
    out: &mut Vec<u8>,
) {
    let flags = if packet_kind == kind::PUBREL {
        0x02
    } else {
        0x00
    };
    let first = (packet_kind << 4) | flags;
    let mut section = Vec::new();
    encode_problem_section(problem, allow_problem_info, &mut section);
    if !section.is_empty() {
        put_fixed_header(first, 3 + varint_len(section.len()) + section.len(), out);
        out.extend_from_slice(&packet_id.to_be_bytes());
        out.push(reason);
        encode_varint(section.len() as u32, out);
        out.extend_from_slice(&section);
    } else if reason != 0 {
        out.extend_from_slice(&[first, 0x03]);
        out.extend_from_slice(&packet_id.to_be_bytes());
        out.push(reason);
    } else {
        out.extend_from_slice(&[first, 0x02]);
        out.extend_from_slice(&packet_id.to_be_bytes());
    }
}

/// Appends PUBACK, PUBREC, PUBREL or PUBCOMP. `packet_kind` is one of
/// the constants in [`kind`]. A reason code other than 0 is sent only
/// for protocol level 5.
pub fn encode_ack(packet_kind: u8, packet_id: u16, reason: u8, level: u8, out: &mut Vec<u8>) {
    if level == 5 {
        encode_ack_v5(
            packet_kind,
            packet_id,
            reason,
            &ProblemInfo::default(),
            true,
            out,
        );
        return;
    }
    let flags = if packet_kind == kind::PUBREL {
        0x02
    } else {
        0x00
    };
    let first = (packet_kind << 4) | flags;
    out.extend_from_slice(&[first, 0x02]);
    out.extend_from_slice(&packet_id.to_be_bytes());
}

/// Appends a PINGRESP.
pub fn encode_pingresp(out: &mut Vec<u8>) {
    out.extend_from_slice(&[0xD0, 0x00]);
}

/// Appends an MQTT 5 DISCONNECT with a reason code and no properties.
pub fn encode_disconnect_v5(reason: u8, out: &mut Vec<u8>) {
    if reason == 0 {
        out.extend_from_slice(&[0xE0, 0x00]);
    } else {
        out.extend_from_slice(&[0xE0, 0x01, reason]);
    }
}

/// Appends an MQTT 5 AUTH packet. The method and the data are optional
/// properties. A success with no properties uses the empty body form.
pub fn encode_auth(reason: u8, method: Option<&str>, data: Option<&[u8]>, out: &mut Vec<u8>) {
    let mut section = Vec::new();
    if let Some(method) = method {
        section.push(prop::AUTH_METHOD as u8);
        put_binary(method.as_bytes(), &mut section);
    }
    if let Some(data) = data {
        section.push(prop::AUTH_DATA as u8);
        put_binary(data, &mut section);
    }
    if reason == 0 && section.is_empty() {
        out.extend_from_slice(&[0xF0, 0x00]);
        return;
    }
    let remaining = 1 + varint_len(section.len()) + section.len();
    put_fixed_header(0xF0, remaining, out);
    out.push(reason);
    encode_varint(section.len() as u32, out);
    out.extend_from_slice(&section);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body_of(packet: &[u8]) -> (FixedHeader, &[u8]) {
        let header = fixed_header(packet).unwrap().unwrap();
        assert_eq!(header.packet_len(), packet.len());
        (header, &packet[header.header_len..])
    }

    /// A small generator of test bytes (xorshift). The sequence is the
    /// same in each run.
    struct TestBytes(u64);

    impl TestBytes {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn bytes(&mut self, max_len: usize) -> Vec<u8> {
            let len = (self.next() as usize) % (max_len + 1);
            (0..len).map(|_| self.next() as u8).collect()
        }
    }

    fn decode_all(first: u8, body: &[u8]) {
        for level in [3u8, 4, 5] {
            let _ = decode_connect(body);
            let _ = decode_publish(first & 0x0F, body, level);
            let _ = decode_subscribe(body, level);
            let _ = decode_unsubscribe(body, level);
            for ack_kind in [kind::PUBACK, kind::PUBREC, kind::PUBREL, kind::PUBCOMP] {
                let _ = decode_ack(ack_kind, body, level);
            }
            let _ = decode_disconnect(body, level);
        }
    }

    #[test]
    fn random_bytes_do_not_panic() {
        let mut source = TestBytes(0x2545_F491_4F6C_DD1D);
        for _ in 0..300_000 {
            let packet = source.bytes(96);
            let _ = fixed_header(&packet);
            let _ = decode_varint(&packet);
            let first = packet.first().copied().unwrap_or(0);
            decode_all(first, &packet);
        }
    }

    #[test]
    fn changed_and_cut_packets_do_not_panic() {
        // Correct bodies. Each is cut at each length, and each byte is
        // changed to some other values.
        let connect_v5: Vec<u8> = {
            let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0xEE, 0, 30];
            let props = [
                17, 0, 0, 0, 9, 33, 0, 10, 34, 0, 5, 38, 0, 1, b'k', 0, 1, b'v',
            ];
            body.push(props.len() as u8);
            body.extend_from_slice(&props);
            body.extend_from_slice(&[0, 2, b'c', b'1', 0, 0, 1, b'w', 0, 2, b'h', b'i']);
            body.extend_from_slice(&[0, 1, b'u', 0, 1, b'p']);
            body
        };
        let publish_v5 = vec![
            0, 1, b't', 0, 7, 11, 35, 0, 2, 1, 1, 38, 0, 1, b'a', 0, 0, b'x',
        ];
        let subscribe_v5 = vec![0, 2, 2, 11, 42, 0, 3, b'a', b'/', b'#', 0x2D, 0, 1, b'b', 1];
        let ack_v5 = vec![0, 7, 0x10, 4, 31, 0, 1, b'r'];
        let mut source = TestBytes(0xD6E8_FEB8_6659_FD93);
        for body in [connect_v5, publish_v5, subscribe_v5, ack_v5] {
            for cut in 0..=body.len() {
                decode_all(0x32, &body[..cut]);
            }
            for index in 0..body.len() {
                for _ in 0..64 {
                    let mut changed = body.clone();
                    changed[index] = source.next() as u8;
                    decode_all(0x32, &changed);
                    decode_all(0x30, &changed);
                }
            }
        }
    }

    #[test]
    fn varint_round_trip_and_limits() {
        for value in [
            0u32,
            1,
            127,
            128,
            16_383,
            16_384,
            2_097_151,
            2_097_152,
            268_435_455,
        ] {
            let mut out = Vec::new();
            encode_varint(value, &mut out);
            assert_eq!(out.len(), varint_len(value as usize));
            assert_eq!(decode_varint(&out).unwrap(), Some((value, out.len())));
        }
        assert_eq!(decode_varint(&[0x80]).unwrap(), None);
        assert!(decode_varint(&[0x80, 0x80, 0x80, 0x80, 0x01]).is_err());
    }

    #[test]
    fn fixed_header_examines_the_flags() {
        assert_eq!(fixed_header(&[]).unwrap(), None);
        assert_eq!(fixed_header(&[0x30]).unwrap(), None);
        assert!(
            fixed_header(&[0x80, 0x00]).is_err(),
            "SUBSCRIBE needs flags 0010"
        );
        assert!(fixed_header(&[0x00, 0x00]).is_err());
        let header = fixed_header(&[0x82, 0x05]).unwrap().unwrap();
        assert_eq!(
            (header.kind, header.header_len, header.remaining),
            (8, 2, 5)
        );
    }

    #[test]
    fn connect_v4_with_will_and_credentials() {
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 0xEE, 0, 60];
        body.extend_from_slice(&[0, 2, b'c', b'1']);
        body.extend_from_slice(&[0, 1, b'w', 0, 2, b'h', b'i']);
        body.extend_from_slice(&[0, 1, b'u', 0, 1, b'p']);
        let connect = decode_connect(&body).unwrap();
        assert_eq!(connect.level, 4);
        assert!(connect.clean_start);
        assert_eq!(connect.keepalive, 60);
        assert_eq!(connect.client_id, "c1");
        assert_eq!(
            connect.will,
            Some(Will {
                topic: "w".into(),
                payload: b"hi".to_vec(),
                qos: 1,
                retain: true,
                will_delay_interval: 0,
                payload_format: 0,
                message_expiry: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            })
        );
        assert_eq!(connect.username.as_deref(), Some("u"));
        assert_eq!(connect.password.as_deref(), Some(&b"p"[..]));
        assert!(connect.properties.is_none());
    }

    #[test]
    fn connect_v5_properties() {
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 30];
        let props = [
            17, 0, 0, 0x0E, 0x10, // session expiry 3600
            33, 0, 10, // receive maximum 10
            34, 0, 5, // topic alias maximum 5
            38, 0, 1, b'k', 0, 1, b'v',
        ];
        body.push(props.len() as u8);
        body.extend_from_slice(&props);
        body.extend_from_slice(&[0, 0]);
        let connect = decode_connect(&body).unwrap();
        let p = connect.properties.unwrap();
        assert_eq!(p.session_expiry, Some(3600));
        assert_eq!(p.receive_maximum, Some(10));
        assert_eq!(p.topic_alias_maximum, Some(5));
        assert_eq!(p.maximum_packet_size, None);
        assert_eq!(p.user_properties, vec![("k".to_string(), "v".to_string())]);
        assert_eq!(connect.client_id, "");
    }

    #[test]
    fn connect_refuses_incorrect_input() {
        // Reserved flag.
        assert!(decode_connect(&[0, 4, b'M', b'Q', b'T', b'T', 4, 0x03, 0, 0, 0, 0]).is_err());
        // Unknown protocol level.
        assert_eq!(
            decode_connect(&[0, 4, b'M', b'Q', b'T', b'T', 6, 0x02, 0, 0, 0, 0]),
            Err(WireError::Unsupported("protocol level"))
        );
        // Receive maximum 0.
        let body = [
            0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 3, 33, 0, 0, 0, 0,
        ];
        assert!(decode_connect(&body).is_err());
        // A property two times.
        let body = [
            0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 6, 33, 0, 1, 33, 0, 1, 0, 0,
        ];
        assert!(decode_connect(&body).is_err());
        // Bytes after the payload.
        assert!(decode_connect(&[0, 4, b'M', b'Q', b'T', b'T', 4, 0x02, 0, 0, 0, 0, 9]).is_err());
    }

    #[test]
    fn publish_v4_round_trip() {
        let mut out = Vec::new();
        encode_publish(
            &PublishOut {
                dup: false,
                qos: 1,
                retain: true,
                topic: "a/b",
                packet_id: 7,
                alias: 0,
                subscription_id: 0,
                subscription_ids: &[],
                payload_format: 0,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                message_expiry: None,
                user_properties: &[],
                payload: b"hello",
            },
            4,
            &mut out,
        )
        .unwrap();
        assert_eq!(
            out,
            [0x33, 12, 0, 3, b'a', b'/', b'b', 0, 7, b'h', b'e', b'l', b'l', b'o']
        );
        let (header, body) = body_of(&out);
        let publish = decode_publish(header.flags, body, 4).unwrap();
        assert_eq!(publish.topic, "a/b");
        assert_eq!(publish.packet_id, 7);
        assert_eq!(publish.qos, 1);
        assert!(publish.retain);
        assert_eq!(publish.payload, b"hello");
    }

    #[test]
    fn publish_v5_always_has_the_property_length() {
        let base = PublishOut {
            dup: false,
            qos: 0,
            retain: false,
            topic: "t",
            packet_id: 0,
            alias: 0,
            subscription_id: 0,
            subscription_ids: &[],
            payload_format: 0,
            content_type: None,
            response_topic: None,
            correlation_data: None,
            message_expiry: None,
            user_properties: &[],
            payload: b"hi",
        };
        let mut out = Vec::new();
        encode_publish(&base, 5, &mut out).unwrap();
        assert_eq!(out, [0x30, 6, 0, 1, b't', 0, b'h', b'i']);

        let users = vec![(b"k".to_vec(), b"v".to_vec())];
        let mut out = Vec::new();
        encode_publish(
            &PublishOut {
                qos: 1,
                packet_id: 9,
                alias: 3,
                subscription_id: 200,
                payload_format: 1,
                message_expiry: Some(60),
                user_properties: &users,
                ..base.clone()
            },
            5,
            &mut out,
        )
        .unwrap();
        let (header, body) = body_of(&out);
        assert_eq!(header.flags, 0x02);
        // Topic, packet identifier, then the property section.
        assert_eq!(&body[..5], &[0, 1, b't', 0, 9]);
        let section_len = body[5] as usize;
        let section = &body[6..6 + section_len];
        assert_eq!(
            section,
            &[35, 0, 3, 11, 0xC8, 0x01, 1, 1, 2, 0, 0, 0, 60, 38, 0, 1, b'k', 0, 1, b'v']
        );
        assert_eq!(&body[6 + section_len..], b"hi");
    }

    #[test]
    fn publish_v5_decode_reads_the_properties() {
        // Topic "t", then 11 property bytes: alias 2, format 1 and one
        // user property with key "a" and an empty value. Payload "x".
        let body = [0, 1, b't', 11, 35, 0, 2, 1, 1, 38, 0, 1, b'a', 0, 0, b'x'];
        let publish = decode_publish(0, &body, 5).unwrap();
        assert_eq!(publish.topic, "t");
        assert_eq!(publish.alias, Some(2));
        assert_eq!(publish.payload_format, 1);
        assert_eq!(publish.message_expiry, 0);
        assert_eq!(publish.user_properties, vec![("a", "")]);
        assert_eq!(publish.payload, b"x");
    }

    #[test]
    fn publish_refuses_incorrect_input() {
        // QoS 3.
        assert!(decode_publish(0x06, &[0, 1, b't', 0, 1], 4).is_err());
        // Packet identifier 0.
        assert!(decode_publish(0x02, &[0, 1, b't', 0, 0], 4).is_err());
        // Wildcard in the topic name.
        assert!(decode_publish(0, &[0, 1, b'#'], 4).is_err());
        // Empty topic without an alias.
        assert!(decode_publish(0, &[0, 0, 0], 5).is_err());
        // A subscription identifier from a client.
        assert!(decode_publish(0, &[0, 1, b't', 2, 11, 42, b'h'], 5).is_err());
        // An empty topic with an alias is correct.
        let publish = decode_publish(0, &[0, 0, 3, 35, 0, 4, b'p'], 5).unwrap();
        assert_eq!(
            (publish.topic, publish.alias, publish.payload),
            ("", Some(4), &b"p"[..])
        );
    }

    #[test]
    fn subscribe_v4_and_v5() {
        let body = [0, 9, 0, 3, b'a', b'/', b'#', 1, 0, 1, b'b', 0];
        let sub = decode_subscribe(&body, 4).unwrap();
        assert_eq!(sub.packet_id, 9);
        assert_eq!(sub.subscription_id, 0);
        assert_eq!(sub.filters, vec![("a/#", 1), ("b", 0)]);

        let body = [0, 2, 2, 11, 42, 0, 1, b't', 0x2D];
        let sub = decode_subscribe(&body, 5).unwrap();
        assert_eq!(sub.subscription_id, 42);
        assert_eq!(sub.filters, vec![("t", 0x2D)]);

        assert!(decode_subscribe(&[0, 1], 4).is_err(), "no filter");
        assert!(
            decode_subscribe(&[0, 0, 0, 1, b't', 0], 4).is_err(),
            "identifier 0"
        );
        assert!(decode_subscribe(&[0, 2, 2, 11, 0, 0, 1, b't', 0], 5).is_err());
    }

    #[test]
    fn unsubscribe_and_unsuback() {
        let unsub = decode_unsubscribe(&[0, 5, 0, 1, b'a', 0, 1, b'b'], 4).unwrap();
        assert_eq!(unsub.packet_id, 5);
        assert_eq!(unsub.filters, vec!["a", "b"]);
        let unsub = decode_unsubscribe(&[0, 5, 0, 0, 1, b'a'], 5).unwrap();
        assert_eq!(unsub.filters, vec!["a"]);
        let mut out = Vec::new();
        encode_unsuback(5, &[0, 17], 4, &mut out);
        assert_eq!(out, [0xB0, 2, 0, 5]);
        let mut out = Vec::new();
        encode_unsuback(5, &[0, 17], 5, &mut out);
        assert_eq!(out, [0xB0, 5, 0, 5, 0, 0, 17]);
    }

    #[test]
    fn acknowledgements() {
        assert_eq!(decode_ack(kind::PUBACK, &[0, 7], 4).unwrap(), (7, 0));
        assert_eq!(
            decode_ack(kind::PUBACK, &[0, 7, 0x10], 5).unwrap(),
            (7, 0x10)
        );
        assert_eq!(
            decode_ack(kind::PUBREC, &[0, 7, 0x10, 0], 5).unwrap(),
            (7, 0x10)
        );
        assert!(decode_ack(kind::PUBACK, &[0, 7, 0], 4).is_err());
        assert!(decode_ack(kind::PUBACK, &[0, 0], 4).is_err());
        let mut out = Vec::new();
        encode_ack(kind::PUBACK, 7, 0, 4, &mut out);
        encode_ack(kind::PUBREL, 7, 0, 5, &mut out);
        encode_ack(kind::PUBREC, 7, 0x97, 5, &mut out);
        encode_ack(kind::PUBREC, 7, 0x97, 4, &mut out);
        assert_eq!(
            out,
            [0x40, 2, 0, 7, 0x62, 2, 0, 7, 0x50, 3, 0, 7, 0x97, 0x50, 2, 0, 7]
        );
    }

    #[test]
    fn connack_suback_ping_disconnect() {
        let mut out = Vec::new();
        encode_connack(true, 0, 4, &mut out);
        assert_eq!(out, [0x20, 2, 1, 0]);

        let users = vec![("k".to_string(), "v".to_string())];
        let mut out = Vec::new();
        encode_connack_v5(
            false,
            0,
            &ConnackProperties {
                topic_alias_maximum: Some(8),
                user_properties: &users,
                ..ConnackProperties::default()
            },
            &mut out,
        );
        assert_eq!(
            out,
            [0x20, 13, 0, 0, 10, 34, 0, 8, 38, 0, 1, b'k', 0, 1, b'v']
        );

        let mut out = Vec::new();
        encode_suback(3, &[0, 0x80], 4, &mut out);
        encode_suback(3, &[1, 0x8F], 5, &mut out);
        assert_eq!(out, [0x90, 4, 0, 3, 0, 0x80, 0x90, 5, 0, 3, 0, 1, 0x8F]);

        let mut out = Vec::new();
        encode_pingresp(&mut out);
        encode_disconnect_v5(0x94, &mut out);
        encode_disconnect_v5(0, &mut out);
        assert_eq!(out, [0xD0, 0, 0xE0, 1, 0x94, 0xE0, 0]);

        assert_eq!(
            decode_disconnect(&[], 4).unwrap(),
            Disconnect {
                reason: 0,
                session_expiry: None
            }
        );
        assert_eq!(
            decode_disconnect(&[4], 5).unwrap(),
            Disconnect {
                reason: 4,
                session_expiry: None
            }
        );
        assert_eq!(
            decode_disconnect(&[4, 0], 5).unwrap(),
            Disconnect {
                reason: 4,
                session_expiry: None
            }
        );
        assert!(decode_disconnect(&[4], 4).is_err());
    }

    #[test]
    fn remaining_length_known_vectors() {
        // Exact bytes from the specification examples.
        let vectors: &[(u32, &[u8])] = &[
            (0, &[0]),
            (127, &[127]),
            (128, &[0x80, 0x01]),
            (16_383, &[0xFF, 0x7F]),
            (16_384, &[0x80, 0x80, 0x01]),
            (2_097_151, &[0xFF, 0xFF, 0x7F]),
            (2_097_152, &[0x80, 0x80, 0x80, 0x01]),
            (268_435_455, &[0xFF, 0xFF, 0xFF, 0x7F]),
        ];
        for (value, bytes) in vectors {
            let mut out = Vec::new();
            encode_varint(*value, &mut out);
            assert_eq!(&out, bytes);
            assert_eq!(decode_varint(&out).unwrap(), Some((*value, out.len())));
        }
    }

    #[test]
    fn concatenated_packets_split_at_packet_len() {
        // Two packets in one buffer: the first header gives its length,
        // and the rest parses as the second packet.
        let both = [0xC0u8, 0x00, 0xD0, 0x00];
        let first = fixed_header(&both).unwrap().unwrap();
        assert_eq!((first.kind, first.packet_len()), (12, 2));
        let second = fixed_header(&both[first.packet_len()..]).unwrap().unwrap();
        assert_eq!((second.kind, second.packet_len()), (13, 2));
        // A trailing byte stays in the buffer after the first packet.
        let trailing = [0xC0u8, 0x00, 0xFF];
        let head = fixed_header(&trailing).unwrap().unwrap();
        assert_eq!(head.packet_len(), 2);
        assert_eq!(&trailing[head.packet_len()..], &[0xFF]);
    }

    #[test]
    fn five_byte_remaining_length_is_malformed() {
        // A fourth length byte with the continue bit set needs a fifth
        // byte, which the specification forbids.
        assert!(fixed_header(&[0x30, 0xFF, 0xFF, 0xFF, 0x80, 0x00]).is_err());
        assert!(decode_varint(&[0x80, 0x80, 0x80, 0x80, 0x01]).is_err());
        // A cut length needs more bytes instead of an error.
        assert_eq!(fixed_header(&[0x10, 0x80]).unwrap(), None);
    }

    #[test]
    fn fixed_header_flags_for_each_packet_type() {
        // Each correct first byte parses; each wrong flag fails.
        let good: &[u8] = &[
            0x10, 0x20, 0x30, 0x33, 0x3B, 0x40, 0x50, 0x62, 0x70, 0x82, 0x90, 0xA2, 0xB0, 0xC0,
            0xD0, 0xE0, 0xF0,
        ];
        for first in good {
            let packet = [*first, 0x00];
            let header = fixed_header(&packet).unwrap().unwrap();
            assert_eq!(header.packet_len(), 2);
        }
        let bad: &[u8] = &[
            0x17, 0x21, 0x41, 0x51, 0x60, 0x72, 0x80, 0x91, 0xA0, 0xB1, 0xC1, 0xD2, 0xE4, 0xF1,
        ];
        for first in bad {
            assert!(fixed_header(&[*first, 0x00]).is_err());
        }
        // Type 0 is reserved on the wire.
        assert!(fixed_header(&[0x00, 0x00]).is_err());
        // Type 15 (AUTH) decodes here; the connection refuses it later.
        let auth = fixed_header(&[0xF0, 0x00]).unwrap().unwrap();
        assert_eq!(auth.kind, 15);
    }

    #[test]
    fn connect_level_3_decodes_and_unknown_levels_fail() {
        // Level 3 uses the old protocol name and no properties.
        let mut body = vec![0, 6, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0x02, 0, 60];
        body.extend_from_slice(&[0, 1, b'a']);
        let connect = decode_connect(&body).unwrap();
        assert_eq!(connect.level, 3);
        assert_eq!(connect.client_id, "a");
        assert!(connect.properties.is_none());
        // An unknown level with the new name fails as unsupported.
        let mut bad = vec![0, 4, b'M', b'Q', b'T', b'T', 6, 0x02, 0, 60];
        bad.extend_from_slice(&[0, 1, b'a']);
        assert_eq!(
            decode_connect(&bad),
            Err(WireError::Unsupported("protocol level"))
        );
        // An unknown name fails as malformed.
        let mut name = vec![0, 4, b'X', b'Q', b'T', b'T', 4, 0x02, 0, 60];
        name.extend_from_slice(&[0, 1, b'a']);
        assert!(decode_connect(&name).is_err());
    }

    #[test]
    fn alias_vectors_and_subscribe_options_ride_through() {
        // A registered alias decodes with its number.
        let body = [0, 1, b't', 3, 35, 0, 7, b'h', b'i'];
        let publish = decode_publish(0, &body, 5).unwrap();
        assert_eq!(publish.alias, Some(7));
        // Alias 0 decodes as Some(0); the caller refuses it with 0x94.
        let body = [0, 1, b't', 3, 35, 0, 0, b'h', b'i'];
        let publish = decode_publish(0, &body, 5).unwrap();
        assert_eq!(publish.alias, Some(0));
        // An empty topic with an alias resolves through the reference.
        let body = [0, 0, 3, 35, 0, 4, b'p'];
        let publish = decode_publish(0, &body, 5).unwrap();
        assert_eq!((publish.topic, publish.alias), ("", Some(4)));
        // MQTT 5.0 [MQTT-3.8.3-5]: reserved option bits (6..7) are a Malformed Packet (0x81).
        assert!(matches!(
            decode_subscribe(&[0, 7, 0, 0, 1, b'a', 0xC1], 5),
            Err(WireError::Malformed(_))
        ));
        // MQTT 5.0 §3.8.3.1: Retain Handling = 3 (0x30) is a Protocol Error (0x82).
        assert!(matches!(
            decode_subscribe(&[0, 7, 0, 0, 1, b'a', 0x30], 5),
            Err(WireError::Protocol(_))
        ));
        // A long SUBACK uses the multibyte length form.
        let mut out = Vec::new();
        encode_suback(7, &[0u8; 126], 4, &mut out);
        assert_eq!(&out[..3], &[0x90, 0x80, 0x01]);
        assert_eq!(out.len(), 3 + 128);
    }

    #[test]
    fn user_property_limits_fail_closed() {
        // Seventeen user properties exceed the bound of sixteen.
        let mut section = Vec::new();
        for _ in 0..17 {
            section.extend_from_slice(&[38, 0, 1, b'k', 0, 1, b'v']);
        }
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 60];
        body.push(section.len() as u8);
        body.extend_from_slice(&section);
        body.extend_from_slice(&[0, 1, b'a']);
        assert!(decode_connect(&body).is_err());
        // A key of 1025 bytes exceeds the bound of 1024.
        let mut big = vec![38];
        big.extend_from_slice(&1025u16.to_be_bytes());
        big.extend_from_slice(&[b'k'; 1025]);
        big.extend_from_slice(&[0, 1, b'v']);
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 60];
        encode_varint(big.len() as u32, &mut body);
        body.extend_from_slice(&big);
        body.extend_from_slice(&[0, 1, b'a']);
        assert!(decode_connect(&body).is_err());
    }

    #[test]
    fn connack_vectors_for_both_levels() {
        // Level 4 shapes: presence bit plus return code.
        let vectors: &[(bool, u8, [u8; 4])] = &[
            (false, 0, [0x20, 0x02, 0x00, 0x00]),
            (true, 0, [0x20, 0x02, 0x01, 0x00]),
            (false, 4, [0x20, 0x02, 0x00, 0x04]),
            (true, 2, [0x20, 0x02, 0x01, 0x02]),
        ];
        for (present, code, bytes) in vectors {
            let mut out = Vec::new();
            encode_connack(*present, *code, 4, &mut out);
            assert_eq!(&out, bytes);
        }
        // Level 5 with every property kind: the section carries each
        // identifier once, in the encoder order.
        let users = vec![("k".to_string(), "v".to_string())];
        let mut out = Vec::new();
        encode_connack_v5(
            false,
            0,
            &ConnackProperties {
                session_expiry: Some(3600),
                receive_maximum: Some(100),
                maximum_packet_size: Some(65536),
                topic_alias_maximum: Some(10),
                assigned_client_id: Some("auto-9"),
                reason_string: Some("ok"),
                user_properties: &users,
                ..ConnackProperties::default()
            },
            &mut out,
        );
        assert_eq!(&out[..3], &[0x20, 40, 0x00]);
        let body = &out[2..];
        assert!(body.windows(3).any(|w| w == [34, 0, 10]));
        assert!(body.windows(3).any(|w| w == [33, 0, 100]));
        assert!(body.windows(5).any(|w| w == [39, 0, 1, 0, 0]));
        assert!(body
            .windows(9)
            .any(|w| w == [18, 0, 6, b'a', b'u', b't', b'o', b'-', b'9']));
    }

    #[test]
    fn auth_round_trip_carries_reason_method_and_data() {
        let mut out = Vec::new();
        encode_auth(0x19, Some("JWT"), Some(b"token"), &mut out);
        assert_eq!(out[0] & 0xF0, 0xF0);
        let header = fixed_header(&out).unwrap().expect("complete packet");
        let auth = decode_auth(&out[header.header_len..], 5).expect("AUTH decodes");
        assert_eq!(auth.reason, 0x19);
        assert_eq!(auth.properties.auth_method.as_deref(), Some("JWT"));
        assert_eq!(auth.properties.auth_data.as_deref(), Some(&b"token"[..]));
        // A success without properties uses the empty body form.
        let mut out = Vec::new();
        encode_auth(0, None, None, &mut out);
        assert_eq!(out, [0xF0, 0x00]);
        assert_eq!(decode_auth(&[], 5).expect("empty body").reason, 0);
        // AUTH is not an MQTT 3.1.1 packet.
        assert!(decode_auth(&[], 4).is_err());
    }

    #[test]
    fn decodes_will_delay_interval_property() {
        let mut body = Vec::new();
        body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 5, 0x06, 0x00, 30]);
        body.push(0); // connect properties len
        body.extend_from_slice(&[0x00, 0x02, b'c', b'1']);
        // will properties: len=5, id=0x18 (24), u32=42
        body.extend_from_slice(&[5, 0x18, 0, 0, 0, 42]);
        body.extend_from_slice(&[0x00, 0x01, b'w']);
        body.extend_from_slice(&[0x00, 0x02, b'h', b'i']);
        let connect = decode_connect(&body).expect("valid v5 connect with will delay");
        assert_eq!(connect.will.expect("will").will_delay_interval, 42);
    }

    #[test]
    fn rejects_duplicate_and_truncated_will_delay_interval() {
        let mut dup = Vec::new();
        dup.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 5, 0x06, 0x00, 30, 0]);
        dup.extend_from_slice(&[0x00, 0x02, b'c', b'1']);
        dup.extend_from_slice(&[10, 0x18, 0, 0, 0, 1, 0x18, 0, 0, 0, 2]);
        dup.extend_from_slice(&[0x00, 0x01, b'w', 0x00, 0x01, b'x']);
        assert_eq!(
            decode_connect(&dup),
            Err(WireError::Protocol("duplicate will delay interval"))
        );

        let mut trunc = Vec::new();
        trunc.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 5, 0x06, 0x00, 30, 0]);
        trunc.extend_from_slice(&[0x00, 0x02, b'c', b'1']);
        trunc.extend_from_slice(&[3, 0x18, 0, 1]);
        trunc.extend_from_slice(&[0x00, 0x01, b'w', 0x00, 0x01, b'x']);
        assert_eq!(
            decode_connect(&trunc),
            Err(WireError::Malformed("truncated will delay interval"))
        );
    }

    #[test]
    fn encode_publish_rejects_oversized_remaining() {
        let payload = vec![0u8; MAX_REMAINING];
        let mut out = Vec::new();
        let err = encode_publish(
            &PublishOut {
                dup: false,
                qos: 0,
                retain: false,
                topic: "t",
                packet_id: 0,
                alias: 0,
                subscription_id: 0,
                subscription_ids: &[],
                payload_format: 0,
                message_expiry: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: &[],
                payload: &payload,
            },
            4,
            &mut out,
        )
        .unwrap_err();
        assert!(matches!(err, WireError::Malformed(_)));
        assert!(out.is_empty());
    }

    #[test]
    fn varint_rejects_non_minimal_encodings() {
        for overlong in [
            &[0x80u8, 0x00][..],
            &[0x81, 0x00],
            &[0xFF, 0x00],
            &[0x80, 0x80, 0x00],
            &[0x80, 0x80, 0x80, 0x00],
        ] {
            assert_eq!(
                decode_varint(overlong),
                Err(WireError::Malformed("non-minimal variable byte integer")),
                "overlong varint {overlong:?} must be rejected as malformed"
            );
        }
        // Minimal multi-byte encodings stay accepted.
        assert_eq!(decode_varint(&[0x00]).unwrap(), Some((0, 1)));
        assert_eq!(decode_varint(&[0x80, 0x01]).unwrap(), Some((128, 2)));
        assert_eq!(
            decode_varint(&[0x80, 0x80, 0x01]).unwrap(),
            Some((16_384, 3))
        );
        assert_eq!(
            decode_varint(&[0x80, 0x80, 0x80, 0x01]).unwrap(),
            Some((2_097_152, 4))
        );
    }

    #[test]
    fn connect_validates_will_topic_for_all_levels() {
        // v3.1.1 with empty will topic and wildcard will topics.
        for bad_topic in ["", "a/#", "a/+/b"] {
            let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 0x06, 0, 30];
            body.extend_from_slice(&[0, 2, b'c', b'1']);
            body.extend_from_slice(&(bad_topic.len() as u16).to_be_bytes());
            body.extend_from_slice(bad_topic.as_bytes());
            body.extend_from_slice(&[0, 1, b'x']);
            assert_eq!(
                decode_connect(&body),
                Err(WireError::Protocol("invalid will topic")),
                "v3.1.1 will topic {bad_topic:?} must fail"
            );
        }
        // v3.1 with wildcard will topic.
        let mut body_v31 = vec![0, 6, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0x06, 0, 30];
        body_v31.extend_from_slice(&[0, 2, b'c', b'1']);
        body_v31.extend_from_slice(&[0, 3, b'a', b'/', b'#']);
        body_v31.extend_from_slice(&[0, 1, b'x']);
        assert_eq!(
            decode_connect(&body_v31),
            Err(WireError::Protocol("invalid will topic"))
        );
        // v5 with wildcard will topic.
        let mut body_v5 = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x06, 0, 30, 0];
        body_v5.extend_from_slice(&[0, 2, b'c', b'1', 0]);
        body_v5.extend_from_slice(&[0, 3, b'a', b'/', b'+']);
        body_v5.extend_from_slice(&[0, 1, b'x']);
        assert_eq!(
            decode_connect(&body_v5),
            Err(WireError::Protocol("invalid will topic"))
        );
    }

    #[test]
    fn v5_duplicate_and_invalid_properties_return_protocol_error() {
        // RECEIVE_MAXIMUM == 0 -> Protocol
        let body = [
            0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 3, 33, 0, 0, 0, 0,
        ];
        assert!(matches!(decode_connect(&body), Err(WireError::Protocol(_))));
        // MAXIMUM_PACKET_SIZE == 0 -> Protocol
        let body = [
            0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 5, 39, 0, 0, 0, 0, 0, 0,
        ];
        assert!(matches!(decode_connect(&body), Err(WireError::Protocol(_))));
        // REQUEST_RESPONSE_INFO > 1 -> Protocol
        let body = [0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 2, 25, 2, 0, 0];
        assert!(matches!(decode_connect(&body), Err(WireError::Protocol(_))));
        // REQUEST_PROBLEM_INFO > 1 -> Protocol
        let body = [0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 2, 23, 2, 0, 0];
        assert!(matches!(decode_connect(&body), Err(WireError::Protocol(_))));
        // AUTH_DATA without AUTH_METHOD -> Protocol
        let body = [
            0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 4, 22, 0, 1, b'x', 0, 0,
        ];
        assert_eq!(
            decode_connect(&body),
            Err(WireError::Protocol("authentication data without a method"))
        );
        // Duplicate CONNECT property -> Protocol
        let body = [
            0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 0, 6, 33, 0, 1, 33, 0, 2, 0, 0,
        ];
        assert!(matches!(decode_connect(&body), Err(WireError::Protocol(_))));
        // Duplicate PUBLISH property -> Protocol
        let pub_dup = [0, 1, b't', 4, 1, 0, 1, 0];
        assert!(matches!(
            decode_publish(0, &pub_dup, 5),
            Err(WireError::Protocol(_))
        ));
        // SUBSCRIBE SUBSCRIPTION_ID == 0 and duplicate -> Protocol
        let sub_zero = [0, 1, 2, 11, 0, 0, 1, b't', 0];
        assert!(matches!(
            decode_subscribe(&sub_zero, 5),
            Err(WireError::Protocol(_))
        ));
        let sub_dup = [0, 1, 4, 11, 1, 11, 2, 0, 1, b't', 0];
        assert!(matches!(
            decode_subscribe(&sub_dup, 5),
            Err(WireError::Protocol(_))
        ));
        // Duplicate REASON_STRING in ACK -> Protocol
        let ack_dup = [0, 7, 0x00, 8, 31, 0, 1, b'a', 31, 0, 1, b'b'];
        assert!(matches!(
            decode_ack(kind::PUBACK, &ack_dup, 5),
            Err(WireError::Protocol(_))
        ));
    }

    #[test]
    fn ack_and_auth_reason_code_tables_enforced() {
        for ack_kind in [kind::PUBACK, kind::PUBREC] {
            for valid in [0x00u8, 0x10, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99] {
                assert_eq!(
                    decode_ack(ack_kind, &[0, 5, valid], 5),
                    Ok((5, valid)),
                    "kind {ack_kind} must accept reason {valid:#04x}"
                );
            }
            for invalid in [0x01u8, 0x04, 0x18, 0x81, 0x82, 0x92, 0xFF] {
                assert_eq!(
                    decode_ack(ack_kind, &[0, 5, invalid], 5),
                    Err(WireError::Protocol("invalid acknowledgement reason code")),
                    "kind {ack_kind} must reject reason {invalid:#04x}"
                );
            }
        }
        for ack_kind in [kind::PUBREL, kind::PUBCOMP] {
            for valid in [0x00u8, 0x92] {
                assert_eq!(
                    decode_ack(ack_kind, &[0, 5, valid], 5),
                    Ok((5, valid)),
                    "kind {ack_kind} must accept reason {valid:#04x}"
                );
            }
            for invalid in [0x10u8, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99, 0xFF] {
                assert_eq!(
                    decode_ack(ack_kind, &[0, 5, invalid], 5),
                    Err(WireError::Protocol("invalid acknowledgement reason code")),
                    "kind {ack_kind} must reject reason {invalid:#04x}"
                );
            }
        }
        for valid in [0x00u8, 0x18, 0x19] {
            assert_eq!(
                decode_auth(&[valid, 0], 5)
                    .expect("valid AUTH reason")
                    .reason,
                valid
            );
        }
        for invalid in [0x01u8, 0x04, 0x10, 0x80, 0x82, 0x87, 0xFF] {
            assert_eq!(
                decode_auth(&[invalid, 0], 5),
                Err(WireError::Protocol("invalid AUTH reason code")),
                "AUTH must reject reason {invalid:#04x}"
            );
        }
    }

    #[test]
    fn disconnect_rejects_client_server_reference() {
        // Reason 0x00, props len 5, SERVER_REFERENCE (0x1C), "s1"
        let body = [0x00, 5, 0x1C, 0, 2, b's', b'1'];
        assert_eq!(
            decode_disconnect(&body, 5),
            Err(WireError::Protocol(
                "server reference is not permitted from a client"
            ))
        );
    }

    #[test]
    fn connack_v5_encodes_optional_server_capability_properties() {
        let mut out = Vec::new();
        encode_connack_v5(
            false,
            0,
            &ConnackProperties {
                server_keep_alive: Some(120),
                response_information: Some("reply/base"),
                maximum_qos: Some(1),
                retain_available: Some(true),
                wildcard_subscription_available: Some(false),
                subscription_identifiers_available: Some(true),
                shared_subscription_available: Some(false),
                server_reference: Some("mqtt-backup.example"),
                ..ConnackProperties::default()
            },
            &mut out,
        );
        let (header, body) = body_of(&out);
        assert_eq!(header.kind, kind::CONNACK);
        assert_eq!(body[0], 0);
        assert_eq!(body[1], 0);
        let (prop_len, used) = decode_varint(&body[2..]).unwrap().unwrap();
        let section = &body[2 + used..2 + used + prop_len as usize];
        let mut seen = Vec::new();
        walk_properties(section, |id, val| {
            match (id, val) {
                (prop::SERVER_KEEP_ALIVE, PropValue::U16(v)) => {
                    assert_eq!(v, 120);
                    seen.push(id);
                }
                (prop::RESPONSE_INFORMATION, PropValue::Text(v)) => {
                    assert_eq!(v, "reply/base");
                    seen.push(id);
                }
                (prop::MAXIMUM_QOS, PropValue::Byte(v)) => {
                    assert_eq!(v, 1);
                    seen.push(id);
                }
                (prop::RETAIN_AVAILABLE, PropValue::Byte(v)) => {
                    assert_eq!(v, 1);
                    seen.push(id);
                }
                (prop::WILDCARD_SUBSCRIPTION_AVAILABLE, PropValue::Byte(v)) => {
                    assert_eq!(v, 0);
                    seen.push(id);
                }
                (prop::SUBSCRIPTION_IDENTIFIERS_AVAILABLE, PropValue::Byte(v)) => {
                    assert_eq!(v, 1);
                    seen.push(id);
                }
                (prop::SHARED_SUBSCRIPTION_AVAILABLE, PropValue::Byte(v)) => {
                    assert_eq!(v, 0);
                    seen.push(id);
                }
                (prop::SERVER_REFERENCE, PropValue::Text(v)) => {
                    assert_eq!(v, "mqtt-backup.example");
                    seen.push(id);
                }
                _ => panic!("unexpected property id {id}"),
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            vec![
                prop::SERVER_KEEP_ALIVE,
                prop::RESPONSE_INFORMATION,
                prop::MAXIMUM_QOS,
                prop::RETAIN_AVAILABLE,
                prop::WILDCARD_SUBSCRIPTION_AVAILABLE,
                prop::SUBSCRIPTION_IDENTIFIERS_AVAILABLE,
                prop::SHARED_SUBSCRIPTION_AVAILABLE,
                prop::SERVER_REFERENCE,
            ]
        );

        // [MQTT-3.2.2-9]: Maximum QoS value 2 must not be emitted on the wire.
        let mut qos2_out = Vec::new();
        encode_connack_v5(
            false,
            0,
            &ConnackProperties {
                maximum_qos: Some(2),
                ..ConnackProperties::default()
            },
            &mut qos2_out,
        );
        assert_eq!(qos2_out, [0x20, 0x03, 0x00, 0x00, 0x00]);
    }

    #[test]
    fn connack_v5_bounded_drops_user_properties_then_reason_string() {
        let users = vec![("trace".to_string(), "1234567890abcdef".to_string())];
        let props = ConnackProperties {
            receive_maximum: Some(100),
            maximum_packet_size: Some(65536),
            reason_string: Some("Bad User Name or Password"),
            user_properties: &users,
            ..ConnackProperties::default()
        };
        let mut full = Vec::new();
        encode_connack_v5(false, 0x86, &props, &mut full);

        let mut no_users = Vec::new();
        encode_connack_v5(
            false,
            0x86,
            &ConnackProperties {
                user_properties: &[],
                ..props.clone()
            },
            &mut no_users,
        );
        let mut no_reason = Vec::new();
        encode_connack_v5(
            false,
            0x86,
            &ConnackProperties {
                user_properties: &[],
                reason_string: None,
                ..props.clone()
            },
            &mut no_reason,
        );
        assert!(no_reason.len() < no_users.len() && no_users.len() < full.len());

        // Cap fits reason string without user properties: drops user properties only.
        let mut bounded_mid = Vec::new();
        encode_connack_v5_bounded(false, 0x86, &props, no_users.len() as u32, &mut bounded_mid);
        assert_eq!(bounded_mid, no_users);

        // Cap excludes both user properties and reason string: drops both.
        let mut bounded_small = Vec::new();
        encode_connack_v5_bounded(
            false,
            0x86,
            &props,
            no_reason.len() as u32,
            &mut bounded_small,
        );
        assert_eq!(bounded_small, no_reason);

        // Tiny cap (8 bytes): drops optional properties so minimal 5-byte failure CONNACK fits.
        let mut bounded_tiny = Vec::new();
        encode_connack_v5_bounded(false, 0x86, &props, 8, &mut bounded_tiny);
        assert_eq!(bounded_tiny, [0x20, 0x03, 0x00, 0x86, 0x00]);
    }

    #[test]
    fn request_problem_info_suppresses_ack_suback_unsuback_problem_props() {
        let users = vec![("k".to_string(), "v".to_string())];
        let problem = ProblemInfo {
            reason_string: Some("denied"),
            user_properties: &users,
        };

        let mut ack_allowed = Vec::new();
        encode_ack_v5(kind::PUBACK, 7, 0x87, &problem, true, &mut ack_allowed);
        assert!(ack_allowed.len() > 5);

        let mut ack_suppressed = Vec::new();
        encode_ack_v5(kind::PUBACK, 7, 0x87, &problem, false, &mut ack_suppressed);
        assert_eq!(ack_suppressed, [0x40, 0x03, 0x00, 0x07, 0x87]);

        let mut sub_allowed = Vec::new();
        encode_suback_v5(9, &[0x87], &problem, true, &mut sub_allowed);
        assert!(sub_allowed.len() > 6);

        let mut sub_suppressed = Vec::new();
        encode_suback_v5(9, &[0x87], &problem, false, &mut sub_suppressed);
        assert_eq!(sub_suppressed, [0x90, 0x04, 0x00, 0x09, 0x00, 0x87]);

        let mut unsub_allowed = Vec::new();
        encode_unsuback_v5(10, &[0x87], &problem, true, &mut unsub_allowed);
        assert!(unsub_allowed.len() > 6);

        let mut unsub_suppressed = Vec::new();
        encode_unsuback_v5(10, &[0x87], &problem, false, &mut unsub_suppressed);
        assert_eq!(unsub_suppressed, [0xB0, 0x04, 0x00, 0x0A, 0x00, 0x87]);
    }

    #[test]
    fn decodes_all_will_properties_in_order() {
        let mut will_props = Vec::new();
        will_props.extend_from_slice(&[prop::WILL_DELAY_INTERVAL as u8, 0, 0, 0, 5]);
        will_props.extend_from_slice(&[prop::PAYLOAD_FORMAT as u8, 1]);
        will_props.extend_from_slice(&[prop::MESSAGE_EXPIRY as u8, 0, 0, 0, 120]);
        will_props.extend_from_slice(&[prop::CONTENT_TYPE as u8, 0, 10]);
        will_props.extend_from_slice(b"text/plain");
        will_props.extend_from_slice(&[prop::RESPONSE_TOPIC as u8, 0, 7]);
        will_props.extend_from_slice(b"resp/w1");
        will_props.extend_from_slice(&[prop::CORRELATION_DATA as u8, 0, 4, 0xDE, 0xAD, 0xBE, 0xEF]);
        will_props.extend_from_slice(&[prop::USER_PROPERTY as u8, 0, 1, b'k', 0, 1, b'1']);
        will_props.extend_from_slice(&[prop::USER_PROPERTY as u8, 0, 1, b'k', 0, 1, b'2']);
        will_props.extend_from_slice(&[prop::USER_PROPERTY as u8, 0, 1, b'a', 0, 1, b'z']);

        let mut body = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 5, 0x06, 0x00, 30, 0];
        body.extend_from_slice(&[0x00, 0x02, b'c', b'1']);
        encode_varint(will_props.len() as u32, &mut body);
        body.extend_from_slice(&will_props);
        body.extend_from_slice(&[0x00, 0x04]);
        body.extend_from_slice(b"w/t1");
        body.extend_from_slice(&[0x00, 0x03]);
        body.extend_from_slice(b"bye");

        let connect = decode_connect(&body).expect("valid connect with full will props");
        let will = connect.will.expect("will");
        assert_eq!(will.will_delay_interval, 5);
        assert_eq!(will.payload_format, 1);
        assert_eq!(will.message_expiry, Some(120));
        assert_eq!(will.content_type.as_deref(), Some("text/plain"));
        assert_eq!(will.response_topic.as_deref(), Some("resp/w1"));
        assert_eq!(
            will.correlation_data.as_deref(),
            Some(&[0xDE, 0xAD, 0xBE, 0xEF][..])
        );
        assert_eq!(
            will.user_properties,
            vec![
                ("k".to_string(), "1".to_string()),
                ("k".to_string(), "2".to_string()),
                ("a".to_string(), "z".to_string()),
            ]
        );
    }

    #[test]
    fn encode_publish_explicit_zero_message_expiry() {
        let mut out = Vec::new();
        encode_publish(
            &PublishOut {
                dup: false,
                qos: 0,
                retain: false,
                topic: "t",
                packet_id: 0,
                alias: 0,
                subscription_id: 0,
                subscription_ids: &[],
                payload_format: 0,
                message_expiry: Some(0),
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: &[],
                payload: b"x",
            },
            5,
            &mut out,
        )
        .expect("encode");
        let (header, body) = body_of(&out);
        assert_eq!(&body[3..9], &[5, 0x02, 0x00, 0x00, 0x00, 0x00]);
        let decoded = decode_publish(header.flags, body, 5).expect("decode");
        assert_eq!(decoded.message_expiry, 0);
        assert!(decoded.message_expiry_present);
        assert!(!decoded.payload_format_present);
    }

    #[test]
    fn decode_publish_distinguishes_explicit_zero_payload_format_from_absent() {
        // Topic "t", properties [0x01, 0x00] (explicit PFI = 0), empty payload.
        let explicit_zero = [0x00, 0x01, b't', 0x02, 0x01, 0x00];
        let decoded = decode_publish(0, &explicit_zero, 5).expect("decode explicit PFI=0");
        assert_eq!(decoded.payload_format, 0);
        assert!(decoded.payload_format_present);

        // Topic "t", properties [] (absent PFI), empty payload.
        let absent = [0x00, 0x01, b't', 0x00];
        let decoded_absent = decode_publish(0, &absent, 5).expect("decode absent PFI");
        assert_eq!(decoded_absent.payload_format, 0);
        assert!(!decoded_absent.payload_format_present);

        // Topic "t", properties [0x01, 0x01] (explicit PFI = 1), empty payload.
        let explicit_one = [0x00, 0x01, b't', 0x02, 0x01, 0x01];
        let decoded_one = decode_publish(0, &explicit_one, 5).expect("decode explicit PFI=1");
        assert_eq!(decoded_one.payload_format, 1);
        assert!(decoded_one.payload_format_present);
    }

    #[test]
    fn decode_publish_allows_large_and_many_user_properties() {
        let big_val = "v".repeat(2048);
        let users: Vec<(Vec<u8>, Vec<u8>)> = (0..20)
            .map(|i| (format!("k{i}").into_bytes(), big_val.as_bytes().to_vec()))
            .collect();
        let mut out = Vec::new();
        encode_publish(
            &PublishOut {
                dup: false,
                qos: 0,
                retain: false,
                topic: "t",
                packet_id: 0,
                alias: 0,
                subscription_id: 0,
                subscription_ids: &[],
                payload_format: 0,
                message_expiry: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: &users,
                payload: b"ok",
            },
            5,
            &mut out,
        )
        .expect("encode");
        let (header, body) = body_of(&out);
        let decoded = decode_publish(header.flags, body, 5).expect("decode");
        assert_eq!(decoded.user_properties.len(), 20);
        assert_eq!(decoded.user_properties[0], ("k0", big_val.as_str()));
        assert_eq!(decoded.user_properties[19], ("k19", big_val.as_str()));
    }

    #[test]
    fn utf8_rejects_all_c0_c1_controls_and_unicode_non_characters() {
        let check_rejected = |ch: char| {
            let s = format!("a{ch}b");
            let bytes = s.as_bytes();
            let mut buf = Vec::with_capacity(2 + bytes.len());
            buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
            buf.extend_from_slice(bytes);
            let mut reader = Reader::new(&buf);
            let err = reader.utf8().unwrap_err();
            assert!(
                matches!(err, WireError::Malformed(_)),
                "expected Malformed for U+{:04X}, got {err:?}",
                ch as u32
            );
        };

        for cp in 0x0000u32..=0x001F {
            check_rejected(char::from_u32(cp).unwrap());
        }
        for cp in 0x007Fu32..=0x009F {
            check_rejected(char::from_u32(cp).unwrap());
        }
        for cp in 0xFDD0u32..=0xFDEF {
            check_rejected(char::from_u32(cp).unwrap());
        }
        for plane in 0u32..=0x10 {
            let base = plane << 16;
            check_rejected(char::from_u32(base | 0xFFFE).unwrap());
            check_rejected(char::from_u32(base | 0xFFFF).unwrap());
        }

        for ch in [
            ' ',
            '~',
            '\u{00A0}',
            '\u{FDCF}',
            '\u{FDF0}',
            '\u{FEFF}',
            '\u{FFFD}',
            '\u{10FFFD}',
        ] {
            let s = format!("ok-{ch}");
            let bytes = s.as_bytes();
            let mut buf = Vec::with_capacity(2 + bytes.len());
            buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
            buf.extend_from_slice(bytes);
            let mut reader = Reader::new(&buf);
            assert_eq!(reader.utf8().unwrap(), s.as_str());
        }
    }

    #[test]
    fn df32_mqtt31_connect_wire_semantics_and_tolerances() {
        // Reserved bit 0 + Will QoS 2 + Will Retain 1 with Will Flag 0 tolerated on level 3.
        let mut body = vec![
            0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0x33, 0x00, 30,
        ];
        body.extend_from_slice(&[0x00, 0x04, b'c', b'i', b'd', b'1']);
        let conn =
            decode_connect(&body).expect("v3.1 tolerates reserved bit 0 and ignored will flags");
        assert_eq!(conn.level, 3);
        assert!(conn.clean_start);
        assert!(conn.will.is_none());
        assert_eq!(conn.client_id, "cid1");

        // Will Flag = 1 with Will QoS = 3 still rejected on level 3.
        let mut bad_will = vec![
            0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0x1E, 0x00, 30,
        ];
        bad_will.extend_from_slice(&[0x00, 0x02, b'c', b'1', 0x00, 0x01, b'w', 0x00, 0x01, b'p']);
        assert_eq!(
            decode_connect(&bad_will),
            Err(WireError::Malformed("will flags"))
        );

        // Remaining Length precedence over Username/Password flags on level 3.
        let mut no_creds = vec![
            0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0xC2, 0x00, 30,
        ];
        no_creds.extend_from_slice(&[0x00, 0x03, b'c', b'i', b'd']);
        let conn =
            decode_connect(&no_creds).expect("v3.1 Remaining Length precedes missing user/pass");
        assert_eq!(conn.username, None);
        assert_eq!(conn.password, None);

        let mut user_only = vec![
            0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0xC2, 0x00, 30,
        ];
        user_only.extend_from_slice(&[
            0x00, 0x03, b'c', b'i', b'd', 0x00, 0x04, b'u', b's', b'e', b'r',
        ]);
        let conn = decode_connect(&user_only).expect("v3.1 Remaining Length precedes missing pass");
        assert_eq!(conn.username.as_deref(), Some("user"));
        assert_eq!(conn.password, None);

        // MQTT 3.1.1 still rejects truncated Username/Password when flags are set.
        let mut v4_trunc = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 4, 0xC2, 0x00, 30];
        v4_trunc.extend_from_slice(&[0x00, 0x03, b'c', b'i', b'd']);
        assert!(decode_connect(&v4_trunc).is_err());

        // Binary (non-UTF-8) Will payload and Password remain raw bytes on level 3 (V31-12).
        let mut bin = vec![
            0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 3, 0xC6, 0x00, 30,
        ];
        bin.extend_from_slice(&[0x00, 0x02, b'c', b'2']);
        bin.extend_from_slice(&[0x00, 0x03, b'w', b'/', b't']);
        bin.extend_from_slice(&[0x00, 0x03, 0x80, 0xFF, 0x00]);
        bin.extend_from_slice(&[0x00, 0x01, b'u']);
        bin.extend_from_slice(&[0x00, 0x04, 0xFF, 0xFE, 0x00, 0x80]);
        let conn = decode_connect(&bin).expect("v3.1 accepts raw binary will payload and password");
        assert_eq!(
            conn.will.as_ref().expect("will").payload,
            vec![0x80, 0xFF, 0x00]
        );
        assert_eq!(
            conn.password.as_deref(),
            Some(&[0xFF, 0xFE, 0x00, 0x80][..])
        );
    }

    #[test]
    fn df32_mqtt31_fixed_header_publish_subscribe_connack_suback() {
        // Level 3 accepts DUP=1 (0x0A) on PUBREL, SUBSCRIBE, UNSUBSCRIBE; level 4/5 reject.
        for first in [0x62u8, 0x6A, 0x82, 0x8A, 0xA2, 0xAA] {
            let hdr = fixed_header_for_level(&[first, 0x02], 3)
                .expect("v3.1 accepts 0x02 and 0x0A")
                .expect("complete header");
            assert_eq!(hdr.flags & 0x07, 0x02);
        }
        for bad in [0x60u8, 0x64, 0x6E, 0x80, 0x8E, 0xA0, 0xAE] {
            assert!(fixed_header_for_level(&[bad, 0x02], 3).is_err());
        }
        for dup1 in [0x6Au8, 0x8A, 0xAA] {
            assert!(fixed_header_for_level(&[dup1, 0x02], 4).is_err());
            assert!(fixed_header_for_level(&[dup1, 0x02], 5).is_err());
        }

        // Level 3 ignores DUP=1 on QoS 0 PUBLISH; level 4 rejects.
        let mut pub_body = vec![0x00, 0x03, b'a', b'/', b'b'];
        pub_body.extend_from_slice(b"hi");
        let p3 = decode_publish(0x08, &pub_body, 3).expect("v3.1 ignores DUP=1 on QoS 0");
        assert_eq!(p3.qos, 0);
        assert!(!p3.dup);
        assert_eq!(p3.payload, b"hi");
        assert!(decode_publish(0x08, &pub_body, 4).is_err());

        // Level 3 tolerates upper 6 bits in SUBSCRIBE Requested QoS, rejects low bits == 3.
        let sub_body = [
            0x00, 0x05, 0x00, 0x03, b'a', b'/', b'b', 0xFD, 0x00, 0x03, b'c', b'/', b'd', 0x82,
        ];
        let s3 = decode_subscribe(&sub_body, 3).expect("v3.1 masks upper 6 bits of subscribe QoS");
        assert_eq!(s3.filters, vec![("a/b", 1), ("c/d", 2)]);
        assert!(decode_subscribe(&sub_body, 4).is_err());
        let bad_qos3 = [0x00, 0x05, 0x00, 0x03, b'a', b'/', b'b', 0xFF];
        assert!(decode_subscribe(&bad_qos3, 3).is_err());

        // Level 3 UNSUBSCRIBE decodes cleanly.
        let unsub_body = [0x00, 0x09, 0x00, 0x03, b'a', b'/', b'b'];
        let u3 = decode_unsubscribe(&unsub_body, 3).expect("v3.1 unsubscribe decodes");
        assert_eq!(u3.packet_id, 9);
        assert_eq!(u3.filters, vec!["a/b"]);

        // Level 3 CONNACK always writes 0x00 in variable header byte 1 even if session_present=true.
        let mut connack3 = Vec::new();
        encode_connack(true, 0, 3, &mut connack3);
        assert_eq!(connack3, vec![0x20, 0x02, 0x00, 0x00]);
        let mut connack4 = Vec::new();
        encode_connack(true, 0, 4, &mut connack4);
        assert_eq!(connack4, vec![0x20, 0x02, 0x01, 0x00]);

        // Level 3 SUBACK masks upper 6 bits to 0 and never emits 0x80.
        let mut suback3 = Vec::new();
        encode_suback(7, &[0x00, 0x01, 0x02, 0x80, 0xFE, 0x83], 3, &mut suback3);
        assert_eq!(
            suback3,
            vec![0x90, 0x08, 0x00, 0x07, 0x00, 0x01, 0x02, 0x00, 0x02, 0x02]
        );
    }
}
