//! Native `tokio-rustls` MQTT transport for `mqtts://` bridge, source, and Sparkplug B.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use broker_protocol::wire::{
    decode_publish, encode_ack, encode_publish, encode_varint, fixed_header_for_level, kind,
    PublishOut,
};
use broker_protocol::{QoS, Topic, TopicFilter};
use bytes::Bytes;
use rustls::ClientConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{watch, Mutex};
use tokio_rustls::client::TlsStream;

use crate::cloud_tls::{
    encode_mqtt_connect, mqtt_connect_over_tls, tls_dial, tls_dial_with_ssrf, TlsClientOptions,
    TlsSourcePolicy,
};
use crate::mqtt_bridge::{
    BridgeEndpoint, MqttBridgeProtocol, MqttBridgeSinkConfig, MqttBridgeTransport,
    SerializedMqttPacket,
};
use crate::mqtt_source::{MqttSourceConfig, MqttSourceEvent, MqttSourceHandler, MqttSourceMessage};
use crate::{now_millis, ConnectorError, Result};

const TLS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TLS_IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_MQTT_PACKET_LEN: usize = 16 * 1024 * 1024;

/// Initial reconnect pause for MQTT bridge event loops.
pub const RECONNECT_BACKOFF_INITIAL: Duration = Duration::from_millis(100);
/// Maximum reconnect pause for MQTT bridge event loops.
pub const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Double the reconnect pause up to [`RECONNECT_BACKOFF_MAX`].
#[must_use]
pub fn next_reconnect_backoff(current: Duration) -> Duration {
    current.saturating_mul(2).min(RECONNECT_BACKOFF_MAX)
}

fn qos_from_u8(qos: u8) -> Result<QoS> {
    match qos {
        0 => Ok(QoS::AtMostOnce),
        1 => Ok(QoS::AtLeastOnce),
        2 => Ok(QoS::ExactlyOnce),
        other => Err(ConnectorError::Dispatch(format!("mqtt bad qos {other}"))),
    }
}

fn encode_mqtt_v5_connect(
    client_id: &str,
    clean_start: bool,
    keep_alive_secs: u16,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<Vec<u8>> {
    if client_id.is_empty() || client_id.len() > u16::MAX as usize {
        return Err(ConnectorError::Dispatch(
            "mqtt client_id must be 1..=65535 bytes".to_string(),
        ));
    }
    let mut body = Vec::new();
    body.extend_from_slice(&[0x00, 0x04]);
    body.extend_from_slice(b"MQTT");
    body.push(5);
    let mut flags: u8 = if clean_start { 0x02 } else { 0x00 };
    if username.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    body.push(flags);
    body.extend_from_slice(&keep_alive_secs.to_be_bytes());
    body.push(0x00); // zero CONNECT properties
    body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());
    if let Some(user) = username {
        body.extend_from_slice(&(user.len() as u16).to_be_bytes());
        body.extend_from_slice(user.as_bytes());
    }
    if let Some(pass) = password {
        body.extend_from_slice(&(pass.len() as u16).to_be_bytes());
        body.extend_from_slice(pass.as_bytes());
    }
    let mut frame = vec![0x10];
    encode_varint(body.len() as u32, &mut frame);
    frame.extend_from_slice(&body);
    Ok(frame)
}

fn encode_mqtt_subscribe(packet_id: u16, topic: &str, qos: u8) -> Result<Vec<u8>> {
    if topic.is_empty() || topic.len() > u16::MAX as usize {
        return Err(ConnectorError::Dispatch(
            "mqtt source topic must be 1..=65535 bytes".to_string(),
        ));
    }
    let mut body = Vec::with_capacity(5 + topic.len());
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    body.extend_from_slice(topic.as_bytes());
    body.push(qos.min(2));
    let mut frame = vec![0x82];
    encode_varint(body.len() as u32, &mut frame);
    frame.extend_from_slice(&body);
    Ok(frame)
}

fn encode_mqtt_unsubscribe(packet_id: u16, topic: &str) -> Result<Vec<u8>> {
    if topic.is_empty() || topic.len() > u16::MAX as usize {
        return Err(ConnectorError::Dispatch(
            "mqtt source topic must be 1..=65535 bytes".to_string(),
        ));
    }
    let mut body = Vec::with_capacity(4 + topic.len());
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    body.extend_from_slice(topic.as_bytes());
    let mut frame = vec![0xA2];
    encode_varint(body.len() as u32, &mut frame);
    frame.extend_from_slice(&body);
    Ok(frame)
}

async fn read_mqtt_packet(
    stream: &mut TlsStream<TcpStream>,
    buf: &mut Vec<u8>,
    level: u8,
) -> Result<(u8, u8, Vec<u8>)> {
    loop {
        if let Some(header) = fixed_header_for_level(buf, level)
            .map_err(|e| ConnectorError::Connection(format!("mqtts malformed header: {e}")))?
        {
            let total_len = header.packet_len();
            if total_len > MAX_MQTT_PACKET_LEN {
                return Err(ConnectorError::Connection(format!(
                    "mqtts packet exceeds limit ({total_len} bytes)"
                )));
            }
            if buf.len() >= total_len {
                let header_len = header.header_len;
                let packet_type = header.kind << 4;
                let flags = header.flags;
                let body = buf[header_len..total_len].to_vec();
                buf.drain(..total_len);
                return Ok((packet_type, flags, body));
            }
        }
        let mut tmp = [0u8; 4096];
        let n = stream
            .read(&mut tmp)
            .await
            .map_err(|e| ConnectorError::Connection(format!("mqtts read failed: {e}")))?;
        if n == 0 {
            return Err(ConnectorError::Connection(
                "mqtts remote closed connection".to_string(),
            ));
        }
        if buf.len() + n > MAX_MQTT_PACKET_LEN {
            return Err(ConnectorError::Connection(
                "mqtts read buffer exceeds limit".to_string(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

/// Outbound MQTT-over-TLS bridge transport using `tokio-rustls` and `cloud_tls`.
pub struct TlsMqttBridgeTransport {
    endpoint: BridgeEndpoint,
    client_id: String,
    clean_start: bool,
    username: Option<String>,
    password: Option<String>,
    keep_alive_secs: u16,
    v50: bool,
    tls_config: Arc<ClientConfig>,
    ssrf: Option<broker_config::SsrfConf>,
    stream: Mutex<Option<TlsStream<TcpStream>>>,
}

impl TlsMqttBridgeTransport {
    /// Construct a TLS bridge transport from [`MqttBridgeSinkConfig`].
    pub fn new(config: &MqttBridgeSinkConfig) -> Result<Self> {
        config.validate()?;
        let endpoint = config.endpoint()?;
        let tls = config.tls.clone().unwrap_or(TlsClientOptions {
            enable: endpoint.tls,
            ..TlsClientOptions::default()
        });
        Self::new_parts(
            endpoint,
            config.resolve_client_id(0, now_millis())?,
            config.clean_start,
            config.username.clone(),
            config.password.clone(),
            config.keep_alive_secs,
            config.protocol == MqttBridgeProtocol::V50,
            tls,
        )
    }

    /// Construct an optional TLS transport for Sparkplug B when `mqtts://` or `tls.enable` is set.
    pub fn for_sparkplug(
        endpoint: &BridgeEndpoint,
        client_id: &str,
        tls: Option<TlsClientOptions>,
    ) -> Result<Option<Self>> {
        if !endpoint.tls && !tls.as_ref().is_some_and(|t| t.enable) {
            return Ok(None);
        }
        let opts = tls.unwrap_or(TlsClientOptions {
            enable: true,
            ..TlsClientOptions::default()
        });
        Self::new_parts(
            endpoint.clone(),
            client_id.to_string(),
            true,
            None,
            None,
            30,
            false,
            opts,
        )
        .map(Some)
    }

    /// Construct a TLS bridge transport from explicit connection parts.
    #[allow(clippy::too_many_arguments)]
    pub fn new_parts(
        endpoint: BridgeEndpoint,
        client_id: String,
        clean_start: bool,
        username: Option<String>,
        password: Option<String>,
        keep_alive_secs: u16,
        v50: bool,
        tls: TlsClientOptions,
    ) -> Result<Self> {
        let tls_config = tls.build_client_config()?;
        Ok(Self {
            endpoint,
            client_id,
            clean_start,
            username,
            password,
            keep_alive_secs,
            v50,
            tls_config,
            ssrf: None,
            stream: Mutex::new(None),
        })
    }

    /// Enforce connect-time address policy and pin validated IPs while keeping
    /// the original hostname for TLS SNI and certificate verification.
    #[must_use]
    pub fn with_ssrf(mut self, ssrf: broker_config::SsrfConf) -> Self {
        self.ssrf = Some(ssrf);
        self
    }
}

#[async_trait]
impl MqttBridgeTransport for TlsMqttBridgeTransport {
    async fn connect(&self) -> Result<()> {
        let mut guard = self.stream.lock().await;
        if guard.is_some() {
            return Ok(());
        }
        let mut tls = tls_dial_with_ssrf(
            &self.endpoint.host,
            self.endpoint.port,
            Arc::clone(&self.tls_config),
            TLS_CONNECT_TIMEOUT,
            TLS_CONNECT_TIMEOUT,
            "mqtts bridge",
            self.ssrf.as_ref(),
        )
        .await?;
        if self.v50 {
            let connect = encode_mqtt_v5_connect(
                &self.client_id,
                self.clean_start,
                self.keep_alive_secs,
                self.username.as_deref(),
                self.password.as_deref(),
            )?;
            tokio::time::timeout(TLS_IO_TIMEOUT, tls.write_all(&connect))
                .await
                .map_err(|_| {
                    ConnectorError::Connection("mqtts bridge CONNECT write timeout".to_string())
                })?
                .map_err(|e| {
                    ConnectorError::Connection(format!("mqtts bridge CONNECT write failed: {e}"))
                })?;
            let mut buf = Vec::new();
            let (ptype, _, body) =
                tokio::time::timeout(TLS_IO_TIMEOUT, read_mqtt_packet(&mut tls, &mut buf, 5))
                    .await
                    .map_err(|_| {
                        ConnectorError::Connection("mqtts bridge CONNACK read timeout".to_string())
                    })??;
            if ptype != 0x20 || body.len() < 3 {
                return Err(ConnectorError::Connection(
                    "mqtts bridge malformed v5 CONNACK".to_string(),
                ));
            }
            if body[1] != 0x00 {
                return Err(ConnectorError::Dispatch(format!(
                    "mqtts bridge v5 connection refused: 0x{:02x}",
                    body[1]
                )));
            }
        } else {
            let connect = encode_mqtt_connect(
                &self.client_id,
                self.clean_start,
                self.keep_alive_secs,
                self.username.as_deref(),
                self.password.as_deref(),
            )?;
            mqtt_connect_over_tls(&mut tls, &connect, "mqtts bridge", TLS_IO_TIMEOUT).await?;
        }
        *guard = Some(tls);
        Ok(())
    }

    async fn publish(&self, packet: &SerializedMqttPacket) -> Result<()> {
        let mut guard = self.stream.lock().await;
        let stream = guard
            .as_mut()
            .ok_or_else(|| ConnectorError::Connection("mqtts bridge not connected".to_string()))?;
        let qos = qos_from_u8(packet.qos)?;
        let level = if self.v50 { 5 } else { 4 };
        let mut frame = Vec::with_capacity(64 + packet.topic.len() + packet.payload.len());
        encode_publish(
            &PublishOut {
                topic: &packet.topic,
                payload: &packet.payload,
                qos: qos.into(),
                retain: packet.retain,
                dup: false,
                packet_id: packet.packet_id,
                alias: 0,
                subscription_id: 0,
                subscription_ids: &[],
                payload_format: 0,
                message_expiry: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: &[],
            },
            level,
            &mut frame,
        )
        .map_err(|e| ConnectorError::Dispatch(format!("mqtts bridge encode failed: {e}")))?;
        let write_res = tokio::time::timeout(TLS_IO_TIMEOUT, async {
            stream.write_all(&frame).await?;
            stream.flush().await
        })
        .await;
        match write_res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                *guard = None;
                Err(ConnectorError::Connection(format!(
                    "mqtts bridge publish failed: {e}"
                )))
            }
            Err(_) => {
                *guard = None;
                Err(ConnectorError::Connection(
                    "mqtts bridge publish timeout".to_string(),
                ))
            }
        }
    }
}

/// Inbound MQTT-over-TLS source transport using `tokio-rustls` and `cloud_tls`.
pub struct TlsMqttSourceTransport;

impl TlsMqttSourceTransport {
    /// Run one TLS source session until stop or remote disconnect.
    pub async fn run_once(
        config: &MqttSourceConfig,
        remaining_previous_topics: &mut Vec<String>,
        handler: &dyn MqttSourceHandler,
        mut stop: watch::Receiver<bool>,
    ) -> Result<()> {
        if !rumqttc::valid_filter(&config.topic) {
            return Err(ConnectorError::Dispatch(format!(
                "invalid source topic filter {:?}",
                config.topic
            )));
        }
        let filter = TopicFilter::new(&config.topic).map_err(|error| {
            ConnectorError::Dispatch(format!(
                "invalid source topic filter {:?}: {error}",
                config.topic
            ))
        })?;
        let tls_opts = config.tls.clone().unwrap_or(TlsClientOptions {
            enable: true,
            ..TlsClientOptions::default()
        });
        let tls_config = tls_opts.build_client_config()?;
        let dial_timeout = config.connection_timeout.unwrap_or(TLS_CONNECT_TIMEOUT);
        let mut stream = tls_dial(
            &config.host,
            config.port,
            tls_config,
            dial_timeout,
            dial_timeout,
            "mqtts source",
        )
        .await?;
        let connect = encode_mqtt_connect(
            &config.client_id,
            config.clean_session,
            config.keep_alive_secs,
            config.username.as_deref(),
            config.password.as_deref(),
        )?;
        mqtt_connect_over_tls(&mut stream, &connect, "mqtts source", TLS_IO_TIMEOUT).await?;

        let mut next_packet_id: u16 = 1;
        for old_topic in remaining_previous_topics.iter() {
            let unsub = encode_mqtt_unsubscribe(next_packet_id, old_topic)?;
            next_packet_id = next_packet_id.wrapping_add(1).max(1);
            stream.write_all(&unsub).await.map_err(|e| {
                ConnectorError::Connection(format!("mqtts source unsub failed: {e}"))
            })?;
        }
        let sub = encode_mqtt_subscribe(next_packet_id, &config.topic, config.qos)?;
        stream
            .write_all(&sub)
            .await
            .map_err(|e| ConnectorError::Connection(format!("mqtts source sub failed: {e}")))?;
        stream
            .flush()
            .await
            .map_err(|e| ConnectorError::Connection(format!("mqtts source flush failed: {e}")))?;

        let mut read_buf = Vec::new();
        let keep_alive = Duration::from_secs(u64::from(config.keep_alive_secs.max(1)));
        let mut ping_interval = tokio::time::interval(keep_alive);
        ping_interval.tick().await;

        loop {
            tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        return Ok(());
                    }
                }
                _ = ping_interval.tick() => {
                    stream
                        .write_all(&[0xC0, 0x00])
                        .await
                        .map_err(|e| ConnectorError::Connection(format!("mqtts source PINGREQ failed: {e}")))?;
                    stream
                        .flush()
                        .await
                        .map_err(|e| ConnectorError::Connection(format!("mqtts source flush failed: {e}")))?;
                }
                pkt = read_mqtt_packet(&mut stream, &mut read_buf, 4) => {
                    let (ptype, flags, body) = pkt?;
                    match ptype {
                        0x90 => {
                            if body.len() < 3 || body[2] == 0x80 {
                                return Err(ConnectorError::Connection(format!(
                                    "mqtts source subscribe rejected for {:?}",
                                    config.topic
                                )));
                            }
                            handler.on_event(MqttSourceEvent::Connected).await;
                        }
                        0xB0 => {
                            if !remaining_previous_topics.is_empty() {
                                let removed = std::mem::take(remaining_previous_topics);
                                handler.on_event(MqttSourceEvent::Unsubscribed(removed)).await;
                            }
                        }
                        0x30 => {
                            let pub_pkt = decode_publish(flags, &body, 4).map_err(|e| {
                                ConnectorError::Connection(format!("mqtts source bad PUBLISH: {e}"))
                            })?;
                            let Ok(topic) = Topic::new(pub_pkt.topic) else {
                                continue;
                            };
                            if !filter.matches(&topic) {
                                continue;
                            }
                            let msg = MqttSourceMessage {
                                topic: pub_pkt.topic.to_string(),
                                payload: Bytes::copy_from_slice(pub_pkt.payload),
                                qos: pub_pkt.qos,
                                retain: pub_pkt.retain,
                            };
                            if handler.on_message(msg).await && pub_pkt.packet_id > 0 {
                                    let pid = pub_pkt.packet_id;
                                    let ack_kind = match pub_pkt.qos {
                                        1 => Some(kind::PUBACK),
                                        2 => Some(kind::PUBREC),
                                        _ => None,
                                    };
                                    if let Some(kind) = ack_kind {
                                        let mut ack = Vec::with_capacity(4);
                                        encode_ack(kind, pid, 0, 4, &mut ack);
                                        stream.write_all(&ack).await.map_err(|e| {
                                            ConnectorError::Connection(format!(
                                                "mqtts source ack failed: {e}"
                                            ))
                                        })?;
                                        stream.flush().await.map_err(|e| {
                                            ConnectorError::Connection(format!(
                                                "mqtts source flush failed: {e}"
                                            ))
                                        })?;
                                    }
                            }
                        }
                        0x60 => {
                            if body.len() >= 2 {
                                let pid = u16::from_be_bytes([body[0], body[1]]);
                                let mut comp = Vec::with_capacity(4);
                                encode_ack(kind::PUBCOMP, pid, 0, 4, &mut comp);
                                stream.write_all(&comp).await.map_err(|e| {
                                    ConnectorError::Connection(format!(
                                        "mqtts source PUBCOMP failed: {e}"
                                    ))
                                })?;
                                stream.flush().await.map_err(|e| {
                                    ConnectorError::Connection(format!(
                                        "mqtts source flush failed: {e}"
                                    ))
                                })?;
                            }
                        }
                        0xD0 => {}
                        0xE0 => {
                            return Err(ConnectorError::Connection(
                                "mqtts source remote disconnected".to_string(),
                            ));
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

/// Parse `ssl` JSON object from a connector config for runtime source wiring.
pub fn tls_options_from_connector_json(
    doc: &serde_json::Value,
    endpoint_tls: bool,
) -> Result<Option<TlsClientOptions>> {
    tls_options_from_connector_json_with_policy(
        doc,
        endpoint_tls,
        TlsSourcePolicy::AllowInlineOrPath,
    )
}

/// Parse `ssl` JSON object from a connector config enforcing `policy`.
pub fn tls_options_from_connector_json_with_policy(
    doc: &serde_json::Value,
    endpoint_tls: bool,
    policy: TlsSourcePolicy,
) -> Result<Option<TlsClientOptions>> {
    let Some(ssl) = doc
        .get("ssl")
        .or_else(|| doc.get("parameters").and_then(|p| p.get("ssl")))
        .filter(|v| !v.is_null())
    else {
        return Ok(if endpoint_tls {
            Some(TlsClientOptions {
                enable: true,
                ..TlsClientOptions::default()
            })
        } else {
            None
        });
    };
    let enable = ssl
        .get("enable")
        .and_then(|v| v.as_bool())
        .unwrap_or(endpoint_tls);
    if !enable {
        return Ok(None);
    }
    let verify_peer = match ssl.get("verify").and_then(|v| v.as_str()) {
        None | Some("verify_peer") => true,
        Some("verify_none") => false,
        Some(other) => {
            return Err(ConnectorError::Dispatch(format!(
                "invalid ssl.verify value: {other:?}"
            )));
        }
    };
    let path_field = |k: &str| -> Result<Option<std::path::PathBuf>> {
        let Some(val) = ssl.get(k).filter(|v| !v.is_null()) else {
            return Ok(None);
        };
        let raw = val
            .as_str()
            .ok_or_else(|| ConnectorError::Dispatch(format!("field `ssl.{k}` must be a string")))?
            .trim();
        if raw.is_empty() {
            return Ok(None);
        }
        if raw.starts_with("file:") || raw.starts_with("env:") {
            let bytes = broker_config::secrets::resolve_secret(raw).map_err(|e| {
                ConnectorError::Dispatch(format!("field `ssl.{k}` secret resolution failed: {e}"))
            })?;
            if let Some(path) = raw.strip_prefix("file:") {
                return Ok(Some(std::path::PathBuf::from(path.trim())));
            }
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| {
                    ConnectorError::Dispatch(format!("field `ssl.{k}` env secret must be UTF-8"))
                })?
                .trim();
            if text.is_empty() {
                return Err(ConnectorError::Dispatch(format!(
                    "field `ssl.{k}` resolved to empty"
                )));
            }
            return Ok(Some(std::path::PathBuf::from(text)));
        }
        Ok(Some(std::path::PathBuf::from(raw)))
    };
    let ca_cert_file = path_field("cacertfile")?;
    let client_cert_file = path_field("certfile")?;
    let client_key_file = path_field("keyfile")?;
    if client_cert_file.is_some() != client_key_file.is_some() {
        return Err(ConnectorError::Dispatch(
            "mTLS requires both `ssl.certfile` and `ssl.keyfile`".to_string(),
        ));
    }
    if let Some(ref p) = ca_cert_file {
        policy
            .validate_field("cacertfile", &p.to_string_lossy(), false)
            .map_err(ConnectorError::Dispatch)?;
    }
    if let Some(ref p) = client_cert_file {
        policy
            .validate_field("certfile", &p.to_string_lossy(), false)
            .map_err(ConnectorError::Dispatch)?;
    }
    if let Some(ref p) = client_key_file {
        policy
            .validate_field("keyfile", &p.to_string_lossy(), true)
            .map_err(ConnectorError::Dispatch)?;
    }
    Ok(Some(TlsClientOptions {
        enable: true,
        verify_peer,
        ca_cert_file,
        client_cert_file,
        client_key_file,
        source_policy: policy,
    }))
}
