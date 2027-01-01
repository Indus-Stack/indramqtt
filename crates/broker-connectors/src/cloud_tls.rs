//! Shared TLS + MQTT handshake helpers for the cloud sinks.
//!
//! Both the AWS IoT and Azure IoT transports dial TCP, upgrade to TLS
//! with server verification (plus client authentication where the
//! service requires it), then exchange MQTT CONNECT/CONNACK before any
//! PUBLISH. There is no plain-text path: a missing credential is a
//! dispatch error, never a fallback.

use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

use super::{ConnectorError, Result};

/// Split `host[:port]`; bare hosts take `default_port`.
pub fn parse_host_port(input: &str, default_port: u16) -> Result<(String, u16)> {
    let rest = input.trim();
    if rest.is_empty() {
        return Err(ConnectorError::Dispatch(
            "cloud endpoint must not be empty".to_string(),
        ));
    }
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) if !port.contains('.') && !port.contains(']') => {
            let port: u16 = port.parse().map_err(|_| {
                ConnectorError::Dispatch(format!("cloud endpoint bad port in {rest:?}"))
            })?;
            (host, port)
        }
        _ => (rest, default_port),
    };
    let host = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    if host.is_empty() {
        return Err(ConnectorError::Dispatch(format!(
            "cloud endpoint host must not be empty in {rest:?}"
        )));
    }
    if port == 0 {
        return Err(ConnectorError::Dispatch(format!(
            "cloud endpoint port must be 1..=65535 in {rest:?}"
        )));
    }
    Ok((host, port))
}

/// Server name for TLS verification (DNS or IP literal).
pub fn server_name_for_host(host: &str) -> Result<ServerName<'static>> {
    ServerName::try_from(host.to_string())
        .map_err(|_| ConnectorError::Dispatch(format!("cloud endpoint host invalid: {host:?}")))
}

/// All certificates in one PEM document.
pub fn certs_from_pem(pem: &str) -> Result<Vec<CertificateDer<'static>>> {
    use rustls::pki_types::pem::PemObject as _;
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| ConnectorError::Dispatch(format!("cloud PEM certificate read failed: {e}")))?;
    if certs.is_empty() {
        return Err(ConnectorError::Dispatch(
            "cloud PEM has no certificate section".to_string(),
        ));
    }
    Ok(certs)
}

/// First private key in one PEM document (PKCS#8, RSA or SEC1 EC).
pub fn private_key_from_pem(pem: &str) -> Result<PrivateKeyDer<'static>> {
    use rustls::pki_types::pem::PemObject as _;
    let mut keys = PrivateKeyDer::pem_slice_iter(pem.as_bytes());
    match keys.next() {
        Some(Ok(key)) => Ok(key),
        Some(Err(e)) => Err(ConnectorError::Dispatch(format!(
            "cloud PEM key read failed: {e}"
        ))),
        None => Err(ConnectorError::Dispatch(
            "cloud PEM has no private key section".to_string(),
        )),
    }
}

/// Bundled Mozilla roots. This is the fallback for an empty or
/// unreadable OS trust store, so loopback and offline tests still
/// build. The anchor type comes from `rustls-pki-types`.
fn bundled_root_store() -> RootCertStore {
    let mut store = RootCertStore::empty();
    store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    store
}

/// Root store: OS system trust store plus one optional extra bundle.
/// Falls back to bundled Mozilla roots when the OS store is empty or
/// unreadable so loopback/offline tests still build.
pub fn root_store_with(extra_pem: Option<&str>) -> Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    let mut loaded = 0usize;
    for cert in native.certs {
        if store.add(cert).is_ok() {
            loaded += 1;
        }
    }
    if loaded == 0 {
        store = bundled_root_store();
    }
    if let Some(pem) = extra_pem {
        if pem.trim().is_empty() {
            return Ok(store);
        }
        for cert in certs_from_pem(pem)? {
            store
                .add(cert)
                .map_err(|e| ConnectorError::Dispatch(format!("cloud CA bundle rejected: {e}")))?;
        }
    }
    Ok(store)
}

/// Returns the centralized hybrid post-quantum `CryptoProvider` for outbound TLS.
#[must_use]
pub fn default_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    broker_config::build_crypto_provider(broker_config::PqcMode::Hybrid)
}

/// Maximum size in bytes of any inline PEM TLS field (`cacertfile`, `certfile`, `keyfile`).
pub const MAX_INLINE_PEM_BYTES: usize = 64 * 1024;

/// Policy controlling allowed TLS certificate/key sources (`CN0-02`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TlsSourcePolicy {
    /// Platform admin mode: accepts inline PEM strings (capped at 64 KiB) or local paths.
    #[default]
    AllowInlineOrPath,
    /// Tenant / Mode A mode: enforces inline PEM strings only (capped at 64 KiB),
    /// rejecting local filesystem paths and non-PEM values.
    InlinePemOnly,
}

impl TlsSourcePolicy {
    /// True when `value` looks like an inline PEM certificate block.
    #[must_use]
    pub fn is_inline_cert_pem(value: &str) -> bool {
        let trimmed = value.trim();
        trimmed.contains("-----BEGIN CERTIFICATE-----")
            && trimmed.contains("-----END CERTIFICATE-----")
    }

    /// True when `value` looks like an inline PEM private key block.
    #[must_use]
    pub fn is_inline_key_pem(value: &str) -> bool {
        let trimmed = value.trim();
        trimmed.contains("-----BEGIN ")
            && trimmed.contains("PRIVATE KEY-----")
            && trimmed.contains("-----END ")
    }

    /// Validate one TLS field (`cacertfile`, `certfile`, `keyfile`) against this policy.
    pub fn validate_field(
        self,
        field: &str,
        value: &str,
        is_private_key: bool,
    ) -> std::result::Result<(), String> {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        let is_pem = if is_private_key {
            Self::is_inline_key_pem(trimmed)
        } else {
            Self::is_inline_cert_pem(trimmed)
        };
        if trimmed.len() > MAX_INLINE_PEM_BYTES {
            return Err(format!(
                "field `ssl.{field}` exceeds maximum inline PEM size of {MAX_INLINE_PEM_BYTES} bytes"
            ));
        }
        if matches!(self, Self::InlinePemOnly) && !is_pem {
            return Err(format!(
                "inline PEM required for tenant TLS fields (field `ssl.{field}`)"
            ));
        }
        Ok(())
    }
}

/// Client TLS config with optional mutual authentication and ALPN.
/// Outbound TLS options for MQTT bridge, source, and Sparkplug B transports.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TlsClientOptions {
    pub enable: bool,
    pub verify_peer: bool,
    pub ca_cert_file: Option<std::path::PathBuf>,
    pub client_cert_file: Option<std::path::PathBuf>,
    pub client_key_file: Option<std::path::PathBuf>,
    #[serde(default)]
    pub source_policy: TlsSourcePolicy,
}

impl Default for TlsClientOptions {
    fn default() -> Self {
        Self {
            enable: false,
            verify_peer: true,
            ca_cert_file: None,
            client_cert_file: None,
            client_key_file: None,
            source_policy: TlsSourcePolicy::AllowInlineOrPath,
        }
    }
}

#[derive(Debug)]
struct NoVerifyServerCertVerifier(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerifyServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

impl TlsClientOptions {
    /// Validate mTLS pairing and build a rustls client configuration fail-closed.
    pub fn build_client_config(&self) -> Result<Arc<ClientConfig>> {
        if self.client_cert_file.is_some() != self.client_key_file.is_some() {
            return Err(ConnectorError::Dispatch(
                "TLS client_cert_file and client_key_file must both be set for mTLS".to_string(),
            ));
        }
        let read_tls_source =
            |path: &std::path::Path, field: &str, is_key: bool| -> Result<String> {
                let as_str = path.to_string_lossy();
                self.source_policy
                    .validate_field(field, &as_str, is_key)
                    .map_err(ConnectorError::Dispatch)?;
                let is_inline = if is_key {
                    TlsSourcePolicy::is_inline_key_pem(&as_str)
                } else {
                    TlsSourcePolicy::is_inline_cert_pem(&as_str)
                };
                if is_inline {
                    return Ok(as_str.into_owned());
                }
                std::fs::read_to_string(path).map_err(|e| {
                    ConnectorError::Dispatch(format!(
                        "TLS {field} read failed ({}): {e}",
                        path.display()
                    ))
                })
            };
        let client_cert = match (&self.client_cert_file, &self.client_key_file) {
            (Some(cert_path), Some(key_path)) => {
                let cert_pem = read_tls_source(cert_path, "certfile", false)?;
                let key_pem = read_tls_source(key_path, "keyfile", true)?;
                Some((certs_from_pem(&cert_pem)?, private_key_from_pem(&key_pem)?))
            }
            _ => None,
        };
        if !self.verify_peer {
            let provider = default_crypto_provider();
            let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
                .with_safe_default_protocol_versions()
                .map_err(|e| {
                    ConnectorError::Dispatch(format!("TLS protocol version setup failed: {e}"))
                })?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoVerifyServerCertVerifier(provider)));
            let config = match client_cert {
                Some((chain, key)) => builder.with_client_auth_cert(chain, key).map_err(|e| {
                    ConnectorError::Dispatch(format!("TLS client identity rejected: {e}"))
                })?,
                None => builder.with_no_client_auth(),
            };
            return Ok(Arc::new(config));
        }
        let ca_pem = match &self.ca_cert_file {
            Some(ca_path) => Some(read_tls_source(ca_path, "cacertfile", false)?),
            None => None,
        };
        let roots = root_store_with(ca_pem.as_deref())?;
        client_config(roots, client_cert, &[])
    }

    /// Reject partial mTLS cert/key pairs when TLS is enabled.
    pub fn validate_opt_mtls(tls: Option<&Self>) -> Result<()> {
        if tls.is_some_and(|t| {
            t.enable && t.client_cert_file.is_some() != t.client_key_file.is_some()
        }) {
            return Err(ConnectorError::Dispatch(
                "TLS client_cert_file and client_key_file must both be set for mTLS".to_string(),
            ));
        }
        Ok(())
    }

    /// Return `(verify_peer, ca_cert_path, client_cert_and_key_paths)` as strings.
    pub fn file_paths(&self) -> (bool, Option<String>, Option<(String, String)>) {
        let ca = self
            .ca_cert_file
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
        let client = match (&self.client_cert_file, &self.client_key_file) {
            (Some(c), Some(k)) => Some((
                c.to_string_lossy().into_owned(),
                k.to_string_lossy().into_owned(),
            )),
            _ => None,
        };
        (self.verify_peer, ca, client)
    }
}

pub fn client_config(
    roots: RootCertStore,
    client_cert: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    alpn: &[String],
) -> Result<Arc<ClientConfig>> {
    // Install the default provider. The engine enables `ring`.
    // This keeps `ClientConfig::builder` safe under unification.
    let provider = broker_config::build_crypto_provider(broker_config::PqcMode::Hybrid);
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| ConnectorError::Dispatch(format!("TLS protocol version setup failed: {e}")))?
        .with_root_certificates(roots);
    let mut config = match client_cert {
        Some((chain, key)) => builder.with_client_auth_cert(chain, key).map_err(|e| {
            ConnectorError::Dispatch(format!("cloud client identity rejected: {e}"))
        })?,
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
    Ok(Arc::new(config))
}

/// Map [`TlsClientOptions`] into `mysql_async::SslOpts`.
pub fn build_mysql_ssl_opts(tls: &TlsClientOptions) -> Result<mysql_async::SslOpts> {
    if tls.client_cert_file.is_some() != tls.client_key_file.is_some() {
        return Err(ConnectorError::Dispatch(
            "mysql mTLS requires both certfile and keyfile".into(),
        ));
    }
    let mut opts = mysql_async::SslOpts::default();
    if !tls.verify_peer {
        opts = opts
            .with_danger_accept_invalid_certs(true)
            .with_danger_skip_domain_validation(true);
    }
    if let Some(ca) = &tls.ca_cert_file {
        opts = opts.with_root_certs(vec![ca.clone().into()]);
    }
    if let (Some(cert), Some(key)) = (&tls.client_cert_file, &tls.client_key_file) {
        opts = opts.with_client_identity(Some(mysql_async::ClientIdentity::new(
            cert.clone().into(),
            key.clone().into(),
        )));
    }
    Ok(opts)
}

/// Dial TCP with a connect timeout, then complete the TLS handshake
/// with its own timeout. The TCP socket is never used for cleartext.
pub async fn tls_dial(
    host: &str,
    port: u16,
    config: Arc<ClientConfig>,
    connect_timeout: Duration,
    handshake_timeout: Duration,
    context: &str,
) -> Result<TlsStream<TcpStream>> {
    let addr = format!("{host}:{port}");
    let tcp = tokio::time::timeout(connect_timeout, TcpStream::connect(&addr))
        .await
        .map_err(|_| ConnectorError::Connection(format!("{context} connect timeout: {addr}")))?
        .map_err(|e| ConnectorError::Connection(format!("{context} connect failed: {e}")))?;
    tcp.set_nodelay(true)
        .map_err(|e| ConnectorError::Connection(format!("{context} set_nodelay failed: {e}")))?;
    let server_name = server_name_for_host(host)?;
    tokio::time::timeout(
        handshake_timeout,
        TlsConnector::from(config).connect(server_name, tcp),
    )
    .await
    .map_err(|_| ConnectorError::Connection(format!("{context} TLS handshake timeout: {addr}")))?
    .map_err(|e| ConnectorError::Connection(format!("{context} TLS handshake failed: {e}")))
}

/// Dial TCP with optional connect-time SSRF validation and IP pinning across
/// all validated addresses, then complete the TLS handshake using the original
/// hostname for SNI and certificate verification.
#[allow(clippy::too_many_arguments)]
pub async fn tls_dial_with_ssrf(
    host: &str,
    port: u16,
    config: Arc<ClientConfig>,
    connect_timeout: Duration,
    handshake_timeout: Duration,
    context: &str,
    ssrf: Option<&broker_config::SsrfConf>,
) -> Result<TlsStream<TcpStream>> {
    let Some(ssrf) = ssrf.filter(|s| s.enable) else {
        return tls_dial(
            host,
            port,
            config,
            connect_timeout,
            handshake_timeout,
            context,
        )
        .await;
    };
    let addrs = crate::http_ssrf::resolve_and_validate_ssrf(host, port, ssrf)
        .await
        .map_err(ConnectorError::Connection)?;
    let server_name = server_name_for_host(host)?;
    let mut last_err = None;
    for addr in addrs {
        let tcp = match tokio::time::timeout(connect_timeout, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => {
                last_err = Some(ConnectorError::Connection(format!(
                    "{context} connect failed: {e}"
                )));
                continue;
            }
            Err(_) => {
                last_err = Some(ConnectorError::Connection(format!(
                    "{context} connect timeout: {addr}"
                )));
                continue;
            }
        };
        tcp.set_nodelay(true).map_err(|e| {
            ConnectorError::Connection(format!("{context} set_nodelay failed: {e}"))
        })?;
        match tokio::time::timeout(
            handshake_timeout,
            TlsConnector::from(Arc::clone(&config)).connect(server_name.clone(), tcp),
        )
        .await
        {
            Ok(Ok(tls)) => return Ok(tls),
            Ok(Err(e)) => {
                last_err = Some(ConnectorError::Connection(format!(
                    "{context} TLS handshake failed: {e}"
                )));
            }
            Err(_) => {
                last_err = Some(ConnectorError::Connection(format!(
                    "{context} TLS handshake timeout: {addr}"
                )));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| ConnectorError::Connection(format!("{context} connect failed"))))
}

/// Encode one MQTT 3.1.1 CONNECT frame.
pub fn encode_mqtt_connect(
    client_id: &str,
    clean_start: bool,
    keep_alive_secs: u16,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<Vec<u8>> {
    if client_id.is_empty() || client_id.len() > u16::MAX as usize {
        return Err(ConnectorError::Dispatch(
            "cloud MQTT client_id must be 1..=65535 bytes".to_string(),
        ));
    }
    let mut body = Vec::new();
    body.extend_from_slice(&[0x00, 0x04]);
    body.extend_from_slice(b"MQTT");
    body.push(4);
    let mut flags: u8 = 0x02;
    if !clean_start {
        flags &= !0x02;
    }
    if username.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    body.push(flags);
    body.extend_from_slice(&keep_alive_secs.to_be_bytes());
    body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());
    if let Some(username) = username {
        body.extend_from_slice(&(username.len() as u16).to_be_bytes());
        body.extend_from_slice(username.as_bytes());
    }
    if let Some(password) = password {
        body.extend_from_slice(&(password.len() as u16).to_be_bytes());
        body.extend_from_slice(password.as_bytes());
    }
    let mut frame = vec![0x10];
    super::mqtt_bridge::encode_remaining_length(body.len(), &mut frame)?;
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Write CONNECT and expect a `0x00` CONNACK over an established TLS stream.
pub async fn mqtt_connect_over_tls(
    stream: &mut TlsStream<TcpStream>,
    connect: &[u8],
    context: &str,
    io_timeout: Duration,
) -> Result<()> {
    tokio::time::timeout(io_timeout, stream.write_all(connect))
        .await
        .map_err(|_| ConnectorError::Connection(format!("{context} CONNECT write timeout")))?
        .map_err(|e| ConnectorError::Connection(format!("{context} CONNECT write failed: {e}")))?;
    let mut connack = [0u8; 4];
    tokio::time::timeout(io_timeout, stream.read_exact(&mut connack))
        .await
        .map_err(|_| ConnectorError::Connection(format!("{context} CONNACK read timeout")))?
        .map_err(|e| ConnectorError::Connection(format!("{context} CONNACK read failed: {e}")))?;
    if connack[0] != 0x20 || connack[1] != 0x02 {
        return Err(ConnectorError::Connection(format!(
            "{context} malformed CONNACK"
        )));
    }
    if connack[3] != 0x00 {
        return Err(ConnectorError::Dispatch(format!(
            "{context} connection refused: 0x{:02x}",
            connack[3]
        )));
    }
    Ok(())
}

/// Read one CONNECT from a server-side TLS stream (used by tests).
/// Unconditionally compiled: the enterprise crate's tests use this helper
/// through the community crate, and `#[cfg(test)]` on a dependency is
/// configured out for downstream test builds.
pub async fn read_client_connect<S>(
    stream: &mut S,
) -> Result<(String, Option<String>, Option<String>)>
where
    S: AsyncReadExt + Unpin,
{
    let mut head = [0u8; 1];
    stream
        .read_exact(&mut head)
        .await
        .map_err(|e| ConnectorError::Connection(format!("test server CONNECT head failed: {e}")))?;
    if head[0] != 0x10 {
        return Err(ConnectorError::Connection(
            "test server expected CONNECT".to_string(),
        ));
    }
    let mut len_buf = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).await.map_err(|e| {
            ConnectorError::Connection(format!("test server CONNECT len failed: {e}"))
        })?;
        len_buf.push(byte[0]);
        if byte[0] & 0x80 == 0 {
            break;
        }
        if len_buf.len() >= 4 {
            return Err(ConnectorError::Connection(
                "test server CONNECT length overruns".to_string(),
            ));
        }
    }
    let (remaining, _) = super::mqtt_bridge::decode_remaining_length(&len_buf)?;
    let mut body = vec![0u8; remaining];
    stream
        .read_exact(&mut body)
        .await
        .map_err(|e| ConnectorError::Connection(format!("test server CONNECT body failed: {e}")))?;
    // Minimal 3.1.1 parse: proto, flags, keepalive, client id, user, pass.
    if body.len() < 10 {
        return Err(ConnectorError::Connection(
            "test server CONNECT truncated".to_string(),
        ));
    }
    let flags = body[7];
    let mut cursor = &body[10..];
    let take_str = |cursor: &mut &[u8]| -> Result<String> {
        if cursor.len() < 2 {
            return Err(ConnectorError::Connection(
                "test server CONNECT field truncated".to_string(),
            ));
        }
        let len = u16::from_be_bytes([cursor[0], cursor[1]]) as usize;
        *cursor = &cursor[2..];
        if cursor.len() < len {
            return Err(ConnectorError::Connection(
                "test server CONNECT field overruns".to_string(),
            ));
        }
        let value = std::str::from_utf8(&cursor[..len])
            .map_err(|_| {
                ConnectorError::Connection("test server CONNECT field not UTF-8".to_string())
            })?
            .to_string();
        *cursor = &cursor[len..];
        Ok(value)
    };
    let client_id = take_str(&mut cursor)?;
    let username = if flags & 0x80 != 0 {
        Some(take_str(&mut cursor)?)
    } else {
        None
    };
    let password = if flags & 0x40 != 0 {
        Some(take_str(&mut cursor)?)
    } else {
        None
    };
    Ok((client_id, username, password))
}

/// Minimal test CA + leaf certificate material (generated once with
/// openssl for loopback TLS tests; never deployed).
/// Unconditionally compiled: the enterprise crate's tests build their TLS
/// acceptors from this helper, and `#[cfg(test)]` on a dependency is
/// configured out for downstream test builds.
pub mod test_certs {
    /// Build a `ServerConfig` from PEM cert/key, optionally requiring
    /// a client certificate verified against `client_ca_pem`.
    pub fn server_config(
        cert_pem: &str,
        key_pem: &str,
        client_ca_pem: Option<&str>,
    ) -> std::result::Result<std::sync::Arc<rustls::ServerConfig>, String> {
        // Install the default provider. The engine enables `ring`.
        // This keeps `ServerConfig::builder` safe under unification.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certs = super::certs_from_pem(cert_pem).map_err(|e| e.to_string())?;
        let key = super::private_key_from_pem(key_pem).map_err(|e| e.to_string())?;
        let mut config = if let Some(ca_pem) = client_ca_pem {
            let mut roots = rustls::RootCertStore::empty();
            for cert in super::certs_from_pem(ca_pem).map_err(|e| e.to_string())? {
                roots.add(cert).map_err(|e| e.to_string())?;
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder(roots.into())
                .build()
                .map_err(|e| e.to_string())?;
            rustls::ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|e| e.to_string())?
        } else {
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|e| e.to_string())?
        };
        config.alpn_protocols = vec![b"mqtt".to_vec()];
        Ok(std::sync::Arc::new(config))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_pki() -> &'static (String, String, String) {
        static PKI: std::sync::OnceLock<(String, String, String)> = std::sync::OnceLock::new();
        PKI.get_or_init(|| {
            let ca_key = rcgen::KeyPair::generate().unwrap();
            let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            ca_params
                .distinguished_name
                .push(rcgen::DnType::CommonName, "indramqtt-test-ca");
            let ca_cert = ca_params.self_signed(&ca_key).unwrap();

            let srv_key = rcgen::KeyPair::generate().unwrap();
            let mut srv_params =
                rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            srv_params
                .subject_alt_names
                .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
                    std::net::Ipv4Addr::LOCALHOST,
                )));
            let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();
            (ca_cert.pem(), srv_cert.pem(), srv_key.serialize_pem())
        })
    }

    #[test]
    fn test_parse_host_port_defaults_and_errors() {
        assert_eq!(
            parse_host_port("example.com", 8883).unwrap(),
            ("example.com".to_string(), 8883)
        );
        assert_eq!(
            parse_host_port("example.com:443", 8883).unwrap(),
            ("example.com".to_string(), 443)
        );
        assert_eq!(
            parse_host_port("127.0.0.1:0", 8883)
                .unwrap_err()
                .to_string(),
            "Connector dispatch failure: cloud endpoint port must be 1..=65535 in \"127.0.0.1:0\""
        );
        assert!(parse_host_port("", 8883).is_err());
        assert!(parse_host_port("  ", 8883).is_err());
    }

    #[test]
    fn test_server_name_accepts_dns_and_ip() {
        assert!(server_name_for_host("example.com").is_ok());
        assert!(server_name_for_host("127.0.0.1").is_ok());
        assert!(server_name_for_host("").is_err());
    }

    #[test]
    fn test_pem_helpers_reject_empty() {
        assert!(certs_from_pem("nope").is_err());
        assert!(private_key_from_pem("nope").is_err());
        assert!(root_store_with(Some("nope")).is_err());
    }

    #[test]
    fn test_encode_connect_shape() {
        let frame = encode_mqtt_connect("device-1", true, 60, None, None).unwrap();
        assert_eq!(frame[0], 0x10);
        assert!(frame.windows(8).any(|w| w == b"device-1"));
        let with_auth =
            encode_mqtt_connect("device-1", true, 60, Some("user"), Some("pass")).unwrap();
        assert!(with_auth.len() > frame.len());
        assert!(encode_mqtt_connect("", true, 60, None, None).is_err());
    }

    #[test]
    fn test_bundled_root_store_is_populated() {
        let store = bundled_root_store();
        assert!(!store.is_empty(), "bundled roots must not be empty");
    }

    #[tokio::test]
    async fn test_loopback_tls_custom_ca_accepted_then_refused() {
        use tokio::net::TcpListener;
        use tokio_rustls::TlsAcceptor;

        let server_config = test_certs::server_config(&test_pki().1, &test_pki().2, None)
            .expect("test server config");
        let acceptor = TlsAcceptor::from(server_config);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            // First connection: the custom CA is trusted, so the
            // handshake completes and the CONNECT arrives.
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut tls = acceptor.accept(tcp).await.expect("tls accept");
            let (client_id, _, _) = read_client_connect(&mut tls).await.expect("read CONNECT");
            assert_eq!(client_id, "root-advisory-check");
            tls.write_all(&[0x20, 0x02, 0x00, 0x00])
                .await
                .expect("CONNACK");
            // Second connection: the client refuses the chain, so this
            // accept ends in an alert or a closed socket. Either is fine.
            let (tcp, _) = listener.accept().await.expect("accept");
            let _ = acceptor.accept(tcp).await;
        });

        // Accepted: the test CA rides on top of the bundled roots.
        let roots = root_store_with(Some(&test_pki().0)).expect("root store");
        let config = client_config(roots, None, &[]).expect("client config");
        let mut stream = tls_dial(
            "127.0.0.1",
            port,
            config,
            Duration::from_secs(5),
            Duration::from_secs(5),
            "root-advisory",
        )
        .await
        .expect("TLS connect with the custom CA");
        let connect =
            encode_mqtt_connect("root-advisory-check", true, 30, None, None).expect("CONNECT");
        mqtt_connect_over_tls(
            &mut stream,
            &connect,
            "root-advisory",
            Duration::from_secs(5),
        )
        .await
        .expect("MQTT CONNECT over TLS");
        drop(stream);

        // Refused: the same server chain, no custom CA in the store.
        let roots = root_store_with(None).expect("root store");
        let config = client_config(roots, None, &[]).expect("client config");
        let refused = tls_dial(
            "127.0.0.1",
            port,
            config,
            Duration::from_secs(5),
            Duration::from_secs(5),
            "root-advisory",
        )
        .await;
        assert!(
            refused.is_err(),
            "the chain must be refused without the custom CA"
        );

        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("server done")
            .expect("server task");
    }
}
