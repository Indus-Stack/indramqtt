//! One typed configuration schema as the source of truth (M1-03).
//!
//! Every startup/file setting has exactly one typed home here: its type,
//! default, valid range and short documentation string live in this module
//! and nowhere else. Runtime validation, the `--help` text in
//! `broker-node`, the user-facing settings reference and the generated
//! JSON Schema are all derived from these definitions.
//!
//! The four registry roots (`admin_users`, `mqtt_users`, `rules`,
//! `connectors` in `super`) are unchanged: they are dynamic state owned by
//! the registry with lock-free snapshots and atomic `state.toml`
//! persistence. This module covers the static startup/file settings that
//! previously lived only as command-line flags or as example-file keys
//! nothing consumed. Wiring each subsystem to read these values happens
//! with its owner; this task only defines, validates and documents them.

pub use crate::ConfigError;
use crate::{AuthzSourcesConf, PrometheusConf};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Single-source field catalogue
// ---------------------------------------------------------------------------

/// One row of the schema catalogue: the single place a setting's type,
/// default, valid range, restart need and documentation string live together.
///
/// The struct definitions below mirror these rows; the `--help` text, the
/// settings reference and the JSON Schema are generated from them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldDoc {
    /// Dotted setting path as it appears in the TOML file.
    pub path: &'static str,
    /// Human-readable type name.
    pub setting_type: &'static str,
    /// Default value as rendered in TOML.
    pub default: &'static str,
    /// Valid range or accepted values.
    pub range: &'static str,
    /// Short documentation string (also used in `--help` output).
    pub doc: &'static str,
    /// Restart need when known. None leaves the reference Restart cell
    /// empty: the reload path never applies file settings live, and no
    /// entry has proven otherwise. Deprecated settings stay None.
    pub requires_restart: Option<bool>,
}

/// The full catalogue. Each entry's `doc` string is the canonical wording:
/// the `--help` text in `broker-node` repeats it verbatim (checked by the
/// `m1_03_help_contains_schema_docs` test there), and the generated
/// reference and JSON Schema embed it.
#[must_use]
pub fn field_docs() -> Vec<FieldDoc> {
    vec![
            FieldDoc {
                path: "node.id",
                setting_type: "string",
                default: "\"indra-node-1\"",
                range: "1..=64 chars, letters/digits/dots/dashes",
                doc: "Unique identifier for this broker node within the cluster.",
            requires_restart: None,
            },
            FieldDoc {
                path: "node.data_dir",
                setting_type: "path string",
                default: "\"./data\"",
                range: "non-empty path",
                doc: "Directory holding kernel persistent state (state.toml). Created on boot when missing.",
            requires_restart: None,
            },
            FieldDoc {
                path: "node.brokerlink_bind",
                setting_type: "socket address string",
                default: "\"127.0.0.1:18883\"",
                range: "any string, ignored",
                doc: "Deprecated. Ignored. The kernel serves clients directly.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tcp.enabled",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether the plaintext MQTT listener accepts connections.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tcp.bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:1883\"",
                range: "valid host:port, port 0..=65535",
                doc: "Bind address for the plaintext MQTT listener. Port 0 lets the operating system select a free port, logged at startup.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tcp.max_connections",
                setting_type: "u32",
                default: "1000000",
                range: "1..=10000000",
                doc: "Maximum concurrent connections on the plaintext MQTT listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tcp.backlog",
                setting_type: "u32",
                default: "1024",
                range: "1..=65536",
                doc: "Listener accept backlog for the plaintext MQTT listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tcp.native",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Deprecated. Ignored. The kernel always serves this listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.enabled",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the secure TLS MQTT listener accepts connections.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:8883\"",
                range: "valid host:port, port 0..=65535",
                doc: "Bind address for the secure TLS MQTT listener. Port 0 lets the operating system select a free port, logged at startup.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.cert_file",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; required when TLS is enabled",
                doc: "Path to the PEM server certificate for the TLS listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.key_file",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; required when TLS is enabled",
                doc: "Path to the PEM private key for the TLS listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.native",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Deprecated. Ignored. The kernel always serves this listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.psk_enabled",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the kernel TLS listener accepts pre-shared-key handshakes. Off keeps certificate handshakes unchanged. On serves PSK suites from the identity store with no certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.psk_keys_file",
                setting_type: "path string",
                default: "\"\"",
                range: "file path; empty means no identities",
                doc: "Path to the PSK identity file of the kernel TLS listener. Use it only when PSK is on. Empty keeps the store empty, so every handshake fails closed.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.verify_client_cert",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the TLS listener requests and verifies a client certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.verify",
                setting_type: "string",
                default: "\"verify_none\"",
                range: "verify_none | verify_peer",
                doc: "Client certificate chain check mode of the TLS listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.cacertfile",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; required when client verification is on",
                doc: "CA file for client certificate checks of the TLS listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.fail_if_no_peer_cert",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the TLS listener refuses a handshake without a certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.peer_cert_as_username",
                setting_type: "string",
                default: "\"disabled\"",
                range: "disabled | cn | dn",
                doc: "Source for the bind username from the client certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.peer_cert_as_clientid",
                setting_type: "string",
                default: "\"disabled\"",
                range: "disabled | cn | dn",
                doc: "Source for the bind client identifier from the client certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.tls.post_quantum",
                setting_type: "string",
                default: "\"hybrid\"",
                range: "hybrid | required | disabled",
                doc: "Post-quantum hybrid key exchange mode for TLS 1.3 handshakes.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.enabled",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether the MQTT-over-WebSocket listener accepts connections.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:8083\"",
                range: "valid host:port, port 0..=65535",
                doc: "Bind address for the MQTT-over-WebSocket listener. Port 0 lets the operating system select a free port, logged at startup.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.path",
                setting_type: "string",
                default: "\"/mqtt\"",
                range: "must start with '/'",
                doc: "HTTP path serving MQTT-over-WebSocket traffic.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.native",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Deprecated. Ignored. The kernel always serves this listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.check_origin_enable",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the WebSocket listener validates the HTTP Origin header.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.allow_origin_absence",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether WebSocket upgrade requests without an Origin header are accepted.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.check_origins",
                setting_type: "string",
                default: "\"http://localhost:18083, http://127.0.0.1:18083\"",
                range: "comma-separated origin URLs, max 4096 bytes",
                doc: "Comma-separated list of allowed Origin values for WebSocket upgrades.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.proxy_address_header",
                setting_type: "string",
                default: "\"\"",
                range: "HTTP header name or empty",
                doc: "HTTP header used to resolve the client IP behind trusted proxies.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.proxy_address_allow",
                setting_type: "string list",
                default: "[]",
                range: "0..=64 IP or CIDR entries",
                doc: "Trusted proxy IP addresses or CIDR ranges for forwarded client IP headers. Empty: no peer is trusted and the header is ignored.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.ws.max_frame_size",
                setting_type: "usize",
                default: "0",
                range: "0..=67108864",
                doc: "Maximum WebSocket frame and message size in bytes; 0 derives 2 * (session.max_packet_size + 5).",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.enabled",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the secure WebSocket listener accepts connections.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:8084\"",
                range: "valid host:port, port 0..=65535",
                doc: "Bind address for the secure WebSocket listener. Port 0 lets the operating system select a free port, logged at startup.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.path",
                setting_type: "string",
                default: "\"/mqtt\"",
                range: "must start with '/'",
                doc: "HTTP path serving secure WebSocket traffic.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.cert_file",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; required when secure WebSocket is enabled",
                doc: "Path to the PEM server certificate for the secure WebSocket listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.key_file",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; required when secure WebSocket is enabled",
                doc: "Path to the PEM private key for the secure WebSocket listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.verify_client_cert",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the secure WebSocket listener requests and verifies a client certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.verify",
                setting_type: "string",
                default: "\"verify_none\"",
                range: "verify_none | verify_peer",
                doc: "Client certificate chain check mode of the secure WebSocket listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.cacertfile",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; required when client verification is on",
                doc: "CA file for client certificate checks of the secure WebSocket listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.fail_if_no_peer_cert",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the secure WebSocket listener refuses a handshake without a certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.peer_cert_as_username",
                setting_type: "string",
                default: "\"disabled\"",
                range: "disabled | cn | dn",
                doc: "Source for the bind username from the client certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.peer_cert_as_clientid",
                setting_type: "string",
                default: "\"disabled\"",
                range: "disabled | cn | dn",
                doc: "Source for the bind client identifier from the client certificate.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.native",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Deprecated. Ignored. The kernel always serves this listener.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.check_origin_enable",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the secure WebSocket listener validates the HTTP Origin header.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.allow_origin_absence",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether secure WebSocket upgrade requests without an Origin header are accepted.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.check_origins",
                setting_type: "string",
                default: "\"http://localhost:18083, http://127.0.0.1:18083\"",
                range: "comma-separated origin URLs, max 4096 bytes",
                doc: "Comma-separated list of allowed Origin values for secure WebSocket upgrades.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.proxy_address_header",
                setting_type: "string",
                default: "\"\"",
                range: "HTTP header name or empty",
                doc: "HTTP header used to resolve the client IP behind trusted proxies.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.proxy_address_allow",
                setting_type: "string list",
                default: "[]",
                range: "0..=64 IP or CIDR entries",
                doc: "Trusted proxy IP addresses or CIDR ranges for forwarded client IP headers. Empty: no peer is trusted and the header is ignored.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.post_quantum",
                setting_type: "string",
                default: "\"hybrid\"",
                range: "hybrid | required | disabled",
                doc: "Post-quantum hybrid key exchange mode for secure WebSocket TLS 1.3 handshakes.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.wss.max_frame_size",
                setting_type: "usize",
                default: "0",
                range: "0..=67108864",
                doc: "Maximum secure WebSocket frame and message size in bytes; 0 derives 2 * (session.max_packet_size + 5).",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.api.enabled",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether the management REST API and dashboard serve requests.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.api.bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:18083\"",
                range: "valid host:port, port 0..=65535; empty disables the API",
                doc: "Bind address for the management REST API. Empty disables the API. Port 0 lets the operating system select a free port, logged at startup.",
            requires_restart: None,
            },
            FieldDoc {
                path: "listeners.api.post_quantum",
                setting_type: "string",
                default: "\"hybrid\"",
                range: "hybrid | required | disabled",
                doc: "Post-quantum hybrid key exchange mode for management API TLS 1.3 handshakes.",
            requires_restart: None,
            },
            FieldDoc {
                path: "quotas.default_max_connections",
                setting_type: "u32",
                default: "10000",
                range: "0..=1000000 (0 = unlimited opt-in)",
                doc: "Default max connections per username (or anonymous client_id) when no per-user override exists (0 = unlimited). Live-reloaded without restart.",
                requires_restart: Some(false),
            },
            FieldDoc {
                path: "quotas.max_connections_per_tenant",
                setting_type: "u32",
                default: "0",
                range: "0..=1000000 (0 = unlimited opt-in)",
                doc: "Default max live connections per tenant (aggregate cap across the tenant), including the default tenant (0 = unlimited). Requires a broker restart.",
                requires_restart: Some(true),
            },
            FieldDoc {
                path: "quotas.max_sessions_per_tenant",
                setting_type: "u32",
                default: "0",
                range: "0..=100000 (0 = unlimited opt-in)",
                doc: "Default max sessions per tenant, including the default tenant (0 = unlimited). Requires a broker restart.",
                requires_restart: Some(true),
            },
            FieldDoc {
                path: "quotas.max_retained_per_tenant",
                setting_type: "u32",
                default: "0",
                range: "0..=100000 (0 = unlimited opt-in)",
                doc: "Default max retained topics per tenant, including the default tenant (0 = unlimited). Requires a broker restart.",
                requires_restart: Some(true),
            },
            FieldDoc {
                path: "quotas.default_max_publish_rate",
                setting_type: "u32",
                default: "50000",
                range: "0..=10000000 msg/s (0 = unlimited opt-in)",
                doc: "Default token-bucket publish rate limit in messages per second per username or anonymous client_id (0 = unlimited).",
                requires_restart: Some(false),
            },
            FieldDoc {
                path: "quotas.burst_multiplier",
                setting_type: "f64",
                default: "2.0",
                range: "1.0..=10.0",
                doc: "Token bucket burst multiplier; burst equals ceil(rate * burst_multiplier).",
                requires_restart: Some(false),
            },
            FieldDoc {
                path: "session.max_session_expiry_secs",
                setting_type: "u64",
                default: "86400",
                range: "0..=4294967295 seconds",
                doc: "Max session expiry interval in seconds.",
            requires_restart: None,
            },
            FieldDoc {
                path: "session.max_offline_queue",
                setting_type: "u32",
                default: "50000",
                range: "1..=1000000",
                doc: "Maximum queued offline messages per session.",
            requires_restart: None,
            },
            FieldDoc {
                path: "session.max_inflight_messages",
                setting_type: "u32",
                default: "65535",
                range: "1..=65535",
                doc: "Maximum inflight unacknowledged QoS 1 and QoS 2 messages; bounds MQTT 5.0 CONNACK Receive-Maximum.",
                requires_restart: Some(false),
            },
            FieldDoc {
                path: "session.max_qos0_backlog",
                setting_type: "usize",
                default: "1000",
                range: "1..=100000",
                doc: "Per-subscriber QoS 0 egress backlog bound; past it the oldest queued QoS 0 frame drops.",
            requires_restart: None,
            },
            FieldDoc {
                path: "session.keep_alive_grace",
                setting_type: "f64",
                default: "1.5",
                range: "1.0..=5.0",
                doc: "Keep-alive grace multiplier before disconnect.",
            requires_restart: None,
            },
            FieldDoc {
                path: "logging.level",
                setting_type: "enum string",
                default: "\"info\"",
                range: "trace | debug | info | warn | error",
                doc: "Logging verbosity for the kernel (trace, debug, info, warn, error).",
            requires_restart: None,
            },
            FieldDoc {
                path: "rules_engine.window_channel_depth",
                setting_type: "u32",
                default: "65536",
                range: "1..=1000000",
                doc: "Ingress ring buffer channel depth for stateful window worker tasks.",
            requires_restart: None,
            },
            FieldDoc {
                path: "rules_engine.backpressure_policy",
                setting_type: "enum string",
                default: "\"DropOldest\"",
                range: "Block | DropNewest | DropOldest | SpillToDisk | RejectPublisher",
                doc: "Default memory backpressure policy when the rule buffer is full.",
            requires_restart: None,
            },
            FieldDoc {
                path: "auth.enabled",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether authentication checks apply to client connects.",
            requires_restart: None,
            },
            FieldDoc {
                path: "auth.password_hash",
                setting_type: "enum string",
                default: "\"bcrypt\"",
                range: "sha256 | bcrypt",
                doc: "Password hashing algorithm for stored credentials.",
            requires_restart: None,
            },
            FieldDoc {
                path: "auth.allow_anonymous",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether anonymous connections are accepted while no users are configured.",
            requires_restart: None,
            },
            FieldDoc {
                path: "auth.superusers",
                setting_type: "string list",
                default: "[]",
                range: "0..=100 entries",
                doc: "Superuser usernames bypassing ACL rules.",
            requires_restart: None,
            },
            FieldDoc {
                path: "tenants.username_prefix",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether MQTT CONNECT usernames use `<namespace>/<username>` for tenant assignment.",
                requires_restart: None,
            },
            FieldDoc {
                path: "cluster.enabled",
                setting_type: "bool",
                default: "false",
                range: "false only",
                doc: "Refused clustering switch. The broker fails boot when true.",
            requires_restart: None,
            },
            FieldDoc {
                path: "cluster.bind",
                setting_type: "socket address string",
                default: "\"127.0.0.1:19883\"",
                range: "valid host:port, port 1..=65535",
                doc: "Cluster SWIM UDP bind address for peer discovery and membership.",
            requires_restart: None,
            },
            FieldDoc {
                path: "cluster.gossip_bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:7946\"",
                range: "valid host:port, port 1..=65535",
                doc: "Accepted gossip bind. The broker stores it. It binds clustering from --cluster-bind only.",
            requires_restart: None,
            },
            FieldDoc {
                path: "cluster.quic_bind",
                setting_type: "socket address string",
                default: "\"0.0.0.0:9092\"",
                range: "valid host:port, port 1..=65535",
                doc: "Accepted data plane bind. The broker stores it. It binds clustering from --cluster-bind only.",
            requires_restart: None,
            },
            FieldDoc {
                path: "cluster.seed_nodes",
                setting_type: "string list",
                default: "[]",
                range: "must stay empty",
                doc: "Refused seed list. The broker fails boot when not empty.",
            requires_restart: None,
            },
            FieldDoc {
                path: "cluster.post_quantum",
                setting_type: "string",
                default: "\"hybrid\"",
                range: "hybrid | required | disabled",
                doc: "Post-quantum hybrid key exchange mode for cluster TLS 1.3 handshakes.",
            requires_restart: None,
            },
            FieldDoc {
                path: "licence.license_file",
                setting_type: "path string",
                default: "\"/etc/indramqtt/license.key\"",
                range: "any path; empty means none installed",
                doc: "Path to the enterprise cryptographic license key file.",
            requires_restart: None,
            },
            FieldDoc {
                path: "licence.license_key",
                setting_type: "string",
                default: "\"\"",
                range: "any string; empty means use stored token or environment",
                doc: "Enterprise commercial license key for multi-node clustering.",
            requires_restart: None,
            },
            FieldDoc {
                path: "licence.trusted_keys_path",
                setting_type: "path string",
                default: "\"\"",
                range: "JSON file or directory; empty trusts nothing",
                doc: "Trusted licence-signing keys: a JSON file or directory of JSON files.",
            requires_restart: None,
            },
            FieldDoc {
                path: "licence.request_out",
                setting_type: "path string",
                default: "\"\"",
                range: "any path; empty disables request generation",
                doc: "Write the installation licence request to this path and exit.",
            requires_restart: None,
            },
            FieldDoc {
                path: "licence.install_file",
                setting_type: "path string",
                default: "\"\"",
                range: "any path; empty disables licence installation",
                doc: "Install the licence token read from this path and exit.",
            requires_restart: None,
            },
            FieldDoc {
                path: "licence.expiry_warn_days",
                setting_type: "u64",
                default: "30",
                range: "0..=365 days",
                doc: "Days before expiry that the approaching-expiry alarm and log warning start.",
            requires_restart: None,
            },
            FieldDoc {
                path: "mcp.enabled",
                setting_type: "bool",
                default: "true",
                range: "true | false",
                doc: "Whether the MCP endpoint on the management listener serves tool calls.",
            requires_restart: None,
            },
            FieldDoc {
                path: "mcp.read_only",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Whether the MCP endpoint refuses mutating tool calls; only read-only tools stay available.",
            requires_restart: None,
            },
            FieldDoc {
                path: "gateway.coap_bind",
                setting_type: "socket address string",
                default: "\"\"",
                range: "empty disables the gateway, else valid host:port, port 0..=65535",
                doc: "CoAP gateway UDP listen address. Empty disables the gateway. Port 0 lets the operating system select a free port, logged at startup.",
            requires_restart: None,
            },
            FieldDoc {
                path: "gateway.coap_allow_insecure_network",
                setting_type: "bool",
                default: "false",
                range: "true | false",
                doc: "Allow the CoAP gateway to bind a non-loopback address. CoAP uses plain UDP, so passwords and session tokens are readable on the network. Set it only on a trusted network.",
            requires_restart: None,
            },
            FieldDoc {
                path: "persistence.stream_dir",
                setting_type: "path string",
                default: "\"\"",
                range: "any directory; empty disables journaling",
                doc: "Durable stream journal directory. Empty disables journaling.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.server_url",
                setting_type: "string",
                default: "\"\"",
                range: "empty disables LDAP, else ldap:// or ldaps:// URL",
                doc: "Directory server URL for LDAP authentication. Empty disables LDAP.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.base_dn",
                setting_type: "string",
                default: "\"\"",
                range: "any DN; required when LDAP is enabled",
                doc: "Base DN under which directory users are searched.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.bind_dn",
                setting_type: "string",
                default: "\"\"",
                range: "any DN",
                doc: "Service account DN used for the initial bind plus search.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.bind_password",
                setting_type: "string",
                default: "\"\"",
                range: "any string",
                doc: "Service account password for the initial bind.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.user_filter",
                setting_type: "string",
                default: "\"(uid={username})\"",
                range: "must contain {username} when LDAP is enabled",
                doc: "User search filter with a {username} placeholder, escaped per RFC 4515.",
                requires_restart: None,
            },
            FieldDoc {
                path: "ldap.group_attribute",
                setting_type: "string",
                default: "\"memberOf\"",
                range: "non-empty when LDAP is enabled",
                doc: "User-entry attribute listing directory groups.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.required_group",
                setting_type: "string",
                default: "\"\"",
                range: "any DN; empty disables the group check",
                doc: "Required group DN: the entry must list this DN to connect.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.ca_cert_path",
                setting_type: "path string",
                default: "\"\"",
                range: "PEM file path; empty uses system roots",
                doc: "Path to a PEM CA certificate for private directories.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.pool_size",
                setting_type: "usize",
                default: "8",
                range: "1..=32",
                doc: "Bound on concurrent directory authentications.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.connect_timeout_ms",
                setting_type: "u64",
                default: "5000",
                range: "100..=60000 ms",
                doc: "Timeout covering TCP connect plus TLS handshake.",
            requires_restart: None,
            },
            FieldDoc {
                path: "ldap.read_timeout_ms",
                setting_type: "u64",
                default: "5000",
                range: "100..=60000 ms",
                doc: "Timeout covering each directory bind/search round-trip.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.keytab_path",
                setting_type: "path string",
                default: "\"\"",
                range: "keytab v2 file; empty disables Kerberos",
                doc: "Keytab file for Kerberos authentication. Empty disables Kerberos.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.service_principal",
                setting_type: "string",
                default: "\"\"",
                range: "required when Kerberos is enabled",
                doc: "Service principal name held in the keytab.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.realm",
                setting_type: "string",
                default: "\"\"",
                range: "any realm; empty disables the realm check",
                doc: "Expected service realm. Empty disables the realm check on the service name.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.allowed_realms",
                setting_type: "string list",
                default: "[]",
                range: "0..=32 entries",
                doc: "Trusted client realms. Empty allows any realm that verifies.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.clock_skew_secs",
                setting_type: "u64",
                default: "300",
                range: "1..=3600 seconds",
                doc: "Clock-skew allowance in seconds for ticket validity and authenticator timestamps.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.role_map",
                setting_type: "string",
                default: "\"\"",
                range: "comma-separated principal=role pairs; empty leaves every principal at user",
                doc: "Comma-separated principal=role mappings for verified client principals.",
            requires_restart: None,
            },
            FieldDoc {
                path: "kerberos.replay_max_entries",
                setting_type: "usize",
                default: "1024",
                range: "16..=8192",
                doc: "Replay-cache bound for Kerberos authenticators.",
            requires_restart: None,
            },
            FieldDoc { path: "session.max_qos1_inflight", setting_type: "usize", default: "100", range: "1..=65535", doc: "Per-session QoS 1 inflight window bound.",
            requires_restart: None,
            },
            FieldDoc { path: "session.max_qos1_spill", setting_type: "usize", default: "1000", range: "1..=65535", doc: "Per-session QoS 1 spill bound past the window.",
            requires_restart: None,
            },
            FieldDoc { path: "session.topic_alias_maximum", setting_type: "u16", default: "10", range: "0..=65535", doc: "Inbound topic-alias maximum advertised in CONNACK.",
            requires_restart: None,
            },
            FieldDoc { path: "session.max_packet_size", setting_type: "u32", default: "1048576", range: "1..=268435455", doc: "Largest MQTT packet in bytes. Sets the read limit and the WS frame cap. Advertised in CONNACK.",
            requires_restart: None,
            },
            FieldDoc { path: "session.retry_interval_ms", setting_type: "u64", default: "30000", range: "0..=3600000", doc: "Connected QoS 1/2 inflight retry interval in milliseconds; 0 disables connected retry.",
            requires_restart: None,
            },
            FieldDoc { path: "session.max_subscriptions", setting_type: "usize", default: "10000", range: "0..=100000", doc: "Per-session subscription quota; 0 means unlimited.",
            requires_restart: None,
            },
            FieldDoc { path: "rules_engine.spill_dir", setting_type: "string", default: "\"\"", range: "empty or directory path", doc: "Rule ingress spill directory.",
            requires_restart: None,
            },
            FieldDoc { path: "delayed.max_secs", setting_type: "u64", default: "86400", range: "1..=86400", doc: "Upper bound for delayed deferrals in seconds.",
            requires_restart: None,
            },
            FieldDoc { path: "observability.monitor_sample_secs", setting_type: "u64", default: "10", range: "0..=3600", doc: "Monitor sampling interval in seconds.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.url", setting_type: "string", default: "\"\"", range: "empty or https URL", doc: "JWKS endpoint URL for JWT authentication.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.issuer", setting_type: "string", default: "\"\"", range: "any string", doc: "Expected JWT issuer.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.audience", setting_type: "string", default: "\"\"", range: "any string", doc: "Expected JWT audience.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.postgres_url", setting_type: "string", default: "\"\"", range: "empty or URL", doc: "PostgreSQL URL for database authentication.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.url", setting_type: "string", default: "\"\"", range: "empty or URL", doc: "HTTP webhook verdict endpoint.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.refresh_period_secs", setting_type: "u64", default: "300", range: "1..=86400", doc: "Seconds between background JWKS refreshes.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.fetch_timeout_ms", setting_type: "u64", default: "5000", range: "100..=60000", doc: "Timeout for one JWKS fetch in milliseconds.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.refresh_timeout_ms", setting_type: "u64", default: "5000", range: "100..=60000", doc: "Longest a CONNECT waits for a JWKS refresh in milliseconds.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.cache_max_keys", setting_type: "usize", default: "32", range: "1..=256", doc: "Most JWKS keys held in the cache.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.cache_ttl_secs", setting_type: "u64", default: "300", range: "1..=86400", doc: "Seconds a cached JWKS key stays valid.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.clock_skew_secs", setting_type: "u64", default: "60", range: "0..=3600", doc: "Clock skew tolerated when checking token times, in seconds.",
            requires_restart: None,
            },
            FieldDoc { path: "jwks.ca_cert", setting_type: "string", default: "\"\"", range: "empty or path to a PEM file", doc: "Extra CA certificate trusted for the JWKS endpoint.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.mysql_url", setting_type: "string", default: "\"\"", range: "empty or URL", doc: "MySQL URL for database authentication.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.redis_url", setting_type: "string", default: "\"\"", range: "empty or URL", doc: "Redis URL for database authentication.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.mongodb_url", setting_type: "string", default: "\"\"", range: "empty or URL", doc: "MongoDB URL for database authentication.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.pool_size", setting_type: "usize", default: "8", range: "1..=32", doc: "Connections kept per authentication database.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.connect_timeout_ms", setting_type: "u64", default: "3000", range: "100..=60000", doc: "Timeout for connecting to an authentication database in milliseconds.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.read_timeout_ms", setting_type: "u64", default: "3000", range: "100..=60000", doc: "Timeout for one authentication lookup in milliseconds.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.cache_size", setting_type: "usize", default: "1024", range: "0..=100000", doc: "Cached database verdicts per source; 0 disables the cache.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.cache_ttl_secs", setting_type: "u64", default: "60", range: "0..=3600", doc: "Seconds a cached database verdict stays valid.",
            requires_restart: None,
            },
            FieldDoc { path: "dbauth.password_hash", setting_type: "enum string", default: "\"bcrypt\"", range: "sha256 | bcrypt", doc: "Password hashing algorithm for database authentication.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.pool_size", setting_type: "usize", default: "8", range: "1..=32", doc: "Concurrent requests allowed to the webhook endpoint.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.timeout_ms", setting_type: "u64", default: "2000", range: "100..=60000", doc: "Timeout for one webhook request in milliseconds.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.breaker_threshold", setting_type: "u32", default: "5", range: "1..=100", doc: "Consecutive webhook failures that open the circuit breaker.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.breaker_reset_ms", setting_type: "u64", default: "30000", range: "1000..=600000", doc: "Milliseconds an open circuit breaker waits before retrying the webhook.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.cache_size", setting_type: "usize", default: "1024", range: "0..=100000", doc: "Cached webhook verdicts; 0 disables the cache.",
            requires_restart: None,
            },
            FieldDoc { path: "webhook.cache_ttl_secs", setting_type: "u64", default: "60", range: "0..=3600", doc: "Seconds a cached webhook verdict stays valid.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.enable_basic_auth", setting_type: "bool", default: "true", range: "true | false", doc: "Require credentials on the scrape endpoints.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.latency_buckets", setting_type: "string", default: "\"10ms, 100ms, 1s, 5s, 30s\"", range: "comma-separated durations", doc: "Latency histogram buckets for the exposition.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.push_gateway.enable", setting_type: "bool", default: "false", range: "true | false",                 doc: "Stored push intent. The broker runs no push client.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.push_gateway.url", setting_type: "string", default: "\"http://127.0.0.1:9091\"", range: "http(s) URL", doc: "Push target URL for the exposition.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.push_gateway.interval", setting_type: "string", default: "\"15s\"", range: "duration text", doc: "Push interval for the exposition.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.push_gateway.job_name", setting_type: "string", default: "\"${name}/instance/${name}~${host}\"", range: "template text", doc: "Job name template for each push.", requires_restart: None },
            FieldDoc { path: "prometheus.push_gateway.method", setting_type: "string", default: "\"put\"", range: "put | post", doc: "Push method for the exposition.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.collectors.mnesia", setting_type: "enum string", default: "\"disabled\"", range: "enabled | disabled",                 doc: "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.collectors.vm_dist", setting_type: "enum string", default: "\"disabled\"", range: "enabled | disabled",                 doc: "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.collectors.vm_memory", setting_type: "enum string", default: "\"disabled\"", range: "enabled | disabled",                 doc: "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.collectors.vm_msacc", setting_type: "enum string", default: "\"disabled\"", range: "enabled | disabled",                 doc: "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.collectors.vm_statistics", setting_type: "enum string", default: "\"disabled\"", range: "enabled | disabled",                 doc: "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
            requires_restart: None,
            },
            FieldDoc { path: "prometheus.collectors.vm_system_info", setting_type: "enum string", default: "\"disabled\"", range: "enabled | disabled",                 doc: "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
            requires_restart: None,
            },
        ]
}

/// Look up the canonical documentation string for one setting path.
#[must_use]
pub fn doc_for(path: &str) -> Option<&'static str> {
    field_docs()
        .into_iter()
        .find(|row| row.path == path)
        .map(|row| row.doc)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn invalid(setting: &str, value: &str, why: &str) -> ConfigError {
    ConfigError::Invalid(format!(
        "{setting} {value:?} is invalid: {why} (field `{setting}`)"
    ))
}

/// Validate a `host:port` bind string, naming the setting and value.
fn check_bind(
    setting: &str,
    value: &str,
    allow_empty: bool,
    allow_port_zero: bool,
) -> Result<(), ConfigError> {
    if value.is_empty() {
        if allow_empty {
            return Ok(());
        }
        return Err(invalid(setting, value, "must not be empty"));
    }
    let port_part = value.rsplit(':').next().unwrap_or("");
    let host_part = value.rsplit_once(':').map(|(host, _)| host).unwrap_or("");
    if host_part.is_empty() {
        return Err(invalid(setting, value, "must be host:port"));
    }
    match port_part.parse::<u16>() {
        Ok(port) if allow_port_zero || port >= 1 => Ok(()),
        _ if allow_port_zero => Err(invalid(setting, value, "port must be 0..=65535")),
        _ => Err(invalid(setting, value, "port must be 1..=65535")),
    }
}

fn check_range_u64(setting: &str, value: u64, min: u64, max: u64) -> Result<(), ConfigError> {
    if value < min || value > max {
        return Err(invalid(
            setting,
            &value.to_string(),
            &format!("must be {min}..={max}"),
        ));
    }
    Ok(())
}

fn check_range_usize(
    setting: &str,
    value: usize,
    min: usize,
    max: usize,
) -> Result<(), ConfigError> {
    if value < min || value > max {
        return Err(invalid(
            setting,
            &value.to_string(),
            &format!("must be {min}..={max}"),
        ));
    }
    Ok(())
}

/// Expected TOML kind for one scalar setting, derived from its schema type.
fn expected_kind(setting_type: &str) -> &'static str {
    match setting_type {
        "bool" => "boolean",
        "u16" | "u32" | "u64" | "usize" => "integer",
        "f64" => "float",
        "string list" => "string list",
        _ => "string",
    }
}

/// Candidate TOML keys for one path segment (accepts the pre-rename alias
/// where one exists, so old files fail on values, never on key names).
fn key_candidates(segment: &str) -> Vec<&str> {
    match segment {
        "rules_engine" => vec!["rules_engine", "rules"],
        "ws" => vec!["ws", "websocket"],
        _ => vec![segment],
    }
}

/// Pre-deserialisation type check: every catalogued scalar present in the
/// document must hold the TOML type its schema type implies. A wrong-typed
/// value is a startup error naming the setting and the offending value,
/// independent of the underlying parser's error wording.
fn check_toml_types(table: &toml::Table) -> Result<(), ConfigError> {
    for row in field_docs() {
        let kind = expected_kind(row.setting_type);
        let parts: Vec<&str> = row.path.split('.').collect();
        let (key, tables) = match parts.as_slice() {
            [section, key] => (*key, vec![*section]),
            [section, listener, key] => (*key, vec![*section, *listener]),
            _ => continue,
        };
        let mut current = table;
        let mut resolved = true;
        for segment in tables {
            let mut next: Option<&toml::Table> = None;
            for candidate in key_candidates(segment) {
                if let Some(toml::Value::Table(nested)) = current.get(candidate) {
                    next = Some(nested);
                    break;
                }
            }
            match next {
                Some(nested) => current = nested,
                None => {
                    resolved = false;
                    break;
                }
            }
        }
        if !resolved {
            continue;
        }
        let Some(value) = current.get(key) else {
            continue;
        };
        let ok = match kind {
            "boolean" => value.is_bool(),
            "integer" => matches!(value, toml::Value::Integer(_)),
            "float" => matches!(value, toml::Value::Float(_) | toml::Value::Integer(_)),
            "string list" => matches!(value, toml::Value::Array(_)),
            _ => matches!(value, toml::Value::String(_)),
        };
        if !ok {
            return Err(invalid(
                row.path,
                &value.to_string(),
                &format!("must be {}", row.setting_type),
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Section structs
// ---------------------------------------------------------------------------

/// Node identity and kernel paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeConf {
    /// Unique identifier for this broker node within the cluster.
    #[serde(default = "default_node_id")]
    pub id: String,
    /// Directory holding kernel persistent state (state.toml). Created on boot when missing.
    #[serde(default = "default_data_dir")]
    pub data_dir: String,
    /// BrokerLink IPC listen address (deprecated, ignored).
    #[serde(default = "default_brokerlink_bind")]
    pub brokerlink_bind: String,
}

// Reason: stable default identity used by single-node deployments and tests.
fn default_node_id() -> String {
    "indra-node-1".to_string()
}
// Reason: relative directory keeps developer and test boots self-contained;
// production overrides with an absolute path.
fn default_data_dir() -> String {
    "./data".to_string()
}
// Reason: loopback IPC port kept so old files still load.
fn default_brokerlink_bind() -> String {
    "127.0.0.1:18883".to_string()
}

impl Default for NodeConf {
    fn default() -> Self {
        Self {
            id: default_node_id(),
            data_dir: default_data_dir(),
            brokerlink_bind: default_brokerlink_bind(),
        }
    }
}

impl NodeConf {
    /// Validates node identity and paths.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.id.trim().is_empty() || self.id.len() > 64 {
            return Err(invalid("node.id", &self.id, "must be 1..=64 characters"));
        }
        if !self
            .id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_')
        {
            return Err(invalid(
                "node.id",
                &self.id,
                "may only use letters, digits, dots, dashes and underscores",
            ));
        }
        if self.data_dir.trim().is_empty() {
            return Err(invalid(
                "node.data_dir",
                &self.data_dir,
                "must not be empty",
            ));
        }
        // `node.brokerlink_bind` is deprecated and ignored: no check.
        // Any value loads, so old files still boot.
        Ok(())
    }
}

/// Plaintext MQTT listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TcpListenerConf {
    /// Whether the plaintext MQTT listener accepts connections.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Bind address for the plaintext MQTT listener.
    #[serde(default = "default_tcp_bind")]
    pub bind: String,
    /// Maximum concurrent connections on the plaintext MQTT listener.
    #[serde(default = "default_tcp_max_connections")]
    pub max_connections: u32,
    /// Listener accept backlog for the plaintext MQTT listener.
    #[serde(default = "default_tcp_backlog")]
    pub backlog: u32,
    /// Deprecated. Ignored. The kernel always serves this listener.
    #[serde(default = "default_false")]
    pub native: bool,
}

fn default_true() -> bool {
    true
}
fn default_false() -> bool {
    false
}
// Reason: the standard plaintext MQTT port every client expects.
fn default_tcp_bind() -> String {
    "0.0.0.0:1883".to_string()
}
// Reason: one million concurrent plaintext connections fits a large
// single-node deployment without pre-allocating per-connection memory.
fn default_tcp_max_connections() -> u32 {
    1_000_000
}
// Reason: 1024 pending accepts absorbs connection bursts without
// growing an unbounded accept queue.
fn default_tcp_backlog() -> u32 {
    1024
}

impl Default for TcpListenerConf {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_tcp_bind(),
            max_connections: default_tcp_max_connections(),
            backlog: default_tcp_backlog(),
            native: false,
        }
    }
}

impl TcpListenerConf {
    /// Validates the plaintext listener.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("listeners.tcp.bind", &self.bind, false, true)?;
        check_range_u64(
            "listeners.tcp.max_connections",
            u64::from(self.max_connections),
            1,
            10_000_000,
        )?;
        check_range_u64("listeners.tcp.backlog", u64::from(self.backlog), 1, 65_536)?;
        Ok(())
    }
}

/// Post-quantum key exchange policy for TLS 1.3 handshakes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PqcMode {
    /// Offer `X25519MLKEM768` first, with classical fallback (`X25519`, `SECP256R1`, `SECP384R1`).
    #[default]
    Hybrid,
    /// Require `X25519MLKEM768` only (TLS 1.3); classical-only peers fail at handshake.
    Required,
    /// Classical key exchange groups only (`X25519`, `SECP256R1`, `SECP384R1`).
    Disabled,
}

impl PqcMode {
    /// Returns the lowercase configuration string for this mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hybrid => "hybrid",
            Self::Required => "required",
            Self::Disabled => "disabled",
        }
    }
}

/// Builds a `rustls` [`CryptoProvider`](rustls::crypto::CryptoProvider) for the
/// requested post-quantum key exchange policy.
#[must_use]
pub fn build_crypto_provider(mode: PqcMode) -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = match mode {
        PqcMode::Hybrid => vec![
            rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
            rustls::crypto::aws_lc_rs::kx_group::X25519,
            rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
            rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
        ],
        PqcMode::Required => vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768],
        PqcMode::Disabled => vec![
            rustls::crypto::aws_lc_rs::kx_group::X25519,
            rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
            rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
        ],
    };
    std::sync::Arc::new(provider)
}

/// Returns `true` when `group` is a post-quantum or hybrid post-quantum key exchange group.
#[must_use]
pub fn is_pqc_kx_group(group: rustls::NamedGroup) -> bool {
    matches!(
        group,
        rustls::NamedGroup::X25519MLKEM768
            | rustls::NamedGroup::secp256r1MLKEM768
            | rustls::NamedGroup::MLKEM768
            | rustls::NamedGroup::MLKEM1024
    )
}

/// Secure TLS MQTT listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsListenerConf {
    /// Whether the secure TLS MQTT listener accepts connections.
    #[serde(default = "default_false")]
    pub enabled: bool,
    /// Bind address for the secure TLS MQTT listener.
    #[serde(default = "default_tls_bind")]
    pub bind: String,
    /// Path to the PEM server certificate for the TLS listener.
    #[serde(default)]
    pub cert_file: String,
    /// Path to the PEM private key for the TLS listener.
    #[serde(default)]
    pub key_file: String,
    /// Deprecated. Ignored. The kernel always serves this listener.
    #[serde(default = "default_false")]
    pub native: bool,
    /// Whether the kernel TLS listener accepts pre-shared-key handshakes.
    /// Off by default keeps certificate handshakes unchanged. On serves
    /// PSK suites from the identity store with no certificate.
    #[serde(default = "default_false")]
    pub psk_enabled: bool,
    /// Path to the PSK identity file of the kernel TLS listener.
    /// Use it only when PSK is on. Empty keeps the store empty,
    /// so every handshake fails closed.
    #[serde(default)]
    pub psk_keys_file: String,
    /// Whether the TLS listener requests and verifies a client certificate.
    #[serde(default = "default_false")]
    pub verify_client_cert: bool,
    /// Client certificate chain check mode.
    #[serde(default = "default_tls_verify")]
    pub verify: String,
    /// Path to the PEM CA file for client certificate checks.
    #[serde(default)]
    pub cacertfile: String,
    /// Whether the TLS listener refuses a handshake without a certificate.
    #[serde(default = "default_false")]
    pub fail_if_no_peer_cert: bool,
    /// Source for the bind username from the client certificate.
    #[serde(default = "default_cert_as")]
    pub peer_cert_as_username: String,
    /// Source for the bind client identifier from the client certificate.
    #[serde(default = "default_cert_as")]
    pub peer_cert_as_clientid: String,
    /// Post-quantum hybrid key exchange mode (`hybrid`, `required`, or `disabled`).
    #[serde(default)]
    pub post_quantum: PqcMode,
}

// Reason: off by default keeps current handshakes unchanged; the operator opts into client certificates.
fn default_verify_client_cert() -> bool {
    false
}

// Reason: no check by default keeps current handshakes unchanged.
fn default_tls_verify() -> String {
    "verify_none".to_string()
}

// Reason: no mapping by default keeps CONNECT credentials unchanged.
fn default_cert_as() -> String {
    "disabled".to_string()
}

// Reason: the standard secure MQTT port.
fn default_tls_bind() -> String {
    "0.0.0.0:8883".to_string()
}

impl Default for TlsListenerConf {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_tls_bind(),
            cert_file: String::new(),
            key_file: String::new(),
            native: false,
            psk_enabled: false,
            psk_keys_file: String::new(),
            verify_client_cert: default_verify_client_cert(),
            verify: default_tls_verify(),
            cacertfile: String::new(),
            fail_if_no_peer_cert: false,
            peer_cert_as_username: default_cert_as(),
            peer_cert_as_clientid: default_cert_as(),
            post_quantum: PqcMode::default(),
        }
    }
}

impl TlsListenerConf {
    /// Validates the TLS listener.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("listeners.tls.bind", &self.bind, false, true)?;
        // A PSK-only listener carries no certificate. The pure PSK form
        // needs no certificate files. Other forms still do.
        let needs_cert = self.enabled && !self.psk_enabled;
        if needs_cert {
            if self.cert_file.trim().is_empty() {
                return Err(invalid(
                    "listeners.tls.cert_file",
                    &self.cert_file,
                    "is required when TLS is enabled without PSK",
                ));
            }
            if self.key_file.trim().is_empty() {
                return Err(invalid(
                    "listeners.tls.key_file",
                    &self.key_file,
                    "is required when TLS is enabled without PSK",
                ));
            }
        }
        validate_client_cert_opts(
            "listeners.tls",
            &self.verify,
            &self.peer_cert_as_username,
            &self.peer_cert_as_clientid,
            self.fail_if_no_peer_cert,
            self.verify_client_cert,
            &self.cacertfile,
        )?;
        Ok(())
    }
}

/// Validates client certificate options shared by TLS and secure WebSocket.
/// Rejects unknown modes. Refuses `fail_if_no_peer_cert` without
/// verification. Refuses identity mapping without verification.
/// TODO(parity): which of `crt`, `pem`, `md5` sources does the broker
/// support for `peer_cert_as_username` and `peer_cert_as_clientid`?
/// The rulebook does not decide the set. Only `disabled`, `cn` and
/// `dn` apply today. Other values fail closed at boot.
fn validate_client_cert_opts(
    prefix: &str,
    verify: &str,
    as_username: &str,
    as_clientid: &str,
    fail_if_no_peer_cert: bool,
    legacy_verify: bool,
    cacertfile: &str,
) -> Result<(), ConfigError> {
    if verify != "verify_none" && verify != "verify_peer" {
        return Err(invalid(
            &format!("{prefix}.verify"),
            verify,
            "must be verify_none or verify_peer",
        ));
    }
    for (name, value) in [
        ("peer_cert_as_username", as_username),
        ("peer_cert_as_clientid", as_clientid),
    ] {
        if value != "disabled" && value != "cn" && value != "dn" {
            if ["crt", "pem", "md5"].contains(&value) {
                return Err(invalid(
                    &format!("{prefix}.{name}"),
                    value,
                    "is not supported yet: use disabled, cn or dn",
                ));
            }
            return Err(invalid(
                &format!("{prefix}.{name}"),
                value,
                "must be disabled, cn or dn",
            ));
        }
    }
    let verify_on = verify == "verify_peer" || legacy_verify;
    // The trust anchors for client certificates come from the operator
    // only. No default set of public authorities applies.
    if verify_on && cacertfile.trim().is_empty() {
        return Err(invalid(
            &format!("{prefix}.cacertfile"),
            cacertfile,
            "is required when client certificate verification is on",
        ));
    }
    if fail_if_no_peer_cert && !verify_on {
        return Err(invalid(
            &format!("{prefix}.fail_if_no_peer_cert"),
            "true",
            "needs verify set to verify_peer",
        ));
    }
    if (as_username != "disabled" || as_clientid != "disabled") && !verify_on {
        return Err(invalid(
            &format!("{prefix}.peer_cert_as_username"),
            as_username,
            "needs verify set to verify_peer",
        ));
    }
    Ok(())
}

// Reason: 64 CIDR entries cover multi-hop proxy topologies while bounding
// per-handshake matching work.
pub const MAX_PROXY_ALLOW_ENTRIES: usize = 64;

// Reason: 4096 bytes allow dozens of origin URLs while preventing unbounded
// header-check config.
pub const MAX_CHECK_ORIGINS_BYTES: usize = 4096;

// Reason: 64 MiB upper bound for WebSocket frame and message sizes keeps memory
// bounded per connection while accommodating large MQTT payloads.
pub const MAX_WS_FRAME_SIZE: usize = 67_108_864;

/// Returns true when `entry` is a valid IP address or `address/prefix` CIDR.
pub fn is_valid_ip_or_cidr(entry: &str) -> bool {
    let trimmed = entry.trim();
    if let Ok(_ip) = trimmed.parse::<std::net::IpAddr>() {
        return true;
    }
    let Some((addr, prefix)) = trimmed.split_once('/') else {
        return false;
    };
    let Ok(addr) = addr.trim().parse::<std::net::IpAddr>() else {
        return false;
    };
    let Ok(bits) = prefix.trim().parse::<u8>() else {
        return false;
    };
    match addr {
        std::net::IpAddr::V4(_) => bits <= 32,
        std::net::IpAddr::V6(_) => bits <= 128,
    }
}

fn default_ws_check_origins() -> String {
    "http://localhost:18083, http://127.0.0.1:18083".to_string()
}

// Reason: no peer is a trusted proxy until the operator lists its CIDRs.
// A default that trusted every address let a direct client set its own
// apparent IP through the proxy header (PR #124 review, finding 7).
fn default_proxy_address_allow() -> Vec<String> {
    Vec::new()
}

fn validate_ws_proxy_and_origins(
    prefix: &str,
    check_origins: &str,
    proxy_address_header: &str,
    proxy_address_allow: &[String],
) -> Result<(), ConfigError> {
    if check_origins.len() > MAX_CHECK_ORIGINS_BYTES {
        return Err(invalid(
            &format!("{prefix}.check_origins"),
            check_origins,
            &format!("must be at most {MAX_CHECK_ORIGINS_BYTES} bytes"),
        ));
    }
    if proxy_address_header.len() > 256 || proxy_address_header.contains(char::is_whitespace) {
        return Err(invalid(
            &format!("{prefix}.proxy_address_header"),
            proxy_address_header,
            "must be a valid HTTP header name or empty",
        ));
    }
    if proxy_address_allow.len() > MAX_PROXY_ALLOW_ENTRIES {
        return Err(invalid(
            &format!("{prefix}.proxy_address_allow"),
            &format!("{} entries", proxy_address_allow.len()),
            &format!("must contain at most {MAX_PROXY_ALLOW_ENTRIES} entries"),
        ));
    }
    for entry in proxy_address_allow {
        if !is_valid_ip_or_cidr(entry) {
            return Err(invalid(
                &format!("{prefix}.proxy_address_allow"),
                entry,
                "must be a valid IP address or CIDR",
            ));
        }
    }
    Ok(())
}

/// MQTT-over-WebSocket listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WsListenerConf {
    /// Whether the MQTT-over-WebSocket listener accepts connections.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Bind address for the MQTT-over-WebSocket listener.
    #[serde(default = "default_ws_bind")]
    pub bind: String,
    /// HTTP path serving MQTT-over-WebSocket traffic.
    #[serde(default = "default_ws_path")]
    pub path: String,
    /// Deprecated. Ignored. The kernel always serves this listener.
    #[serde(default = "default_false")]
    pub native: bool,
    /// Whether the WebSocket listener validates the HTTP Origin header.
    #[serde(default = "default_false")]
    pub check_origin_enable: bool,
    /// Whether WebSocket upgrade requests without an Origin header are accepted.
    #[serde(default = "default_true")]
    pub allow_origin_absence: bool,
    /// Comma-separated list of allowed Origin values for WebSocket upgrades.
    #[serde(default = "default_ws_check_origins")]
    pub check_origins: String,
    /// HTTP header used to resolve the client IP behind trusted proxies.
    #[serde(default)]
    pub proxy_address_header: String,
    /// Trusted proxy IP addresses or CIDR ranges for forwarded client IP headers.
    #[serde(default = "default_proxy_address_allow")]
    pub proxy_address_allow: Vec<String>,
    /// Maximum WebSocket frame and message size in bytes (`0` derives `2 * (session.max_packet_size + 5)`).
    #[serde(default)]
    pub max_frame_size: usize,
}

// Reason: keeps the dashboard test console reachable without extra setup.
fn default_ws_bind() -> String {
    "0.0.0.0:8083".to_string()
}
// Reason: single well-known path avoids per-deployment path negotiation.
fn default_ws_path() -> String {
    "/mqtt".to_string()
}

impl Default for WsListenerConf {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_ws_bind(),
            path: default_ws_path(),
            native: false,
            check_origin_enable: false,
            allow_origin_absence: true,
            check_origins: default_ws_check_origins(),
            proxy_address_header: String::new(),
            proxy_address_allow: default_proxy_address_allow(),
            max_frame_size: 0,
        }
    }
}

impl WsListenerConf {
    /// Validates the WebSocket listener.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("listeners.ws.bind", &self.bind, false, true)?;
        if !self.path.starts_with('/') {
            return Err(invalid(
                "listeners.ws.path",
                &self.path,
                "must start with '/'",
            ));
        }
        validate_ws_proxy_and_origins(
            "listeners.ws",
            &self.check_origins,
            &self.proxy_address_header,
            &self.proxy_address_allow,
        )?;
        check_range_usize(
            "listeners.ws.max_frame_size",
            self.max_frame_size,
            0,
            MAX_WS_FRAME_SIZE,
        )?;
        Ok(())
    }
}

/// Secure WebSocket listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WssListenerConf {
    /// Whether the secure WebSocket listener accepts connections.
    #[serde(default = "default_false")]
    pub enabled: bool,
    /// Bind address for the secure WebSocket listener.
    #[serde(default = "default_wss_bind")]
    pub bind: String,
    /// HTTP path serving secure WebSocket traffic.
    #[serde(default = "default_ws_path")]
    pub path: String,
    /// Path to the PEM server certificate for the secure WebSocket listener.
    #[serde(default)]
    pub cert_file: String,
    /// Path to the PEM private key for the secure WebSocket listener.
    #[serde(default)]
    pub key_file: String,
    /// Deprecated. Ignored. The kernel always serves this listener.
    #[serde(default = "default_false")]
    pub native: bool,
    /// Whether the secure WebSocket listener requests and verifies a client certificate.
    #[serde(default = "default_false")]
    pub verify_client_cert: bool,
    /// Client certificate chain check mode.
    #[serde(default = "default_tls_verify")]
    pub verify: String,
    /// Path to the PEM CA file for client certificate checks.
    #[serde(default)]
    pub cacertfile: String,
    /// Whether the secure WebSocket listener refuses a handshake without a certificate.
    #[serde(default = "default_false")]
    pub fail_if_no_peer_cert: bool,
    /// Source for the bind username from the client certificate.
    #[serde(default = "default_cert_as")]
    pub peer_cert_as_username: String,
    /// Source for the bind client identifier from the client certificate.
    #[serde(default = "default_cert_as")]
    pub peer_cert_as_clientid: String,
    /// Whether the secure WebSocket listener validates the HTTP Origin header.
    #[serde(default = "default_false")]
    pub check_origin_enable: bool,
    /// Whether secure WebSocket upgrade requests without an Origin header are accepted.
    #[serde(default = "default_true")]
    pub allow_origin_absence: bool,
    /// Comma-separated list of allowed Origin values for secure WebSocket upgrades.
    #[serde(default = "default_ws_check_origins")]
    pub check_origins: String,
    /// HTTP header used to resolve the client IP behind trusted proxies.
    #[serde(default)]
    pub proxy_address_header: String,
    /// Trusted proxy IP addresses or CIDR ranges for forwarded client IP headers.
    #[serde(default = "default_proxy_address_allow")]
    pub proxy_address_allow: Vec<String>,
    /// Post-quantum hybrid key exchange mode (`hybrid`, `required`, or `disabled`).
    #[serde(default)]
    pub post_quantum: PqcMode,
    /// Maximum secure WebSocket frame and message size in bytes (`0` derives `2 * (session.max_packet_size + 5)`).
    #[serde(default)]
    pub max_frame_size: usize,
}

// Reason: TODO(parity): no canonical secure-WebSocket port is decided yet;
// 8084 is the conservative next-port choice and stays disabled by default.
fn default_wss_bind() -> String {
    "0.0.0.0:8084".to_string()
}

impl Default for WssListenerConf {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_wss_bind(),
            path: default_ws_path(),
            cert_file: String::new(),
            key_file: String::new(),
            native: false,
            verify_client_cert: false,
            verify: default_tls_verify(),
            cacertfile: String::new(),
            fail_if_no_peer_cert: false,
            peer_cert_as_username: default_cert_as(),
            peer_cert_as_clientid: default_cert_as(),
            check_origin_enable: false,
            allow_origin_absence: true,
            check_origins: default_ws_check_origins(),
            proxy_address_header: String::new(),
            proxy_address_allow: default_proxy_address_allow(),
            post_quantum: PqcMode::default(),
            max_frame_size: 0,
        }
    }
}

impl WssListenerConf {
    /// Validates the secure WebSocket listener.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("listeners.wss.bind", &self.bind, false, true)?;
        if !self.path.starts_with('/') {
            return Err(invalid(
                "listeners.wss.path",
                &self.path,
                "must start with '/'",
            ));
        }
        if self.enabled {
            if self.cert_file.trim().is_empty() {
                return Err(invalid(
                    "listeners.wss.cert_file",
                    &self.cert_file,
                    "is required when secure WebSocket is enabled",
                ));
            }
            if self.key_file.trim().is_empty() {
                return Err(invalid(
                    "listeners.wss.key_file",
                    &self.key_file,
                    "is required when secure WebSocket is enabled",
                ));
            }
        }
        validate_client_cert_opts(
            "listeners.wss",
            &self.verify,
            &self.peer_cert_as_username,
            &self.peer_cert_as_clientid,
            self.fail_if_no_peer_cert,
            self.verify_client_cert,
            &self.cacertfile,
        )?;
        validate_ws_proxy_and_origins(
            "listeners.wss",
            &self.check_origins,
            &self.proxy_address_header,
            &self.proxy_address_allow,
        )?;
        check_range_usize(
            "listeners.wss.max_frame_size",
            self.max_frame_size,
            0,
            MAX_WS_FRAME_SIZE,
        )?;
        Ok(())
    }
}

/// Management REST API listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiListenerConf {
    /// Whether the management REST API and dashboard serve requests.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Bind address for the management REST API. Empty disables the API.
    #[serde(default = "default_api_bind")]
    pub bind: String,
    /// Post-quantum hybrid key exchange mode (`hybrid`, `required`, or `disabled`).
    #[serde(default)]
    pub post_quantum: PqcMode,
}

// Reason: loopback-by-default in code would break the shipped template, so
// the template binds all interfaces while tests pass an explicit loopback
// or empty value to disable the API.
fn default_api_bind() -> String {
    "0.0.0.0:18083".to_string()
}

impl Default for ApiListenerConf {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_api_bind(),
            post_quantum: PqcMode::default(),
        }
    }
}

impl ApiListenerConf {
    /// Validates the API listener.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("listeners.api.bind", &self.bind, true, true)?;
        Ok(())
    }
}

/// All network listeners.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ListenersConf {
    /// Plaintext MQTT listener.
    #[serde(default)]
    pub tcp: TcpListenerConf,
    /// Secure TLS MQTT listener.
    #[serde(default)]
    pub tls: TlsListenerConf,
    /// MQTT-over-WebSocket listener (`websocket` accepted as an alias for
    /// files written before the rename).
    #[serde(default, alias = "websocket")]
    pub ws: WsListenerConf,
    /// Secure WebSocket listener.
    #[serde(default)]
    pub wss: WssListenerConf,
    /// Management REST API listener.
    #[serde(default)]
    pub api: ApiListenerConf,
}

impl ListenersConf {
    /// Validates every listener.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.tcp.validate()?;
        self.tls.validate()?;
        self.ws.validate()?;
        self.wss.validate()?;
        self.api.validate()?;
        Ok(())
    }
}

/// Multi-tenant quotas and rate limiting.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotasConf {
    /// Default max connections per authenticated username (0 = unlimited).
    #[serde(default = "default_quota_max_connections")]
    pub default_max_connections: u32,
    /// Default token-bucket publish rate limit in messages per second (0 = unlimited).
    #[serde(default = "default_quota_max_publish_rate")]
    pub default_max_publish_rate: u32,
    /// Token bucket burst multiplier (allows bursts up to burst times rate).
    #[serde(default = "default_burst_multiplier")]
    pub burst_multiplier: f64,
    /// Default max live connections per tenant (0 = unlimited).
    #[serde(default = "default_quota_max_connections_per_tenant")]
    pub max_connections_per_tenant: u32,
    /// Default max sessions per tenant (0 = unlimited).
    #[serde(default = "default_quota_max_sessions_per_tenant")]
    pub max_sessions_per_tenant: u32,
    /// Default max retained topics per tenant (0 = unlimited).
    #[serde(default = "default_quota_max_retained_per_tenant")]
    pub max_retained_per_tenant: u32,
}

// Reason: 10k connections per user fits a large tenant without letting one
// username exhaust the listener bound; 0 stays an explicit unlimited opt-in.
fn default_quota_max_connections() -> u32 {
    10_000
}
// Reason: 50k msg/s per user matches a busy telemetry tenant while keeping
// the token bucket bounded; 0 stays an explicit unlimited opt-in.
fn default_quota_max_publish_rate() -> u32 {
    50_000
}
// Reason: twice the rate absorbs a one-second burst without sizing buckets
// for sustained overload.
fn default_burst_multiplier() -> f64 {
    2.0
}
// Reason: no tenant holds a bound unless the operator sets one.
// The listener bound stays the only default gate for connections.
fn default_quota_max_connections_per_tenant() -> u32 {
    0
}
// Reason: no tenant holds a bound unless the operator sets one.
// A tenant with no quota setting stays unlimited.
fn default_quota_max_sessions_per_tenant() -> u32 {
    0
}
// Reason: no tenant holds a bound unless the operator sets one.
// The global retained bound still caps total memory.
fn default_quota_max_retained_per_tenant() -> u32 {
    0
}

impl Default for QuotasConf {
    fn default() -> Self {
        Self {
            default_max_connections: default_quota_max_connections(),
            default_max_publish_rate: default_quota_max_publish_rate(),
            burst_multiplier: default_burst_multiplier(),
            max_connections_per_tenant: default_quota_max_connections_per_tenant(),
            max_sessions_per_tenant: default_quota_max_sessions_per_tenant(),
            max_retained_per_tenant: default_quota_max_retained_per_tenant(),
        }
    }
}

impl QuotasConf {
    /// Validates quota bounds.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_u64(
            "quotas.default_max_connections",
            u64::from(self.default_max_connections),
            0,
            1_000_000,
        )?;
        check_range_u64(
            "quotas.default_max_publish_rate",
            u64::from(self.default_max_publish_rate),
            0,
            10_000_000,
        )?;
        check_range_u64(
            "quotas.max_connections_per_tenant",
            u64::from(self.max_connections_per_tenant),
            0,
            1_000_000,
        )?;
        check_range_u64(
            "quotas.max_sessions_per_tenant",
            u64::from(self.max_sessions_per_tenant),
            0,
            65_535,
        )?;
        check_range_u64(
            "quotas.max_retained_per_tenant",
            u64::from(self.max_retained_per_tenant),
            0,
            65_535,
        )?;
        if !(1.0..=10.0).contains(&self.burst_multiplier) {
            return Err(invalid(
                "quotas.burst_multiplier",
                &self.burst_multiplier.to_string(),
                "must be 1.0..=10.0",
            ));
        }
        Ok(())
    }
}

/// Session and protocol invariants.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionConf {
    /// Max session expiry interval in seconds.
    #[serde(default = "default_session_expiry_secs")]
    pub max_session_expiry_secs: u64,
    /// Maximum queued offline messages per session.
    #[serde(default = "default_offline_queue")]
    pub max_offline_queue: u32,
    /// Maximum inflight unacknowledged QoS 1 and QoS 2 messages.
    #[serde(default = "default_inflight_messages")]
    pub max_inflight_messages: u32,
    /// Per-subscriber QoS 0 egress backlog bound; past it the oldest queued QoS 0 frame drops.
    #[serde(default = "default_qos0_backlog")]
    pub max_qos0_backlog: usize,
    /// Per-session QoS 1 inflight window bound. Each live session tracks at most this many
    /// unacknowledged QoS 1 downlinks in the fast in-memory window; past it overflow spills.
    /// Default 100 caps per-session live unacked state near 100 small frames.
    #[serde(default = "default_qos1_inflight_window")]
    pub max_qos1_inflight: usize,
    /// Per-session QoS 1 spill bound past the window. Default 1000 (10x the window).
    #[serde(default = "default_qos1_spill")]
    pub max_qos1_spill: usize,
    /// Inbound topic-alias maximum advertised in CONNACK. Default 10; 0 disables inbound aliases.
    #[serde(default = "default_topic_alias_maximum")]
    pub topic_alias_maximum: u16,
    /// Largest MQTT packet in bytes. Sets the TCP/TLS read limit and the
    /// WS frame cap. Advertised in CONNACK. Default 1 MiB matches the
    /// documented server limit; 268435455 is the wire ceiling.
    #[serde(default = "default_max_packet_size")]
    pub max_packet_size: u32,
    /// Keep-alive grace multiplier before disconnect.
    #[serde(default = "default_keep_alive_grace")]
    pub keep_alive_grace: f64,
    /// Connected QoS 1/2 inflight retry interval in milliseconds; 0 disables connected retry.
    #[serde(default = "default_retry_interval_ms")]
    pub retry_interval_ms: u64,
    /// Per-session subscription quota; 0 means unlimited.
    #[serde(default = "default_max_subscriptions")]
    pub max_subscriptions: usize,
}

fn default_retry_interval_ms() -> u64 {
    30_000
}

fn default_max_subscriptions() -> usize {
    10_000
}

// Reason: 100 caps per-session live unacked state near 100 small frames
// while absorbing a short ack stall without spilling.
fn default_qos1_inflight_window() -> usize {
    100
}

// Reason: 10x the window absorbs roughly a 1 s burst at 1k msg/s from a
// stalled acknowledger while keeping per-session tracked memory bounded
// near 1,100 messages total.
fn default_qos1_spill() -> usize {
    1000
}

// Reason: 10 covers typical small-device alias use while capping
// per-connection alias memory near 10 topic strings; 0 disables inbound
// aliases.
fn default_topic_alias_maximum() -> u16 {
    10
}

// Reason: 1 MiB matches the documented server limit and bounds one
// connection near 1 MiB of read buffer plus one frame; 268435455 is the
// wire ceiling for the range top.
fn default_max_packet_size() -> u32 {
    1_048_576
}

// Reason: one day covers durable sessions without pinning state forever;
// 0 stays an explicit unlimited opt-in.
fn default_session_expiry_secs() -> u64 {
    86_400
}
// Reason: 50k queued messages bounds a detached durable session near a few
// tens of MB for small frames instead of growing without limit.
fn default_offline_queue() -> u32 {
    50_000
}
// Reason: the MQTT packet-id space caps inflight QoS 1/2 at 65535.
fn default_inflight_messages() -> u32 {
    65_535
}
// Reason: 1000 small frames absorb about a one-second burst at 1k msg/s
// while capping per-subscriber QoS 0 memory; matches the delivery-table
// default so schema and boot agree.
fn default_qos0_backlog() -> usize {
    1_000
}
// Reason: half a keep-alive interval of grace tolerates one missed ping
// without keeping dead connections for multiples.
fn default_keep_alive_grace() -> f64 {
    1.5
}

impl Default for SessionConf {
    fn default() -> Self {
        Self {
            max_session_expiry_secs: default_session_expiry_secs(),
            max_offline_queue: default_offline_queue(),
            max_inflight_messages: default_inflight_messages(),
            max_qos0_backlog: default_qos0_backlog(),
            max_qos1_inflight: default_qos1_inflight_window(),
            max_qos1_spill: default_qos1_spill(),
            topic_alias_maximum: default_topic_alias_maximum(),
            max_packet_size: default_max_packet_size(),
            keep_alive_grace: default_keep_alive_grace(),
            retry_interval_ms: default_retry_interval_ms(),
            max_subscriptions: default_max_subscriptions(),
        }
    }
}

impl SessionConf {
    /// Validates session bounds.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_u64(
            "session.max_session_expiry_secs",
            self.max_session_expiry_secs,
            0,
            4_294_967_295,
        )?;
        check_range_u64(
            "session.max_offline_queue",
            u64::from(self.max_offline_queue),
            1,
            1_000_000,
        )?;
        check_range_u64(
            "session.max_inflight_messages",
            u64::from(self.max_inflight_messages),
            1,
            65_535,
        )?;
        check_range_usize("session.max_qos0_backlog", self.max_qos0_backlog, 1, 65_535)?;
        check_range_usize(
            "session.max_qos1_inflight",
            self.max_qos1_inflight,
            1,
            65_535,
        )?;
        check_range_usize("session.max_qos1_spill", self.max_qos1_spill, 1, 65_535)?;
        check_range_u64(
            "session.topic_alias_maximum",
            u64::from(self.topic_alias_maximum),
            0,
            65_535,
        )?;
        check_range_u64(
            "session.max_packet_size",
            u64::from(self.max_packet_size),
            1,
            268_435_455,
        )?;
        if !(1.0..=5.0).contains(&self.keep_alive_grace) {
            return Err(invalid(
                "session.keep_alive_grace",
                &self.keep_alive_grace.to_string(),
                "must be 1.0..=5.0",
            ));
        }
        check_range_u64(
            "session.retry_interval_ms",
            self.retry_interval_ms,
            0,
            3_600_000,
        )?;
        check_range_usize(
            "session.max_subscriptions",
            self.max_subscriptions,
            0,
            65_535,
        )?;
        Ok(())
    }
}

/// Kernel logging.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoggingConf {
    /// Logging verbosity for the kernel (trace, debug, info, warn, error).
    #[serde(default = "default_log_level")]
    pub level: String,
}

// Reason: info keeps production logs readable; debug/trace are opt-in.
fn default_log_level() -> String {
    "info".to_string()
}

/// Logging levels the schema accepts.
pub const KNOWN_LOG_LEVELS: &[&str] = &["trace", "debug", "info", "warn", "error"];

impl Default for LoggingConf {
    fn default() -> Self {
        Self {
            level: default_log_level(),
        }
    }
}

impl LoggingConf {
    /// Validates the logging level enum.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !KNOWN_LOG_LEVELS.contains(&self.level.as_str()) {
            return Err(invalid(
                "logging.level",
                &self.level,
                "must be one of trace, debug, info, warn, error",
            ));
        }
        Ok(())
    }
}

/// Embedded stream-processing (rule engine) tuning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RulesEngineConf {
    /// Ingress ring buffer channel depth for stateful window worker tasks.
    #[serde(default = "default_window_channel_depth")]
    pub window_channel_depth: u32,
    /// Default memory backpressure policy when the rule buffer is full.
    #[serde(default = "default_backpressure_policy")]
    pub backpressure_policy: String,
    /// Rule ingress spill directory. Empty keeps memory-only DropOldest; set to a directory
    /// to build the rule engine with SpillToDisk backpressure (1 MiB segments, 64 MiB total).
    #[serde(default = "default_rule_spill_dir")]
    pub spill_dir: String,
}

fn default_rule_spill_dir() -> String {
    String::new()
}

// Reason: 64k events absorb windowed bursts without pre-allocating a large
// ring per rule.
fn default_window_channel_depth() -> u32 {
    65_536
}
// Reason: shedding the oldest event keeps a stateful window live under
// overload instead of stalling ingress.
fn default_backpressure_policy() -> String {
    "DropOldest".to_string()
}

/// Backpressure policies the schema accepts.
pub const KNOWN_BACKPRESSURE_POLICIES: &[&str] = &[
    "Block",
    "DropNewest",
    "DropOldest",
    "SpillToDisk",
    "RejectPublisher",
];

impl Default for RulesEngineConf {
    fn default() -> Self {
        Self {
            window_channel_depth: default_window_channel_depth(),
            backpressure_policy: default_backpressure_policy(),
            spill_dir: default_rule_spill_dir(),
        }
    }
}

impl RulesEngineConf {
    /// Validates rule-engine tuning.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_u64(
            "rules_engine.window_channel_depth",
            u64::from(self.window_channel_depth),
            1,
            1_000_000,
        )?;
        if !KNOWN_BACKPRESSURE_POLICIES.contains(&self.backpressure_policy.as_str()) {
            return Err(invalid(
                "rules_engine.backpressure_policy",
                &self.backpressure_policy,
                "must be one of Block, DropNewest, DropOldest, SpillToDisk, RejectPublisher",
            ));
        }
        Ok(())
    }
}

/// Authentication and authorisation policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthPolicyConf {
    /// Whether authentication checks apply to client connects.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Password hashing algorithm for stored credentials.
    #[serde(default = "default_password_hash")]
    pub password_hash: String,
    /// Whether anonymous connections are accepted while no users are configured.
    #[serde(default = "default_false")]
    pub allow_anonymous: bool,
    /// Superuser usernames bypassing ACL rules.
    #[serde(default = "default_superusers")]
    pub superusers: Vec<String>,
}

// Reason: bcrypt is the hardened default; SHA-256 remains accepted for migration.
fn default_password_hash() -> String {
    "bcrypt".to_string()
}
// Reason: fail closed by default; operators explicitly configure superusers.
fn default_superusers() -> Vec<String> {
    Vec::new()
}

/// Password-hash algorithms the schema accepts.
pub const KNOWN_PASSWORD_HASHES: &[&str] = &["sha256", "bcrypt"];

impl Default for AuthPolicyConf {
    fn default() -> Self {
        Self {
            enabled: true,
            password_hash: default_password_hash(),
            allow_anonymous: false,
            superusers: default_superusers(),
        }
    }
}

impl AuthPolicyConf {
    /// Validates auth policy.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !self.enabled {
            return Err(invalid(
                "auth.enabled",
                "false",
                "disabling authentication is not supported: keep auth.enabled = true and set auth.allow_anonymous = true if anonymous access is desired",
            ));
        }
        if !KNOWN_PASSWORD_HASHES.contains(&self.password_hash.as_str()) {
            return Err(invalid(
                "auth.password_hash",
                &self.password_hash,
                "must be one of sha256, bcrypt",
            ));
        }
        if self.superusers.len() > 100 {
            return Err(invalid(
                "auth.superusers",
                &format!("{} entries", self.superusers.len()),
                "must hold at most 100 entries",
            ));
        }
        for name in &self.superusers {
            if name.trim().is_empty() {
                return Err(invalid(
                    "auth.superusers",
                    name,
                    "entries must not be empty",
                ));
            }
        }
        Ok(())
    }
}

/// Multi-tenant assignment rules (MT-01).
///
/// Rules are rendered top-to-bottom at connect time; the first rule
/// whose `attribute` is `"tenant"` and whose expression renders a valid
/// non-empty id assigns that tenant. An empty registry (the default)
/// places every client in the default tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TenantsConf {
    /// Enable `<namespace>/<username>` tenant assignment on MQTT CONNECT.
    #[serde(default)]
    pub username_prefix: bool,
    /// Tenant assignment rules.
    #[serde(default)]
    pub rules: Vec<TenantRuleConf>,
}

/// One tenant assignment rule row in the configuration file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantRuleConf {
    /// Listener scope (`""` or `"*"` = all listeners).
    #[serde(default)]
    pub listener: String,
    /// Client attribute name (`"tenant"` drives assignment).
    #[serde(default = "default_tenant_attribute")]
    pub attribute: String,
    /// Expression template over the connect context.
    pub expression: String,
}

fn default_tenant_attribute() -> String {
    "tenant".to_string()
}

impl Default for TenantRuleConf {
    fn default() -> Self {
        Self {
            listener: String::new(),
            attribute: default_tenant_attribute(),
            expression: String::new(),
        }
    }
}

impl TenantsConf {
    /// Validates tenant rule bounds.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.rules.len() > broker_session::tenant::MAX_TENANT_RULES {
            return Err(ConfigError::Invalid(format!(
                "field `tenants.rules` holds {} entries, at most {} (code EXCEED_LIMIT)",
                self.rules.len(),
                broker_session::tenant::MAX_TENANT_RULES,
            )));
        }
        for (index, rule) in self.rules.iter().enumerate() {
            if rule.listener.len() > broker_session::tenant::MAX_TENANT_LISTENER_LEN {
                return Err(ConfigError::Invalid(format!(
                    "tenants.rules[{index}].listener must not exceed {} chars",
                    broker_session::tenant::MAX_TENANT_LISTENER_LEN,
                )));
            }
            if rule.attribute.is_empty() {
                return Err(ConfigError::Invalid(format!(
                    "tenants.rules[{index}].attribute must not be empty"
                )));
            }
            if rule.attribute.len() > broker_session::tenant::MAX_TENANT_ATTRIBUTE_LEN {
                return Err(ConfigError::Invalid(format!(
                    "tenants.rules[{index}].attribute must not exceed {} chars",
                    broker_session::tenant::MAX_TENANT_ATTRIBUTE_LEN,
                )));
            }
            if rule.expression.len() > broker_session::tenant::MAX_TENANT_EXPRESSION_LEN {
                return Err(ConfigError::Invalid(format!(
                    "tenants.rules[{index}].expression must not exceed {} chars",
                    broker_session::tenant::MAX_TENANT_EXPRESSION_LEN,
                )));
            }
        }
        Ok(())
    }
}

/// Distributed clustering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConf {
    /// Refused clustering switch. The broker fails boot when true.
    #[serde(default = "default_false")]
    pub enabled: bool,
    /// Cluster SWIM UDP bind address for peer discovery and membership.
    #[serde(default = "default_cluster_bind")]
    pub bind: String,
    /// Gossip membership bind address for peer discovery.
    #[serde(default = "default_gossip_bind")]
    pub gossip_bind: String,
    /// Multiplexed data plane bind address for inter-broker message routing.
    #[serde(default = "default_quic_bind")]
    pub quic_bind: String,
    /// Refused seed list. The broker fails boot when not empty.
    #[serde(default)]
    pub seed_nodes: Vec<String>,
    /// Post-quantum hybrid key exchange mode (`hybrid`, `required`, or `disabled`).
    #[serde(default)]
    pub post_quantum: PqcMode,
}

// Reason: loopback with a dedicated SWIM port keeps single-node test clusters
// off client ports while matching the `--cluster-bind` flag default.
fn default_cluster_bind() -> String {
    "127.0.0.1:19883".to_string()
}
// Reason: the conventional gossip port keeps peer discovery off client ports.
fn default_gossip_bind() -> String {
    "0.0.0.0:7946".to_string()
}
// Reason: separates the inter-broker data plane from client listeners.
fn default_quic_bind() -> String {
    "0.0.0.0:9092".to_string()
}

impl Default for ClusterConf {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_cluster_bind(),
            gossip_bind: default_gossip_bind(),
            quic_bind: default_quic_bind(),
            seed_nodes: Vec::new(),
            post_quantum: PqcMode::default(),
        }
    }
}

impl ClusterConf {
    /// Validates the cluster entry.
    pub fn validate(&self) -> Result<(), ConfigError> {
        // Clustering stays out of the MVP. The broker refuses its entry.
        // Reason: the cluster path cannot keep tenants apart.
        if self.enabled {
            return Err(invalid(
                "cluster.enabled",
                "true",
                "clustering is not in the MVP: remove the entry and run single-node",
            ));
        }
        if !self.seed_nodes.is_empty() {
            return Err(invalid(
                "cluster.seed_nodes",
                &format!("{} entries", self.seed_nodes.len()),
                "clustering is not in the MVP: remove the entry and run single-node",
            ));
        }
        if self.bind != default_cluster_bind() {
            return Err(invalid(
                "cluster.bind",
                &self.bind,
                "clustering is not in the MVP: remove cluster.bind and run single-node",
            ));
        }
        if self.gossip_bind != default_gossip_bind() {
            return Err(invalid(
                "cluster.gossip_bind",
                &self.gossip_bind,
                "clustering is not in the MVP: remove cluster.gossip_bind and run single-node",
            ));
        }
        if self.quic_bind != default_quic_bind() {
            return Err(invalid(
                "cluster.quic_bind",
                &self.quic_bind,
                "clustering is not in the MVP: remove cluster.quic_bind and run single-node",
            ));
        }
        check_bind("cluster.bind", &self.bind, false, false)?;
        check_bind("cluster.gossip_bind", &self.gossip_bind, false, false)?;
        check_bind("cluster.quic_bind", &self.quic_bind, false, false)?;
        Ok(())
    }
}

/// Commercial licence handling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LicenceConf {
    /// Path to the enterprise cryptographic license key file.
    #[serde(default = "default_license_file")]
    pub license_file: String,
    /// Enterprise commercial license key for multi-node clustering.
    #[serde(default)]
    pub license_key: String,
    /// Trusted licence-signing keys: a JSON file or directory of JSON files.
    #[serde(default)]
    pub trusted_keys_path: String,
    /// Write the installation licence request to this path and exit.
    #[serde(default)]
    pub request_out: String,
    /// Install the licence token read from this path and exit.
    #[serde(default)]
    pub install_file: String,
    /// Days before expiry that the approaching-expiry alarm and log warning start.
    #[serde(default = "default_expiry_warn_days")]
    pub expiry_warn_days: u64,
}

// Reason: single well-known path for operator tooling; empty means none.
fn default_license_file() -> String {
    "/etc/indramqtt/license.key".to_string()
}
// Reason: 30 days gives operators time to renew before grace runs out.
fn default_expiry_warn_days() -> u64 {
    30
}

impl Default for LicenceConf {
    fn default() -> Self {
        Self {
            license_file: default_license_file(),
            license_key: String::new(),
            trusted_keys_path: String::new(),
            request_out: String::new(),
            install_file: String::new(),
            expiry_warn_days: default_expiry_warn_days(),
        }
    }
}

impl LicenceConf {
    /// Validates licence settings.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_u64("licence.expiry_warn_days", self.expiry_warn_days, 0, 365)?;
        Ok(())
    }
}

/// Protocol gateway settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct GatewayConf {
    /// CoAP gateway UDP listen address. Empty disables the gateway.
    #[serde(default)]
    pub coap_bind: String,
    /// Allow the CoAP gateway to bind a non-loopback address. CoAP runs
    /// over plain UDP, so login passwords and session tokens are readable
    /// on the network: off keeps the gateway on loopback (PR #124 review,
    /// finding 4). Set it only on a trusted network.
    #[serde(default)]
    pub coap_allow_insecure_network: bool,
}

impl GatewayConf {
    /// Validates gateway settings.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_bind("gateway.coap_bind", &self.coap_bind, true, true)?;
        Ok(())
    }
}

/// Durable persistence settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PersistenceConf {
    /// Durable stream journal directory. Empty disables journaling.
    #[serde(default)]
    pub stream_dir: String,
}

impl PersistenceConf {
    /// Validates persistence settings (any path; empty disables).
    pub fn validate(&self) -> Result<(), ConfigError> {
        Ok(())
    }
}

/// LDAP directory authentication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LdapConf {
    /// Directory server URL for LDAP authentication. Empty disables LDAP.
    #[serde(default)]
    pub server_url: String,
    /// Base DN under which directory users are searched.
    #[serde(default)]
    pub base_dn: String,
    /// Service account DN used for the initial bind plus search.
    #[serde(default)]
    pub bind_dn: String,
    /// Service account password for the initial bind.
    #[serde(default)]
    pub bind_password: String,
    /// User search filter with a {username} placeholder, escaped per RFC 4515.
    #[serde(default = "default_ldap_user_filter")]
    pub user_filter: String,
    /// User-entry attribute listing directory groups.
    #[serde(default = "default_ldap_group_attribute")]
    pub group_attribute: String,
    /// Required group DN: the entry must list this DN to connect.
    #[serde(default)]
    pub required_group: String,
    /// Path to a PEM CA certificate for private directories.
    #[serde(default)]
    pub ca_cert_path: String,
    /// Bound on concurrent directory authentications.
    #[serde(default = "default_ldap_pool_size")]
    pub pool_size: usize,
    /// Timeout covering TCP connect plus TLS handshake.
    #[serde(default = "default_ldap_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Timeout covering each directory bind/search round-trip.
    #[serde(default = "default_ldap_read_timeout_ms")]
    pub read_timeout_ms: u64,
}

// Reason: matches the directory default the kernel authenticator uses.
fn default_ldap_user_filter() -> String {
    "(uid={username})".to_string()
}
// Reason: the standard directory attribute for group membership.
fn default_ldap_group_attribute() -> String {
    "memberOf".to_string()
}
// Reason: 8 concurrent directory binds absorb CONNECT bursts without
// overwhelming the directory.
fn default_ldap_pool_size() -> usize {
    8
}
// Reason: 5 s tolerates a slow directory while keeping the accept path bounded.
fn default_ldap_connect_timeout_ms() -> u64 {
    5_000
}
// Reason: 5 s per bind/search round-trip matches the connect timeout.
fn default_ldap_read_timeout_ms() -> u64 {
    5_000
}

impl Default for LdapConf {
    fn default() -> Self {
        Self {
            server_url: String::new(),
            base_dn: String::new(),
            bind_dn: String::new(),
            bind_password: String::new(),
            user_filter: default_ldap_user_filter(),
            group_attribute: default_ldap_group_attribute(),
            required_group: String::new(),
            ca_cert_path: String::new(),
            pool_size: default_ldap_pool_size(),
            connect_timeout_ms: default_ldap_connect_timeout_ms(),
            read_timeout_ms: default_ldap_read_timeout_ms(),
        }
    }
}

impl LdapConf {
    /// Whether directory authentication is configured.
    #[must_use]
    pub fn enabled(&self) -> bool {
        !self.server_url.trim().is_empty()
    }

    /// Validates LDAP settings. Fail closed: a half-configured directory
    /// is a startup error, never a silent fallback.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !self.enabled() {
            check_range_usize("ldap.pool_size", self.pool_size, 1, 32)?;
            check_range_u64(
                "ldap.connect_timeout_ms",
                self.connect_timeout_ms,
                100,
                60_000,
            )?;
            check_range_u64("ldap.read_timeout_ms", self.read_timeout_ms, 100, 60_000)?;
            return Ok(());
        }
        if !(self.server_url.starts_with("ldap://") || self.server_url.starts_with("ldaps://")) {
            return Err(invalid(
                "ldap.server_url",
                &self.server_url,
                "must start with ldap:// or ldaps://",
            ));
        }
        if self.base_dn.trim().is_empty() {
            return Err(invalid(
                "ldap.base_dn",
                &self.base_dn,
                "is required when LDAP is enabled",
            ));
        }
        if !self.user_filter.contains("{username}") {
            return Err(invalid(
                "ldap.user_filter",
                &self.user_filter,
                "must contain {username}",
            ));
        }
        if self.group_attribute.trim().is_empty() {
            return Err(invalid(
                "ldap.group_attribute",
                &self.group_attribute,
                "must not be empty when LDAP is enabled",
            ));
        }
        check_range_usize("ldap.pool_size", self.pool_size, 1, 32)?;
        check_range_u64(
            "ldap.connect_timeout_ms",
            self.connect_timeout_ms,
            100,
            60_000,
        )?;
        check_range_u64("ldap.read_timeout_ms", self.read_timeout_ms, 100, 60_000)?;
        Ok(())
    }
}

/// Kerberos authentication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KerberosConf {
    /// Keytab file for Kerberos authentication. Empty disables Kerberos.
    #[serde(default)]
    pub keytab_path: String,
    /// Service principal name held in the keytab.
    #[serde(default)]
    pub service_principal: String,
    /// Expected service realm. Empty disables the realm check on the service name.
    #[serde(default)]
    pub realm: String,
    /// Trusted client realms. Empty allows any realm that verifies.
    #[serde(default)]
    pub allowed_realms: Vec<String>,
    /// Clock-skew allowance in seconds for ticket validity and authenticator timestamps.
    #[serde(default = "default_kerberos_clock_skew_secs")]
    pub clock_skew_secs: u64,
    /// Comma-separated principal=role mappings for verified client principals.
    #[serde(default)]
    pub role_map: String,
    /// Replay-cache bound for Kerberos authenticators.
    #[serde(default = "default_kerberos_replay_max")]
    pub replay_max_entries: usize,
}

// Reason: 5 minutes matches the conventional ticket-skew allowance.
fn default_kerberos_clock_skew_secs() -> u64 {
    300
}
// Reason: 1024 entries bounds CONNECT-only memory under 128 KiB (each
// entry is under 128 bytes).
fn default_kerberos_replay_max() -> usize {
    1_024
}

impl Default for KerberosConf {
    fn default() -> Self {
        Self {
            keytab_path: String::new(),
            service_principal: String::new(),
            realm: String::new(),
            allowed_realms: Vec::new(),
            clock_skew_secs: default_kerberos_clock_skew_secs(),
            role_map: String::new(),
            replay_max_entries: default_kerberos_replay_max(),
        }
    }
}

impl KerberosConf {
    /// Whether Kerberos authentication is configured.
    #[must_use]
    pub fn enabled(&self) -> bool {
        !self.keytab_path.trim().is_empty()
    }

    /// Validates Kerberos settings. Fail closed: a keytab without a
    /// service principal is a startup error, never a silent bypass.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_u64("kerberos.clock_skew_secs", self.clock_skew_secs, 1, 3_600)?;
        check_range_usize(
            "kerberos.replay_max_entries",
            self.replay_max_entries,
            16,
            8_192,
        )?;
        if self.allowed_realms.len() > 32 {
            return Err(invalid(
                "kerberos.allowed_realms",
                &format!("{} entries", self.allowed_realms.len()),
                "must hold at most 32 entries",
            ));
        }
        if self.enabled() && self.service_principal.trim().is_empty() {
            return Err(invalid(
                "kerberos.service_principal",
                &self.service_principal,
                "is required when a keytab is configured",
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Top-level file configuration
// ---------------------------------------------------------------------------

/// The full static file configuration: every startup/file setting in one
/// validated document.
///
/// TOML layout mirrors the shipped template: `[node]`, `[listeners.*]`,
/// `[quotas]`, `[session]`, `[logging]`, `[rules_engine]` (with `[rules]`
/// accepted as an alias for files written before the rename),
/// `[auth]`, `[cluster]`, `[licence]`, `[gateway]`, `[persistence]`,
/// `[ldap]` and `[kerberos]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct BrokerConfig {
    /// Node identity and kernel paths.
    #[serde(default)]
    pub node: NodeConf,
    /// Network listeners.
    #[serde(default)]
    pub listeners: ListenersConf,
    /// Quotas and rate limiting.
    #[serde(default)]
    pub quotas: QuotasConf,
    /// Session and protocol invariants.
    #[serde(default)]
    pub session: SessionConf,
    /// Kernel logging.
    #[serde(default)]
    pub logging: LoggingConf,
    /// Rule-engine tuning.
    #[serde(default, alias = "rules")]
    pub rules_engine: RulesEngineConf,
    /// Auth policy.
    #[serde(default)]
    pub auth: AuthPolicyConf,
    /// Tenant assignment rules.
    #[serde(default)]
    pub tenants: TenantsConf,
    /// Clustering.
    #[serde(default)]
    pub cluster: ClusterConf,
    /// Licence handling.
    #[serde(default)]
    pub licence: LicenceConf,
    /// Protocol gateways.
    #[serde(default)]
    pub gateway: GatewayConf,
    /// Durable persistence.
    #[serde(default)]
    pub persistence: PersistenceConf,
    /// LDAP directory authentication.
    #[serde(default)]
    pub ldap: LdapConf,
    /// Kerberos authentication.
    #[serde(default)]
    pub kerberos: KerberosConf,
    /// Delayed-publish scheduler bounds.
    #[serde(default)]
    pub delayed: DelayedConf,
    /// JWT verification against JWKS.
    #[serde(default)]
    pub jwks: JwksConf,
    /// Database-backed authentication.
    #[serde(default)]
    pub dbauth: DbAuthConf,
    /// HTTP webhook verdict service.
    #[serde(default)]
    pub webhook: WebhookConf,
    /// Observability sampling.
    #[serde(default)]
    pub observability: ObservabilityConf,
    /// MCP endpoint switch: `mcp.enabled` serves `POST /mcp`,
    /// `mcp.read_only` refuses mutating tool calls.
    #[serde(default)]
    pub mcp: McpConf,
    /// Metrics exporter file settings (AP-09). Only scalar settings
    /// have a file home; push headers and the namespaced limiter stay
    /// managed through the management API.
    #[serde(default)]
    pub prometheus: PrometheusConf,
    /// Authorization source registry from the file layer. When a layer
    /// sets it, boot persists the list before the registry replay; an
    /// absent key keeps the stored order.
    #[serde(default)]
    pub authz_sources: AuthzSourcesConf,
}

/// Delayed-publish scheduler bounds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DelayedConf {
    /// Upper bound for delayed deferrals in seconds. Default one day (86400).
    #[serde(default = "default_delayed_max_secs")]
    pub max_secs: u64,
}

// Reason: one day covers device schedules without pinning a wheel slot and
// a file row indefinitely; matches the per-message sleep ceiling it replaced.
fn default_delayed_max_secs() -> u64 {
    86400
}

impl Default for DelayedConf {
    fn default() -> Self {
        Self {
            max_secs: default_delayed_max_secs(),
        }
    }
}

impl DelayedConf {
    /// Validates the delayed scheduler bound.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_u64("delayed.max_secs", self.max_secs, 1, 86_400)?;
        Ok(())
    }
}

/// JWT verification against JWKS.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JwksConf {
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub issuer: String,
    #[serde(default)]
    pub audience: String,
    #[serde(default = "default_jwks_refresh_period")]
    pub refresh_period_secs: u64,
    #[serde(default = "default_jwks_fetch_timeout")]
    pub fetch_timeout_ms: u64,
    #[serde(default = "default_jwks_refresh_timeout")]
    pub refresh_timeout_ms: u64,
    #[serde(default = "default_jwks_cache_max")]
    pub cache_max_keys: usize,
    #[serde(default = "default_jwks_cache_ttl")]
    pub cache_ttl_secs: u64,
    #[serde(default = "default_jwks_clock_skew")]
    pub clock_skew_secs: u64,
    #[serde(default)]
    pub ca_cert: String,
}

// Reason: five minutes bounds key staleness while the unknown-kid trigger
// covers fast rotation.
fn default_jwks_refresh_period() -> u64 {
    300
}
// Reason: 5 s tolerates a slow endpoint while keeping a stalled accept bounded.
fn default_jwks_fetch_timeout() -> u64 {
    5000
}
// Reason: 5 s covers one fetch plus the singleflight cache-poll window.
fn default_jwks_refresh_timeout() -> u64 {
    5000
}
// Reason: JWKS documents carry a handful of rotation keys, so 32 entries of
// about 2 KiB cap CONNECT-only key memory near 64 KiB.
fn default_jwks_cache_max() -> usize {
    32
}
// Reason: equals the refresh period so the background task keeps entries fresh.
fn default_jwks_cache_ttl() -> u64 {
    300
}
// Reason: a minute of issuer/broker drift tolerance without accepting clearly
// expired tokens.
fn default_jwks_clock_skew() -> u64 {
    60
}

impl Default for JwksConf {
    fn default() -> Self {
        Self {
            url: String::new(),
            issuer: String::new(),
            audience: String::new(),
            refresh_period_secs: default_jwks_refresh_period(),
            fetch_timeout_ms: default_jwks_fetch_timeout(),
            refresh_timeout_ms: default_jwks_refresh_timeout(),
            cache_max_keys: default_jwks_cache_max(),
            cache_ttl_secs: default_jwks_cache_ttl(),
            clock_skew_secs: default_jwks_clock_skew(),
            ca_cert: String::new(),
        }
    }
}

impl JwksConf {
    /// Whether JWT authentication is configured.
    #[must_use]
    pub fn enabled(&self) -> bool {
        !self.url.trim().is_empty()
    }

    /// Validates JWKS settings. Fail closed: a non-https endpoint is a
    /// startup error, never a silent bypass.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.enabled() && !self.url.starts_with("https://") {
            return Err(invalid("jwks.url", &self.url, "must start with https://"));
        }
        check_range_u64(
            "jwks.refresh_period_secs",
            self.refresh_period_secs,
            1,
            86_400,
        )?;
        check_range_u64("jwks.fetch_timeout_ms", self.fetch_timeout_ms, 100, 60_000)?;
        check_range_u64(
            "jwks.refresh_timeout_ms",
            self.refresh_timeout_ms,
            100,
            60_000,
        )?;
        check_range_usize("jwks.cache_max_keys", self.cache_max_keys, 1, 256)?;
        check_range_u64("jwks.cache_ttl_secs", self.cache_ttl_secs, 1, 86_400)?;
        check_range_u64("jwks.clock_skew_secs", self.clock_skew_secs, 0, 3_600)?;
        Ok(())
    }
}

/// Database-backed authentication.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DbAuthConf {
    #[serde(default)]
    pub postgres_url: String,
    #[serde(default)]
    pub mysql_url: String,
    #[serde(default)]
    pub redis_url: String,
    #[serde(default)]
    pub mongodb_url: String,
    #[serde(default = "default_dbauth_pool")]
    pub pool_size: usize,
    #[serde(default = "default_dbauth_connect_timeout")]
    pub connect_timeout_ms: u64,
    #[serde(default = "default_dbauth_read_timeout")]
    pub read_timeout_ms: u64,
    #[serde(default = "default_dbauth_cache_size")]
    pub cache_size: usize,
    #[serde(default = "default_dbauth_cache_ttl")]
    pub cache_ttl_secs: u64,
    /// Password hashing algorithm for database authentication.
    #[serde(default = "default_dbauth_password_hash")]
    pub password_hash: String,
}

fn default_dbauth_pool() -> usize {
    8
}
// Reason: 3 s covers TCP connect plus container-start jitter while failing
// closed fast enough to not stall accepts.
fn default_dbauth_connect_timeout() -> u64 {
    3000
}
// Reason: 3 s covers one lookup round-trip.
fn default_dbauth_read_timeout() -> u64 {
    3000
}
// Reason: 1024 verdicts per source and kind stay under one megabyte total.
fn default_dbauth_cache_size() -> usize {
    1024
}
// Reason: one minute bounds a stale ACL after a change.
fn default_dbauth_cache_ttl() -> u64 {
    60
}
// Reason: bcrypt is the hardened default; SHA-256 remains accepted for legacy tables.
fn default_dbauth_password_hash() -> String {
    "bcrypt".to_string()
}

impl Default for DbAuthConf {
    fn default() -> Self {
        Self {
            postgres_url: String::new(),
            mysql_url: String::new(),
            redis_url: String::new(),
            mongodb_url: String::new(),
            pool_size: default_dbauth_pool(),
            connect_timeout_ms: default_dbauth_connect_timeout(),
            read_timeout_ms: default_dbauth_read_timeout(),
            cache_size: default_dbauth_cache_size(),
            cache_ttl_secs: default_dbauth_cache_ttl(),
            password_hash: default_dbauth_password_hash(),
        }
    }
}

impl DbAuthConf {
    /// Validates database authentication settings.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_usize("dbauth.pool_size", self.pool_size, 1, 32)?;
        check_range_u64(
            "dbauth.connect_timeout_ms",
            self.connect_timeout_ms,
            100,
            60_000,
        )?;
        check_range_u64("dbauth.read_timeout_ms", self.read_timeout_ms, 100, 60_000)?;
        check_range_usize("dbauth.cache_size", self.cache_size, 0, 65_535)?;
        check_range_u64("dbauth.cache_ttl_secs", self.cache_ttl_secs, 0, 3_600)?;
        if !KNOWN_PASSWORD_HASHES.contains(&self.password_hash.as_str()) {
            return Err(invalid(
                "dbauth.password_hash",
                &self.password_hash,
                "must be one of sha256, bcrypt",
            ));
        }
        Ok(())
    }
}

/// HTTP webhook verdict service.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WebhookConf {
    #[serde(default)]
    pub url: String,
    #[serde(default = "default_webhook_pool")]
    pub pool_size: usize,
    #[serde(default = "default_webhook_timeout")]
    pub timeout_ms: u64,
    #[serde(default = "default_webhook_threshold")]
    pub breaker_threshold: u32,
    #[serde(default = "default_webhook_reset")]
    pub breaker_reset_ms: u64,
    #[serde(default = "default_webhook_cache_size")]
    pub cache_size: usize,
    #[serde(default = "default_webhook_cache_ttl")]
    pub cache_ttl_secs: u64,
}

fn default_webhook_pool() -> usize {
    8
}
// Reason: 2 s bounds the worst case a CONNECT or publish waits while
// tolerating a loaded loopback verdict service.
fn default_webhook_timeout() -> u64 {
    2000
}
// Reason: 5 tolerates one transient while tripping fast under a real outage.
fn default_webhook_threshold() -> u32 {
    5
}
// Reason: 30 s gives a dead endpoint time to recover without hammering it.
fn default_webhook_reset() -> u64 {
    30000
}
// Reason: 1024 small entries hold under 256 KiB.
fn default_webhook_cache_size() -> usize {
    1024
}
// Reason: one minute removes per-packet HTTP cost for steady publishers
// while capping the stale-verdict window.
fn default_webhook_cache_ttl() -> u64 {
    60
}

impl Default for WebhookConf {
    fn default() -> Self {
        Self {
            url: String::new(),
            pool_size: default_webhook_pool(),
            timeout_ms: default_webhook_timeout(),
            breaker_threshold: default_webhook_threshold(),
            breaker_reset_ms: default_webhook_reset(),
            cache_size: default_webhook_cache_size(),
            cache_ttl_secs: default_webhook_cache_ttl(),
        }
    }
}

impl WebhookConf {
    /// Validates webhook settings.
    pub fn validate(&self) -> Result<(), ConfigError> {
        check_range_usize("webhook.pool_size", self.pool_size, 1, 32)?;
        check_range_u64("webhook.timeout_ms", self.timeout_ms, 100, 60_000)?;
        check_range_u64(
            "webhook.breaker_threshold",
            u64::from(self.breaker_threshold),
            1,
            100,
        )?;
        check_range_u64(
            "webhook.breaker_reset_ms",
            self.breaker_reset_ms,
            1_000,
            600_000,
        )?;
        check_range_usize("webhook.cache_size", self.cache_size, 0, 65_535)?;
        check_range_u64("webhook.cache_ttl_secs", self.cache_ttl_secs, 0, 3_600)?;
        Ok(())
    }
}

/// Observability sampling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservabilityConf {
    #[serde(default = "default_monitor_sample")]
    pub monitor_sample_secs: u64,
}

fn default_monitor_sample() -> u64 {
    10
}

impl Default for ObservabilityConf {
    fn default() -> Self {
        Self {
            monitor_sample_secs: default_monitor_sample(),
        }
    }
}

impl ObservabilityConf {
    /// Validates observability sampling settings (`monitor_sample_secs` in `0..=3600`).
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.monitor_sample_secs > 3600 {
            return Err(invalid(
                "observability.monitor_sample_secs",
                &self.monitor_sample_secs.to_string(),
                "must be at most 3600",
            ));
        }
        Ok(())
    }
}

/// MCP endpoint switch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpConf {
    /// Whether the MCP endpoint on the management listener serves tool calls.
    #[serde(default = "default_mcp_enabled")]
    pub enabled: bool,
    /// Whether the MCP endpoint refuses mutating tool calls; only read-only tools stay available.
    #[serde(default = "default_mcp_read_only")]
    pub read_only: bool,
}

// Reason: the endpoint stays on unless the operator turns it off, so automation works without setup.
fn default_mcp_enabled() -> bool {
    true
}

// Reason: writes stay allowed unless the operator restricts the endpoint; read-only mode keeps every GET tool working.
fn default_mcp_read_only() -> bool {
    false
}

impl Default for McpConf {
    fn default() -> Self {
        Self {
            enabled: default_mcp_enabled(),
            read_only: default_mcp_read_only(),
        }
    }
}

impl McpConf {
    /// Validates the MCP switch. Both flags accept only booleans, so a bool needs no range check.
    pub fn validate(&self) -> Result<(), ConfigError> {
        Ok(())
    }
}

impl BrokerConfig {
    /// Validates every section. Empty defaults are valid.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.node.validate()?;
        self.listeners.validate()?;
        self.quotas.validate()?;
        self.session.validate()?;
        self.logging.validate()?;
        self.rules_engine.validate()?;
        self.auth.validate()?;
        self.tenants.validate()?;
        self.cluster.validate()?;
        self.licence.validate()?;
        self.gateway.validate()?;
        self.persistence.validate()?;
        self.ldap.validate()?;
        self.kerberos.validate()?;
        self.delayed.validate()?;
        self.jwks.validate()?;
        self.dbauth.validate()?;
        self.webhook.validate()?;
        self.mcp.validate()?;
        self.observability.validate()?;
        self.prometheus.validate()?;
        self.authz_sources.validate()?;
        Ok(())
    }

    /// Parses a TOML document and validates it. Wrong types fail here with
    /// the setting path; out-of-range values fail in [`validate`](Self::validate).
    pub fn parse_toml(text: &str) -> Result<Self, ConfigError> {
        let table: toml::Table = toml::from_str(text)
            .map_err(|err| ConfigError::Invalid(format!("config value is invalid: {err}")))?;
        check_toml_types(&table)?;
        let parsed: Self = toml::Value::Table(table)
            .try_into()
            .map_err(|err| ConfigError::Invalid(format!("config value is invalid: {err}")))?;
        parsed.validate()?;
        Ok(parsed)
    }

    /// Serialises this configuration to TOML.
    pub fn to_toml(&self) -> Result<String, ConfigError> {
        toml::to_string(self)
            .map_err(|err| ConfigError::Invalid(format!("config serialisation failed: {err}")))
    }
}

// ---------------------------------------------------------------------------
// Derived artefacts: JSON Schema and settings reference
// ---------------------------------------------------------------------------

/// Builds the generated JSON Schema (draft 2020-12) for [`BrokerConfig`].
///
/// The schema is data, not hand-written documentation: every property's
/// type, default, valid range and description comes from the section
/// structs above, so the checked-in `schemas/config-schema.json` file can
/// never drift from the code that validates at startup.
#[must_use]
pub fn json_schema() -> serde_json::Value {
    use serde_json::json;
    let mut properties = serde_json::Map::new();
    for (section, fields) in schema_sections() {
        let mut section_props = serde_json::Map::new();
        for field in fields {
            if let Some((group, leaf)) = field.name.split_once('.') {
                // Dotted listener names (e.g. `tcp.bind`) serialise as nested
                // objects (`listeners.tcp.bind`), never as flat `tcp.bind`
                // keys, so the schema nests them to match `BrokerConfig`.
                let group_value = section_props.entry(group.to_string()).or_insert_with(|| {
                    json!({
                        "type": "object",
                        "properties": {},
                    })
                });
                if let Some(group_obj) = group_value.as_object_mut() {
                    if let Some(props) = group_obj.get_mut("properties") {
                        if let Some(props_map) = props.as_object_mut() {
                            props_map.insert(leaf.to_string(), field.json());
                        }
                    }
                }
            } else {
                section_props.insert(field.name.to_string(), field.json());
            }
        }
        properties.insert(
            section.to_string(),
            json!({
                "type": "object",
                "properties": section_props,
            }),
        );
    }
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://indramqtt.com/schemas/config-schema.json",
        "title": "IndraMQTT broker configuration",
        "description": "Typed schema for the IndraMQTT broker file configuration. Generated from the single source of truth in broker-config; do not edit by hand.",
        "type": "object",
        "properties": properties,
    })
}

struct SchemaField {
    name: &'static str,
    field_type: &'static str,
    default: serde_json::Value,
    description: &'static str,
    extra: serde_json::Value,
}

impl SchemaField {
    fn json(&self) -> serde_json::Value {
        let mut obj = serde_json::Map::new();
        obj.insert(
            "type".to_string(),
            serde_json::Value::String(self.field_type.to_string()),
        );
        obj.insert("default".to_string(), self.default.clone());
        obj.insert(
            "description".to_string(),
            serde_json::Value::String(self.description.to_string()),
        );
        if let serde_json::Value::Object(extra) = &self.extra {
            for (key, value) in extra {
                obj.insert(key.clone(), value.clone());
            }
        }
        serde_json::Value::Object(obj)
    }
}

fn str_field(name: &'static str, default: &str, doc: &'static str) -> SchemaField {
    SchemaField {
        name,
        field_type: "string",
        default: serde_json::Value::String(default.to_string()),
        description: doc,
        extra: serde_json::Value::Object(serde_json::Map::new()),
    }
}

fn bool_field(name: &'static str, default: bool, doc: &'static str) -> SchemaField {
    SchemaField {
        name,
        field_type: "boolean",
        default: serde_json::Value::Bool(default),
        description: doc,
        extra: serde_json::Value::Object(serde_json::Map::new()),
    }
}

fn int_field(
    name: &'static str,
    default: u64,
    min: u64,
    max: u64,
    doc: &'static str,
) -> SchemaField {
    SchemaField {
        name,
        field_type: "integer",
        default: serde_json::Value::Number(serde_json::Number::from(default)),
        description: doc,
        extra: serde_json::json!({"minimum": min, "maximum": max}),
    }
}

fn num_field(
    name: &'static str,
    default: f64,
    min: f64,
    max: f64,
    doc: &'static str,
) -> SchemaField {
    SchemaField {
        name,
        field_type: "number",
        default: serde_json::Number::from_f64(default)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        description: doc,
        extra: serde_json::json!({"minimum": min, "maximum": max}),
    }
}

fn enum_field(
    name: &'static str,
    default: &str,
    options: &[&str],
    doc: &'static str,
) -> SchemaField {
    SchemaField {
        name,
        field_type: "string",
        default: serde_json::Value::String(default.to_string()),
        description: doc,
        extra: serde_json::json!({"enum": options}),
    }
}

fn list_field(name: &'static str, doc: &'static str) -> SchemaField {
    SchemaField {
        name,
        field_type: "array",
        default: serde_json::Value::Array(Vec::new()),
        description: doc,
        extra: serde_json::json!({"items": {"type": "string"}}),
    }
}

fn str_list_field(name: &'static str, default: &[&str], doc: &'static str) -> SchemaField {
    SchemaField {
        name,
        field_type: "array",
        default: serde_json::json!(default),
        description: doc,
        extra: serde_json::json!({"items": {"type": "string"}}),
    }
}

fn superusers_field() -> SchemaField {
    SchemaField {
        name: "superusers",
        field_type: "array",
        default: serde_json::json!([]),
        description: "Superuser usernames bypassing ACL rules.",
        extra: serde_json::json!({"items": {"type": "string"}}),
    }
}

/// Section names with their fields, used by both derived artefacts so the
/// JSON Schema and the reference table can never disagree on coverage.
fn schema_sections() -> Vec<(&'static str, Vec<SchemaField>)> {
    vec![
        (
            "node",
            vec![
                str_field(
                    "id",
                    "indra-node-1",
                    "Unique identifier for this broker node within the cluster.",
                ),
                str_field(
                    "data_dir",
                    "./data",
                    "Directory holding kernel persistent state (state.toml). Created on boot when missing.",
                ),
                str_field(
                    "brokerlink_bind",
                    "127.0.0.1:18883",
                    "Deprecated. Ignored. The kernel serves clients directly.",
                ),
            ],
        ),
        (
            "listeners",
            vec![
                bool_field(
                    "tcp.enabled",
                    true,
                    "Whether the plaintext MQTT listener accepts connections.",
                ),
                str_field(
                    "tcp.bind",
                    "0.0.0.0:1883",
                    "Bind address for the plaintext MQTT listener. Port 0 lets the operating system select a free port, logged at startup.",
                ),
                int_field(
                    "tcp.max_connections",
                    1_000_000,
                    1,
                    10_000_000,
                    "Maximum concurrent connections on the plaintext MQTT listener.",
                ),
                int_field(
                    "tcp.backlog",
                    1024,
                    1,
                    65_536,
                    "Listener accept backlog for the plaintext MQTT listener.",
                ),
                bool_field("tcp.native", false, "Deprecated. Ignored. The kernel always serves this listener."),
                bool_field(
                    "tls.enabled",
                    false,
                    "Whether the secure TLS MQTT listener accepts connections.",
                ),
                str_field(
                    "tls.bind",
                    "0.0.0.0:8883",
                    "Bind address for the secure TLS MQTT listener. Port 0 lets the operating system select a free port, logged at startup.",
                ),
                str_field(
                    "tls.cert_file",
                    "",
                    "Path to the PEM server certificate for the TLS listener.",
                ),
                str_field(
                    "tls.key_file",
                    "",
                    "Path to the PEM private key for the TLS listener.",
                ),
                bool_field("tls.native", false, "Deprecated. Ignored. The kernel always serves this listener."),
                bool_field(
                    "tls.psk_enabled",
                    false,
                    "Whether the kernel TLS listener accepts pre-shared-key handshakes. Off keeps certificate handshakes unchanged. On serves PSK suites from the identity store with no certificate.",
                ),
                str_field(
                    "tls.psk_keys_file",
                    "",
                    "Path to the PSK identity file of the kernel TLS listener. Use it only when PSK is on. Empty keeps the store empty, so every handshake fails closed.",
                ),
                bool_field(
                    "tls.verify_client_cert",
                    false,
                    "Whether the TLS listener requests and verifies a client certificate.",
                ),
                enum_field(
                    "tls.verify",
                    "verify_none",
                    &["verify_none", "verify_peer"],
                    "Client certificate chain check mode of the TLS listener.",
                ),
                str_field(
                    "tls.cacertfile",
                    "",
                    "CA file for client certificate checks of the TLS listener.",
                ),
                bool_field(
                    "tls.fail_if_no_peer_cert",
                    false,
                    "Whether the TLS listener refuses a handshake without a certificate.",
                ),
                enum_field(
                    "tls.peer_cert_as_username",
                    "disabled",
                    &["disabled", "cn", "dn"],
                    "Source for the bind username from the client certificate.",
                ),
                enum_field(
                    "tls.peer_cert_as_clientid",
                    "disabled",
                    &["disabled", "cn", "dn"],
                    "Source for the bind client identifier from the client certificate.",
                ),
                enum_field(
                    "tls.post_quantum",
                    "hybrid",
                    &["hybrid", "required", "disabled"],
                    "Post-quantum hybrid key exchange mode for TLS 1.3 handshakes.",
                ),
                bool_field(
                    "ws.enabled",
                    true,
                    "Whether the MQTT-over-WebSocket listener accepts connections.",
                ),
                str_field(
                    "ws.bind",
                    "0.0.0.0:8083",
                    "Bind address for the MQTT-over-WebSocket listener. Port 0 lets the operating system select a free port, logged at startup.",
                ),
                str_field(
                    "ws.path",
                    "/mqtt",
                    "HTTP path serving MQTT-over-WebSocket traffic.",
                ),
                bool_field("ws.native", false, "Deprecated. Ignored. The kernel always serves this listener."),
                bool_field(
                    "ws.check_origin_enable",
                    false,
                    "Whether the WebSocket listener validates the HTTP Origin header.",
                ),
                bool_field(
                    "ws.allow_origin_absence",
                    true,
                    "Whether WebSocket upgrade requests without an Origin header are accepted.",
                ),
                str_field(
                    "ws.check_origins",
                    "http://localhost:18083, http://127.0.0.1:18083",
                    "Comma-separated list of allowed Origin values for WebSocket upgrades.",
                ),
                str_field(
                    "ws.proxy_address_header",
                    "",
                    "HTTP header used to resolve the client IP behind trusted proxies.",
                ),
                str_list_field(
                    "ws.proxy_address_allow",
                    &[],
                    "Trusted proxy IP addresses or CIDR ranges for forwarded client IP headers. Empty: no peer is trusted and the header is ignored.",
                ),
                int_field(
                    "ws.max_frame_size",
                    0,
                    0,
                    MAX_WS_FRAME_SIZE as u64,
                    "Maximum WebSocket frame and message size in bytes; 0 derives 2 * (session.max_packet_size + 5).",
                ),
                bool_field(
                    "wss.enabled",
                    false,
                    "Whether the secure WebSocket listener accepts connections.",
                ),
                str_field(
                    "wss.bind",
                    "0.0.0.0:8084",
                    "Bind address for the secure WebSocket listener. Port 0 lets the operating system select a free port, logged at startup.",
                ),
                str_field(
                    "wss.path",
                    "/mqtt",
                    "HTTP path serving secure WebSocket traffic.",
                ),
                str_field(
                    "wss.cert_file",
                    "",
                    "Path to the PEM server certificate for the secure WebSocket listener.",
                ),
                str_field(
                    "wss.key_file",
                    "",
                    "Path to the PEM private key for the secure WebSocket listener.",
                ),
                bool_field("wss.native", false, "Deprecated. Ignored. The kernel always serves this listener."),
                bool_field(
                    "wss.verify_client_cert",
                    false,
                    "Whether the secure WebSocket listener requests and verifies a client certificate.",
                ),
                enum_field(
                    "wss.verify",
                    "verify_none",
                    &["verify_none", "verify_peer"],
                    "Client certificate chain check mode of the secure WebSocket listener.",
                ),
                str_field(
                    "wss.cacertfile",
                    "",
                    "CA file for client certificate checks of the secure WebSocket listener.",
                ),
                bool_field(
                    "wss.fail_if_no_peer_cert",
                    false,
                    "Whether the secure WebSocket listener refuses a handshake without a certificate.",
                ),
                enum_field(
                    "wss.peer_cert_as_username",
                    "disabled",
                    &["disabled", "cn", "dn"],
                    "Source for the bind username from the client certificate.",
                ),
                enum_field(
                    "wss.peer_cert_as_clientid",
                    "disabled",
                    &["disabled", "cn", "dn"],
                    "Source for the bind client identifier from the client certificate.",
                ),
                bool_field(
                    "wss.check_origin_enable",
                    false,
                    "Whether the secure WebSocket listener validates the HTTP Origin header.",
                ),
                bool_field(
                    "wss.allow_origin_absence",
                    true,
                    "Whether secure WebSocket upgrade requests without an Origin header are accepted.",
                ),
                str_field(
                    "wss.check_origins",
                    "http://localhost:18083, http://127.0.0.1:18083",
                    "Comma-separated list of allowed Origin values for secure WebSocket upgrades.",
                ),
                str_field(
                    "wss.proxy_address_header",
                    "",
                    "HTTP header used to resolve the client IP behind trusted proxies.",
                ),
                str_list_field(
                    "wss.proxy_address_allow",
                    &[],
                    "Trusted proxy IP addresses or CIDR ranges for forwarded client IP headers. Empty: no peer is trusted and the header is ignored.",
                ),
                enum_field(
                    "wss.post_quantum",
                    "hybrid",
                    &["hybrid", "required", "disabled"],
                    "Post-quantum hybrid key exchange mode for secure WebSocket TLS 1.3 handshakes.",
                ),
                int_field(
                    "wss.max_frame_size",
                    0,
                    0,
                    MAX_WS_FRAME_SIZE as u64,
                    "Maximum secure WebSocket frame and message size in bytes; 0 derives 2 * (session.max_packet_size + 5).",
                ),
                bool_field(
                    "api.enabled",
                    true,
                    "Whether the management REST API and dashboard serve requests.",
                ),
                str_field(
                    "api.bind",
                    "0.0.0.0:18083",
                    "Bind address for the management REST API. Empty disables the API. Port 0 lets the operating system select a free port, logged at startup.",
                ),
                enum_field(
                    "api.post_quantum",
                    "hybrid",
                    &["hybrid", "required", "disabled"],
                    "Post-quantum hybrid key exchange mode for management API TLS 1.3 handshakes.",
                ),
            ],
        ),
        (
            "quotas",
            vec![
                int_field(
                    "default_max_connections",
                    10_000,
                    0,
                    1_000_000,
                    "Default max connections per username (or anonymous client_id) when no per-user override exists (0 = unlimited). Live-reloaded without restart.",
                ),
                int_field(
                    "default_max_publish_rate",
                    50_000,
                    0,
                    10_000_000,
                    "Default token-bucket publish rate limit in messages per second per username or anonymous client_id (0 = unlimited).",
                ),
                num_field(
                    "burst_multiplier",
                    2.0,
                    1.0,
                    10.0,
                    "Token bucket burst multiplier; burst equals ceil(rate * burst_multiplier).",
                ),
                int_field(
                    "max_connections_per_tenant",
                    0,
                    0,
                    1_000_000,
                    "Default max live connections per tenant (aggregate cap across the tenant), including the default tenant (0 = unlimited). Requires a broker restart.",
                ),
                int_field(
                    "max_sessions_per_tenant",
                    0,
                    0,
                    65_535,
                    "Default max sessions per tenant, including the default tenant (0 = unlimited). Requires a broker restart.",
                ),
                int_field(
                    "max_retained_per_tenant",
                    0,
                    0,
                    65_535,
                    "Default max retained topics per tenant, including the default tenant (0 = unlimited). Requires a broker restart.",
                ),
            ],
        ),
        (
            "session",
            vec![
                int_field(
                    "max_session_expiry_secs",
                    86_400,
                    0,
                    4_294_967_295,
                    "Max session expiry interval in seconds.",
                ),
                int_field(
                    "max_offline_queue",
                    50_000,
                    1,
                    1_000_000,
                    "Maximum queued offline messages per session.",
                ),
                int_field(
                    "max_inflight_messages",
                    65_535,
                    1,
                    65_535,
                    "Maximum inflight unacknowledged QoS 1 and QoS 2 messages; bounds MQTT 5.0 CONNACK Receive-Maximum.",
                ),
                int_field(
                    "max_qos0_backlog",
                    1_000,
                    1,
                    65_535,
                    "Per-subscriber QoS 0 egress backlog bound; past it the oldest queued QoS 0 frame drops.",
                ),
                int_field(
                    "max_qos1_inflight",
                    100,
                    1,
                    65_535,
                    "Per-session QoS 1 inflight window bound.",
                ),
                int_field(
                    "max_qos1_spill",
                    1_000,
                    1,
                    65_535,
                    "Per-session QoS 1 spill bound past the window.",
                ),
                int_field(
                    "topic_alias_maximum",
                    10,
                    0,
                    65_535,
                    "Inbound topic-alias maximum advertised in CONNACK.",
                ),
                int_field(
                    "max_packet_size",
                    1_048_576,
                    1,
                    268_435_455,
                    "Largest MQTT packet in bytes. Sets the read limit and the WS frame cap. Advertised in CONNACK.",
                ),
                num_field(
                    "keep_alive_grace",
                    1.5,
                    1.0,
                    5.0,
                    "Keep-alive grace multiplier before disconnect.",
                ),
                int_field(
                    "retry_interval_ms",
                    30_000,
                    0,
                    3_600_000,
                    "Connected QoS 1/2 inflight retry interval in milliseconds; 0 disables connected retry.",
                ),
                int_field(
                    "max_subscriptions",
                    10_000,
                    0,
                    65_535,
                    "Per-session subscription quota; 0 means unlimited.",
                ),
            ],
        ),
        (
            "logging",
            vec![enum_field(
                "level",
                "info",
                KNOWN_LOG_LEVELS,
                "Logging verbosity for the kernel (trace, debug, info, warn, error).",
            )],
        ),
        (
            "rules_engine",
            vec![
                int_field(
                    "window_channel_depth",
                    65_536,
                    1,
                    1_000_000,
                    "Ingress ring buffer channel depth for stateful window worker tasks.",
                ),
                enum_field(
                    "backpressure_policy",
                    "DropOldest",
                    KNOWN_BACKPRESSURE_POLICIES,
                    "Default memory backpressure policy when the rule buffer is full.",
                ),
                str_field(
                    "spill_dir",
                    "",
                    "Rule ingress spill directory.",
                ),
            ],
        ),
        (
            "auth",
            vec![
                bool_field(
                    "enabled",
                    true,
                    "Whether authentication checks apply to client connects.",
                ),
                enum_field(
                    "password_hash",
                    "bcrypt",
                    KNOWN_PASSWORD_HASHES,
                    "Password hashing algorithm for stored credentials.",
                ),
                bool_field(
                    "allow_anonymous",
                    false,
                    "Whether anonymous connections are accepted while no users are configured.",
                ),
                superusers_field(),
            ],
        ),
        (
            "tenants",
            vec![bool_field(
                "username_prefix",
                false,
                "Whether MQTT CONNECT usernames use `<namespace>/<username>` for tenant assignment.",
            )],
        ),
        (
            "cluster",
            vec![
                bool_field(
                    "enabled",
                    false,
                    "Refused clustering switch. The broker fails boot when true.",
                ),
                str_field(
                    "bind",
                    "127.0.0.1:19883",
                    "Cluster SWIM UDP bind address for peer discovery and membership.",
                ),
                str_field(
                    "gossip_bind",
                    "0.0.0.0:7946",
                    "Accepted gossip bind. The broker stores it. It binds clustering from --cluster-bind only.",
                ),
                str_field(
                    "quic_bind",
                    "0.0.0.0:9092",
                    "Accepted data plane bind. The broker stores it. It binds clustering from --cluster-bind only.",
                ),
                list_field(
                    "seed_nodes",
                    "Refused seed list. The broker fails boot when not empty.",
                ),
                enum_field(
                    "post_quantum",
                    "hybrid",
                    &["hybrid", "required", "disabled"],
                    "Post-quantum hybrid key exchange mode for cluster TLS 1.3 handshakes.",
                ),
            ],
        ),
        (
            "licence",
            vec![
                str_field(
                    "license_file",
                    "/etc/indramqtt/license.key",
                    "Path to the enterprise cryptographic license key file.",
                ),
                str_field(
                    "license_key",
                    "",
                    "Enterprise commercial license key for multi-node clustering.",
                ),
                str_field(
                    "trusted_keys_path",
                    "",
                    "Trusted licence-signing keys: a JSON file or directory of JSON files.",
                ),
                str_field(
                    "request_out",
                    "",
                    "Write the installation licence request to this path and exit.",
                ),
                str_field(
                    "install_file",
                    "",
                    "Install the licence token read from this path and exit.",
                ),
                int_field(
                    "expiry_warn_days",
                    30,
                    0,
                    365,
                    "Days before expiry that the approaching-expiry alarm and log warning start.",
                ),
            ],
        ),
        (
            "gateway",
            vec![
                str_field(
                    "coap_bind",
                    "",
                    "CoAP gateway UDP listen address. Empty disables the gateway. Port 0 lets the operating system select a free port, logged at startup.",
                ),
                bool_field(
                    "coap_allow_insecure_network",
                    false,
                    "Allow the CoAP gateway to bind a non-loopback address. CoAP uses plain UDP, so passwords and session tokens are readable on the network. Set it only on a trusted network.",
                ),
            ],
        ),
        (
            "persistence",
            vec![str_field(
                "stream_dir",
                "",
                "Durable stream journal directory. Empty disables journaling.",
            )],
        ),
        (
            "ldap",
            vec![
                str_field(
                    "server_url",
                    "",
                    "Directory server URL for LDAP authentication. Empty disables LDAP.",
                ),
                str_field(
                    "base_dn",
                    "",
                    "Base DN under which directory users are searched.",
                ),
                str_field(
                    "bind_dn",
                    "",
                    "Service account DN used for the initial bind plus search.",
                ),
                str_field(
                    "bind_password",
                    "",
                    "Service account password for the initial bind.",
                ),
                str_field(
                    "user_filter",
                    "(uid={username})",
                    "User search filter with a {username} placeholder, escaped per RFC 4515.",
                ),
                str_field(
                    "group_attribute",
                    "memberOf",
                    "User-entry attribute listing directory groups.",
                ),
                str_field(
                    "required_group",
                    "",
                    "Required group DN: the entry must list this DN to connect.",
                ),
                str_field(
                    "ca_cert_path",
                    "",
                    "Path to a PEM CA certificate for private directories.",
                ),
                int_field(
                    "pool_size",
                    8,
                    1,
                    32,
                    "Bound on concurrent directory authentications.",
                ),
                int_field(
                    "connect_timeout_ms",
                    5_000,
                    100,
                    60_000,
                    "Timeout covering TCP connect plus TLS handshake.",
                ),
                int_field(
                    "read_timeout_ms",
                    5_000,
                    100,
                    60_000,
                    "Timeout covering each directory bind/search round-trip.",
                ),
            ],
        ),
        (
            "kerberos",
            vec![
                str_field(
                    "keytab_path",
                    "",
                    "Keytab file for Kerberos authentication. Empty disables Kerberos.",
                ),
                str_field(
                    "service_principal",
                    "",
                    "Service principal name held in the keytab.",
                ),
                str_field(
                    "realm",
                    "",
                    "Expected service realm. Empty disables the realm check on the service name.",
                ),
                list_field(
                    "allowed_realms",
                    "Trusted client realms. Empty allows any realm that verifies.",
                ),
                int_field(
                    "clock_skew_secs",
                    300,
                    1,
                    3_600,
                    "Clock-skew allowance in seconds for ticket validity and authenticator timestamps.",
                ),
                str_field(
                    "role_map",
                    "",
                    "Comma-separated principal=role mappings for verified client principals.",
                ),
                int_field(
                    "replay_max_entries",
                    1_024,
                    16,
                    8_192,
                    "Replay-cache bound for Kerberos authenticators.",
                ),
            ],
        ),
        (
            "delayed",
            vec![int_field(
                "max_secs",
                86_400,
                1,
                86_400,
                "Upper bound for delayed deferrals in seconds.",
            )],
        ),
        (
            "observability",
            vec![int_field(
                "monitor_sample_secs",
                10,
                0,
                3_600,
                "Monitor sampling interval in seconds.",
            )],
        ),
        (
            "mcp",
            vec![
                bool_field(
                    "enabled",
                    true,
                    "Whether the MCP endpoint on the management listener serves tool calls.",
                ),
                bool_field(
                    "read_only",
                    false,
                    "Whether the MCP endpoint refuses mutating tool calls; only read-only tools stay available.",
                ),
            ],
        ),
        (
            "jwks",
            vec![
                str_field(
                    "url",
                    "",
                    "JWKS endpoint URL for JWT authentication.",
                ),
                str_field(
                    "issuer",
                    "",
                    "Expected JWT issuer.",
                ),
                str_field(
                    "audience",
                    "",
                    "Expected JWT audience.",
                ),
                int_field(
                    "refresh_period_secs",
                    300,
                    1,
                    86_400,
                    "Seconds between background JWKS refreshes.",
                ),
                int_field(
                    "fetch_timeout_ms",
                    5_000,
                    100,
                    60_000,
                    "Timeout for one JWKS fetch in milliseconds.",
                ),
                int_field(
                    "refresh_timeout_ms",
                    5_000,
                    100,
                    60_000,
                    "Longest a CONNECT waits for a JWKS refresh in milliseconds.",
                ),
                int_field(
                    "cache_max_keys",
                    32,
                    1,
                    256,
                    "Most JWKS keys held in the cache.",
                ),
                int_field(
                    "cache_ttl_secs",
                    300,
                    1,
                    86_400,
                    "Seconds a cached JWKS key stays valid.",
                ),
                int_field(
                    "clock_skew_secs",
                    60,
                    0,
                    3_600,
                    "Clock skew tolerated when checking token times, in seconds.",
                ),
                str_field(
                    "ca_cert",
                    "",
                    "Extra CA certificate trusted for the JWKS endpoint.",
                ),
            ],
        ),
        (
            "dbauth",
            vec![
                str_field(
                    "postgres_url",
                    "",
                    "PostgreSQL URL for database authentication.",
                ),
                str_field(
                    "mysql_url",
                    "",
                    "MySQL URL for database authentication.",
                ),
                str_field(
                    "redis_url",
                    "",
                    "Redis URL for database authentication.",
                ),
                str_field(
                    "mongodb_url",
                    "",
                    "MongoDB URL for database authentication.",
                ),
                int_field(
                    "pool_size",
                    8,
                    1,
                    32,
                    "Connections kept per authentication database.",
                ),
                int_field(
                    "connect_timeout_ms",
                    3_000,
                    100,
                    60_000,
                    "Timeout for connecting to an authentication database in milliseconds.",
                ),
                int_field(
                    "read_timeout_ms",
                    3_000,
                    100,
                    60_000,
                    "Timeout for one authentication lookup in milliseconds.",
                ),
                int_field(
                    "cache_size",
                    1_024,
                    0,
                    65_535,
                    "Cached database verdicts per source; 0 disables the cache.",
                ),
                int_field(
                    "cache_ttl_secs",
                    60,
                    0,
                    3_600,
                    "Seconds a cached database verdict stays valid.",
                ),
                enum_field(
                    "password_hash",
                    "bcrypt",
                    KNOWN_PASSWORD_HASHES,
                    "Password hashing algorithm for database authentication.",
                ),
            ],
        ),
        (
            "webhook",
            vec![
                str_field("url", "", "HTTP webhook verdict endpoint."),
                int_field(
                    "pool_size",
                    8,
                    1,
                    32,
                    "Concurrent requests allowed to the webhook endpoint.",
                ),
                int_field(
                    "timeout_ms",
                    2_000,
                    100,
                    60_000,
                    "Timeout for one webhook request in milliseconds.",
                ),
                int_field(
                    "breaker_threshold",
                    5,
                    1,
                    100,
                    "Consecutive webhook failures that open the circuit breaker.",
                ),
                int_field(
                    "breaker_reset_ms",
                    30_000,
                    1_000,
                    600_000,
                    "Milliseconds an open circuit breaker waits before retrying the webhook.",
                ),
                int_field(
                    "cache_size",
                    1_024,
                    0,
                    65_535,
                    "Cached webhook verdicts; 0 disables the cache.",
                ),
                int_field(
                    "cache_ttl_secs",
                    60,
                    0,
                    3_600,
                    "Seconds a cached webhook verdict stays valid.",
                ),
            ],
        ),
        (
            "prometheus",
            vec![
                bool_field(
                    "enable_basic_auth",
                    true,
                    "Require credentials on the scrape endpoints.",
                ),
                str_field(
                    "latency_buckets",
                    "10ms, 100ms, 1s, 5s, 30s",
                    "Latency histogram buckets for the exposition.",
                ),
                bool_field(
                    "push_gateway.enable",
                    false,
                    "Stored push intent. The broker runs no push client.",
                ),
                str_field(
                    "push_gateway.url",
                    "http://127.0.0.1:9091",
                    "Push target URL for the exposition.",
                ),
                str_field(
                    "push_gateway.interval",
                    "15s",
                    "Push interval for the exposition.",
                ),
                str_field(
                    "push_gateway.job_name",
                    "${name}/instance/${name}~${host}",
                    "Job name template for each push.",
                ),
                enum_field(
                    "push_gateway.method",
                    "put",
                    &["put", "post"],
                    "Push method for the exposition.",
                ),
                enum_field(
                    "collectors.mnesia",
                    "disabled",
                    &["enabled", "disabled"],
                    "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
                ),
                enum_field(
                    "collectors.vm_dist",
                    "disabled",
                    &["enabled", "disabled"],
                    "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
                ),
                enum_field(
                    "collectors.vm_memory",
                    "disabled",
                    &["enabled", "disabled"],
                    "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
                ),
                enum_field(
                    "collectors.vm_msacc",
                    "disabled",
                    &["enabled", "disabled"],
                    "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
                ),
                enum_field(
                    "collectors.vm_statistics",
                    "disabled",
                    &["enabled", "disabled"],
                    "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
                ),
                enum_field(
                    "collectors.vm_system_info",
                    "disabled",
                    &["enabled", "disabled"],
                    "Stored collector name. The broker keeps it and shows it. No sampler reads it.",
                ),
            ],
        ),
    ]
}

/// Overview group for one schema section in the settings diagram.
///
/// Every section maps to exactly one group. The coverage test below
/// fails when a section lacks a group, so the diagram cannot stale.
fn section_diagram_group(section: &str) -> Option<&'static str> {
    match section {
        "listeners" => Some("listeners"),
        "session" | "quotas" => Some("session + quotas"),
        "auth" | "tenants" | "licence" | "ldap" | "kerberos" | "jwks" | "dbauth" | "webhook" => {
            Some("auth + user stores")
        }
        "rules_engine" | "delayed" => Some("rules + delayed"),
        "node" | "cluster" | "logging" | "observability" | "prometheus" | "gateway"
        | "persistence" | "mcp" => Some("node + operate"),
        _ => None,
    }
}

/// Renders the user-facing settings reference as Markdown.
///
/// Generated from the same section table as [`json_schema`], so the two
/// artefacts always agree on coverage. Regenerate with
/// `bash tools/gen_config_schema.sh`.
#[must_use]
pub fn settings_reference_markdown() -> String {
    let mut out = String::new();
    out.push_str("---\n");
    out.push_str("title: \"Settings reference\"\n");
    out.push_str("description: \"Every startup setting with type, default and range.\"\n");
    out.push_str("sidebar:\n");
    out.push_str("  order: 81\n");
    out.push_str("---\n\n");
    out.push_str("# IndraMQTT settings reference\n\n");
    out.push_str(
        "<!-- GENERATED by `bash tools/gen_config_schema.sh`. Do not edit by hand. -->\n\n",
    );
    out.push_str(
        "Every setting has exactly one typed home in the configuration schema. \
         Wrong types and out-of-range values are startup errors naming the setting.\n\n",
    );
    out.push_str("```mermaid\n");
    out.push_str("flowchart LR\n");
    let mut groups: Vec<&str> = Vec::new();
    for (section, _) in schema_sections() {
        let group = section_diagram_group(section)
            .unwrap_or_else(|| panic!("diagram lacks a group for section {section}"));
        if !groups.contains(&group) {
            groups.push(group);
        }
    }
    for (index, group) in groups.iter().enumerate() {
        // Each edge names one real setting and one real component.
        // Reason: the reference page needs an overview that the code supports.
        let (setting, target, verb) = match *group {
            "listeners" => (
                "listeners.tcp.bind",
                Some(("Listeners", "listeners")),
                "serve",
            ),
            "session + quotas" => (
                "session.max_packet_size",
                Some(("Sessions", "sessions")),
                "hold",
            ),
            "rules + delayed" => (
                "rules_engine.window_channel_depth",
                Some(("Rules", "rule engine")),
                "apply",
            ),
            "auth + user stores" => ("auth.enabled", Some(("Api", "management API")), "guard"),
            _ => ("node.id", None, "set"),
        };
        if let Some((node_id, label)) = target {
            out.push_str(&format!(
                "    G{index}[\"{group}\"] -- \"set {setting}\" --> {node_id}[\"{label}\"]\n"
            ));
            out.push_str(&format!(
                "    {node_id} -- \"{verb}\" --> Broker[\"broker\"]\n"
            ));
        } else {
            out.push_str(&format!(
                "    G{index}[\"{group}\"] -- \"set {setting}\" --> Broker[\"broker\"]\n"
            ));
        }
    }
    out.push_str("```\n\n");
    for (section, fields) in schema_sections() {
        out.push_str(&format!("## {section}\n\n"));
        out.push_str("| Setting | Type | Default | Range | Description |\n");
        out.push_str("|---|---|---|---|---|\n");
        for field in &fields {
            let default = match &field.default {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            }
            .replace('|', "\\|");
            let extra = match &field.extra {
                serde_json::Value::Object(map) => {
                    if let Some(values) = map.get("enum") {
                        format!("{values}")
                    } else {
                        let min = map.get("minimum").map(ToString::to_string);
                        let max = map.get("maximum").map(ToString::to_string);
                        match (min, max) {
                            (Some(min), Some(max)) => format!("{min}..={max}"),
                            _ => String::new(),
                        }
                    }
                }
                _ => String::new(),
            };
            let range = if extra.is_empty() {
                field.field_type.to_string()
            } else {
                extra
            };
            out.push_str(&format!(
                "| `{section}.{}` | {} | `{}` | {} | {} |\n",
                field.name, field.field_type, default, range, field.description
            ));
        }
        out.push('\n');
    }
    out
}

/// Checks a JSON sample document against the generated schema's core
/// constraints without any extra dependency.
///
/// Verifies sections exist with the right JSON types, enum fields hold
/// known values, and numeric fields sit inside their ranges. Returns the
/// first violation as a string naming the setting.
pub fn validate_json_sample(sample: &serde_json::Value) -> Result<(), String> {
    let get = |section: &str, field: &str| -> Result<&serde_json::Value, String> {
        let mut current = sample
            .get(section)
            .ok_or_else(|| format!("{section}.{field} is missing"))?;
        for part in field.split('.') {
            current = current
                .get(part)
                .ok_or_else(|| format!("{section}.{field} is missing"))?;
        }
        Ok(current)
    };
    let check_enum = |section: &str, field: &str, known: &[&str]| {
        let value = get(section, field)?;
        let text = value
            .as_str()
            .ok_or_else(|| format!("{section}.{field} must be a string"))?;
        if !known.contains(&text) {
            return Err(format!("{section}.{field} {text:?} is invalid"));
        }
        Ok(())
    };
    let check_bind_field =
        |section: &str, field: &str, allow_empty: bool, allow_port_zero: bool| {
            let value = get(section, field)?;
            let text = value
                .as_str()
                .ok_or_else(|| format!("{section}.{field} must be a string"))?;
            if text.is_empty() {
                if allow_empty {
                    return Ok(());
                }
                return Err(format!("{section}.{field} must not be empty"));
            }
            check_bind(
                &format!("{section}.{field}"),
                text,
                allow_empty,
                allow_port_zero,
            )
            .map_err(|err| err.to_string())?;
            Ok(())
        };
    // `node.brokerlink_bind` is deprecated and ignored: no check.
    check_bind_field("listeners", "tcp.bind", false, true)?;
    check_enum("logging", "level", KNOWN_LOG_LEVELS)?;
    check_enum(
        "rules_engine",
        "backpressure_policy",
        KNOWN_BACKPRESSURE_POLICIES,
    )?;
    check_enum("auth", "password_hash", KNOWN_PASSWORD_HASHES)?;
    let depth = get("rules_engine", "window_channel_depth")?
        .as_u64()
        .ok_or_else(|| "rules_engine.window_channel_depth must be an integer".to_string())?;
    if !(1..=1_000_000).contains(&depth) {
        return Err("rules_engine.window_channel_depth out of range".to_string());
    }
    let backlog = get("session", "max_qos0_backlog")?
        .as_u64()
        .ok_or_else(|| "session.max_qos0_backlog must be an integer".to_string())?;
    if !(1..=65_535).contains(&backlog) {
        return Err("session.max_qos0_backlog out of range".to_string());
    }
    Ok(())
}

/// Validates a JSON sample document against the generated JSON Schema
/// itself (draft 2020-12 subset used by [`json_schema`]).
///
/// Walks `schema["properties"]` recursively so nested listener objects
/// (`listeners.tcp.bind`, `listeners.api.bind`, ...) are checked where
/// they serialise, not as flat `tcp.bind` keys. Type, `enum`, `minimum`
/// and `maximum` constraints come from the schema document, so the sample
/// cannot pass unless the generated artefact describes it.
pub fn validate_json_against_schema(
    sample: &serde_json::Value,
    schema: &serde_json::Value,
) -> Result<(), String> {
    fn check_value(
        path: &str,
        value: &serde_json::Value,
        node: &serde_json::Value,
    ) -> Result<(), String> {
        if let Some(expected) = node.get("type").and_then(|v| v.as_str()) {
            let ok = match expected {
                "object" => value.is_object(),
                "array" => value.is_array(),
                "string" => value.is_string(),
                "boolean" => value.is_boolean(),
                "integer" => value.as_u64().is_some() || value.as_i64().is_some(),
                "number" => value.is_number(),
                _ => true,
            };
            if !ok {
                return Err(format!("{path} must be {expected}"));
            }
        }
        if let Some(options) = node.get("enum") {
            if let Some(list) = options.as_array() {
                if !list.contains(value) {
                    return Err(format!("{path} {value} is invalid"));
                }
            }
        }
        if let (Some(min), Some(value_num)) =
            (node.get("minimum").and_then(|v| v.as_f64()), value.as_f64())
        {
            if value_num < min {
                return Err(format!("{path} out of range"));
            }
        }
        if let (Some(max), Some(value_num)) =
            (node.get("maximum").and_then(|v| v.as_f64()), value.as_f64())
        {
            if value_num > max {
                return Err(format!("{path} out of range"));
            }
        }
        if let Some(props) = node.get("properties").and_then(|v| v.as_object()) {
            let obj = value
                .as_object()
                .ok_or_else(|| format!("{path} must be an object"))?;
            for (name, sub_schema) in props {
                let child_path = if path.is_empty() {
                    name.clone()
                } else {
                    format!("{path}.{name}")
                };
                if let Some(child) = obj.get(name) {
                    check_value(&child_path, child, sub_schema)?;
                }
            }
        }
        if let Some(items) = node.get("items") {
            if let Some(list) = value.as_array() {
                for entry in list {
                    check_value(path, entry, items)?;
                }
            }
        }
        Ok(())
    }

    check_value("", sample, schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_defaults_validate_clean() {
        BrokerConfig::default()
            .validate()
            .expect("schema defaults must validate");
    }

    #[test]
    fn schema_refuses_client_verification_without_ca_file() {
        for (verify, legacy) in [("verify_peer", false), ("verify_none", true)] {
            let mut config = BrokerConfig::default();
            config.listeners.tls.verify = verify.to_string();
            config.listeners.tls.verify_client_cert = legacy;
            let text = config
                .validate()
                .expect_err("tls verification without a CA file must fail")
                .to_string();
            assert!(text.contains("listeners.tls.cacertfile"), "got: {text}");

            let mut config = BrokerConfig::default();
            config.listeners.wss.verify = verify.to_string();
            config.listeners.wss.verify_client_cert = legacy;
            let text = config
                .validate()
                .expect_err("wss verification without a CA file must fail")
                .to_string();
            assert!(text.contains("listeners.wss.cacertfile"), "got: {text}");
        }
        let mut config = BrokerConfig::default();
        config.listeners.tls.verify = "verify_peer".to_string();
        config.listeners.tls.cacertfile = "/etc/indramqtt/ca.pem".to_string();
        config.validate().expect("a CA file makes it valid");
    }

    #[test]
    fn schema_rejects_bad_port_naming_the_setting() {
        let mut config = BrokerConfig::default();
        config.listeners.tcp.bind = "0.0.0.0:notaport".to_string();
        let err = config.validate().expect_err("non-numeric port must fail");
        let text = err.to_string();
        assert!(
            text.contains("listeners.tcp.bind"),
            "error must name the setting, got: {text}"
        );
        assert!(
            text.contains("notaport"),
            "error must name the offending value, got: {text}"
        );
    }

    #[test]
    fn schema_rejects_bad_size_bound_naming_the_setting() {
        let mut config = BrokerConfig::default();
        config.session.max_qos0_backlog = 0;
        let err = config.validate().expect_err("zero backlog must fail");
        let text = err.to_string();
        assert!(
            text.contains("session.max_qos0_backlog"),
            "error must name the setting, got: {text}"
        );
        assert!(
            text.contains('0'),
            "error must name the offending value, got: {text}"
        );
    }

    #[test]
    fn schema_rejects_bad_enum_naming_the_setting() {
        let mut config = BrokerConfig::default();
        config.logging.level = "verbose".to_string();
        let err = config.validate().expect_err("unknown level must fail");
        let text = err.to_string();
        assert!(
            text.contains("logging.level"),
            "error must name the setting, got: {text}"
        );
        assert!(
            text.contains("verbose"),
            "error must name the offending value, got: {text}"
        );
    }

    #[test]
    fn schema_rejects_wrong_toml_types_naming_the_setting() {
        // A port given as a boolean, a size bound as a string and an enum
        // as a number must all fail with the setting named.
        for (document, setting) in [
            ("[listeners.tcp]\nbind = true\n", "listeners.tcp.bind"),
            (
                "[session]\nmax_qos0_backlog = \"lots\"\n",
                "session.max_qos0_backlog",
            ),
            ("[logging]\nlevel = 42\n", "logging.level"),
        ] {
            let err = BrokerConfig::parse_toml(document).expect_err("wrong-typed value must fail");
            let text = err.to_string();
            assert!(
                text.contains(setting) || text.contains(setting.replace('.', " ").as_str()),
                "error must name {setting}, got: {text}"
            );
        }
    }

    #[test]
    fn schema_rejects_bad_backpressure_policy() {
        let mut config = BrokerConfig::default();
        config.rules_engine.backpressure_policy = "Eventually".to_string();
        let err = config.validate().expect_err("unknown policy must fail");
        assert!(err.to_string().contains("rules_engine.backpressure_policy"));
    }

    #[test]
    fn generated_json_schema_parses_and_validates_sample() {
        let schema = json_schema();
        let text = serde_json::to_string_pretty(&schema).expect("schema serialises");
        let parsed: serde_json::Value = serde_json::from_str(&text).expect("schema parses");
        assert_eq!(parsed.get("type").and_then(|v| v.as_str()), Some("object"));
        assert!(parsed.get("properties").is_some());
        // The generated artefact must nest listeners the way `BrokerConfig`
        // serialises: `listeners.tcp.bind`, never a flat `tcp.bind` key.
        let listeners = parsed
            .get("properties")
            .and_then(|v| v.get("listeners"))
            .expect("schema has listeners section");
        let tcp = listeners
            .get("properties")
            .and_then(|v| v.get("tcp"))
            .expect("listeners schema nests tcp");
        assert!(tcp.get("properties").and_then(|v| v.get("bind")).is_some());
        assert!(listeners
            .get("properties")
            .and_then(|v| v.get("tcp.bind"))
            .is_none());

        let sample = serde_json::to_value(BrokerConfig::default()).expect("sample serialises");
        validate_json_sample(&sample).expect("default sample validates");
        validate_json_against_schema(&sample, &parsed)
            .expect("default sample validates against the generated schema");

        let mut bad = sample.clone();
        bad["logging"]["level"] = serde_json::Value::String("verbose".to_string());
        assert!(
            validate_json_sample(&bad).is_err(),
            "bad enum sample must fail"
        );
        assert!(
            validate_json_against_schema(&bad, &parsed).is_err(),
            "bad enum sample must fail schema validation"
        );
    }

    #[test]
    fn settings_reference_covers_every_catalogued_setting() {
        let reference = settings_reference_markdown();
        for row in field_docs() {
            assert!(
                reference.contains(row.path),
                "reference must document {}",
                row.path
            );
            assert!(
                reference.contains(row.doc),
                "reference must carry the doc string for {}",
                row.path
            );
        }
    }

    #[test]
    fn settings_reference_diagram_covers_every_section() {
        let mut groups: Vec<&str> = Vec::new();
        for (section, _) in schema_sections() {
            let group = section_diagram_group(section)
                .unwrap_or_else(|| panic!("diagram lacks a group for section {section}"));
            if !groups.contains(&group) {
                groups.push(group);
            }
        }
        let reference = settings_reference_markdown();
        for group in &groups {
            assert!(
                reference.contains(group),
                "reference diagram must show group {group}"
            );
        }
        assert!(groups.len() <= 11, "diagram must stay readable");
    }

    #[test]
    fn tls_psk_setting_parses_and_drives_validation() {
        // Off by default keeps certificate handshakes unchanged.
        assert!(!BrokerConfig::default().listeners.tls.psk_enabled);
        assert!(BrokerConfig::default()
            .listeners
            .tls
            .psk_keys_file
            .is_empty());
        // The file layer accepts the setting.
        let parsed = BrokerConfig::parse_toml("[listeners.tls]\npsk_enabled = true\n")
            .expect("psk setting parses");
        assert!(parsed.listeners.tls.psk_enabled);
        // The file layer accepts the keys file.
        let parsed =
            BrokerConfig::parse_toml("[listeners.tls]\npsk_keys_file = \"/etc/indra/psk.txt\"\n")
                .expect("keys file parses");
        assert_eq!(parsed.listeners.tls.psk_keys_file, "/etc/indra/psk.txt");
        // A PSK-only listener needs no certificate files.
        let mut psk = BrokerConfig::default();
        psk.listeners.tls.enabled = true;
        psk.listeners.tls.psk_enabled = true;
        psk.validate().expect("psk needs no certificate");
        // A certificate listener still needs them.
        let mut cert = BrokerConfig::default();
        cert.listeners.tls.enabled = true;
        assert!(cert.validate().is_err(), "certificate needs files");
    }

    #[test]
    fn schema_max_packet_size_default_is_bounded() {
        // The packet cap default is 1 MiB with a finite wire-ceiling
        // range. Through-the-broker proof lives in the kernel
        // listener tests (connect, publish, deliver through sockets).
        let config = BrokerConfig::default();
        config.validate().expect("defaults validate");
        assert_eq!(config.session.max_packet_size, 1_048_576);
        let toml_text = config.to_toml().expect("defaults serialise");
        let reparsed = BrokerConfig::parse_toml(&toml_text).expect("defaults round-trip");
        assert_eq!(reparsed.session.max_packet_size, 1_048_576);
        let parsed = BrokerConfig::parse_toml("[session]\nmax_packet_size = 4096\n")
            .expect("packet size parses");
        assert_eq!(parsed.session.max_packet_size, 4096);
        let bad = BrokerConfig::parse_toml("[session]\nmax_packet_size = 0\n");
        assert!(bad.is_err() || bad.is_ok_and(|c| c.validate().is_err()));
    }

    #[test]
    fn schema_qos0_backlog_default_is_bounded() {
        // The schema's QoS 0 backlog default bounds per-subscriber egress
        // memory: it must stay finite and agree with the delivery table.
        // Through-the-broker delivery with this bound is proved in
        // `broker-node::m1_03_schema_defaults_drive_broker_publish_deliver`
        // (connect, subscribe, publish, deliver through the kernel route
        // path), not from this crate which owns only the schema.
        let config = BrokerConfig::default();
        config.validate().expect("defaults validate");
        assert_eq!(config.session.max_qos0_backlog, 1_000);
        let toml_text = config.to_toml().expect("defaults serialise");
        let reparsed = BrokerConfig::parse_toml(&toml_text).expect("defaults round-trip");
        assert_eq!(reparsed.session.max_qos0_backlog, 1_000);
    }

    /// Drift test for the generated configuration page (DOC-02).
    ///
    /// The generator owns the page. This test runs it in check mode.
    /// It then parses each `toml test` block through the production
    /// file loader, so no example goes out of date.
    #[test]
    fn generated_configuration_page_matches_schema() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..");
        let output = std::process::Command::new("python3")
            .arg("tools/gen_reference_docs.py")
            .arg("--check")
            .arg("config")
            .current_dir(&root)
            .output()
            .expect("python3 runs the generator");
        assert!(
            output.status.success(),
            "generator check failed:\n{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let page =
            std::fs::read_to_string(root.join("docs").join("reference").join("configuration.md"))
                .expect("committed page exists");
        // Each documented row names a catalogued setting.
        let mut rows = 0;
        for line in page.lines() {
            if !line.starts_with("| `") {
                continue;
            }
            let path = line.split('`').nth(1).expect("row carries a setting name");
            assert!(
                doc_for(path).is_some(),
                "documented setting is catalogued: {path}"
            );
            rows += 1;
        }
        // Each catalogued setting owns one row.
        for row in field_docs() {
            assert!(page.contains(row.path), "page documents {}", row.path);
        }
        assert_eq!(
            rows,
            field_docs().len(),
            "page documents each setting exactly once"
        );
        // Each row carries the restart need from the catalogue.
        for line in page.lines() {
            if !line.starts_with("| `") {
                continue;
            }
            let path = line.split('`').nth(1).expect("row carries a setting name");
            let row = field_docs()
                .into_iter()
                .find(|row| row.path == path)
                .expect("documented setting is catalogued");
            let want = match row.requires_restart {
                Some(true) => "| yes |",
                Some(false) => "| no |",
                None => "|  |",
            };
            assert!(
                line.trim_end().ends_with(want),
                "row carries the restart need: {path}"
            );
        }
        // Each catalogued setting owns one detail entry.
        let mut headings = 0;
        for line in page.lines() {
            if line.starts_with("### `") && line.ends_with('`') {
                let path = line.trim_start_matches("### `").trim_end_matches('`');
                assert!(
                    doc_for(path).is_some(),
                    "detail entry is catalogued: {path}"
                );
                headings += 1;
            }
        }
        assert_eq!(
            headings,
            field_docs().len(),
            "page carries one detail entry per setting"
        );
        // Each configuration example loads through the file loader.
        let mut blocks = 0;
        let mut fenced = String::new();
        let mut current: Option<String> = None;
        for line in page.lines() {
            if line.trim_start().starts_with("```toml") {
                current = Some(String::new());
                continue;
            }
            if line.trim_start().starts_with("```") {
                if let Some(text) = current.take() {
                    let parsed = BrokerConfig::parse_toml(&text).expect("page example parses");
                    parsed.validate().expect("page example validates");
                    fenced.push_str(&text);
                    fenced.push('\n');
                    blocks += 1;
                }
                continue;
            }
            if let Some(text) = current.as_mut() {
                text.push_str(line);
                text.push('\n');
            }
        }
        assert!(blocks >= 1, "page carries at least one tested example");
        // Each example line sits in a fenced file, except
        // `node.data_dir`: the file omits its relative default.
        for row in field_docs() {
            if row.path == "node.data_dir" {
                continue;
            }
            let leaf = row.path.rsplit('.').next().expect("leaf");
            let want = format!("{leaf} = ");
            assert!(
                fenced
                    .lines()
                    .any(|line| line.trim_start().starts_with(&want)),
                "fenced file sets {}",
                row.path
            );
        }
    }

    #[test]
    fn port_zero_allowed_only_for_listeners_and_coap() {
        for setting in [
            "listeners.tcp.bind",
            "listeners.tls.bind",
            "listeners.ws.bind",
            "listeners.wss.bind",
            "listeners.api.bind",
            "gateway.coap_bind",
        ] {
            let allow_empty = setting == "listeners.api.bind" || setting == "gateway.coap_bind";
            assert!(
                check_bind(setting, "127.0.0.1:0", allow_empty, true).is_ok(),
                "{setting} should accept port 0"
            );
        }
        for setting in ["cluster.bind", "cluster.gossip_bind", "cluster.quic_bind"] {
            let err = check_bind(setting, "0.0.0.0:0", false, false)
                .expect_err("cluster bind must reject port 0");
            assert!(
                err.to_string().contains("1..=65535"),
                "unexpected error for {setting}: {err}"
            );
        }
    }
}
