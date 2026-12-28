//! Retained-delivery settings and retained messages for the v5 REST API.
//!
//! Covers `GET /mqtt/retainer` (read settings), `PUT /mqtt/retainer`
//! (validated update), `GET /mqtt/retainer/message/{topic}` (exact
//! retained lookup), `DELETE /mqtt/retainer/message/{topic}` (drop one
//! exact topic), `GET /mqtt/retainer/messages` (paged list) and
//! `DELETE /mqtt/retainer/messages` (clear all). Single-node,
//! management-plane only: nothing here
//! runs on the per-message path, so reads never take a delivery lock
//! and no new buffering is added to fan-out or fan-in.
//!
//! Store bounds (both stated here and enforced below):
//! - settings are exactly one validated struct behind a short lock;
//!   reads clone one small JSON object per request and never grow with
//!   connections, sessions or subscriptions;
//! - the retained lookup clones at most one stored message under a short
//!   read lock (exact topic only, no wildcard scan), so management reads
//!   never block delivery;
//! - the list clones at most [`broker_storage::MAX_RETAINED_MESSAGES`]
//!   entries under short store locks and renders only the requested page,
//!   so one list call cannot grow without bound;
//! - the underlying retained map itself is bounded by
//!   [`broker_storage::MAX_RETAINED_MESSAGES`]: inserts past the cap keep
//!   delivery working but drop the new topic, so one client cannot balloon
//!   the node.

use axum::{
    extract::{Extension, FromRequestParts, Path, State},
    http::{request::Parts, StatusCode},
    response::{IntoResponse, Json, Response},
};
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use crate::admin_users::RecoverGuard;
use crate::errors::ApiError;
use crate::pagination::{meta_page, paginate, PageParams};
use crate::ApiState;
///
/// Parsed directly from `parts.uri.query()` — does NOT use
/// `axum::extract::Query` or `serde_urlencoded`, which passes `%ZZ`
/// literally as `"%ZZ"`. Decodes `+` as space, validates `%XX` hex escapes
/// (rejects `%ZZ` etc.), and validates UTF-8 (rejects `%FF` etc.).
/// Leaves `page`/`limit`/unknown keys intact for `PageParams`.
#[derive(Debug, Default)]
pub struct RetainerMessagesQuery {
    /// Optional topic filter. `None` or `Some("")` means match all messages.
    pub topic: Option<String>,
}

fn is_hex(b: u8) -> bool {
    b.is_ascii_hexdigit()
}

fn from_hex_pair(high: u8, low: u8) -> u8 {
    let h = match high {
        b'0'..=b'9' => high - b'0',
        b'A'..=b'F' => high - b'A' + 10,
        b'a'..=b'f' => high - b'a' + 10,
        _ => unreachable!(),
    };
    let l = match low {
        b'0'..=b'9' => low - b'0',
        b'A'..=b'F' => low - b'A' + 10,
        b'a'..=b'f' => low - b'a' + 10,
        _ => unreachable!(),
    };
    (h << 4) | l
}

fn decode_topic_value(value: &str) -> Result<String, ApiError> {
    let bytes = value.as_bytes();
    let mut result = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(ApiError::BadRequest(
                        "malformed %XX escape in topic".to_string(),
                    ));
                }
                let high = bytes[i + 1];
                let low = bytes[i + 2];
                if !is_hex(high) || !is_hex(low) {
                    return Err(ApiError::BadRequest(
                        "malformed %XX escape in topic".to_string(),
                    ));
                }
                let decoded = from_hex_pair(high, low);
                // Check if this single byte is valid UTF-8 (it always is as a u8,
                // but we need to validate the full sequence later)
                result.push(decoded);
                i += 3;
            }
            b'+' => {
                // Decode bare + as space; %2B etc. are already decoded above.
                result.push(b' ');
                i += 1;
            }
            other => {
                result.push(other);
                i += 1;
            }
        }
    }

    // Validate that the full result is valid UTF-8
    String::from_utf8(result)
        .map_err(|_| ApiError::BadRequest("non-UTF-8 bytes in topic".to_string()))
}

/// Parse the query string for the `topic` parameter only.
/// - `+` decoded as space
/// - `%XX` validated (invalid `%ZZ` returns 400)
/// - `%2B` → `+`, `%23` → `#`
/// - Invalid UTF-8 returns 400
/// - Duplicate `topic` keys returned as 400
/// - Bare `?topic` (no `=`) treated as `""`
/// - Non-`topic` keys leave `PageParams` behavior intact
fn parse_topic_query(query: &str) -> Result<Option<String>, ApiError> {
    let mut topic_value: Option<String> = None;
    let mut seen_topic = false;

    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));

        if key == "topic" {
            if seen_topic {
                return Err(ApiError::BadRequest("duplicate topic key".to_string()));
            }
            seen_topic = true;

            let decoded = decode_topic_value(value)?;
            topic_value = Some(decoded);
        }
        // non-`topic` keys are ignored here; PageParams handles them
    }

    Ok(topic_value)
}

#[async_trait::async_trait]
impl<S> FromRequestParts<S> for RetainerMessagesQuery
where
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let query = parts.uri.query();
        let topic = if let Some(query) = query {
            match parse_topic_query(query) {
                Ok(t) => t,
                Err(error) => return Err(error.into_response()),
            }
        } else {
            None
        };
        Ok(RetainerMessagesQuery { topic })
    }
}

/// Default retained-delivery settings, matching the documented defaults.
const DEFAULT_ENABLE: bool = true;
const DEFAULT_MSG_EXPIRY_INTERVAL: &str = "0s";
const DEFAULT_MSG_EXPIRY_OVERRIDE: &str = "disabled";
const DEFAULT_ALLOW_NEVER_EXPIRE: bool = true;
const DEFAULT_MSG_CLEAR_INTERVAL: &str = "0s";
const DEFAULT_MSG_CLEAR_LIMIT: u64 = 50_000;
const DEFAULT_BATCH_READ_NUMBER: u64 = 0;
const DEFAULT_BATCH_DELIVER_NUMBER: u64 = 0;
const DEFAULT_BATCH_DELIVER_LIMITER: &str = "1000/s";
const DEFAULT_MAX_PAYLOAD_SIZE: &str = "1MB";
const DEFAULT_STOP_PUBLISH_CLEAR_MSG: bool = false;
const DEFAULT_DELIVERY_RATE: &str = "1000/s";
const DEFAULT_MAX_PUBLISH_RATE: &str = "1000/s";
const DEFAULT_STORAGE_TYPE: &str = "ram";
const DEFAULT_MAX_RETAINED_MESSAGES: u64 = 0;

/// Current wall-clock time as millis since the Unix epoch. Read once per
/// stored message on the write path (retained/appends are rare), never on
/// the delivery hot path.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Format millis since the Unix epoch as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
/// Millis precision keeps the stored instant distinguishable from a fixed
/// value within the same second; the shape stays a documented date-time.
pub fn format_rfc3339_ms(ms: u64) -> String {
    let secs = ms / 1000;
    let millis = ms % 1000;
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as i64;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    // Howard Hinnant's civil-from-days algorithm, shifted from 1970-01-01.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z",)
}

/// Parse what [`format_rfc3339_ms`] emits back to millis since the Unix
/// epoch. Accepts both `...SS.mmmZ` and `...SSZ`. Returns `None` for
/// anything else. Test-only helper for asserting the returned instant is
/// the stored one rather than a fixed value.
pub fn parse_rfc3339_ms(text: &str) -> Option<u64> {
    let text = text.strip_suffix('Z')?;
    let (date_part, time_part) = text.split_once('T')?;
    let mut date_iter = date_part.split('-');
    let year: i64 = date_iter.next()?.parse().ok()?;
    let month: i64 = date_iter.next()?.parse().ok()?;
    let day: i64 = date_iter.next()?.parse().ok()?;
    if date_iter.next().is_some() {
        return None;
    }
    let (time_main, millis) = match time_part.split_once('.') {
        Some((main, frac)) => {
            let frac_ms: u64 = if frac.len() >= 3 {
                frac[..3].parse().ok()?
            } else {
                format!("{:0<3}", frac).parse().ok()?
            };
            (main, frac_ms)
        }
        None => (time_part, 0),
    };
    let mut time_iter = time_main.split(':');
    let hour: u64 = time_iter.next()?.parse().ok()?;
    let minute: u64 = time_iter.next()?.parse().ok()?;
    let second: u64 = time_iter.next()?.parse().ok()?;
    if time_iter.next().is_some() {
        return None;
    }
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    // Days from civil date (Hinnant), then back to epoch days.
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    if days < 0 {
        return None;
    }
    let secs = days as u64 * 86_400 + hour * 3600 + minute * 60 + second;
    Some(secs * 1000 + millis)
}

/// Backend type rendered inside `backend`.
const BACKEND_TYPE: &str = "built_in_database";

/// Backend storage choices the write path accepts.
const VALID_STORAGE_TYPES: &[&str] = &["ram"];

/// Retained-delivery backend settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendConfig {
    /// Storage backend choice. Only `ram` is supported.
    pub storage_type: String,
    /// Maximum retained topics (`0` means unlimited up to the hard cap).
    pub max_retained_messages: u64,
}

impl Default for BackendConfig {
    fn default() -> Self {
        Self {
            storage_type: DEFAULT_STORAGE_TYPE.to_string(),
            max_retained_messages: DEFAULT_MAX_RETAINED_MESSAGES,
        }
    }
}

/// Flow-control settings for retained delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowControlConfig {
    pub batch_read_number: u64,
    pub batch_deliver_number: u64,
    pub batch_deliver_limiter: String,
}

impl Default for FlowControlConfig {
    fn default() -> Self {
        Self {
            batch_read_number: DEFAULT_BATCH_READ_NUMBER,
            batch_deliver_number: DEFAULT_BATCH_DELIVER_NUMBER,
            batch_deliver_limiter: DEFAULT_BATCH_DELIVER_LIMITER.to_string(),
        }
    }
}

/// Validated retained-delivery settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainerConfig {
    pub enable: bool,
    pub msg_expiry_interval: String,
    pub msg_expiry_interval_override: String,
    pub allow_never_expire: bool,
    pub msg_clear_interval: String,
    pub msg_clear_limit: u64,
    pub flow_control: FlowControlConfig,
    pub max_payload_size: String,
    pub stop_publish_clear_msg: bool,
    pub delivery_rate: String,
    pub max_publish_rate: String,
    pub backend: BackendConfig,
}

impl Default for RetainerConfig {
    fn default() -> Self {
        Self {
            enable: DEFAULT_ENABLE,
            msg_expiry_interval: DEFAULT_MSG_EXPIRY_INTERVAL.to_string(),
            msg_expiry_interval_override: DEFAULT_MSG_EXPIRY_OVERRIDE.to_string(),
            allow_never_expire: DEFAULT_ALLOW_NEVER_EXPIRE,
            msg_clear_interval: DEFAULT_MSG_CLEAR_INTERVAL.to_string(),
            msg_clear_limit: DEFAULT_MSG_CLEAR_LIMIT,
            flow_control: FlowControlConfig::default(),
            max_payload_size: DEFAULT_MAX_PAYLOAD_SIZE.to_string(),
            stop_publish_clear_msg: DEFAULT_STOP_PUBLISH_CLEAR_MSG,
            delivery_rate: DEFAULT_DELIVERY_RATE.to_string(),
            max_publish_rate: DEFAULT_MAX_PUBLISH_RATE.to_string(),
            backend: BackendConfig::default(),
        }
    }
}

impl RetainerConfig {
    /// Render the full documented object.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "enable": self.enable,
            "msg_expiry_interval": self.msg_expiry_interval,
            "msg_expiry_interval_override": self.msg_expiry_interval_override,
            "allow_never_expire": self.allow_never_expire,
            "msg_clear_interval": self.msg_clear_interval,
            "msg_clear_limit": self.msg_clear_limit,
            "flow_control": {
                "batch_read_number": self.flow_control.batch_read_number,
                "batch_deliver_number": self.flow_control.batch_deliver_number,
                "batch_deliver_limiter": self.flow_control.batch_deliver_limiter,
            },
            "max_payload_size": self.max_payload_size,
            "stop_publish_clear_msg": self.stop_publish_clear_msg,
            "delivery_rate": self.delivery_rate,
            "max_publish_rate": self.max_publish_rate,
            "backend": {
                "type": BACKEND_TYPE,
                "storage_type": self.backend.storage_type,
                "max_retained_messages": self.backend.max_retained_messages,
            },
        })
    }
}

impl RetainerConfig {
    /// Convert to the persisted snapshot representation.
    pub fn to_conf(&self) -> broker_config::RetainerConf {
        broker_config::RetainerConf {
            enable: self.enable,
            msg_expiry_interval: self.msg_expiry_interval.clone(),
            msg_expiry_interval_override: self.msg_expiry_interval_override.clone(),
            allow_never_expire: self.allow_never_expire,
            msg_clear_interval: self.msg_clear_interval.clone(),
            msg_clear_limit: self.msg_clear_limit,
            flow_control: broker_config::RetainerFlowControlConf {
                batch_read_number: self.flow_control.batch_read_number,
                batch_deliver_number: self.flow_control.batch_deliver_number,
                batch_deliver_limiter: self.flow_control.batch_deliver_limiter.clone(),
            },
            max_payload_size: self.max_payload_size.clone(),
            stop_publish_clear_msg: self.stop_publish_clear_msg,
            delivery_rate: self.delivery_rate.clone(),
            max_publish_rate: self.max_publish_rate.clone(),
            backend: broker_config::RetainerBackendConf {
                storage_type: self.backend.storage_type.clone(),
                max_retained_messages: self.backend.max_retained_messages,
            },
        }
    }

    /// Construct from the persisted snapshot representation.
    pub fn from_conf(conf: &broker_config::RetainerConf) -> Self {
        Self {
            enable: conf.enable,
            msg_expiry_interval: conf.msg_expiry_interval.clone(),
            msg_expiry_interval_override: conf.msg_expiry_interval_override.clone(),
            allow_never_expire: conf.allow_never_expire,
            msg_clear_interval: conf.msg_clear_interval.clone(),
            msg_clear_limit: conf.msg_clear_limit,
            flow_control: FlowControlConfig {
                batch_read_number: conf.flow_control.batch_read_number,
                batch_deliver_number: conf.flow_control.batch_deliver_number,
                batch_deliver_limiter: conf.flow_control.batch_deliver_limiter.clone(),
            },
            max_payload_size: conf.max_payload_size.clone(),
            stop_publish_clear_msg: conf.stop_publish_clear_msg,
            delivery_rate: conf.delivery_rate.clone(),
            max_publish_rate: conf.max_publish_rate.clone(),
            backend: BackendConfig {
                storage_type: conf.backend.storage_type.clone(),
                max_retained_messages: conf.backend.max_retained_messages,
            },
        }
    }
}

/// Optional persistence hook invoked before committing a validated update.
///
/// The store persists to the attached [`broker_config::ConfigRegistry`] when
/// present. A hook or registry save failure returns HTTP 500 and keeps the
/// stored in-memory and registry settings unchanged.
pub type PersistHook = Arc<dyn Fn(&RetainerConfig) -> Result<(), String> + Send + Sync>;

enum RetainerUpdateError {
    Validation(String),
    Persist(String),
}

/// Validated retainer settings behind a short lock, with an atomic `enable`
/// flag for lock-free reads on retained publish and subscribe paths.
pub struct RetainerConfigStore {
    inner: RwLock<RetainerConfig>,
    enabled: AtomicBool,
    persist: RwLock<Option<PersistHook>>,
    registry: RwLock<Option<Arc<broker_config::ConfigRegistry>>>,
    save_lock: std::sync::Mutex<()>,
}

impl RetainerConfigStore {
    /// Default settings with no persistence hook.
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(RetainerConfig::default()),
            enabled: AtomicBool::new(DEFAULT_ENABLE),
            persist: RwLock::new(None),
            registry: RwLock::new(None),
            save_lock: std::sync::Mutex::new(()),
        }
    }

    /// Seed from the registry snapshot and persist later mutations.
    pub fn from_registry(registry: &Arc<broker_config::ConfigRegistry>) -> Self {
        let store = Self::new();
        store.seed_from_registry(registry);
        store
    }

    /// Attach the registry and replace the current settings with its
    /// snapshot, in place on the same instance.
    pub fn seed_from_registry(&self, registry: &Arc<broker_config::ConfigRegistry>) {
        let _guard = self.save_lock.lock().recover("retainer save lock");
        let next = RetainerConfig::from_conf(&registry.snapshot().retainer);
        let enable = next.enable;
        *self.inner.write().recover("retainer config lock") = next;
        self.enabled.store(enable, Ordering::Release);
        *self.registry.write().recover("retainer config lock") = Some(Arc::clone(registry));
    }

    /// Install the persistence hook called before committing an update.
    pub fn set_persist_hook(&self, hook: PersistHook) {
        *self.persist.write().recover("retainer config lock") = Some(hook);
    }

    /// Return whether retained storage and subscribe replay are enabled.
    ///
    /// Uses one atomic load with no lock or allocation.
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Snapshot the current settings.
    pub fn get(&self) -> RetainerConfig {
        self.inner.read().recover("retainer config lock").clone()
    }

    /// Run the persistence hook and atomic registry commit-and-save while the
    /// caller holds `save_lock`. Rolls back the registry on save failure.
    fn persist_locked(&self, next: &RetainerConfig) -> Result<(), String> {
        if let Some(hook) = self.persist.read().recover("retainer config lock").clone() {
            hook(next)?;
        }
        if let Some(registry) = self.registry.read().recover("retainer config lock").clone() {
            let previous = registry.snapshot().retainer.clone();
            let saved = registry
                .commit_retainer(next.to_conf())
                .and_then(|()| registry.save());
            if let Err(error) = saved {
                if let Err(rollback) = registry.commit_retainer(previous) {
                    tracing::warn!("retainer persist: rollback failed: {rollback}");
                    return Err(format!(
                        "cannot save retainer config: {error}; rollback failed: {rollback}"
                    ));
                }
                return Err(format!("cannot save retainer config: {error}"));
            }
        }
        Ok(())
    }

    /// Read, validate, persist, and publish an update under `save_lock`.
    fn update_with<F>(&self, f: F) -> Result<RetainerConfig, RetainerUpdateError>
    where
        F: FnOnce(RetainerConfig) -> Result<RetainerConfig, String>,
    {
        let _guard = self.save_lock.lock().recover("retainer save lock");
        let current = self.inner.read().recover("retainer config lock").clone();
        let next = f(current).map_err(RetainerUpdateError::Validation)?;
        self.persist_locked(&next)
            .map_err(RetainerUpdateError::Persist)?;
        let enable = next.enable;
        *self.inner.write().recover("retainer config lock") = next.clone();
        self.enabled.store(enable, Ordering::Release);
        Ok(next)
    }

    /// Replace settings after validation. Runs persistence and registry save
    /// under `save_lock` before updating memory; failures keep memory and the
    /// registry unchanged.
    pub fn replace(&self, next: RetainerConfig) -> Result<RetainerConfig, String> {
        let _guard = self.save_lock.lock().recover("retainer save lock");
        self.persist_locked(&next)?;
        let enable = next.enable;
        *self.inner.write().recover("retainer config lock") = next.clone();
        self.enabled.store(enable, Ordering::Release);
        Ok(next)
    }

    /// Poison the inner lock on purpose for recovery tests.
    pub fn poison_for_test(&self) {
        let _guard = self.inner.write();
        panic!("poison retainer config lock");
    }

    /// Poison the persist hook lock on purpose for recovery tests.
    pub fn poison_persist_for_test(&self) {
        let _guard = self.persist.write();
        panic!("poison retainer persist lock");
    }
}

impl Default for RetainerConfigStore {
    fn default() -> Self {
        Self::new()
    }
}

/// `GET /mqtt/retainer`: current retained-delivery settings.
///
/// One short lock and one small JSON clone per request; no delivery
/// locks, no new buffering.
pub async fn get_retainer_config(State(state): State<ApiState>) -> Response {
    let cfg = state.retainer_config.get();
    (StatusCode::OK, Json(cfg.to_json())).into_response()
}

/// `PUT /mqtt/retainer`: validated full-or-partial update.
///
/// Validates every field before persisting. One invalid or unknown field
/// rejects the write with HTTP 400 `UPDATE_FAILED` and keeps stored settings
/// unchanged.
pub async fn put_retainer_config(State(state): State<ApiState>, body: Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => return update_failed(format!("invalid retainer body: {error}")),
    };
    let obj = match value.as_object() {
        Some(map) => map.clone(),
        None => return update_failed("retainer body must be a JSON object".to_string()),
    };
    if obj.is_empty() {
        return update_failed("retainer body must not be empty".to_string());
    }
    match state
        .retainer_config
        .update_with(|current| apply_update(current, &obj))
    {
        Ok(next) => (StatusCode::OK, Json(next.to_json())).into_response(),
        Err(RetainerUpdateError::Validation(reason)) => update_failed(reason),
        Err(RetainerUpdateError::Persist(reason)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "code": "UPDATE_FAILED",
                "message": reason,
            })),
        )
            .into_response(),
    }
}

fn update_failed(reason: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "code": "UPDATE_FAILED",
            "message": reason,
        })),
    )
        .into_response()
}

/// Accepted top-level keys for `PUT /mqtt/retainer`.
const KNOWN_TOP_KEYS: &[&str] = &[
    "enable",
    "msg_expiry_interval",
    "msg_expiry_interval_override",
    "allow_never_expire",
    "msg_clear_interval",
    "msg_clear_limit",
    "flow_control",
    "max_payload_size",
    "stop_publish_clear_msg",
    "deliver_rate",
    "delivery_rate",
    "max_publish_rate",
    "backend",
];
/// Accepted nested keys under `flow_control`.
const KNOWN_FLOW_KEYS: &[&str] = &[
    "batch_read_number",
    "batch_deliver_number",
    "batch_deliver_limiter",
];
/// Accepted nested keys under `backend`.
const KNOWN_BACKEND_KEYS: &[&str] = &["type", "storage_type", "max_retained_messages"];

/// Validate every supplied field and merge into `current`.
/// Rejects unknown fields and values that fail validation.
fn apply_update(
    mut current: RetainerConfig,
    obj: &serde_json::Map<String, serde_json::Value>,
) -> Result<RetainerConfig, String> {
    for key in obj.keys() {
        if !KNOWN_TOP_KEYS.contains(&key.as_str()) {
            return Err(format!("unknown retainer field `{key}`"));
        }
    }
    if let Some(value) = obj.get("enable") {
        let flag = value
            .as_bool()
            .ok_or_else(|| "field `enable` must be a boolean".to_string())?;
        current.enable = flag;
    }
    if let Some(value) = obj.get("msg_expiry_interval") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `msg_expiry_interval` must be a string".to_string())?;
        validate_duration("msg_expiry_interval", text)?;
        current.msg_expiry_interval = text.to_string();
    }
    if let Some(value) = obj.get("msg_expiry_interval_override") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `msg_expiry_interval_override` must be a string".to_string())?;
        if text != "disabled" {
            validate_duration("msg_expiry_interval_override", text)?;
        }
        current.msg_expiry_interval_override = text.to_string();
    }
    if let Some(value) = obj.get("allow_never_expire") {
        let flag = value
            .as_bool()
            .ok_or_else(|| "field `allow_never_expire` must be a boolean".to_string())?;
        current.allow_never_expire = flag;
    }
    if let Some(value) = obj.get("msg_clear_interval") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `msg_clear_interval` must be a string".to_string())?;
        validate_duration("msg_clear_interval", text)?;
        current.msg_clear_interval = text.to_string();
    }
    if let Some(value) = obj.get("msg_clear_limit") {
        let limit = value
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(|| "field `msg_clear_limit` must be a positive integer".to_string())?;
        current.msg_clear_limit = limit;
    }
    if let Some(value) = obj.get("flow_control") {
        let map = value
            .as_object()
            .ok_or_else(|| "field `flow_control` must be an object".to_string())?;
        for key in map.keys() {
            if !KNOWN_FLOW_KEYS.contains(&key.as_str()) {
                return Err(format!("unknown retainer field `flow_control.{key}`"));
            }
        }
        if let Some(raw) = map.get("batch_read_number") {
            let num = raw.as_u64().ok_or_else(|| {
                "field `flow_control.batch_read_number` must be a non-negative integer".to_string()
            })?;
            current.flow_control.batch_read_number = num;
        }
        if let Some(raw) = map.get("batch_deliver_number") {
            let num = raw.as_u64().ok_or_else(|| {
                "field `flow_control.batch_deliver_number` must be a non-negative integer"
                    .to_string()
            })?;
            current.flow_control.batch_deliver_number = num;
        }
        if let Some(raw) = map.get("batch_deliver_limiter") {
            let text = raw.as_str().ok_or_else(|| {
                "field `flow_control.batch_deliver_limiter` must be a string".to_string()
            })?;
            validate_rate("flow_control.batch_deliver_limiter", text)?;
            current.flow_control.batch_deliver_limiter = text.to_string();
        }
    }
    if let Some(value) = obj.get("max_payload_size") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `max_payload_size` must be a string".to_string())?;
        validate_bytesize("max_payload_size", text)?;
        current.max_payload_size = text.to_string();
    }
    if let Some(value) = obj.get("stop_publish_clear_msg") {
        let flag = value
            .as_bool()
            .ok_or_else(|| "field `stop_publish_clear_msg` must be a boolean".to_string())?;
        current.stop_publish_clear_msg = flag;
    }
    // `deliver_rate` is the historic alias of `delivery_rate`; both write
    // the same setting, with `delivery_rate` winning when both appear.
    if let Some(value) = obj.get("deliver_rate") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `deliver_rate` must be a string".to_string())?;
        validate_rate("deliver_rate", text)?;
        current.delivery_rate = text.to_string();
    }
    if let Some(value) = obj.get("delivery_rate") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `delivery_rate` must be a string".to_string())?;
        validate_rate("delivery_rate", text)?;
        current.delivery_rate = text.to_string();
    }
    if let Some(value) = obj.get("max_publish_rate") {
        let text = value
            .as_str()
            .ok_or_else(|| "field `max_publish_rate` must be a string".to_string())?;
        validate_rate("max_publish_rate", text)?;
        current.max_publish_rate = text.to_string();
    }
    if let Some(value) = obj.get("backend") {
        let map = value
            .as_object()
            .ok_or_else(|| "field `backend` must be an object".to_string())?;
        for key in map.keys() {
            if !KNOWN_BACKEND_KEYS.contains(&key.as_str()) {
                return Err(format!("unknown retainer field `backend.{key}`"));
            }
        }
        if let Some(raw) = map.get("type") {
            let text = raw
                .as_str()
                .ok_or_else(|| "field `backend.type` must be a string".to_string())?;
            if text != BACKEND_TYPE {
                return Err(format!("field `backend.type` must be `{BACKEND_TYPE}`"));
            }
        }
        if let Some(raw) = map.get("storage_type") {
            let text = raw
                .as_str()
                .ok_or_else(|| "field `backend.storage_type` must be a string".to_string())?;
            if !VALID_STORAGE_TYPES.contains(&text) {
                return Err("field `backend.storage_type` must be `ram`".to_string());
            }
            current.backend.storage_type = text.to_string();
        }
        if let Some(raw) = map.get("max_retained_messages") {
            let num = raw.as_u64().ok_or_else(|| {
                "field `backend.max_retained_messages` must be a non-negative integer".to_string()
            })?;
            current.backend.max_retained_messages = num;
        }
    }
    Ok(current)
}

/// Duration strings are `0`, `0s`, `<n>ms|s|m|h|d` or the literals
/// `disabled`, `never` and `infinity` (the latter three cover expiry and
/// clear-interval disables). Plain integers are rejected: the documented
/// shape is a string.
fn validate_duration(field: &str, text: &str) -> Result<(), String> {
    if text.len() > broker_config::MAX_RETAINER_TEXT_LEN {
        return Err(format!(
            "field `{field}` exceeds maximum length of {} bytes",
            broker_config::MAX_RETAINER_TEXT_LEN
        ));
    }
    let lower = text.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return Err(format!("field `{field}` must not be empty"));
    }
    if lower == "disabled" || lower == "never" || lower == "infinity" || lower == "0" {
        return Ok(());
    }
    let (num_part, unit) = split_duration(&lower)
        .ok_or_else(|| format!("field `{field}` must be a duration like `0s`, `10s` or `5m`"))?;
    let num: f64 = num_part
        .parse()
        .map_err(|_| format!("field `{field}` must be a duration like `0s`, `10s` or `5m`"))?;
    if num < 0.0 {
        return Err(format!("field `{field}` must not be negative"));
    }
    match unit {
        "ms" | "s" | "m" | "h" | "d" => Ok(()),
        _ => Err(format!(
            "field `{field}` must be a duration like `0s`, `10s` or `5m`"
        )),
    }
}

fn split_duration(text: &str) -> Option<(&str, &str)> {
    if text.ends_with("ms") && text.len() > 2 {
        Some((&text[..text.len() - 2], "ms"))
    } else if text.ends_with('s') && text.len() > 1 {
        Some((&text[..text.len() - 1], "s"))
    } else if text.ends_with('m') && text.len() > 1 {
        Some((&text[..text.len() - 1], "m"))
    } else if text.ends_with('h') && text.len() > 1 {
        Some((&text[..text.len() - 1], "h"))
    } else if text.ends_with('d') && text.len() > 1 {
        Some((&text[..text.len() - 1], "d"))
    } else {
        None
    }
}

/// Byte sizes are `<n>[B|KB|MB|GB]` (case-insensitive, optional space) or
/// a plain positive integer string. The value must be above zero.
fn validate_bytesize(field: &str, text: &str) -> Result<(), String> {
    if text.len() > broker_config::MAX_RETAINER_TEXT_LEN {
        return Err(format!(
            "field `{field}` exceeds maximum length of {} bytes",
            broker_config::MAX_RETAINER_TEXT_LEN
        ));
    }
    parse_bytesize_to_bytes(text)
        .filter(|v| *v > 0)
        .map(|_| ())
        .ok_or_else(|| format!("field `{field}` must be a byte size like `1MB` or `1024KB`"))
}

/// Parse `1MB`, `1024KB`, `512B` or plain bytes into a byte count.
/// Returns `None` for malformed input.
pub fn parse_bytesize_to_bytes(text: &str) -> Option<u64> {
    let lower = text.trim().to_ascii_lowercase().replace(' ', "");
    if lower.is_empty() {
        return None;
    }
    if let Ok(plain) = lower.parse::<u64>() {
        return Some(plain);
    }
    let (num_part, mult) = lower
        .strip_suffix("kb")
        .map(|stripped| (stripped, 1024u64))
        .or_else(|| {
            lower
                .strip_suffix("mb")
                .map(|stripped| (stripped, 1024u64 * 1024))
        })
        .or_else(|| {
            lower
                .strip_suffix("gb")
                .map(|stripped| (stripped, 1024u64 * 1024 * 1024))
        })
        .or_else(|| lower.strip_suffix('b').map(|stripped| (stripped, 1u64)))?;
    let num: f64 = num_part.parse().ok()?;
    if num < 0.0 {
        return None;
    }
    Some((num * mult as f64) as u64)
}

/// Rates are `infinity` or `<n>/s` (integer or float count per second).
fn validate_rate(field: &str, text: &str) -> Result<(), String> {
    if text.len() > broker_config::MAX_RETAINER_TEXT_LEN {
        return Err(format!(
            "field `{field}` exceeds maximum length of {} bytes",
            broker_config::MAX_RETAINER_TEXT_LEN
        ));
    }
    let lower = text.trim().to_ascii_lowercase();
    if lower == "infinity" {
        return Ok(());
    }
    let num_part = lower
        .strip_suffix("/s")
        .ok_or_else(|| format!("field `{field}` must be a rate like `1000/s` or `infinity`"))?;
    let num: f64 = num_part
        .parse()
        .map_err(|_| format!("field `{field}` must be a rate like `1000/s` or `infinity`"))?;
    if num < 0.0 {
        return Err(format!("field `{field}` must not be negative"));
    }
    Ok(())
}

/// `GET /mqtt/retainer/message/{topic}`: exact retained lookup.
///
/// The path parameter arrives percent-decoded, so this is a plain exact
/// comparison with no wildcard or prefix matching. One short read lock
/// and at most one message clone per request; the delivery path is never
/// touched. Unknown topics (including wildcard or otherwise invalid
/// names, which can never be stored) read as `NOT_FOUND`.
pub async fn get_retainer_message(
    State(state): State<ApiState>,
    Path(topic_raw): Path<String>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
) -> Response {
    let topic = match broker_protocol::Topic::new(topic_raw.clone()) {
        Ok(valid) => valid,
        Err(_) => {
            return crate::errors::ApiError::NotFound("message not found".to_string())
                .into_response();
        }
    };
    let result = match crate::v5::connectors::caller_tenant(caller.as_ref()) {
        Some(tenant) => state.retained.get_retained_in_tenant(&topic, tenant).await,
        None => state.retained.get_retained(&topic).await,
    };
    match result {
        Ok(Some(stored)) => {
            let body = retained_detail_json(&stored);
            (StatusCode::OK, Json(body)).into_response()
        }
        Ok(None) => {
            crate::errors::ApiError::NotFound("message not found".to_string()).into_response()
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "code": "INTERNAL_ERROR",
                "message": error.to_string(),
            })),
        )
            .into_response(),
    }
}

/// `GET /mqtt/retainer/messages`: paged list of stored retained messages.
///
/// Reads the whole store with the `#` filter (already topic-sorted by the
/// store) and renders only the requested page through the shared W0
/// paging helper (`page`/`limit` plus `meta { page, limit, count,
/// hasnext }`). Malformed `page`/`limit` fall back to defaults via
/// [`PageParams`]; an empty store reads as an empty page, never an error.
/// One bounded scan per request (at most
/// [`broker_storage::MAX_RETAINED_MESSAGES`] clones under short store
/// locks); delivery never waits on it and no new buffering is added to
/// fan-out or fan-in.
pub async fn list_retainer_messages(
    State(state): State<ApiState>,
    params: PageParams,
    query: RetainerMessagesQuery,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
) -> Response {
    let filter = match query.topic.as_deref() {
        None | Some("") => match broker_protocol::TopicFilter::new("#") {
            Ok(valid) => valid,
            Err(_) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({
                        "code": "INTERNAL_ERROR",
                        "message": "failed to create topic filter",
                    })),
                )
                    .into_response();
            }
        },
        Some(raw) => match broker_protocol::TopicFilter::new(raw) {
            Ok(valid) => valid,
            Err(error) => {
                return crate::errors::ApiError::BadRequest(error.to_string()).into_response()
            }
        },
    };
    let find_result = match crate::v5::connectors::caller_tenant(caller.as_ref()) {
        Some(tenant) => {
            state
                .retained
                .find_matching_in_tenant(&filter, tenant)
                .await
        }
        None => state.retained.find_matching(&filter).await,
    };
    let matched = match find_result {
        Ok(rows) => rows,
        Err(error) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "code": "INTERNAL_ERROR",
                    "message": error.to_string(),
                })),
            )
                .into_response();
        }
    };
    let total = matched.len();
    let page_items = paginate(&matched, params.page, params.limit);
    let data: Vec<serde_json::Value> = page_items.iter().map(retained_detail_json).collect();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "data": data,
            "meta": meta_page(params.page, params.limit, total),
        })),
    )
        .into_response()
}

/// `DELETE /mqtt/retainer/message/{topic}`: drop one exact stored topic.
///
/// The path parameter arrives percent-decoded, so this is a plain exact
/// removal with no wildcard or prefix matching. A stored topic is removed
/// and reports success with 204; an unknown topic (including wildcard or
/// otherwise invalid names, which can never be stored) reports the
/// documented `NOT_FOUND` shape instead of success. Management-plane only:
/// one short read plus at most one write, then a bounded recount for the
/// retained gauge; delivery never waits on it.
pub async fn delete_retainer_message(
    State(state): State<ApiState>,
    Path(topic_raw): Path<String>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
) -> Response {
    let topic = match broker_protocol::Topic::new(topic_raw) {
        Ok(valid) => valid,
        Err(_) => {
            return crate::errors::ApiError::NotFound("message not found".to_string())
                .into_response();
        }
    };
    let tenant = crate::v5::connectors::caller_tenant(caller.as_ref());
    let lookup_result = match tenant {
        Some(tenant) => state.retained.get_retained_in_tenant(&topic, tenant).await,
        None => state.retained.get_retained(&topic).await,
    };
    let stored = match lookup_result {
        Ok(value) => value,
        Err(error) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "code": "INTERNAL_ERROR",
                    "message": error.to_string(),
                })),
            )
                .into_response();
        }
    };
    if stored.is_none() {
        return crate::errors::ApiError::NotFound("message not found".to_string()).into_response();
    }
    let clear_result = match tenant {
        Some(tenant) => {
            state
                .retained
                .clear_retained_in_tenant(&topic, tenant)
                .await
        }
        None => state.retained.clear_retained(&topic).await,
    };
    if let Err(error) = clear_result {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "code": "INTERNAL_ERROR",
                "message": error.to_string(),
            })),
        )
            .into_response();
    }
    sync_retained_count(&state).await;
    StatusCode::NO_CONTENT.into_response()
}

/// `DELETE /mqtt/retainer/messages`: drop every stored retained message.
///
/// Always reports success with 204, even when nothing is stored. The clear
/// itself is one bounded iteration over the `#` snapshot (at most
/// [`broker_storage::MAX_RETAINED_MESSAGES`] short-lock clears), followed
/// by a bounded recount so the retained gauge stays exact. Query strings
/// (including unknown keys) are ignored by design. Management-plane only;
/// no work on fan-out or fan-in.
pub async fn clear_retainer_messages(State(state): State<ApiState>) -> Response {
    let filter = match broker_protocol::TopicFilter::new("#") {
        Ok(valid) => valid,
        Err(_) => {
            return StatusCode::NO_CONTENT.into_response();
        }
    };
    if let Ok(matched) = state.retained.find_matching(&filter).await {
        for stored in &matched {
            let _ = state.retained.clear_retained(&stored.topic).await;
        }
    }
    sync_retained_count(&state).await;
    StatusCode::NO_CONTENT.into_response()
}

/// Recount retained topics across all tenants into the stats gauge after
/// a management delete. Delivery never waits on it.
async fn sync_retained_count(state: &ApiState) {
    if let Ok(count) = state.retained.count_retained().await {
        state.stats.set_retained(count as u64);
    }
}

/// Render one stored message in the documented detail shape.
///
/// `msgid` is a deterministic 32-hex digest of topic and payload (the
/// store keeps no GUID); `publish_at` is the instant recorded where the
/// message was already being written, omitted for entries that predate
/// timestamp recording rather than substituted; `from_clientid`/
/// `from_username` are empty when the store keeps no origin. `payload`
/// is base64 so arbitrary bytes survive JSON.
fn retained_detail_json(stored: &broker_storage::StoredMessage) -> serde_json::Value {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let payload_b64 = STANDARD.encode(stored.payload.as_ref());
    let mut map = serde_json::Map::with_capacity(7);
    map.insert(
        "msgid".to_string(),
        serde_json::Value::from(msgid_for(stored.topic.as_str(), stored.payload.as_ref())),
    );
    map.insert(
        "topic".to_string(),
        serde_json::Value::from(stored.topic.as_str()),
    );
    map.insert(
        "qos".to_string(),
        serde_json::Value::from(u8::from(stored.qos)),
    );
    if let Some(ms) = stored.publish_at_ms {
        map.insert(
            "publish_at".to_string(),
            serde_json::Value::from(format_rfc3339_ms(ms)),
        );
    }
    map.insert("from_clientid".to_string(), serde_json::Value::from(""));
    map.insert("from_username".to_string(), serde_json::Value::from(""));
    map.insert("payload".to_string(), serde_json::Value::from(payload_b64));
    serde_json::Value::Object(map)
}

/// Deterministic 32-hex id from topic and payload bytes (FNV-1a twice
/// with different seeds). Stable across reads so tests can re-fetch the
/// same id without the store keeping a GUID.
fn msgid_for(topic: &str, payload: &[u8]) -> String {
    let first = fnv1a(topic.as_bytes(), 0xcbf29ce484222325, payload);
    let second = fnv1a(topic.as_bytes(), 0x84222325cbf29ce4, payload);
    format!("{first:016X}{second:016X}")
}

fn fnv1a(topic: &[u8], mut hash: u64, payload: &[u8]) -> u64 {
    for byte in topic.iter().chain(payload.iter()) {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn standalone_state() -> ApiState {
        let engine = std::sync::Arc::new(broker_rules::RuleEngine::new(
            16,
            broker_rules::BackpressurePolicy::DropOldest,
        ));
        ApiState::standalone(engine)
    }

    async fn response_parts(response: Response) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("retainer body is small and readable");
        let body: serde_json::Value =
            serde_json::from_slice(&bytes).expect("retainer body is JSON");
        (status, body)
    }

    #[tokio::test]
    async fn config_round_trip_read_write_read() {
        let state = standalone_state();
        let (status, before) =
            response_parts(get_retainer_config(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(before["enable"], serde_json::json!(true));
        assert_eq!(before["max_payload_size"], serde_json::json!("1MB"));
        assert_eq!(before["backend"]["storage_type"], serde_json::json!("ram"));

        let update = serde_json::json!({
            "max_payload_size": "2MB",
            "backend": {"storage_type": "ram", "max_retained_messages": 10},
        });
        let body = Bytes::from(serde_json::to_vec(&update).expect("update is JSON"));
        let (status, after) =
            response_parts(put_retainer_config(State(state.clone()), body).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(after["max_payload_size"], serde_json::json!("2MB"));
        assert_eq!(after["backend"]["storage_type"], serde_json::json!("ram"));
        assert_eq!(
            after["backend"]["max_retained_messages"],
            serde_json::json!(10)
        );

        let (status, reread) =
            response_parts(get_retainer_config(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reread, after);
    }

    #[tokio::test]
    async fn invalid_update_is_rejected_without_applying() {
        let state = standalone_state();
        let (status, before) =
            response_parts(get_retainer_config(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);

        for bad in [
            serde_json::json!({"enable": "yes"}),
            serde_json::json!({"max_payload_size": "huge"}),
            serde_json::json!({"backend": {"storage_type": "tape"}}),
            serde_json::json!({"backend": {"storage_type": "disc"}}),
            serde_json::json!({"unknown_field": true}),
            serde_json::json!({"flow_control": {"unknown_field": 1}}),
            serde_json::json!({"backend": {"unknown_field": 1}}),
            serde_json::json!({"backend": {"max_retained_messages": -1}}),
            serde_json::json!({"delivery_rate": "fast"}),
            serde_json::json!({"msg_expiry_interval": ""}),
            serde_json::json!({}),
            serde_json::json!([]),
        ] {
            let body = Bytes::from(serde_json::to_vec(&bad).expect("bad body is JSON"));
            let (status, err) =
                response_parts(put_retainer_config(State(state.clone()), body).await).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "body {bad} must be rejected"
            );
            assert_eq!(err["code"], serde_json::json!("UPDATE_FAILED"));
        }

        let (status, reread) =
            response_parts(get_retainer_config(State(state.clone())).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reread, before, "failed writes must not apply");
    }

    #[tokio::test]
    async fn retained_hit_and_miss_over_real_store() {
        use broker_protocol::{QoS, Topic};

        let state = standalone_state();
        let topic = Topic::new("conf/retainer/w128-1").expect("valid topic");
        state
            .retained
            .set_retained(
                topic.clone(),
                QoS::AtLeastOnce,
                bytes::Bytes::from("hello-w128"),
                None,
            )
            .await
            .expect("store retained");

        let (status, body) = response_parts(
            get_retainer_message(
                State(state.clone()),
                Path("conf/retainer/w128-1".to_string()),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["topic"], serde_json::json!("conf/retainer/w128-1"));
        assert_eq!(body["qos"], serde_json::json!(1));
        assert!(body.get("msgid").and_then(|v| v.as_str()).is_some());
        assert!(body.get("publish_at").and_then(|v| v.as_str()).is_some());
        // Payload is base64 of the stored bytes.
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let decoded = STANDARD
            .decode(body["payload"].as_str().expect("payload is string"))
            .expect("payload is base64");
        assert_eq!(decoded, b"hello-w128");

        let (status, err) = response_parts(
            get_retainer_message(
                State(state),
                Path("conf/retainer/unknown".to_string()),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(err["code"], serde_json::json!("NOT_FOUND"));
    }

    #[tokio::test]
    async fn list_delete_clear_flow_over_real_store() {
        use broker_protocol::{QoS, Topic};

        let state = standalone_state();
        for (topic, payload) in [
            ("conf/retainer/w129-a", "hello-a"),
            ("conf/retainer/w129-b", "hello-b"),
        ] {
            state
                .retained
                .set_retained(
                    Topic::new(topic).expect("valid topic"),
                    QoS::AtLeastOnce,
                    bytes::Bytes::from(payload),
                    None,
                )
                .await
                .expect("store retained");
        }

        // List sees both stored topics in topic order with the documented fields.
        let (status, body) = response_parts(
            list_retainer_messages(
                State(state.clone()),
                PageParams {
                    page: 1,
                    limit: 100,
                },
                RetainerMessagesQuery::default(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["meta"]["count"], serde_json::json!(2));
        assert_eq!(body["meta"]["hasnext"], serde_json::json!(false));
        let topics: Vec<&str> = body["data"]
            .as_array()
            .expect("data is an array")
            .iter()
            .map(|row| row["topic"].as_str().expect("topic is a string"))
            .collect();
        assert_eq!(topics, vec!["conf/retainer/w129-a", "conf/retainer/w129-b"]);
        for row in body["data"].as_array().expect("data is an array") {
            assert!(row.get("msgid").and_then(|v| v.as_str()).is_some());
            assert!(row.get("publish_at").and_then(|v| v.as_str()).is_some());
            assert_eq!(row["qos"], serde_json::json!(1));
            assert!(row["payload"].as_str().is_some());
        }

        // W0 paging slices after filtering: page 1 of limit 1 has more to come.
        let (status, first) = response_parts(
            list_retainer_messages(
                State(state.clone()),
                PageParams { page: 1, limit: 1 },
                RetainerMessagesQuery::default(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["meta"]["count"], serde_json::json!(2));
        assert_eq!(first["meta"]["hasnext"], serde_json::json!(true));
        assert_eq!(first["data"].as_array().expect("data").len(), 1);
        let (status, second) = response_parts(
            list_retainer_messages(
                State(state.clone()),
                PageParams { page: 2, limit: 1 },
                RetainerMessagesQuery::default(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(second["meta"]["hasnext"], serde_json::json!(false));
        assert_eq!(second["data"].as_array().expect("data").len(), 1);
        assert_ne!(first["data"][0]["topic"], second["data"][0]["topic"]);

        // Delete one exact topic: 204, then the single read misses it.
        let response = delete_retainer_message(
            State(state.clone()),
            Path("conf/retainer/w129-a".to_string()),
            None,
        )
        .await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        let (status, err) = response_parts(
            get_retainer_message(
                State(state.clone()),
                Path("conf/retainer/w129-a".to_string()),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(err["code"], serde_json::json!("NOT_FOUND"));

        // Deleting it again misses, as does an invalid name that can never be stored.
        let response = delete_retainer_message(
            State(state.clone()),
            Path("conf/retainer/w129-a".to_string()),
            None,
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let response =
            delete_retainer_message(State(state.clone()), Path("#".to_string()), None).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        // One topic remains listed and the gauge recounts to one.
        let (status, body) = response_parts(
            list_retainer_messages(
                State(state.clone()),
                PageParams {
                    page: 1,
                    limit: 100,
                },
                RetainerMessagesQuery::default(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["meta"]["count"], serde_json::json!(1));
        assert_eq!(
            body["data"][0]["topic"],
            serde_json::json!("conf/retainer/w129-b")
        );
        assert_eq!(state.stats.retained(), 1);

        // Clearing removes the rest; the list then reads empty and the gauge is exact.
        let response = clear_retainer_messages(State(state.clone())).await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        let (status, body) = response_parts(
            list_retainer_messages(
                State(state.clone()),
                PageParams {
                    page: 1,
                    limit: 100,
                },
                RetainerMessagesQuery::default(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"], serde_json::json!([]));
        assert_eq!(body["meta"]["count"], serde_json::json!(0));
        assert_eq!(body["meta"]["hasnext"], serde_json::json!(false));
        assert_eq!(state.stats.retained(), 0);

        // Clearing an empty store still reports success.
        let response = clear_retainer_messages(State(state)).await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[test]
    fn bytesize_and_rate_parsers_accept_documented_shapes() {
        assert_eq!(parse_bytesize_to_bytes("1MB"), Some(1_048_576));
        assert_eq!(parse_bytesize_to_bytes("1024KB"), Some(1_048_576));
        assert_eq!(parse_bytesize_to_bytes("512B"), Some(512));
        assert!(parse_bytesize_to_bytes("huge").is_none());
        assert!(validate_rate("delivery_rate", "1000/s").is_ok());
        assert!(validate_rate("delivery_rate", "infinity").is_ok());
        assert!(validate_rate("delivery_rate", "fast").is_err());
        assert!(validate_duration("msg_expiry_interval", "0s").is_ok());
        assert!(validate_duration("msg_expiry_interval", "5m").is_ok());
        assert!(validate_duration("msg_expiry_interval", "").is_err());
    }

    #[test]
    fn rfc3339_ms_round_trips_known_instant() {
        // 2026-09-20T00:00:00.000Z is 1_789_862_400_000 ms after the epoch.
        let rendered = format_rfc3339_ms(1_789_862_400_000);
        assert_eq!(rendered, "2026-09-20T00:00:00.000Z");
        assert_eq!(parse_rfc3339_ms(&rendered), Some(1_789_862_400_000));
        // Second precision without millis still parses.
        assert_eq!(
            parse_rfc3339_ms("2026-09-20T00:00:00Z"),
            Some(1_789_862_400_000)
        );
        assert!(parse_rfc3339_ms("not-a-time").is_none());
    }

    #[tokio::test]
    async fn retained_publish_at_is_store_time_not_a_constant() {
        use broker_protocol::{QoS, Topic};

        let state = standalone_state();
        let before = now_ms();
        let topic = Topic::new("conf/retainer/b110-time").expect("valid topic");
        state
            .retained
            .set_retained(
                topic.clone(),
                QoS::AtLeastOnce,
                bytes::Bytes::from("hello-b110"),
                None,
            )
            .await
            .expect("store retained");
        let after = now_ms();

        let (status, body) = response_parts(
            get_retainer_message(
                State(state.clone()),
                Path("conf/retainer/b110-time".to_string()),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let published = body
            .get("publish_at")
            .and_then(|v| v.as_str())
            .expect("stored entry carries publish_at");
        assert_ne!(published, "2026-09-20T00:00:00Z");
        assert_ne!(published, "2026-09-13T21:00:00Z");
        let parsed = parse_rfc3339_ms(published).expect("publish_at is RFC3339");
        assert!(
            parsed >= before.saturating_sub(1000) && parsed <= after + 1000,
            "publish_at {published} ({parsed}) must be the store time [{before}, {after}]"
        );

        // The list renders the same recorded instant, not a constant.
        let (status, listed) = response_parts(
            list_retainer_messages(
                State(state),
                PageParams {
                    page: 1,
                    limit: 100,
                },
                RetainerMessagesQuery::default(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let row = &listed["data"][0];
        assert_eq!(
            row["publish_at"].as_str(),
            Some(published),
            "list and detail must agree on the recorded instant"
        );
    }

    #[test]
    fn retained_detail_omits_publish_at_without_recorded_time() {
        use broker_protocol::{QoS, Topic};

        let stored = broker_storage::StoredMessage {
            offset: 0,
            topic: Topic::new("conf/retainer/legacy").expect("valid topic"),
            qos: QoS::AtLeastOnce,
            retain: true,
            payload: bytes::Bytes::from_static(b"old"),
            publish_at_ms: None,
            message_expiry_interval: None,
            v5_props: broker_storage::StoredV5Props::default(),
        };
        let rendered = retained_detail_json(&stored);
        assert!(
            rendered.get("publish_at").is_none(),
            "entries predating timestamp recording must omit publish_at: {rendered}"
        );
        assert_eq!(rendered["topic"], serde_json::json!("conf/retainer/legacy"));
    }

    fn unique_retainer_dir(tag: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "indramqtt-retainer-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create retainer test dir");
        dir
    }

    #[tokio::test]
    async fn oversized_padded_strings_return_400_without_mutation() {
        let dir = unique_retainer_dir("oversized");
        let registry = Arc::new(broker_config::ConfigRegistry::load(&dir).expect("load registry"));
        let state = standalone_state();
        state.retainer_config.seed_from_registry(&registry);

        let pad = " ".repeat(broker_config::MAX_RETAINER_TEXT_LEN);
        for bad in [
            serde_json::json!({ "enable": false, "msg_expiry_interval": format!("{pad}10s") }),
            serde_json::json!({ "enable": false, "msg_expiry_interval_override": format!("{pad}disabled") }),
            serde_json::json!({ "enable": false, "msg_clear_interval": format!("{pad}5m") }),
            serde_json::json!({ "enable": false, "flow_control": { "batch_deliver_limiter": format!("{pad}1000/s") } }),
            serde_json::json!({ "enable": false, "max_payload_size": format!("{pad}1MB") }),
            serde_json::json!({ "enable": false, "delivery_rate": format!("{pad}500/s") }),
            serde_json::json!({ "enable": false, "max_publish_rate": format!("{pad}500/s") }),
        ] {
            let body = Bytes::from(serde_json::to_vec(&bad).expect("bad body JSON"));
            let (status, err) =
                response_parts(put_retainer_config(State(state.clone()), body).await).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "oversized body {bad} must return 400"
            );
            assert_eq!(err["code"], serde_json::json!("UPDATE_FAILED"));
            assert!(
                state.retainer_config.get().enable,
                "in-memory enable must stay true"
            );
            assert!(
                state.retainer_config.is_enabled(),
                "atomic enable must stay true"
            );
            assert!(
                registry.snapshot().retainer.enable,
                "registry enable must stay true"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn replace_save_failure_rolls_back_registry_and_keeps_memory_unchanged() {
        let dir = unique_retainer_dir("save-fail");
        let registry = Arc::new(broker_config::ConfigRegistry::load(&dir).expect("load registry"));
        let state = standalone_state();
        state.retainer_config.seed_from_registry(&registry);

        let state_file = dir.join("state.toml");
        let _ = std::fs::remove_file(&state_file);
        std::fs::create_dir(&state_file).expect("replace state.toml with dir to force EISDIR");

        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "enable": false,
                "max_payload_size": "2MB",
            }))
            .expect("json"),
        );
        let (status, err) =
            response_parts(put_retainer_config(State(state.clone()), body).await).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(err["code"], serde_json::json!("UPDATE_FAILED"));
        assert!(
            state.retainer_config.get().enable,
            "memory must stay unchanged"
        );
        assert_eq!(state.retainer_config.get().max_payload_size, "1MB");
        assert!(
            state.retainer_config.is_enabled(),
            "atomic flag must stay unchanged"
        );
        assert!(
            registry.snapshot().retainer.enable,
            "registry must roll back"
        );
        assert_eq!(registry.snapshot().retainer.max_payload_size, "1MB");

        let mut direct = state.retainer_config.get();
        direct.enable = false;
        assert!(state.retainer_config.replace(direct).is_err());
        assert!(state.retainer_config.get().enable);
        assert!(state.retainer_config.is_enabled());
        assert!(registry.snapshot().retainer.enable);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn retainer_all_fields_persist_to_state_toml_and_reload() {
        let dir = unique_retainer_dir("persist-all");
        let registry = Arc::new(broker_config::ConfigRegistry::load(&dir).expect("load registry"));
        let state = standalone_state();
        state.retainer_config.seed_from_registry(&registry);

        let update = serde_json::json!({
            "enable": false,
            "msg_expiry_interval": "30s",
            "msg_expiry_interval_override": "60s",
            "allow_never_expire": false,
            "msg_clear_interval": "10m",
            "msg_clear_limit": 1234,
            "flow_control": {
                "batch_read_number": 25,
                "batch_deliver_number": 50,
                "batch_deliver_limiter": "500/s",
            },
            "max_payload_size": "2MB",
            "stop_publish_clear_msg": true,
            "delivery_rate": "250/s",
            "max_publish_rate": "750/s",
            "backend": {
                "type": "built_in_database",
                "storage_type": "ram",
                "max_retained_messages": 99,
            },
        });
        let body = Bytes::from(serde_json::to_vec(&update).expect("json"));
        let (status, written) =
            response_parts(put_retainer_config(State(state.clone()), body).await).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!state.retainer_config.is_enabled());
        assert!(
            dir.join("state.toml").is_file(),
            "state.toml must be written"
        );

        let reloaded =
            Arc::new(broker_config::ConfigRegistry::load(&dir).expect("reload registry"));
        let restored_store = RetainerConfigStore::from_registry(&reloaded);
        assert!(!restored_store.is_enabled());
        assert_eq!(restored_store.get().to_json(), written);

        let cfg = restored_store.get();
        assert!(!cfg.enable);
        assert_eq!(cfg.msg_expiry_interval, "30s");
        assert_eq!(cfg.msg_expiry_interval_override, "60s");
        assert!(!cfg.allow_never_expire);
        assert_eq!(cfg.msg_clear_interval, "10m");
        assert_eq!(cfg.msg_clear_limit, 1234);
        assert_eq!(cfg.flow_control.batch_read_number, 25);
        assert_eq!(cfg.flow_control.batch_deliver_number, 50);
        assert_eq!(cfg.flow_control.batch_deliver_limiter, "500/s");
        assert_eq!(cfg.max_payload_size, "2MB");
        assert!(cfg.stop_publish_clear_msg);
        assert_eq!(cfg.delivery_rate, "250/s");
        assert_eq!(cfg.max_publish_rate, "750/s");
        assert_eq!(cfg.backend.storage_type, "ram");
        assert_eq!(cfg.backend.max_retained_messages, 99);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
