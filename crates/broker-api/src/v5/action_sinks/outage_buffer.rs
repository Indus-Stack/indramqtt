//! Bounded 3-tier FIFO outage buffer and background timer resend worker (`CN0-03` / `B11`).
//!
//! Records whose delivery failed with a retryable error are buffered in strict FIFO order
//! across three tiers:
//! 1. In-memory `head` (`VecDeque`, oldest records, replayed first),
//! 2. Crash-safe disk pages (`page-{seq:020}.jsonl` with `v1` header and `page_refs` refcount),
//! 3. In-memory `tail` (`Vec`, flushed to disk at `page_size` or early at `1 MiB`).
//!
//! Hard bounds are enforced per action (`<= 4 MiB` combined RAM, `<= 1024` memory records,
//! `<= 32 MiB` disk, `<= 65_536` disk records) and per tenant (`<= 128 MiB` aggregate disk
//! across all actions via a shared `AtomicU64`). Overflow evicts strictly oldest-first and
//! counts every dropped record.

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use base64::Engine as _;
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic};
use broker_rules::action_counters::RuleActionCounters;
use broker_rules::ActionMetrics;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Maximum in-memory record count in `head`.
pub(crate) const MAX_MEMORY_RECORDS: usize = 1024;
/// Maximum combined in-memory bytes (`head_bytes + tail_bytes`) per action (4 MiB).
pub(crate) const MAX_MEMORY_BYTES: usize = 4 * 1024 * 1024;
/// Default number of records per disk spill page.
pub(crate) const DEFAULT_PAGE_SIZE: usize = 256;
/// Early flush threshold for the in-memory write `tail` (1 MiB).
pub(crate) const EARLY_TAIL_FLUSH_BYTES: usize = 1024 * 1024;
/// Maximum disk-spilled records per action.
pub(crate) const MAX_DISK_RECORDS: usize = 65_536;
/// Maximum disk-spilled bytes per action (32 MiB).
pub(crate) const MAX_DISK_BYTES: usize = 32 * 1024 * 1024;
/// Aggregate disk quota per tenant across all actions (128 MiB).
pub(crate) const TENANT_MAX_DISK_BYTES: u64 = 128 * 1024 * 1024;
/// Default resend worker tick interval (2 s).
pub(crate) const DEFAULT_RESEND_INTERVAL_MS: u64 = 2_000;
/// Minimum allowed resend interval after server-side clamping (500 ms).
pub(crate) const MIN_RESEND_INTERVAL_MS: u64 = 500;
/// Maximum exponential backoff interval while a target stays down (15 s).
pub(crate) const MAX_RESEND_BACKOFF_MS: u64 = 15_000;

/// Per-entry in-memory overhead accounting.
const ENTRY_OVERHEAD_BYTES: usize = 64;
/// First sequence number for newly written pages; persisted head pages at close
/// count down from below the oldest existing page so they replay first.
const SEQ_BASE: u64 = 1 << 40;
/// Current on-disk page format version.
const FORMAT_VERSION: &str = "v1";

/// Bounded configuration for one action's outage buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutageBufferConfig {
    pub max_memory_records: usize,
    pub max_memory_bytes: usize,
    pub page_size: usize,
    pub early_tail_flush_bytes: usize,
    pub max_disk_records: usize,
    pub max_disk_bytes: usize,
    pub resend_interval: Duration,
    pub max_resend_backoff: Duration,
    pub tenant_disk_limit: u64,
    pub request_ttl: Option<Duration>,
}

impl Default for OutageBufferConfig {
    fn default() -> Self {
        Self {
            max_memory_records: MAX_MEMORY_RECORDS,
            max_memory_bytes: MAX_MEMORY_BYTES,
            page_size: DEFAULT_PAGE_SIZE,
            early_tail_flush_bytes: EARLY_TAIL_FLUSH_BYTES,
            max_disk_records: MAX_DISK_RECORDS,
            max_disk_bytes: MAX_DISK_BYTES,
            resend_interval: Duration::from_millis(DEFAULT_RESEND_INTERVAL_MS),
            max_resend_backoff: Duration::from_millis(MAX_RESEND_BACKOFF_MS),
            tenant_disk_limit: TENANT_MAX_DISK_BYTES,
            request_ttl: None,
        }
    }
}

impl OutageBufferConfig {
    /// Build a server-side clamped configuration from user-supplied `resource_opts`.
    pub(crate) fn from_clamped_opts(
        buffer_memory_limit: usize,
        buffer_disk_limit: usize,
        resend_interval_ms: u64,
    ) -> Self {
        let memory_bytes = buffer_memory_limit.clamp(1, MAX_MEMORY_BYTES);
        let disk_bytes = buffer_disk_limit.min(MAX_DISK_BYTES);
        let resend_ms = resend_interval_ms.max(MIN_RESEND_INTERVAL_MS);
        let max_backoff_ms = MAX_RESEND_BACKOFF_MS.max(resend_ms);
        Self {
            max_memory_records: MAX_MEMORY_RECORDS,
            max_memory_bytes: memory_bytes,
            page_size: DEFAULT_PAGE_SIZE,
            early_tail_flush_bytes: EARLY_TAIL_FLUSH_BYTES.min(memory_bytes),
            max_disk_records: MAX_DISK_RECORDS,
            max_disk_bytes: disk_bytes,
            resend_interval: Duration::from_millis(resend_ms),
            max_resend_backoff: Duration::from_millis(max_backoff_ms),
            tenant_disk_limit: TENANT_MAX_DISK_BYTES,
            request_ttl: None,
        }
    }

    /// Attach an optional action `request_ttl` enforced during outage replay.
    pub(crate) fn with_request_ttl(mut self, request_ttl: Option<Duration>) -> Self {
        self.request_ttl = request_ttl;
        self
    }
}

/// Shared per-tenant aggregate disk usage tracker (`AtomicU64` bytes per tenant).
#[derive(Debug, Default)]
pub(crate) struct TenantDiskQuotaRegistry {
    tenants: Mutex<HashMap<String, Arc<AtomicU64>>>,
}

impl TenantDiskQuotaRegistry {
    pub(crate) fn new() -> Self {
        Self {
            tenants: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn tracker_for(&self, tenant: &str) -> Arc<AtomicU64> {
        let mut map = self
            .tenants
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(
            map.entry(tenant.to_string())
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        )
    }

    #[cfg(test)]
    pub(crate) fn current_bytes(&self, tenant: &str) -> u64 {
        let map = self
            .tenants
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(tenant)
            .map(|a| a.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Release a tenant's quota entry after all its action outage buffers are closed.
    pub(crate) fn release_tenant(&self, tenant: &str) {
        let mut map = self
            .tenants
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(counter) = map.remove(tenant) {
            counter.store(0, Ordering::Relaxed);
        }
    }
}

/// Process-wide per-tenant outage disk quota registry.
pub(crate) fn global_tenant_disk_quotas() -> &'static TenantDiskQuotaRegistry {
    static REGISTRY: OnceLock<TenantDiskQuotaRegistry> = OnceLock::new();
    REGISTRY.get_or_init(TenantDiskQuotaRegistry::new)
}

fn try_reserve_quota(tracker: &AtomicU64, limit: u64, bytes: u64) -> bool {
    if bytes == 0 {
        return true;
    }
    tracker
        .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
            let next = cur.checked_add(bytes)?;
            if next <= limit {
                Some(next)
            } else {
                None
            }
        })
        .is_ok()
}

fn release_quota(tracker: &AtomicU64, bytes: u64) {
    if bytes == 0 {
        return;
    }
    let _ = tracker.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
        Some(cur.saturating_sub(bytes))
    });
}

fn sub_saturating(counter: &AtomicU64, count: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_sub(count))
    });
}

/// Build a collision-free, traversal-proof path segment `<sanitized_prefix>_<sha256_16hex>`.
///
/// `<sanitized_prefix>` keeps only ASCII `[a-zA-Z0-9_-]` truncated to 32 bytes;
/// `<sha256_16hex>` is the first 16 lowercase hex chars of SHA-256 of the raw ID.
pub(crate) fn safe_segment(raw: &str) -> String {
    let prefix: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .take(32)
        .collect();
    let digest = Sha256::digest(raw.as_bytes());
    let mut hex16 = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex16, "{b:02x}");
    }
    format!("{prefix}_{hex16}")
}

/// Root outage cache directory for one tenant:
/// `<data_dir>/outage_cache/<tenant_prefix>_<sha256_16hex>/`.
pub(crate) fn tenant_cache_dir(data_dir: &Path, tenant: &str) -> PathBuf {
    data_dir.join("outage_cache").join(safe_segment(tenant))
}

/// Cache directory for one action:
/// `<data_dir>/outage_cache/<tenant_prefix>_<sha256_16hex>/<action_prefix>_<sha256_16hex>/`.
pub(crate) fn action_cache_dir(data_dir: &Path, tenant: &str, action_id: &str) -> PathBuf {
    tenant_cache_dir(data_dir, tenant).join(safe_segment(action_id))
}

/// Remove one action's cache directory on disk (best-effort; ignores `NotFound`).
pub(crate) fn purge_action_cache_dir(data_dir: &Path, tenant: &str, action_id: &str) {
    let dir = action_cache_dir(data_dir, tenant, action_id);
    if dir.exists() {
        if let Err(err) = std::fs::remove_dir_all(&dir) {
            tracing::warn!(path = %dir.display(), error = %err, "failed to remove action outage cache dir");
        }
    }
}

/// Remove a tenant's entire outage cache directory and release its aggregate disk quota.
///
/// Callers must stop and close all active action outage buffers for `tenant` first.
pub(crate) fn purge_tenant_cache(data_dir: &Path, tenant: &str) {
    let dir = tenant_cache_dir(data_dir, tenant);
    if dir.exists() {
        if let Err(err) = std::fs::remove_dir_all(&dir) {
            tracing::warn!(path = %dir.display(), error = %err, "failed to remove tenant outage cache dir");
        }
    }
    global_tenant_disk_quotas().release_tenant(tenant);
}

/// Classify whether a connector error is retryable (transient outage/backpressure -> buffer)
/// or non-retryable (4xx client/auth/schema/template error -> fail immediately).
pub(crate) fn is_retryable_error(error: &ConnectorError) -> bool {
    match error {
        ConnectorError::PartialBatch { source, .. } => is_retryable_error(source),
        ConnectorError::BatchPartialOutcome {
            succeeded,
            failed,
            retryable,
            source,
        } => {
            if retryable.is_empty() && (!succeeded.is_empty() || !failed.is_empty()) {
                false
            } else {
                is_retryable_error(source)
            }
        }
        ConnectorError::UnknownConnector(_) => false,
        ConnectorError::Connection(msg) => {
            let lower = msg.to_ascii_lowercase();
            // SSRF/policy denials and explicit auth/permission failures are non-retryable.
            !(lower.contains("ssrf")
                || lower.contains("blocked")
                || lower.contains("not allowed")
                || lower.contains("unauthorized")
                || lower.contains("forbidden")
                || lower.contains("authentication failed")
                || lower.contains("permission denied")
                || lower.contains("access denied")
                || lower.contains("invalid credentials"))
        }
        ConnectorError::Dispatch(msg) => {
            let lower = msg.to_ascii_lowercase();
            // Check explicit HTTP status codes first (e.g. `answered 503`, `answered 429`, `answered 400`).
            if let Some(status) = extract_http_status(&lower) {
                return status == 429 || status == 408 || (500..=599).contains(&status);
            }
            // Explicit non-retryable client/auth/schema/template errors.
            if lower.contains("unauthorized")
                || lower.contains("forbidden")
                || lower.contains("authentication")
                || lower.contains("permission denied")
                || lower.contains("access denied")
                || lower.contains("syntax error")
                || lower.contains("schema")
                || lower.contains("template")
                || lower.contains("must be utf-8")
                || lower.contains("encode failed")
                || lower.contains("malformed")
                || lower.contains("bad request")
                || lower.contains("inflight window is closed")
            {
                return false;
            }
            // Transient transport/timeout/pool/rate-limit phrases reported via Dispatch.
            lower.contains("timed out")
                || lower.contains("timeout")
                || lower.contains("connection refused")
                || lower.contains("connection reset")
                || lower.contains("broken pipe")
                || lower.contains("temporarily unavailable")
                || lower.contains("service unavailable")
                || lower.contains("too many requests")
                || lower.contains("try again")
                || lower.contains("pool")
                || lower.contains("dns")
                || lower.contains("eof")
        }
    }
}

/// Extract a 3-digit HTTP status code following common status phrasing in driver error strings.
fn extract_http_status(lower: &str) -> Option<u16> {
    for marker in ["answered ", "status ", "status=", "http ", "code "] {
        if let Some(pos) = lower.find(marker) {
            let rest = lower[pos + marker.len()..].trim_start();
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if digits.len() == 3 {
                if let Ok(code) = digits.parse::<u16>() {
                    if (100..=599).contains(&code) {
                        return Some(code);
                    }
                }
            }
        }
    }
    None
}

/// Serializable payload stored in memory and JSONL disk pages.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct OutageRecord {
    #[serde(default)]
    pub entry_id: u64,
    pub topic: String,
    pub payload_b64: String,
    pub qos: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_payload_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enqueued_at_ms: Option<i64>,
}

impl OutageRecord {
    #[cfg(test)]
    pub(crate) fn from_message(topic: &Topic, payload: &Bytes, qos: QoS) -> Self {
        Self::from_message_with_raw(topic, payload, qos, None)
    }

    pub(crate) fn from_message_with_raw(
        topic: &Topic,
        payload: &Bytes,
        qos: QoS,
        raw_payload: Option<&Bytes>,
    ) -> Self {
        Self {
            entry_id: 0,
            topic: topic.as_str().to_string(),
            payload_b64: base64::engine::general_purpose::STANDARD.encode(payload),
            qos: u8::from(qos),
            raw_payload_b64: raw_payload
                .map(|raw| base64::engine::general_purpose::STANDARD.encode(raw)),
            enqueued_at_ms: Some(chrono::Utc::now().timestamp_millis()),
        }
    }

    pub(crate) fn is_expired(&self, ttl: Duration) -> bool {
        let Some(enqueued_at_ms) = self.enqueued_at_ms else {
            return false;
        };
        let elapsed_ms = chrono::Utc::now()
            .timestamp_millis()
            .saturating_sub(enqueued_at_ms);
        let ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
        elapsed_ms >= ttl_ms
    }

    pub(crate) fn decode_raw_payload(&self) -> Option<Bytes> {
        self.raw_payload_b64.as_deref().and_then(|encoded| {
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .ok()
                .map(Bytes::from)
        })
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        // Decoded payload length is ~3/4 of base64 length; count topic + decoded payload + overhead.
        let payload_len = (self.payload_b64.len() * 3) / 4;
        let raw_len = self
            .raw_payload_b64
            .as_ref()
            .map(|b| (b.len() * 3) / 4)
            .unwrap_or(0);
        self.topic
            .len()
            .saturating_add(payload_len)
            .saturating_add(raw_len)
            .saturating_add(ENTRY_OVERHEAD_BYTES)
    }

    pub(crate) fn to_message(&self) -> Result<(Topic, Bytes, QoS), String> {
        let topic = Topic::new(&self.topic).map_err(|e| format!("invalid cached topic: {e}"))?;
        let raw = base64::engine::general_purpose::STANDARD
            .decode(&self.payload_b64)
            .map_err(|e| format!("invalid cached payload base64: {e}"))?;
        let qos = QoS::try_from(self.qos).unwrap_or(QoS::AtMostOnce);
        Ok((topic, Bytes::from(raw), qos))
    }
}

/// First line of every `page-{seq:020}.jsonl` file.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PageHeader {
    format_version: String,
    tenant: String,
    action_id: String,
}

#[derive(Debug)]
struct DiskPage {
    seq: u64,
    count: usize,
    file_bytes: u64,
}

#[derive(Debug)]
struct PageRefState {
    remaining: usize,
    file_bytes: u64,
}

#[derive(Clone)]
pub(crate) struct OutageEntry {
    pub record: OutageRecord,
    pub approx_bytes: usize,
    page_seq: Option<u64>,
    pub rule_counters: Option<RuleActionCounters>,
}

/// Result of pushing one record into `OutageBuffer`.
pub(crate) struct PushOutcome {
    /// True if the new record was accepted into the buffer.
    pub accepted: bool,
    /// True if rejected because the buffer was already closed for teardown.
    pub closed: bool,
    /// Number of previously queued records evicted oldest-first to stay within caps.
    pub evicted_count: u64,
    /// Originating rule counters for evicted records (for `record_discarded`).
    pub evicted_counters: Vec<Option<RuleActionCounters>>,
}

/// Result of purging an `OutageBuffer` on teardown.
pub(crate) struct PurgeOutcome {
    pub dropped_count: u64,
    pub dropped_counters: Vec<Option<RuleActionCounters>>,
}

/// Bounded 3-tier FIFO outage cache for one action.
pub(crate) struct OutageBuffer {
    cfg: OutageBufferConfig,
    tenant: String,
    action_id: String,
    dir: PathBuf,
    head: VecDeque<OutageEntry>,
    head_bytes: usize,
    pages: VecDeque<DiskPage>,
    tail: Vec<OutageEntry>,
    tail_bytes: usize,
    disk_records: usize,
    disk_bytes: u64,
    next_seq: u64,
    /// Monotonic identifier assigned to every record pushed or loaded with `entry_id == 0`.
    next_entry_id: u64,
    /// Active replaying pages: seq -> remaining unacknowledged records in `head` + file size.
    page_refs: HashMap<u64, PageRefState>,
    /// In-memory rule counters for pages spilled during this process lifetime.
    page_counters: HashMap<u64, Vec<Option<RuleActionCounters>>>,
    /// Shared per-tenant aggregate disk quota tracker.
    tenant_disk_used: Arc<AtomicU64>,
    /// Set to `true` on teardown/replacement before removing files or spawning a replacement worker.
    closed: bool,
    /// Total records dropped by this buffer instance due to caps or corrupt lines.
    pub dropped: u64,
}

/// Messages that `close_and_persist` could not keep on disk for the replacement worker.
#[derive(Debug, Default)]
pub(crate) struct PersistDropOutcome {
    pub(crate) dropped_queue_full: u64,
    pub(crate) dropped_resource_stopped: u64,
    pub(crate) dropped_other: u64,
    pub(crate) dropped_counters: Vec<Option<RuleActionCounters>>,
}

impl PersistDropOutcome {
    pub(crate) fn total_dropped(&self) -> u64 {
        self.dropped_queue_full + self.dropped_resource_stopped + self.dropped_other
    }
}

impl OutageBuffer {
    /// Open (or recover) an action's outage buffer at `dir`.
    pub(crate) fn open(
        cfg: OutageBufferConfig,
        tenant: String,
        action_id: String,
        dir: PathBuf,
        tenant_disk_used: Arc<AtomicU64>,
    ) -> Self {
        let mut buf = Self {
            cfg,
            tenant,
            action_id,
            dir,
            head: VecDeque::new(),
            head_bytes: 0,
            pages: VecDeque::new(),
            tail: Vec::new(),
            tail_bytes: 0,
            disk_records: 0,
            disk_bytes: 0,
            next_seq: SEQ_BASE,
            next_entry_id: 1,
            page_refs: HashMap::new(),
            page_counters: HashMap::new(),
            tenant_disk_used,
            closed: false,
            dropped: 0,
        };
        buf.adopt_pages();
        buf
    }

    pub(crate) fn len(&self) -> usize {
        self.head.len() + self.disk_records + self.tail.len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[cfg(test)]
    pub(crate) fn memory_bytes(&self) -> usize {
        self.head_bytes + self.tail_bytes
    }

    #[cfg(test)]
    pub(crate) fn disk_bytes(&self) -> u64 {
        self.disk_bytes
    }

    fn disk_enabled(&self) -> bool {
        self.cfg.max_disk_records > 0 && self.cfg.max_disk_bytes > 0
    }

    fn page_path(&self, seq: u64) -> PathBuf {
        self.dir.join(format!("page-{seq:020}.jsonl"))
    }

    fn adopt_pages(&mut self) {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return;
        };
        let mut found: Vec<u64> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("page-") && name.ends_with(".tmp") {
                let _ = std::fs::remove_file(entry.path());
                continue;
            }
            if let Some(seq) = name
                .strip_prefix("page-")
                .and_then(|s| s.strip_suffix(".jsonl"))
                .and_then(|s| s.parse::<u64>().ok())
            {
                found.push(seq);
            }
        }
        found.sort_unstable();

        for seq in found {
            let path = self.page_path(seq);
            let file_bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            let Ok(file) = std::fs::File::open(&path) else {
                continue;
            };
            let mut lines = std::io::BufReader::new(file).lines();
            let Some(Ok(first_line)) = lines.next() else {
                let _ = std::fs::remove_file(&path);
                continue;
            };
            let header = match serde_json::from_str::<PageHeader>(&first_line) {
                Ok(h) if h.format_version == FORMAT_VERSION && h.tenant == self.tenant => h,
                Ok(h) => {
                    tracing::warn!(
                        path = %path.display(),
                        version = %h.format_version,
                        header_tenant = %h.tenant,
                        expected_tenant = %self.tenant,
                        "outage buffer: rejecting page with mismatched header version or tenant"
                    );
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
                Err(err) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "outage buffer: rejecting page with corrupt header"
                    );
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
            };
            let _ = header;
            let mut valid_count = 0usize;
            for (line_idx, line_res) in lines.enumerate() {
                let Ok(line) = line_res else {
                    tracing::warn!(
                        path = %path.display(),
                        line = line_idx + 2,
                        "outage buffer: skipping unreadable JSONL line during recovery"
                    );
                    continue;
                };
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<OutageRecord>(&line) {
                    Ok(record) => {
                        if record.entry_id >= self.next_entry_id {
                            self.next_entry_id = record.entry_id.saturating_add(1);
                        }
                        valid_count += 1;
                    }
                    Err(err) => {
                        tracing::warn!(
                            path = %path.display(),
                            line = line_idx + 2,
                            error = %err,
                            "outage buffer: skipping corrupt JSONL line during recovery"
                        );
                    }
                }
            }
            if valid_count == 0 {
                let _ = std::fs::remove_file(&path);
                continue;
            }

            // Enforce per-action disk caps and per-tenant quota while adopting pages.
            // If only `max_disk_records` is exceeded, refill memory `head` from the oldest
            // recovered page first (just like pre-crash in-flight replay) before dropping.
            while self.disk_records + valid_count > self.cfg.max_disk_records
                && self.head.len() < self.cfg.max_memory_records
                && self.head_bytes < self.cfg.max_memory_bytes
                && !self.pages.is_empty()
            {
                if !self.load_oldest_page() {
                    break;
                }
            }
            while self.disk_records + valid_count > self.cfg.max_disk_records
                || self.disk_bytes + file_bytes > self.cfg.max_disk_bytes as u64
                || !try_reserve_quota(
                    &self.tenant_disk_used,
                    self.cfg.tenant_disk_limit,
                    file_bytes,
                )
            {
                let mut discarded = Vec::new();
                if self.drop_oldest_page(&mut discarded) == 0 {
                    tracing::warn!(
                        path = %path.display(),
                        file_bytes,
                        "outage buffer: dropping recovered page exceeding disk cap or tenant quota"
                    );
                    let _ = std::fs::remove_file(&path);
                    self.dropped += valid_count as u64;
                    valid_count = 0;
                    break;
                }
            }
            if valid_count == 0 {
                continue;
            }
            self.next_seq = self.next_seq.max(seq + 1);
            self.disk_records += valid_count;
            self.disk_bytes += file_bytes;
            self.pages.push_back(DiskPage {
                seq,
                count: valid_count,
                file_bytes,
            });
        }
    }

    /// Push one failed record into the bounded 3-tier FIFO buffer.
    fn assign_entry_id(&mut self, record: &mut OutageRecord) {
        if record.entry_id == 0 {
            record.entry_id = self.next_entry_id;
            self.next_entry_id = self.next_entry_id.saturating_add(1);
        } else if record.entry_id >= self.next_entry_id {
            self.next_entry_id = record.entry_id.saturating_add(1);
        }
    }

    pub(crate) fn push(
        &mut self,
        mut record: OutageRecord,
        rule_counters: Option<RuleActionCounters>,
    ) -> PushOutcome {
        if self.closed {
            return PushOutcome {
                accepted: false,
                closed: true,
                evicted_count: 0,
                evicted_counters: Vec::new(),
            };
        }
        self.assign_entry_id(&mut record);
        let approx_bytes = record.approx_bytes();
        if approx_bytes > self.cfg.max_memory_bytes {
            self.dropped += 1;
            return PushOutcome {
                accepted: false,
                closed: false,
                evicted_count: 0,
                evicted_counters: Vec::new(),
            };
        }

        let entry = OutageEntry {
            record,
            approx_bytes,
            page_seq: None,
            rule_counters,
        };

        let mut evicted_count = 0u64;
        let mut evicted_counters = Vec::new();

        if !self.disk_enabled() {
            while self.head.len() >= self.cfg.max_memory_records
                || self.head_bytes.saturating_add(entry.approx_bytes) > self.cfg.max_memory_bytes
            {
                if !self.evict_head_front(&mut evicted_count, &mut evicted_counters) {
                    break;
                }
            }
            self.head_bytes = self.head_bytes.saturating_add(entry.approx_bytes);
            self.head.push_back(entry);
            return PushOutcome {
                accepted: true,
                closed: false,
                evicted_count,
                evicted_counters,
            };
        }

        if self.pages.is_empty()
            && self.tail.is_empty()
            && self.head.len() < self.cfg.max_memory_records
            && self.head_bytes.saturating_add(entry.approx_bytes) <= self.cfg.max_memory_bytes
        {
            self.head_bytes = self.head_bytes.saturating_add(entry.approx_bytes);
            self.head.push_back(entry);
            return PushOutcome {
                accepted: true,
                closed: false,
                evicted_count,
                evicted_counters,
            };
        }

        self.tail_bytes = self.tail_bytes.saturating_add(entry.approx_bytes);
        self.tail.push(entry);

        if self.tail.len() >= self.cfg.page_size
            || self.tail_bytes >= self.cfg.early_tail_flush_bytes
            || self.head_bytes.saturating_add(self.tail_bytes) > self.cfg.max_memory_bytes
        {
            self.spill_tail(&mut evicted_count, &mut evicted_counters);
        }

        // Strict combined RAM invariant: `head_bytes + tail_bytes <= max_memory_bytes`.
        while self.head_bytes.saturating_add(self.tail_bytes) > self.cfg.max_memory_bytes {
            if !self.evict_head_front(&mut evicted_count, &mut evicted_counters)
                && !self.evict_tail_front(&mut evicted_count, &mut evicted_counters)
            {
                break;
            }
        }

        PushOutcome {
            accepted: true,
            closed: false,
            evicted_count,
            evicted_counters,
        }
    }

    fn evict_head_front(
        &mut self,
        evicted_count: &mut u64,
        evicted_counters: &mut Vec<Option<RuleActionCounters>>,
    ) -> bool {
        let Some(entry) = self.head.pop_front() else {
            return false;
        };
        self.head_bytes = self.head_bytes.saturating_sub(entry.approx_bytes);
        if let Some(seq) = entry.page_seq {
            self.decrement_page_ref(seq);
        }
        self.dropped += 1;
        *evicted_count += 1;
        evicted_counters.push(entry.rule_counters);
        true
    }

    fn evict_tail_front(
        &mut self,
        evicted_count: &mut u64,
        evicted_counters: &mut Vec<Option<RuleActionCounters>>,
    ) -> bool {
        if self.tail.is_empty() {
            return false;
        }
        let entry = self.tail.remove(0);
        self.tail_bytes = self.tail_bytes.saturating_sub(entry.approx_bytes);
        self.dropped += 1;
        *evicted_count += 1;
        evicted_counters.push(entry.rule_counters);
        true
    }

    fn decrement_page_ref(&mut self, seq: u64) {
        if let std::collections::hash_map::Entry::Occupied(mut entry) = self.page_refs.entry(seq) {
            if entry.get().remaining > 1 {
                entry.get_mut().remaining -= 1;
            } else {
                let state = entry.remove();
                let _ = std::fs::remove_file(self.page_path(seq));
                self.disk_bytes = self.disk_bytes.saturating_sub(state.file_bytes);
                release_quota(&self.tenant_disk_used, state.file_bytes);
            }
        }
    }

    fn drop_oldest_page(&mut self, evicted_counters: &mut Vec<Option<RuleActionCounters>>) -> u64 {
        let Some(page) = self.pages.pop_front() else {
            return 0;
        };
        let _ = std::fs::remove_file(self.page_path(page.seq));
        self.disk_records = self.disk_records.saturating_sub(page.count);
        self.disk_bytes = self.disk_bytes.saturating_sub(page.file_bytes);
        release_quota(&self.tenant_disk_used, page.file_bytes);
        if let Some(counters) = self.page_counters.remove(&page.seq) {
            evicted_counters.extend(counters);
        }
        let dropped = page.count as u64;
        self.dropped += dropped;
        dropped
    }

    fn serialize_page(&self, entries: &[OutageEntry]) -> std::io::Result<Vec<u8>> {
        let mut buf = Vec::with_capacity(entries.len() * 128 + 128);
        let header = PageHeader {
            format_version: FORMAT_VERSION.to_string(),
            tenant: self.tenant.clone(),
            action_id: self.action_id.clone(),
        };
        serde_json::to_writer(&mut buf, &header).map_err(std::io::Error::other)?;
        buf.push(b'\n');
        for entry in entries {
            serde_json::to_writer(&mut buf, &entry.record).map_err(std::io::Error::other)?;
            buf.push(b'\n');
        }
        Ok(buf)
    }

    fn write_page_bytes(&self, seq: u64, bytes: &[u8]) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let tmp = self.dir.join(format!("page-{seq:020}.tmp"));
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        drop(file);
        std::fs::rename(tmp, self.page_path(seq))
    }

    /// Spill `self.tail` to a new disk page, evicting strictly oldest-first if any
    /// per-action or per-tenant disk bound would be exceeded.
    fn spill_tail(
        &mut self,
        evicted_count: &mut u64,
        evicted_counters: &mut Vec<Option<RuleActionCounters>>,
    ) {
        if self.closed || self.tail.is_empty() {
            return;
        }
        let mut serialized = match self.serialize_page(&self.tail) {
            Ok(b) => b,
            Err(err) => {
                tracing::warn!(dir = %self.dir.display(), error = %err, "outage buffer: page serialization failed");
                return;
            }
        };

        // Ensure the page itself does not exceed the entire action or tenant disk limit.
        while !self.tail.is_empty()
            && (serialized.len() as u64 > self.cfg.max_disk_bytes as u64
                || serialized.len() as u64 > self.cfg.tenant_disk_limit
                || self.tail.len() > self.cfg.max_disk_records)
        {
            if !self.evict_tail_front(evicted_count, evicted_counters) {
                break;
            }
            if self.tail.is_empty() {
                return;
            }
            serialized = match self.serialize_page(&self.tail) {
                Ok(b) => b,
                Err(_) => return,
            };
        }
        if self.tail.is_empty() {
            return;
        }

        let mut needed_bytes = serialized.len() as u64;
        let mut quota_reserved = false;

        loop {
            let fits_action_records =
                self.disk_records + self.tail.len() <= self.cfg.max_disk_records;
            let fits_action_bytes =
                self.disk_bytes + needed_bytes <= self.cfg.max_disk_bytes as u64;
            if fits_action_records
                && fits_action_bytes
                && try_reserve_quota(
                    &self.tenant_disk_used,
                    self.cfg.tenant_disk_limit,
                    needed_bytes,
                )
            {
                quota_reserved = true;
                break;
            }

            // When only the disk record count cap is reached (bytes & tenant quota
            // still have room), rotate the oldest disk page into memory head after
            // evicting oldest head records — matching rekuiper's crash-safe rotation.
            if !fits_action_records
                && fits_action_bytes
                && !self.pages.is_empty()
                && self.cfg.max_memory_records >= self.cfg.page_size
            {
                let evict_n = self.cfg.page_size.min(self.head.len());
                for _ in 0..evict_n {
                    self.evict_head_front(evicted_count, evicted_counters);
                }
                if self.load_oldest_page() {
                    while self.head.len() > self.cfg.max_memory_records
                        || self.head_bytes.saturating_add(self.tail_bytes)
                            > self.cfg.max_memory_bytes
                    {
                        if !self.evict_head_front(evicted_count, evicted_counters) {
                            break;
                        }
                    }
                    continue;
                }
            }

            // Otherwise (byte cap or tenant quota reached), drop strictly oldest-first:
            // head -> oldest disk page -> oldest tail.
            if self.evict_head_front(evicted_count, evicted_counters) {
                continue;
            }
            let page_dropped = self.drop_oldest_page(evicted_counters);
            if page_dropped > 0 {
                *evicted_count += page_dropped;
                continue;
            }
            if self.evict_tail_front(evicted_count, evicted_counters) {
                if self.tail.is_empty() {
                    return;
                }
                serialized = match self.serialize_page(&self.tail) {
                    Ok(b) => b,
                    Err(_) => return,
                };
                needed_bytes = serialized.len() as u64;
                continue;
            }
            break;
        }

        if !quota_reserved || self.tail.is_empty() {
            return;
        }

        let seq = self.next_seq;
        let entries = std::mem::take(&mut self.tail);
        self.tail_bytes = 0;

        match self.write_page_bytes(seq, &serialized) {
            Ok(()) => {
                let count = entries.len();
                let counters: Vec<Option<RuleActionCounters>> =
                    entries.into_iter().map(|e| e.rule_counters).collect();
                self.next_seq += 1;
                self.disk_records += count;
                self.disk_bytes += needed_bytes;
                self.pages.push_back(DiskPage {
                    seq,
                    count,
                    file_bytes: needed_bytes,
                });
                if counters.iter().any(Option::is_some) {
                    self.page_counters.insert(seq, counters);
                }
            }
            Err(err) => {
                release_quota(&self.tenant_disk_used, needed_bytes);
                tracing::warn!(
                    dir = %self.dir.display(),
                    error = %err,
                    "outage buffer: disk page write failed; falling back to bounded memory"
                );
                for entry in entries {
                    self.head_bytes = self.head_bytes.saturating_add(entry.approx_bytes);
                    self.head.push_back(entry);
                }
                while self.head.len() > self.cfg.max_memory_records
                    || self.head_bytes > self.cfg.max_memory_bytes
                {
                    if !self.evict_head_front(evicted_count, evicted_counters) {
                        break;
                    }
                }
            }
        }
    }

    /// Load the oldest disk page into `self.head`, keeping the page file on disk until
    /// every loaded record is acknowledged via `pop_front` (crash-safe replay).
    fn load_oldest_page(&mut self) -> bool {
        let Some(page) = self.pages.pop_front() else {
            return false;
        };
        let path = self.page_path(page.seq);
        self.disk_records = self.disk_records.saturating_sub(page.count);
        let mut stored_counters = self
            .page_counters
            .remove(&page.seq)
            .unwrap_or_default()
            .into_iter();

        let mut loaded = 0usize;
        if let Ok(file) = std::fs::File::open(&path) {
            let mut lines = std::io::BufReader::new(file).lines();
            // Skip header line (already validated on write or adopt_pages).
            let _ = lines.next();
            for (line_idx, line_res) in lines.enumerate() {
                let Ok(line) = line_res else {
                    tracing::warn!(
                        path = %path.display(),
                        line = line_idx + 2,
                        "outage buffer: skipping unreadable line during page load"
                    );
                    continue;
                };
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<OutageRecord>(&line) {
                    Ok(mut record) => {
                        self.assign_entry_id(&mut record);
                        let approx_bytes = record.approx_bytes();
                        let rule_counters = stored_counters.next().flatten();
                        self.head_bytes = self.head_bytes.saturating_add(approx_bytes);
                        self.head.push_back(OutageEntry {
                            record,
                            approx_bytes,
                            page_seq: Some(page.seq),
                            rule_counters,
                        });
                        loaded += 1;
                    }
                    Err(err) => {
                        tracing::warn!(
                            path = %path.display(),
                            line = line_idx + 2,
                            error = %err,
                            "outage buffer: skipping corrupt record during page load"
                        );
                    }
                }
            }
        }

        self.dropped += page.count.saturating_sub(loaded) as u64;
        if loaded > 0 {
            self.page_refs.insert(
                page.seq,
                PageRefState {
                    remaining: loaded,
                    file_bytes: page.file_bytes,
                },
            );
        } else {
            let _ = std::fs::remove_file(&path);
            self.disk_bytes = self.disk_bytes.saturating_sub(page.file_bytes);
            release_quota(&self.tenant_disk_used, page.file_bytes);
        }
        true
    }

    /// Peek the oldest cached record (refilling `head` from disk or `tail` if empty).
    pub(crate) fn front(&mut self) -> Option<&OutageEntry> {
        if self.closed {
            return None;
        }
        if self.head.is_empty() && !self.load_oldest_page() && !self.tail.is_empty() {
            let drained = std::mem::take(&mut self.tail);
            self.tail_bytes = 0;
            for entry in drained {
                self.head_bytes = self.head_bytes.saturating_add(entry.approx_bytes);
                self.head.push_back(entry);
            }
        }
        self.head.front()
    }

    /// Acknowledge and remove the oldest cached record after a successful resend (or non-retryable fail).
    pub(crate) fn pop_front(&mut self) -> Option<OutageEntry> {
        if self.closed {
            return None;
        }
        self.front()?;
        let entry = self.head.pop_front()?;
        self.head_bytes = self.head_bytes.saturating_sub(entry.approx_bytes);
        if let Some(seq) = entry.page_seq {
            self.decrement_page_ref(seq);
        }
        Some(entry)
    }

    /// Remove the front record only if its `entry_id` matches `expected_id`.
    /// Prevents evicting a newer record when a slow in-flight send finishes after overflow.
    pub(crate) fn pop_front_if_id(&mut self, expected_id: u64) -> Option<OutageEntry> {
        if self.closed {
            return None;
        }
        if self.front()?.record.entry_id != expected_id {
            return None;
        }
        self.pop_front()
    }

    /// Mark closed under mutex so no late worker tick can mutate files or quota.
    pub(crate) fn mark_closed(&mut self) {
        self.closed = true;
    }

    /// Orderly worker replacement (`PUT /api/v1/actions/{id}`): persist in-memory tiers to disk
    /// and release this instance's quota reservation so the replacement worker re-adopts the files
    /// cleanly without double-counting `tenant_disk_used`.
    ///
    /// Returns any messages that could not be kept (for example when disk buffering is disabled,
    /// `spill_tail` evicts entries, or writing a head page fails/exceeds limits) so the caller can
    /// reconcile `queuing` and `dropped*` counters.
    pub(crate) fn close_and_persist(&mut self) -> PersistDropOutcome {
        self.closed = false; // allow final spill_tail
        let mut outcome = PersistDropOutcome::default();
        let mut evicted_count = 0;
        let mut evicted_counters = Vec::new();
        self.spill_tail(&mut evicted_count, &mut evicted_counters);
        if evicted_count > 0 {
            outcome.dropped_queue_full += evicted_count;
            outcome.dropped_counters.extend(evicted_counters);
        }

        // Remove in-flight page files after spill_tail so head records are written once below first seq.
        let in_flight: Vec<(u64, u64)> = self
            .page_refs
            .drain()
            .map(|(seq, st)| (seq, st.file_bytes))
            .collect();
        for (seq, file_bytes) in in_flight {
            let _ = std::fs::remove_file(self.page_path(seq));
            self.disk_bytes = self.disk_bytes.saturating_sub(file_bytes);
            release_quota(&self.tenant_disk_used, file_bytes);
        }

        if !self.head.is_empty() {
            if self.disk_enabled() {
                let mut head_entries: Vec<OutageEntry> = self.head.drain(..).collect();
                self.head_bytes = 0;
                let first = self.pages.front().map(|p| p.seq).unwrap_or(self.next_seq);
                let chunks: Vec<&mut [OutageEntry]> =
                    head_entries.chunks_mut(self.cfg.page_size).collect();
                let base = first.saturating_sub(chunks.len() as u64);
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    if let Ok(bytes) = self.serialize_page(chunk) {
                        let len = bytes.len() as u64;
                        if self.disk_bytes + len <= self.cfg.max_disk_bytes as u64
                            && try_reserve_quota(
                                &self.tenant_disk_used,
                                self.cfg.tenant_disk_limit,
                                len,
                            )
                        {
                            if self.write_page_bytes(base + idx as u64, &bytes).is_ok() {
                                self.disk_bytes += len;
                            } else {
                                release_quota(&self.tenant_disk_used, len);
                                outcome.dropped_other += chunk.len() as u64;
                                for entry in chunk.iter_mut() {
                                    outcome.dropped_counters.push(entry.rule_counters.take());
                                }
                            }
                        } else {
                            outcome.dropped_queue_full += chunk.len() as u64;
                            for entry in chunk.iter_mut() {
                                outcome.dropped_counters.push(entry.rule_counters.take());
                            }
                        }
                    } else {
                        outcome.dropped_other += chunk.len() as u64;
                        for entry in chunk.iter_mut() {
                            outcome.dropped_counters.push(entry.rule_counters.take());
                        }
                    }
                }
            } else {
                let dropped = self.head.len() as u64;
                outcome.dropped_resource_stopped += dropped;
                for entry in self.head.drain(..) {
                    outcome.dropped_counters.push(entry.rule_counters);
                }
                self.head_bytes = 0;
            }
        }

        if !self.tail.is_empty() {
            let dropped = self.tail.len() as u64;
            if self.disk_enabled() {
                outcome.dropped_queue_full += dropped;
            } else {
                outcome.dropped_resource_stopped += dropped;
            }
            for entry in self.tail.drain(..) {
                outcome.dropped_counters.push(entry.rule_counters);
            }
            self.tail_bytes = 0;
        }

        // Release this handle's quota reservation; the replacement worker will re-reserve on open().
        let remaining_disk = self.disk_bytes;
        self.disk_bytes = 0;
        self.disk_records = 0;
        self.pages.clear();
        self.page_counters.clear();
        release_quota(&self.tenant_disk_used, remaining_disk);
        self.dropped += outcome.total_dropped();
        self.closed = true;
        outcome
    }

    /// Destructive teardown (`DELETE`, `purge_tenant`, `backup.rs` import replacement):
    /// mark closed, remove all disk files, release `tenant_disk_used`, and return dropped count.
    pub(crate) fn close_and_purge(&mut self) -> PurgeOutcome {
        self.closed = true;
        let dropped_count = self.len() as u64;
        let mut dropped_counters = Vec::new();
        for entry in self.head.drain(..) {
            dropped_counters.push(entry.rule_counters);
        }
        self.head_bytes = 0;
        for entry in self.tail.drain(..) {
            dropped_counters.push(entry.rule_counters);
        }
        self.tail_bytes = 0;
        for (_, counters) in self.page_counters.drain() {
            dropped_counters.extend(counters);
        }
        self.pages.clear();
        self.page_refs.clear();
        self.disk_records = 0;

        if self.dir.exists() {
            if let Err(err) = std::fs::remove_dir_all(&self.dir) {
                tracing::warn!(
                    dir = %self.dir.display(),
                    error = %err,
                    "outage buffer: failed to remove cache dir on purge"
                );
            }
        }
        let released = self.disk_bytes;
        self.disk_bytes = 0;
        release_quota(&self.tenant_disk_used, released);
        self.dropped += dropped_count;
        PurgeOutcome {
            dropped_count,
            dropped_counters,
        }
    }
}

/// Active handle owning an action's `OutageBuffer` and its background timer resend worker.
pub(crate) struct OutageBufferHandle {
    buffer: Arc<Mutex<OutageBuffer>>,
    shutdown_tx: watch::Sender<bool>,
    worker: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    metrics: Arc<ActionMetrics>,
}

impl OutageBufferHandle {
    /// Open (or recover) the outage buffer and spawn its background timer resend worker.
    ///
    /// Pass `count_recovered_in_metrics = true` when initializing a fresh metric record
    /// (such as cold broker restart); pass `false` when replacing a live action runtime
    /// whose metric record is preserved across updates.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        cfg: OutageBufferConfig,
        tenant: String,
        action_id: String,
        dir: PathBuf,
        inner: Arc<dyn Sink>,
        metrics: Arc<ActionMetrics>,
        tenant_disk_used: Arc<AtomicU64>,
        count_recovered_in_metrics: bool,
    ) -> Arc<Self> {
        let resend_interval = cfg.resend_interval;
        let max_backoff = cfg.max_resend_backoff;
        let request_ttl = cfg.request_ttl;
        let buf = OutageBuffer::open(cfg, tenant, action_id, dir, tenant_disk_used);
        let recovered = buf.len() as u64;
        if count_recovered_in_metrics && recovered > 0 {
            metrics.matched.fetch_add(recovered, Ordering::Relaxed);
            metrics.total.fetch_add(recovered, Ordering::Relaxed);
            metrics.queuing.fetch_add(recovered, Ordering::Relaxed);
        }
        let buffer = Arc::new(Mutex::new(buf));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_handle = if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let buf_clone = Arc::clone(&buffer);
            let metrics_clone = Arc::clone(&metrics);
            Some(rt.spawn(run_outage_resend_worker(
                buf_clone,
                inner,
                metrics_clone,
                resend_interval,
                max_backoff,
                request_ttl,
                shutdown_rx,
            )))
        } else {
            None
        };

        Arc::new(Self {
            buffer,
            shutdown_tx,
            worker: tokio::sync::Mutex::new(worker_handle),
            metrics,
        })
    }

    /// Enqueue one retryably-failed message into the outage buffer and update metrics exactly once.
    pub(crate) fn enqueue_failed(
        &self,
        topic: &Topic,
        payload: &Bytes,
        qos: QoS,
        raw_payload: Option<&Bytes>,
        rule_counters: Option<RuleActionCounters>,
    ) {
        let record = OutageRecord::from_message_with_raw(topic, payload, qos, raw_payload);
        let outcome = {
            let mut buf = self
                .buffer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            buf.push(record, rule_counters.clone())
        };

        if outcome.evicted_count > 0 {
            sub_saturating(&self.metrics.queuing, outcome.evicted_count);
            self.metrics
                .dropped
                .fetch_add(outcome.evicted_count, Ordering::Relaxed);
            self.metrics
                .dropped_queue_full
                .fetch_add(outcome.evicted_count, Ordering::Relaxed);
            super::super::action_metrics_sync::record_discarded_iter(
                outcome.evicted_counters.iter().map(Option::as_ref),
            );
        }

        if outcome.accepted {
            self.metrics.queuing.fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics.dropped.fetch_add(1, Ordering::Relaxed);
            if outcome.closed {
                self.metrics
                    .dropped_resource_stopped
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                self.metrics
                    .dropped_queue_full
                    .fetch_add(1, Ordering::Relaxed);
            }
            super::super::action_metrics_sync::record_discarded(rule_counters.as_ref());
        }
    }

    /// Synchronously signal shutdown and mark the buffer closed (used by `Drop`).
    pub(crate) fn signal_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let mut buf = self
            .buffer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        buf.mark_closed();
    }

    /// Gracefully stop the background resend worker, await its `JoinHandle` outside the buffer
    /// mutex, and either purge the cache directory (`purge_cache = true`) or persist in-memory
    /// records for a replacement worker (`purge_cache = false`).
    pub(crate) async fn shutdown(&self, purge_cache: bool) {
        // 1. Signal shutdown channel and mark closed under mutex first so no late tick writes.
        let _ = self.shutdown_tx.send(true);
        {
            let mut buf = self
                .buffer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            buf.mark_closed();
        }
        // 2. Await the background worker JoinHandle OUTSIDE the buffer mutex.
        let handle = {
            let mut guard = self.worker.lock().await;
            guard.take()
        };
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        // 3. Finalize disk state and release tenant quota accounting.
        if purge_cache {
            let outcome = {
                let mut buf = self
                    .buffer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                buf.close_and_purge()
            };
            if outcome.dropped_count > 0 {
                sub_saturating(&self.metrics.queuing, outcome.dropped_count);
                self.metrics
                    .dropped
                    .fetch_add(outcome.dropped_count, Ordering::Relaxed);
                self.metrics
                    .dropped_resource_stopped
                    .fetch_add(outcome.dropped_count, Ordering::Relaxed);
                super::super::action_metrics_sync::record_discarded_iter(
                    outcome.dropped_counters.iter().map(Option::as_ref),
                );
            }
        } else {
            let outcome = {
                let mut buf = self
                    .buffer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                buf.close_and_persist()
            };
            let total_dropped = outcome.total_dropped();
            if total_dropped > 0 {
                sub_saturating(&self.metrics.queuing, total_dropped);
                self.metrics
                    .dropped
                    .fetch_add(total_dropped, Ordering::Relaxed);
                if outcome.dropped_queue_full > 0 {
                    self.metrics
                        .dropped_queue_full
                        .fetch_add(outcome.dropped_queue_full, Ordering::Relaxed);
                }
                if outcome.dropped_resource_stopped > 0 {
                    self.metrics
                        .dropped_resource_stopped
                        .fetch_add(outcome.dropped_resource_stopped, Ordering::Relaxed);
                }
                if outcome.dropped_other > 0 {
                    self.metrics
                        .dropped_other
                        .fetch_add(outcome.dropped_other, Ordering::Relaxed);
                }
                super::super::action_metrics_sync::record_discarded_iter(
                    outcome.dropped_counters.iter().map(Option::as_ref),
                );
            }
        }
    }
}

/// Background timer resend worker: wakes periodically, drains `OutageBuffer` in FIFO order
/// without requiring any new incoming MQTT message, applies capped exponential backoff while
/// the target remains down, and exits immediately on `shutdown_rx`.
async fn run_outage_resend_worker(
    buffer: Arc<Mutex<OutageBuffer>>,
    inner: Arc<dyn Sink>,
    metrics: Arc<ActionMetrics>,
    base_interval: Duration,
    max_backoff: Duration,
    request_ttl: Option<Duration>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let base = if base_interval.is_zero() {
        Duration::from_millis(MIN_RESEND_INTERVAL_MS)
    } else {
        base_interval
    };
    let cap = max_backoff.max(base);
    let mut current_delay = base;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(current_delay) => {}
        }
        if *shutdown_rx.borrow() {
            break;
        }

        // Drain as many consecutive buffered records as succeed once the target is back up.
        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            let next_record = {
                let mut buf = buffer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if buf.closed {
                    return;
                }
                buf.front().map(|entry| entry.record.clone())
            };
            let Some(record) = next_record else {
                current_delay = base;
                break;
            };
            let sent_id = record.entry_id;

            // Drop expired records instead of delivering stale data after an outage.
            if request_ttl.is_some_and(|ttl| record.is_expired(ttl)) {
                let popped = {
                    let mut buf = buffer
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if buf.closed {
                        return;
                    }
                    buf.pop_front_if_id(sent_id)
                };
                if let Some(entry) = popped {
                    sub_saturating(&metrics.queuing, 1);
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    metrics.dropped_other.fetch_add(1, Ordering::Relaxed);
                    super::super::action_metrics_sync::record_discarded(
                        entry.rule_counters.as_ref(),
                    );
                }
                continue;
            }

            let raw_payload = record.decode_raw_payload();
            let (topic, payload, qos) = match record.to_message() {
                Ok(decoded) => decoded,
                Err(err) => {
                    tracing::warn!(error = %err, "outage buffer: dropping undecodable cached record");
                    let popped = {
                        let mut buf = buffer
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        buf.pop_front_if_id(sent_id)
                    };
                    if let Some(entry) = popped {
                        sub_saturating(&metrics.queuing, 1);
                        metrics.failed.fetch_add(1, Ordering::Relaxed);
                        if let Some(rc) = entry.rule_counters {
                            rc.record_failed();
                        }
                    }
                    continue;
                }
            };

            metrics.retried.fetch_add(1, Ordering::Relaxed);
            metrics.inflight.fetch_add(1, Ordering::Relaxed);
            let send_fut = async {
                let item = broker_connectors::SinkBatchItem {
                    topic,
                    payload,
                    qos,
                    raw_payload,
                };
                inner.send_batch(&[item]).await
            };
            let result = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    sub_saturating(&metrics.inflight, 1);
                    return;
                }
                res = send_fut => res,
            };
            sub_saturating(&metrics.inflight, 1);

            match result {
                Ok(()) => {
                    let popped = {
                        let mut buf = buffer
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if buf.closed {
                            return;
                        }
                        buf.pop_front_if_id(sent_id)
                    };
                    if let Some(entry) = popped {
                        sub_saturating(&metrics.queuing, 1);
                        metrics.success.fetch_add(1, Ordering::Relaxed);
                        if let Some(rc) = entry.rule_counters {
                            rc.record_success();
                        }
                    }
                    current_delay = base;
                }
                Err(ConnectorError::BatchPartialOutcome { ref succeeded, .. })
                    if succeeded.contains(&0) =>
                {
                    let popped = {
                        let mut buf = buffer
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if buf.closed {
                            return;
                        }
                        buf.pop_front_if_id(sent_id)
                    };
                    if let Some(entry) = popped {
                        sub_saturating(&metrics.queuing, 1);
                        metrics.success.fetch_add(1, Ordering::Relaxed);
                        if let Some(rc) = entry.rule_counters {
                            rc.record_success();
                        }
                    }
                    current_delay = base;
                }
                Err(ConnectorError::BatchPartialOutcome {
                    ref failed,
                    ref source,
                    ..
                }) if failed.contains(&0) => {
                    tracing::warn!(
                        error = %source,
                        "outage buffer: rejected row during replay; failing record"
                    );
                    let popped = {
                        let mut buf = buffer
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if buf.closed {
                            return;
                        }
                        buf.pop_front_if_id(sent_id)
                    };
                    if let Some(entry) = popped {
                        sub_saturating(&metrics.queuing, 1);
                        metrics.failed.fetch_add(1, Ordering::Relaxed);
                        if let Some(rc) = entry.rule_counters {
                            rc.record_failed();
                        }
                    }
                    current_delay = base;
                }
                Err(ConnectorError::BatchPartialOutcome {
                    ref retryable,
                    ref source,
                    ..
                }) if retryable.contains(&0) && is_retryable_error(source) => {
                    current_delay = current_delay.saturating_mul(2).min(cap);
                    break;
                }
                Err(err) if is_retryable_error(&err) => {
                    // Target is still unavailable: OutageBuffer is the single owner,
                    // so keep record at head and back off.
                    current_delay = current_delay.saturating_mul(2).min(cap);
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "outage buffer: non-retryable error during replay; failing record"
                    );
                    let popped = {
                        let mut buf = buffer
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if buf.closed {
                            return;
                        }
                        buf.pop_front_if_id(sent_id)
                    };
                    if let Some(entry) = popped {
                        sub_saturating(&metrics.queuing, 1);
                        metrics.failed.fetch_add(1, Ordering::Relaxed);
                        if let Some(rc) = entry.rule_counters {
                            rc.record_failed();
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "indra-outage-buf-{name}-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn make_record(seq: u64, payload_len: usize) -> OutageRecord {
        let topic = Topic::new(format!("sensors/dev/{seq}")).expect("valid topic");
        let mut payload = format!(r#"{{"seq":{seq},"pad":""#).into_bytes();
        while payload.len() + 2 < payload_len {
            payload.push(b'x');
        }
        payload.extend_from_slice(b"\"}");
        OutageRecord::from_message(&topic, &Bytes::from(payload), QoS::AtLeastOnce)
    }

    fn record_seq(record: &OutageRecord) -> u64 {
        let (_, payload, _) = record.to_message().expect("decode");
        let v: serde_json::Value = serde_json::from_slice(&payload).expect("json");
        v["seq"].as_u64().expect("seq")
    }

    fn drain_seqs(buf: &mut OutageBuffer) -> Vec<u64> {
        let mut out = Vec::new();
        while let Some(entry) = buf.pop_front() {
            out.push(record_seq(&entry.record));
        }
        out
    }

    #[test]
    fn clamp_resource_opts_enforces_server_side_limits() {
        let cfg = OutageBufferConfig::from_clamped_opts(512 * 1024 * 1024, 1024 * 1024 * 1024, 10);
        assert_eq!(cfg.max_memory_bytes, MAX_MEMORY_BYTES);
        assert_eq!(cfg.max_disk_bytes, MAX_DISK_BYTES);
        assert_eq!(
            cfg.resend_interval,
            Duration::from_millis(MIN_RESEND_INTERVAL_MS)
        );
        assert_eq!(cfg.max_memory_records, MAX_MEMORY_RECORDS);
        assert_eq!(cfg.max_disk_records, MAX_DISK_RECORDS);
        assert_eq!(cfg.tenant_disk_limit, TENANT_MAX_DISK_BYTES);
    }

    #[test]
    fn cache_dir_is_collision_free_and_traversal_proof() {
        let root = Path::new("/tmp/indra-data");
        let a = action_cache_dir(root, "default", "http:a_b");
        let b = action_cache_dir(root, "default", "http_a:b");
        assert_ne!(a, b, "distinct IDs with : and _ must never collide");

        let traversal = action_cache_dir(root, "../../etc", "../passwd");
        assert!(traversal.starts_with(root.join("outage_cache")));
        for comp in traversal.components() {
            assert_ne!(comp, std::path::Component::ParentDir);
        }
    }

    #[test]
    fn is_retryable_error_classifies_transient_vs_client_errors() {
        assert!(is_retryable_error(&ConnectorError::Connection(
            "connection refused".to_string()
        )));
        assert!(is_retryable_error(&ConnectorError::Dispatch(
            "webhook http://127.0.0.1/hook answered 503 Service Unavailable".to_string()
        )));
        assert!(is_retryable_error(&ConnectorError::Dispatch(
            "webhook http://127.0.0.1/hook answered 429 Too Many Requests".to_string()
        )));
        assert!(is_retryable_error(&ConnectorError::Dispatch(
            "db pool timed out".to_string()
        )));

        assert!(!is_retryable_error(&ConnectorError::Dispatch(
            "webhook http://127.0.0.1/hook answered 400 Bad Request".to_string()
        )));
        assert!(!is_retryable_error(&ConnectorError::Dispatch(
            "webhook http://127.0.0.1/hook answered 401 Unauthorized".to_string()
        )));
        assert!(!is_retryable_error(&ConnectorError::Dispatch(
            "webhook http://127.0.0.1/hook answered 403 Forbidden".to_string()
        )));
        assert!(!is_retryable_error(&ConnectorError::Dispatch(
            "SQL syntax error near FROM".to_string()
        )));
        assert!(!is_retryable_error(&ConnectorError::UnknownConnector(
            "missing".to_string()
        )));
    }

    #[test]
    fn spills_to_disk_and_resends_in_fifo_order() {
        let dir = temp_dir("fifo");
        let quotas = TenantDiskQuotaRegistry::new();
        let cfg = OutageBufferConfig {
            max_memory_records: 4,
            max_memory_bytes: MAX_MEMORY_BYTES,
            page_size: 3,
            early_tail_flush_bytes: EARLY_TAIL_FLUSH_BYTES,
            max_disk_records: 1000,
            max_disk_bytes: MAX_DISK_BYTES,
            ..OutageBufferConfig::default()
        };
        let mut buf = OutageBuffer::open(
            cfg,
            "t1".to_string(),
            "act1".to_string(),
            dir.clone(),
            quotas.tracker_for("t1"),
        );
        for i in 0..20 {
            let res = buf.push(make_record(i, 32), None);
            assert!(res.accepted);
            assert_eq!(res.evicted_count, 0);
        }
        assert_eq!(buf.len(), 20);
        assert!(buf.disk_bytes() > 0);
        assert_eq!(quotas.current_bytes("t1"), buf.disk_bytes());

        let mut out = Vec::new();
        for _ in 0..6 {
            out.push(record_seq(&buf.pop_front().unwrap().record));
        }
        for i in 20..25 {
            assert!(buf.push(make_record(i, 32), None).accepted);
        }
        out.extend(drain_seqs(&mut buf));
        assert_eq!(out, (0..25).collect::<Vec<_>>());
        assert!(buf.is_empty());
        assert_eq!(buf.disk_bytes(), 0);
        assert_eq!(quotas.current_bytes("t1"), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn early_tail_flush_at_1_mib_and_memory_byte_cap_drops_oldest() {
        let dir = temp_dir("bytecap");
        let quotas = TenantDiskQuotaRegistry::new();
        let cfg = OutageBufferConfig {
            max_memory_records: 1024,
            max_memory_bytes: 2048,
            page_size: 256,
            early_tail_flush_bytes: 1024,
            max_disk_records: 1024,
            max_disk_bytes: 4096,
            ..OutageBufferConfig::default()
        };
        let mut buf = OutageBuffer::open(
            cfg,
            "t_bytes".to_string(),
            "act_bytes".to_string(),
            dir.clone(),
            quotas.tracker_for("t_bytes"),
        );
        let mut total_evicted = 0u64;
        for i in 0..40 {
            let res = buf.push(make_record(i, 300), None);
            assert!(res.accepted);
            total_evicted += res.evicted_count;
            assert!(
                buf.memory_bytes() <= 2048,
                "RAM exceeded cap: {}",
                buf.memory_bytes()
            );
            assert!(
                buf.disk_bytes() <= 4096,
                "Disk exceeded cap: {}",
                buf.disk_bytes()
            );
        }
        assert!(
            total_evicted > 0,
            "must evict oldest records under byte cap"
        );
        let out = drain_seqs(&mut buf);
        assert_eq!(out.len() as u64 + total_evicted, 40);
        assert!(
            out.windows(2).all(|w| w[0] < w[1]),
            "FIFO order violated: {out:?}"
        );
        assert_eq!(*out.last().unwrap(), 39, "newest record must survive");
        assert_eq!(quotas.current_bytes("t_bytes"), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn per_tenant_aggregate_disk_quota_enforced_across_actions() {
        let dir1 = temp_dir("tenant_q1");
        let dir2 = temp_dir("tenant_q2");
        let quotas = TenantDiskQuotaRegistry::new();
        let tenant_cap = 3_000u64;
        let cfg = OutageBufferConfig {
            max_memory_records: 2,
            max_memory_bytes: 2048,
            page_size: 2,
            early_tail_flush_bytes: 512,
            max_disk_records: 1000,
            max_disk_bytes: 10_000,
            tenant_disk_limit: tenant_cap,
            ..OutageBufferConfig::default()
        };
        let mut b1 = OutageBuffer::open(
            cfg.clone(),
            "acme".to_string(),
            "a1".to_string(),
            dir1.clone(),
            quotas.tracker_for("acme"),
        );
        let mut b2 = OutageBuffer::open(
            cfg,
            "acme".to_string(),
            "a2".to_string(),
            dir2.clone(),
            quotas.tracker_for("acme"),
        );
        for i in 0..20 {
            let _ = b1.push(make_record(i, 250), None);
            let _ = b2.push(make_record(100 + i, 250), None);
            assert!(
                quotas.current_bytes("acme") <= tenant_cap,
                "tenant quota exceeded: {} > {}",
                quotas.current_bytes("acme"),
                tenant_cap
            );
        }
        assert!(b1.dropped + b2.dropped > 0);
        b1.close_and_purge();
        b2.close_and_purge();
        assert_eq!(quotas.current_bytes("acme"), 0);
        let _ = std::fs::remove_dir_all(dir1);
        let _ = std::fs::remove_dir_all(dir2);
    }

    #[test]
    fn crash_recovery_does_not_lose_unacknowledged_records() {
        let dir = temp_dir("crash_recovery");
        let quotas = TenantDiskQuotaRegistry::new();
        let cfg = OutageBufferConfig {
            max_memory_records: 4,
            max_memory_bytes: MAX_MEMORY_BYTES,
            page_size: 3,
            early_tail_flush_bytes: EARLY_TAIL_FLUSH_BYTES,
            max_disk_records: 6,
            max_disk_bytes: MAX_DISK_BYTES,
            ..OutageBufferConfig::default()
        };
        let mut buf = OutageBuffer::open(
            cfg.clone(),
            "default".to_string(),
            "http:a1".to_string(),
            dir.clone(),
            quotas.tracker_for("default"),
        );
        for i in 0..13 {
            let _ = buf.push(make_record(i, 32), None);
        }
        while let Some(entry) = buf.pop_front() {
            if record_seq(&entry.record) == 5 {
                break;
            }
        }
        // Simulate abrupt crash without close(): drop directly.
        drop(buf);

        let quotas2 = TenantDiskQuotaRegistry::new();
        let mut reopened = OutageBuffer::open(
            cfg,
            "default".to_string(),
            "http:a1".to_string(),
            dir.clone(),
            quotas2.tracker_for("default"),
        );
        let recovered = drain_seqs(&mut reopened);
        assert!(
            recovered.contains(&6),
            "unacknowledged record 6 must survive crash recovery; got {recovered:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn crash_recovery_skips_corrupt_jsonl_lines_and_wrong_tenant_header() {
        let dir = temp_dir("corrupt_recovery");
        std::fs::create_dir_all(&dir).unwrap();
        let good_rec = serde_json::to_string(&make_record(42, 32)).unwrap();
        let good_page = format!(
            "{{\"format_version\":\"v1\",\"tenant\":\"t1\",\"action_id\":\"a1\"}}\n\
             {good_rec}\n\
             {{not valid json\n\
             {{\"format_version\":\"v1\"}}\n"
        );
        std::fs::write(dir.join(format!("page-{:020}.jsonl", SEQ_BASE)), good_page).unwrap();

        let wrong_tenant_page = format!(
            "{{\"format_version\":\"v1\",\"tenant\":\"other_tenant\",\"action_id\":\"a1\"}}\n\
             {good_rec}\n"
        );
        std::fs::write(
            dir.join(format!("page-{:020}.jsonl", SEQ_BASE + 1)),
            wrong_tenant_page,
        )
        .unwrap();

        let quotas = TenantDiskQuotaRegistry::new();
        let mut buf = OutageBuffer::open(
            OutageBufferConfig::default(),
            "t1".to_string(),
            "a1".to_string(),
            dir.clone(),
            quotas.tracker_for("t1"),
        );
        let recovered = drain_seqs(&mut buf);
        assert_eq!(recovered, vec![42]);
        assert!(!dir
            .join(format!("page-{:020}.jsonl", SEQ_BASE + 1))
            .exists());
        let _ = std::fs::remove_dir_all(dir);
    }

    struct ToggleSink {
        down: AtomicBool,
        delivered: Mutex<Vec<u64>>,
    }

    #[async_trait::async_trait]
    impl Sink for ToggleSink {
        async fn send(
            &self,
            _topic: &Topic,
            payload: &Bytes,
            _qos: QoS,
        ) -> broker_connectors::Result<()> {
            if self.down.load(Ordering::SeqCst) {
                return Err(ConnectorError::Connection("target down".to_string()));
            }
            let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
            self.delivered
                .lock()
                .unwrap()
                .push(v["seq"].as_u64().unwrap());
            Ok(())
        }
        fn kind(&self) -> &'static str {
            "test_toggle"
        }
    }

    #[tokio::test]
    async fn timer_worker_delivers_on_recovery_without_new_publish_and_shutdown_cleans_up() {
        let dir = temp_dir("worker_recovery");
        let quotas = TenantDiskQuotaRegistry::new();
        let sink = Arc::new(ToggleSink {
            down: AtomicBool::new(true),
            delivered: Mutex::new(Vec::new()),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let cfg = OutageBufferConfig {
            resend_interval: Duration::from_millis(50),
            max_resend_backoff: Duration::from_millis(100),
            page_size: 4,
            ..OutageBufferConfig::default()
        };
        let handle = OutageBufferHandle::spawn(
            cfg,
            "t_worker".to_string(),
            "act_worker".to_string(),
            dir.clone(),
            Arc::clone(&sink) as Arc<dyn Sink>,
            Arc::clone(&metrics),
            quotas.tracker_for("t_worker"),
            true,
        );

        for i in 0..10 {
            let topic = Topic::new("t/1").unwrap();
            let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
            metrics.matched.fetch_add(1, Ordering::Relaxed);
            handle.enqueue_failed(&topic, &payload, QoS::AtLeastOnce, None, None);
        }
        assert_eq!(metrics.snapshot().queuing, 10);
        assert_eq!(metrics.snapshot().failed, 0);

        // Bring target back up without sending any new messages.
        sink.down.store(false, Ordering::SeqCst);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while metrics.snapshot().success < 10 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.success, 10);
        assert_eq!(snap.failed, 0);
        assert_eq!(snap.dropped, 0);
        assert_eq!(snap.queuing, 0);
        assert!(snap.retried >= 10);
        assert_eq!(
            snap.success + snap.failed + snap.dropped + snap.queuing,
            snap.matched
        );
        assert_eq!(*sink.delivered.lock().unwrap(), (0..10).collect::<Vec<_>>());

        handle.shutdown(true).await;
        assert!(!dir.exists(), "purge shutdown must remove cache dir");
        assert_eq!(quotas.current_bytes("t_worker"), 0);
    }

    struct TogglePgTransport {
        down: AtomicBool,
        rows: Mutex<Vec<Vec<Vec<u8>>>>,
    }

    #[async_trait::async_trait]
    impl broker_connectors::postgres::PgTransport for TogglePgTransport {
        async fn execute_batch(
            &self,
            batch: &broker_connectors::postgres::PgBatch,
        ) -> broker_connectors::Result<()> {
            if self.down.load(Ordering::SeqCst) {
                return Err(ConnectorError::Connection("pgsql down".to_string()));
            }
            self.rows.lock().unwrap().extend(batch.rows.clone());
            Ok(())
        }
    }

    struct ToggleMySqlTransport {
        down: AtomicBool,
        rows: Mutex<Vec<Vec<Vec<u8>>>>,
    }

    #[async_trait::async_trait]
    impl broker_connectors::mysql::MySqlTransport for ToggleMySqlTransport {
        async fn execute_batch(
            &self,
            batch: &broker_connectors::mysql::MySqlBatch,
        ) -> broker_connectors::mysql::MySqlBatchOutcome {
            if self.down.load(Ordering::SeqCst) {
                return broker_connectors::mysql::MySqlBatchOutcome {
                    processed: 0,
                    rejected: Vec::new(),
                    error: Some(ConnectorError::Connection("mysql down".to_string())),
                };
            }
            self.rows.lock().unwrap().extend(batch.rows.clone());
            broker_connectors::mysql::MySqlBatchOutcome {
                processed: batch.rows.len(),
                rejected: Vec::new(),
                error: None,
            }
        }
    }

    fn pg_test_config() -> broker_connectors::postgres::PostgreSqlSinkConfig {
        broker_connectors::postgres::PostgreSqlSinkConfig {
            connection_url: "postgres://user:pass@127.0.0.1:5432/db".to_string(),
            sql_template: "INSERT INTO sensor_data (topic, qos, payload) VALUES ($1, $2, $3)"
                .to_string(),
            batch_size: 1,
            batch_timeout_ms: 0,
            pool_size: 1,
        }
    }

    fn mysql_test_config() -> broker_connectors::mysql::MySqlSinkConfig {
        broker_connectors::mysql::MySqlSinkConfig {
            connection_url: "mysql://user:pass@127.0.0.1:3306/db".to_string(),
            sql_template: "INSERT INTO sensor_data (topic, qos, payload) VALUES (?, ?, ?)"
                .to_string(),
            batch_size: 1,
            batch_timeout_ms: 0,
            pool_size: 1,
        }
    }

    // Round-2 Review 6556719173 Points 1 & 4: OutageBuffer is the single owner for real
    // PostgreSQL and MySQL sinks — both in-process recovery and clean restart during outage.
    #[tokio::test]
    async fn real_pgsql_outage_single_owner_and_restart_recovery() {
        let dir = temp_dir("real_pgsql_single_owner");
        let transport = Arc::new(TogglePgTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&transport) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("build pg sink")
            .with_kind("pgsql"),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            resend_interval_ms: 20,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner) as Arc<dyn Sink>,
            opts.clone(),
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_pg", "act_pg")),
        );
        let topic = Topic::new("sensors/pg").unwrap();
        for i in 0..5 {
            let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
            let _ = runtime.send(&topic, &payload, QoS::AtLeastOnce).await;
        }
        assert_eq!(
            inner.pending_rows(),
            0,
            "pgsql must not keep duplicate rows when external_outage_buffer is enabled"
        );
        assert_eq!(metrics.snapshot().queuing, 5);

        // (a) Recover in-process: zero new messages, exactly 5 rows delivered.
        transport.down.store(false, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while transport.rows.lock().unwrap().len() < 5 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(transport.rows.lock().unwrap().len(), 5);
        assert_eq!(metrics.snapshot().queuing, 0);
        runtime.shutdown_outage_buffer(true).await;

        // (b) Clean restart during outage: persist 5 rows to disk, reopen with healthy target.
        let restart_dir = temp_dir("real_pgsql_restart");
        let down_tx = Arc::new(TogglePgTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner1 = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&down_tx) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("build pg sink 1")
            .with_kind("pgsql"),
        );
        let metrics1 = Arc::new(ActionMetrics::new());
        let rt1 = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner1) as Arc<dyn Sink>,
            opts.clone(),
            Arc::clone(&metrics1),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&restart_dir, "t_pg_r", "act_pg_r")),
        );
        for i in 0..5 {
            let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
            let _ = rt1.send(&topic, &payload, QoS::AtLeastOnce).await;
        }
        assert_eq!(inner1.pending_rows(), 0);
        assert_eq!(metrics1.snapshot().queuing, 5);
        rt1.shutdown_outage_buffer(false).await;

        let up_tx = Arc::new(TogglePgTransport {
            down: AtomicBool::new(false),
            rows: Mutex::new(Vec::new()),
        });
        let inner2 = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&up_tx) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("build pg sink 2")
            .with_kind("pgsql"),
        );
        let metrics2 = Arc::new(ActionMetrics::new());
        let rt2 = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner2) as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics2),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&restart_dir, "t_pg_r", "act_pg_r")),
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while up_tx.rows.lock().unwrap().len() < 5 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(up_tx.rows.lock().unwrap().len(), 5);
        rt2.shutdown_outage_buffer(true).await;
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(restart_dir);
    }

    #[tokio::test]
    async fn real_mysql_outage_single_owner_and_restart_recovery() {
        let dir = temp_dir("real_mysql_single_owner");
        let transport = Arc::new(ToggleMySqlTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(
            broker_connectors::mysql::MySqlSink::new(
                mysql_test_config(),
                Arc::clone(&transport) as Arc<dyn broker_connectors::mysql::MySqlTransport>,
            )
            .expect("build mysql sink"),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            resend_interval_ms: 20,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner) as Arc<dyn Sink>,
            opts.clone(),
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_my", "act_my")),
        );
        let topic = Topic::new("sensors/mysql").unwrap();
        for i in 0..5 {
            let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
            let _ = runtime.send(&topic, &payload, QoS::AtLeastOnce).await;
        }
        assert_eq!(
            inner.pending_rows(),
            0,
            "mysql must not keep duplicate rows when external_outage_buffer is enabled"
        );
        assert_eq!(metrics.snapshot().queuing, 5);

        // (a) Recover in-process: zero new messages, exactly 5 rows delivered.
        transport.down.store(false, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while transport.rows.lock().unwrap().len() < 5 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(transport.rows.lock().unwrap().len(), 5);
        assert_eq!(metrics.snapshot().queuing, 0);
        runtime.shutdown_outage_buffer(true).await;

        // (b) Clean restart during outage: persist 5 rows to disk, reopen with healthy target.
        let restart_dir = temp_dir("real_mysql_restart");
        let down_tx = Arc::new(ToggleMySqlTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner1 = Arc::new(
            broker_connectors::mysql::MySqlSink::new(
                mysql_test_config(),
                Arc::clone(&down_tx) as Arc<dyn broker_connectors::mysql::MySqlTransport>,
            )
            .expect("build mysql sink 1"),
        );
        let metrics1 = Arc::new(ActionMetrics::new());
        let rt1 = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner1) as Arc<dyn Sink>,
            opts.clone(),
            Arc::clone(&metrics1),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&restart_dir, "t_my_r", "act_my_r")),
        );
        for i in 0..5 {
            let payload = Bytes::from(format!(r#"{{"seq":{i}}}"#));
            let _ = rt1.send(&topic, &payload, QoS::AtLeastOnce).await;
        }
        assert_eq!(inner1.pending_rows(), 0);
        assert_eq!(metrics1.snapshot().queuing, 5);
        rt1.shutdown_outage_buffer(false).await;

        let up_tx = Arc::new(ToggleMySqlTransport {
            down: AtomicBool::new(false),
            rows: Mutex::new(Vec::new()),
        });
        let inner2 = Arc::new(
            broker_connectors::mysql::MySqlSink::new(
                mysql_test_config(),
                Arc::clone(&up_tx) as Arc<dyn broker_connectors::mysql::MySqlTransport>,
            )
            .expect("build mysql sink 2"),
        );
        let metrics2 = Arc::new(ActionMetrics::new());
        let rt2 = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner2) as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics2),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&restart_dir, "t_my_r", "act_my_r")),
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while up_tx.rows.lock().unwrap().len() < 5 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(up_tx.rows.lock().unwrap().len(), 5);
        rt2.shutdown_outage_buffer(true).await;
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(restart_dir);
    }

    // Round-2 Review 6556719173 Point 2 & Review 6556667620 P2 #2:
    // Each batched SinkBatchItem must preserve and scope its own raw_payload.
    #[tokio::test]
    async fn dispatch_batch_scopes_per_item_raw_payload() {
        struct CapturingSink {
            seen: Mutex<Vec<(Bytes, Option<Bytes>)>>,
        }

        #[async_trait::async_trait]
        impl Sink for CapturingSink {
            async fn send(
                &self,
                _topic: &Topic,
                payload: &Bytes,
                _qos: QoS,
            ) -> broker_connectors::Result<()> {
                self.seen
                    .lock()
                    .unwrap()
                    .push((payload.clone(), broker_connectors::current_raw_payload()));
                Ok(())
            }

            fn kind(&self) -> &'static str {
                "capture"
            }
        }

        let dir = temp_dir("per_item_raw_payload");
        let sink = Arc::new(CapturingSink {
            seen: Mutex::new(Vec::new()),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 2,
            batch_time: Duration::from_secs(10),
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&sink) as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_raw", "act_raw")),
        );
        let topic = Topic::new("sensors/temp").unwrap();
        let row1 = Bytes::from_static(br#"{"row":1}"#);
        let raw1 = Bytes::from_static(br#"{"temp":11}"#);
        let row2 = Bytes::from_static(br#"{"row":2}"#);
        let raw2 = Bytes::from_static(br#"{"temp":99}"#);

        broker_connectors::with_raw_payload(
            raw1.clone(),
            runtime.send(&topic, &row1, QoS::AtLeastOnce),
        )
        .await
        .expect("enqueue row1");
        broker_connectors::with_raw_payload(
            raw2.clone(),
            runtime.send(&topic, &row2, QoS::AtLeastOnce),
        )
        .await
        .expect("enqueue row2");
        runtime.flush().await.expect("flush batch");

        let seen = sink.seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0], (row1, Some(raw1)));
        assert_eq!(seen[1], (row2, Some(raw2)));
        runtime.shutdown_outage_buffer(true).await;
        let _ = std::fs::remove_dir_all(dir);
    }

    // Round-2 Review 6556667620 P2 #3:
    // After restart, newly enqueued records before first replay must receive entry_ids
    // strictly above all persisted entry_ids so slow-send/overflow cannot collide or
    // wrongly acknowledge a newer head entry.
    #[tokio::test]
    async fn restart_enqueue_before_first_replay_reserves_entry_ids() {
        let dir = temp_dir("restart_entry_id_reserve");
        let quotas = TenantDiskQuotaRegistry::new();
        let topic = Topic::new("t/reserve").unwrap();

        // Persist two entries onto disk (entry_id 1 and 2).
        {
            let mut buf = OutageBuffer::open(
                OutageBufferConfig {
                    max_memory_records: 1,
                    max_memory_bytes: 1024 * 1024,
                    max_disk_records: 10,
                    max_disk_bytes: 1024 * 1024,
                    ..OutageBufferConfig::default()
                },
                "t_res".to_string(),
                "act_res".to_string(),
                dir.clone(),
                quotas.tracker_for("t_res"),
            );
            for seq in [1u64, 2u64] {
                buf.push(
                    OutageRecord::from_message(
                        &topic,
                        &Bytes::from(format!(r#"{{"seq":{seq}}}"#)),
                        QoS::AtLeastOnce,
                    ),
                    None,
                );
            }
            buf.close_and_persist();
        }

        // Reopen: adopt_pages must reserve entry_ids 1 and 2 before accepting new pushes.
        let mut reopened = OutageBuffer::open(
            OutageBufferConfig {
                max_memory_records: 1,
                max_memory_bytes: 1024 * 1024,
                max_disk_records: 10,
                max_disk_bytes: 1024 * 1024,
                ..OutageBufferConfig::default()
            },
            "t_res".to_string(),
            "act_res".to_string(),
            dir.clone(),
            quotas.tracker_for("t_res"),
        );
        // Enqueue a brand new entry BEFORE any replay/load_oldest_page happens.
        reopened.push(
            OutageRecord::from_message(
                &topic,
                &Bytes::from_static(br#"{"seq":99}"#),
                QoS::AtLeastOnce,
            ),
            None,
        );
        // Drain all 3 entries in FIFO order: recovered entries keep ids 1 and 2,
        // and the newly enqueued entry (pushed before first replay) gets id 3 (> 2).
        let mut entries = Vec::new();
        while let Some(front) = reopened.front() {
            let id = front.record.entry_id;
            let (_, payload, _) = front.record.to_message().expect("decode record");
            entries.push((id, payload));
            reopened.pop_front_if_id(id);
        }
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].0, 1);
        assert_eq!(entries[1].0, 2);
        assert_eq!(entries[2].1, Bytes::from_static(br#"{"seq":99}"#));
        assert!(
            entries[2].0 > 2,
            "newly enqueued entry must get entry_id > max persisted (2), got {}",
            entries[2].0
        );
        let unique: std::collections::HashSet<u64> = entries.iter().map(|(id, _)| *id).collect();
        assert_eq!(unique.len(), 3, "entry_ids must never collide: {entries:?}");
        reopened.close_and_purge();
        let _ = std::fs::remove_dir_all(dir);
    }

    // Point 2: full buffer + slow sink must not pop a newer head entry when an evicted
    // in-flight entry completes.
    #[tokio::test]
    async fn slow_sink_full_buffer_does_not_pop_evicted_replacement_head() {
        let dir = temp_dir("entry_id_slow_sink");
        let quotas = TenantDiskQuotaRegistry::new();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let delivered = Arc::new(Mutex::new(Vec::<u64>::new()));

        struct GateOnceSink {
            first_seen: AtomicBool,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            delivered: Arc<Mutex<Vec<u64>>>,
        }

        #[async_trait::async_trait]
        impl Sink for GateOnceSink {
            async fn send(
                &self,
                _topic: &Topic,
                payload: &Bytes,
                _qos: QoS,
            ) -> broker_connectors::Result<()> {
                let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
                let seq = v["seq"].as_u64().unwrap();
                if !self.first_seen.swap(true, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.delivered.lock().unwrap().push(seq);
                Ok(())
            }
            fn kind(&self) -> &'static str {
                "test_gate_once"
            }
        }

        let sink = Arc::new(GateOnceSink {
            first_seen: AtomicBool::new(false),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            delivered: Arc::clone(&delivered),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let cfg = OutageBufferConfig {
            max_memory_records: 2,
            max_disk_records: 0,
            max_disk_bytes: 0,
            resend_interval: Duration::from_millis(20),
            max_resend_backoff: Duration::from_millis(40),
            ..OutageBufferConfig::default()
        };
        let handle = OutageBufferHandle::spawn(
            cfg,
            "t_eid".to_string(),
            "act_eid".to_string(),
            dir.clone(),
            Arc::clone(&sink) as Arc<dyn Sink>,
            Arc::clone(&metrics),
            quotas.tracker_for("t_eid"),
            true,
        );

        let topic = Topic::new("t/eid").unwrap();
        // Push seq=1 (will be picked up and paused inside send).
        handle.enqueue_failed(
            &topic,
            &Bytes::from_static(br#"{"seq":1}"#),
            QoS::AtLeastOnce,
            None,
            None,
        );
        entered.notified().await;

        // Overflow memory-only buffer (cap 2) so seq=1 is evicted and seq=2 becomes head.
        handle.enqueue_failed(
            &topic,
            &Bytes::from_static(br#"{"seq":2}"#),
            QoS::AtLeastOnce,
            None,
            None,
        );
        handle.enqueue_failed(
            &topic,
            &Bytes::from_static(br#"{"seq":3}"#),
            QoS::AtLeastOnce,
            None,
            None,
        );

        // Release paused seq=1 send. Its entry_id no longer matches front (seq=2), so seq=2 must stay!
        release.notify_one();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while delivered.lock().unwrap().len() < 3 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(*delivered.lock().unwrap(), vec![1, 2, 3]);
        handle.shutdown(true).await;
    }

    // Point 5: `${payload}` raw ingress payload survives `tasks.spawn` first send and outage resend.
    #[tokio::test]
    async fn raw_payload_survives_first_send_and_outage_resend() {
        let dir = temp_dir("raw_payload_resend");
        let down = Arc::new(AtomicBool::new(false));
        let seen_raw = Arc::new(Mutex::new(Vec::<Option<Bytes>>::new()));

        struct RawCaptureSink {
            down: Arc<AtomicBool>,
            seen_raw: Arc<Mutex<Vec<Option<Bytes>>>>,
        }

        #[async_trait::async_trait]
        impl Sink for RawCaptureSink {
            async fn send(
                &self,
                _topic: &Topic,
                _payload: &Bytes,
                _qos: QoS,
            ) -> broker_connectors::Result<()> {
                let raw = broker_connectors::current_raw_payload();
                self.seen_raw.lock().unwrap().push(raw);
                if self.down.load(Ordering::SeqCst) {
                    return Err(ConnectorError::Connection("temporary outage".to_string()));
                }
                Ok(())
            }
            fn kind(&self) -> &'static str {
                "test_raw_capture"
            }
        }

        let inner = Arc::new(RawCaptureSink {
            down: Arc::clone(&down),
            seen_raw: Arc::clone(&seen_raw),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&inner) as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_raw", "act_raw")),
        );

        let topic = Topic::new("sensors/raw").unwrap();
        let row_bytes = Bytes::from_static(br#"{"temp":21}"#);
        let raw_bytes = Bytes::from_static(br#"{"temp":21,"raw_keep":true}"#);

        // 1. First send across tasks.spawn.
        broker_connectors::with_raw_payload(
            raw_bytes.clone(),
            runtime.send(&topic, &row_bytes, QoS::AtLeastOnce),
        )
        .await
        .expect("first send succeeds");

        // 2. Outage send (buffers raw_payload) followed by recovery resend.
        down.store(true, Ordering::SeqCst);
        let _ = broker_connectors::with_raw_payload(
            raw_bytes.clone(),
            runtime.send(&topic, &row_bytes, QoS::AtLeastOnce),
        )
        .await;
        down.store(false, Ordering::SeqCst);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while metrics.snapshot().success < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let captured = seen_raw.lock().unwrap().clone();
        assert_eq!(captured.len(), 3, "first send + failed send + resend");
        for (idx, raw) in captured.iter().enumerate() {
            assert_eq!(
                raw.as_ref(),
                Some(&raw_bytes),
                "raw payload missing on attempt {idx}"
            );
        }
        runtime.shutdown_outage_buffer(true).await;
    }

    // Point 7: shutdown aborts an in-flight hanging send immediately and leaves the record buffered.
    #[tokio::test]
    async fn shutdown_completes_without_waiting_on_hanging_send_and_keeps_record() {
        let dir = temp_dir("shutdown_aborts_hang");
        let quotas = TenantDiskQuotaRegistry::new();
        let entered = Arc::new(tokio::sync::Notify::new());

        struct HangingSink {
            entered: Arc<tokio::sync::Notify>,
        }

        #[async_trait::async_trait]
        impl Sink for HangingSink {
            async fn send(
                &self,
                _topic: &Topic,
                _payload: &Bytes,
                _qos: QoS,
            ) -> broker_connectors::Result<()> {
                self.entered.notify_one();
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            }
            fn kind(&self) -> &'static str {
                "test_hang"
            }
        }

        let sink = Arc::new(HangingSink {
            entered: Arc::clone(&entered),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let cfg = OutageBufferConfig {
            resend_interval: Duration::from_millis(20),
            ..OutageBufferConfig::default()
        };
        let handle = OutageBufferHandle::spawn(
            cfg,
            "t_hang".to_string(),
            "act_hang".to_string(),
            dir.clone(),
            Arc::clone(&sink) as Arc<dyn Sink>,
            Arc::clone(&metrics),
            quotas.tracker_for("t_hang"),
            true,
        );

        let topic = Topic::new("t/hang").unwrap();
        handle.enqueue_failed(
            &topic,
            &Bytes::from_static(br#"{"seq":99}"#),
            QoS::AtLeastOnce,
            None,
            None,
        );
        entered.notified().await;

        let start = tokio::time::Instant::now();
        handle.shutdown(false).await;
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "shutdown must abort hanging send instead of waiting 60s"
        );

        // Re-opening the persisted buffer must still contain the unsent record.
        let mut reopened = OutageBuffer::open(
            OutageBufferConfig::default(),
            "t_hang".to_string(),
            "act_hang".to_string(),
            dir.clone(),
            quotas.tracker_for("t_hang"),
        );
        assert_eq!(drain_seqs(&mut reopened), vec![99]);
        reopened.close_and_purge();
        let _ = std::fs::remove_dir_all(dir);
    }

    // Point 11: expired buffered OutageRecord is dropped instead of delivered.
    #[tokio::test]
    async fn expired_outage_record_is_dropped_by_request_ttl() {
        let dir = temp_dir("request_ttl_drop");
        let quotas = TenantDiskQuotaRegistry::new();
        let sink = Arc::new(ToggleSink {
            down: AtomicBool::new(false),
            delivered: Mutex::new(Vec::new()),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let cfg = OutageBufferConfig {
            resend_interval: Duration::from_millis(20),
            request_ttl: Some(Duration::from_millis(50)),
            ..OutageBufferConfig::default()
        };
        let handle = OutageBufferHandle::spawn(
            cfg,
            "t_ttl".to_string(),
            "act_ttl".to_string(),
            dir.clone(),
            Arc::clone(&sink) as Arc<dyn Sink>,
            Arc::clone(&metrics),
            quotas.tracker_for("t_ttl"),
            true,
        );

        let topic = Topic::new("t/ttl").unwrap();
        let mut stale = OutageRecord::from_message(
            &topic,
            &Bytes::from_static(br#"{"seq":1}"#),
            QoS::AtLeastOnce,
        );
        stale.enqueued_at_ms = Some(chrono::Utc::now().timestamp_millis() - 5_000);
        {
            let mut buf = handle.buffer.lock().unwrap();
            buf.push(stale, None);
            metrics.matched.fetch_add(1, Ordering::Relaxed);
            metrics.queuing.fetch_add(1, Ordering::Relaxed);
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while metrics.snapshot().dropped < 1 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.dropped, 1);
        assert_eq!(snap.success, 0);
        assert_eq!(snap.queuing, 0);
        assert!(sink.delivered.lock().unwrap().is_empty());
        handle.shutdown(true).await;
    }

    #[tokio::test]
    async fn parallel_sends_with_external_outage_buffer_lose_zero_rows() {
        let dir = temp_dir("parallel_pg_no_loss");
        let down = Arc::new(AtomicBool::new(true));
        let delivered = Arc::new(Mutex::new(Vec::<String>::new()));

        struct TogglePgTransport {
            down: Arc<AtomicBool>,
            delivered: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl broker_connectors::PgTransport for TogglePgTransport {
            async fn execute_batch(
                &self,
                batch: &broker_connectors::PgBatch,
            ) -> broker_connectors::Result<()> {
                if self.down.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    return Err(ConnectorError::Connection("postgres down".to_string()));
                }
                let mut guard = self.delivered.lock().unwrap();
                for row in &batch.rows {
                    let payload = String::from_utf8_lossy(&row[2]).to_string();
                    guard.push(payload);
                }
                Ok(())
            }
        }

        let transport = Arc::new(TogglePgTransport {
            down: Arc::clone(&down),
            delivered: Arc::clone(&delivered),
        });
        let cfg = broker_connectors::PostgreSqlSinkConfig {
            connection_url: "postgres://user:pass@127.0.0.1:5432/db".to_string(),
            sql_template: "INSERT INTO t(topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
            pool_size: 4,
            batch_size: 16,
            batch_timeout_ms: 500,
        };
        let pg_sink = Arc::new(
            broker_connectors::PostgreSqlSink::new(cfg, transport)
                .expect("pg sink builds")
                .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            inflight_window: 100,
            resend_interval_ms: 25,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = Arc::new(
            crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
                pg_sink as Arc<dyn Sink>,
                opts,
                Arc::clone(&metrics),
                None,
                Arc::new(broker_config::SsrfConf::default),
                Some((&dir, "t_par", "act_par_pg")),
            ),
        );

        let total = 16usize;
        let mut join = tokio::task::JoinSet::new();
        for i in 0..total {
            let rt = Arc::clone(&runtime);
            join.spawn(async move {
                let topic = Topic::new("sensors/par").unwrap();
                let payload = Bytes::from(format!("msg-{i:02}"));
                let _ = rt.send(&topic, &payload, QoS::AtLeastOnce).await;
            });
        }
        while join.join_next().await.is_some() {}

        down.store(false, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while delivered.lock().unwrap().len() < total && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let mut got = delivered.lock().unwrap().clone();
        got.sort();
        let expected: Vec<String> = (0..total).map(|i| format!("msg-{i:02}")).collect();
        assert_eq!(
            got, expected,
            "every parallel message must be delivered exactly once"
        );
        runtime.shutdown_outage_buffer(true).await;
    }

    #[tokio::test]
    async fn mysql_partial_batch_failure_only_requeues_unprocessed_rows() {
        let dir = temp_dir("mysql_partial_dispatch");
        let first_call = Arc::new(AtomicBool::new(true));
        let delivered = Arc::new(Mutex::new(Vec::<String>::new()));

        struct PartialMySqlTransport {
            first_call: Arc<AtomicBool>,
            delivered: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl broker_connectors::MySqlTransport for PartialMySqlTransport {
            async fn execute_batch(
                &self,
                batch: &broker_connectors::MySqlBatch,
            ) -> broker_connectors::mysql::MySqlBatchOutcome {
                if self.first_call.swap(false, Ordering::SeqCst) {
                    let stored = batch.rows.len().min(10);
                    let mut guard = self.delivered.lock().unwrap();
                    for row in batch.rows.iter().take(stored) {
                        guard.push(String::from_utf8_lossy(&row[2]).to_string());
                    }
                    return broker_connectors::mysql::MySqlBatchOutcome {
                        processed: stored,
                        rejected: Vec::new(),
                        error: Some(ConnectorError::Connection(
                            "connection lost at row 11".to_string(),
                        )),
                    };
                }
                let mut guard = self.delivered.lock().unwrap();
                for row in &batch.rows {
                    guard.push(String::from_utf8_lossy(&row[2]).to_string());
                }
                broker_connectors::mysql::MySqlBatchOutcome {
                    processed: batch.rows.len(),
                    rejected: Vec::new(),
                    error: None,
                }
            }
        }

        let transport = Arc::new(PartialMySqlTransport {
            first_call: Arc::clone(&first_call),
            delivered: Arc::clone(&delivered),
        });
        let cfg = broker_connectors::MySqlSinkConfig {
            connection_url: "mysql://user:pass@127.0.0.1:3306/db".to_string(),
            sql_template: "INSERT INTO t(topic, qos, payload) VALUES (?, ?, ?)".to_string(),
            pool_size: 2,
            batch_size: 16,
            batch_timeout_ms: 500,
        };
        let mysql_sink = Arc::new(
            broker_connectors::MySqlSink::new(cfg, transport)
                .expect("mysql sink builds")
                .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 16,
            batch_time: Duration::from_millis(20),
            worker_pool_size: 16,
            inflight_window: 1,
            resend_interval_ms: 25,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            mysql_sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_mysql_p", "act_mysql_p")),
        );

        let topic = Topic::new("sensors/mysql").unwrap();
        let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
            .map(|i| broker_connectors::SinkBatchItem {
                topic: topic.clone(),
                payload: Bytes::from(format!("row-{i:02}")),
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let _ = runtime.send_batch(&items).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while delivered.lock().unwrap().len() < 16 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let got = delivered.lock().unwrap().clone();
        let expected: Vec<String> = (0..16).map(|i| format!("row-{i:02}")).collect();
        assert_eq!(
            got, expected,
            "mysql partial failure must only resend rows 10..16"
        );
        runtime.shutdown_outage_buffer(true).await;
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn clickhouse_partial_batch_failure_only_requeues_unprocessed_rows() {
        let dir = temp_dir("ch_partial_dispatch");
        let first_call = Arc::new(AtomicBool::new(true));
        let delivered = Arc::new(Mutex::new(Vec::<String>::new()));

        struct PartialChTransport {
            first_call: Arc<AtomicBool>,
            delivered: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl broker_connectors::ClickHouseTransport for PartialChTransport {
            async fn insert_rows(
                &self,
                rows: &[broker_connectors::ClickHouseRow],
            ) -> broker_connectors::Result<u64> {
                let (_, res) = self.insert_rows_outcome(rows).await;
                res.map(|()| rows.len() as u64)
            }

            async fn insert_rows_outcome(
                &self,
                rows: &[broker_connectors::ClickHouseRow],
            ) -> (u64, broker_connectors::Result<()>) {
                if self.first_call.swap(false, Ordering::SeqCst) {
                    let stored = rows.len().min(10);
                    let mut guard = self.delivered.lock().unwrap();
                    for row in rows.iter().take(stored) {
                        guard.push(row.payload.clone());
                    }
                    return (
                        stored as u64,
                        Err(ConnectorError::Connection(
                            "clickhouse reset at row 11".to_string(),
                        )),
                    );
                }
                let mut guard = self.delivered.lock().unwrap();
                for row in rows {
                    guard.push(row.payload.clone());
                }
                (rows.len() as u64, Ok(()))
            }
        }

        let transport = Arc::new(PartialChTransport {
            first_call: Arc::clone(&first_call),
            delivered: Arc::clone(&delivered),
        });
        let cfg = broker_connectors::ClickHouseSinkConfig {
            endpoint: "http://127.0.0.1:8123".to_string(),
            database: "default".to_string(),
            table: "events".to_string(),
            format: "JSONEachRow".to_string(),
            username: "default".to_string(),
            password: String::new(),
            batch_size: 16,
            batch_timeout_ms: 500,
            request_timeout_ms: None,
        };
        let ch_sink = Arc::new(
            broker_connectors::ClickHouseSink::new(cfg, transport)
                .expect("clickhouse sink builds")
                .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 16,
            batch_time: Duration::from_millis(20),
            worker_pool_size: 16,
            inflight_window: 1,
            resend_interval_ms: 25,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            ch_sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_ch_p", "act_ch_p")),
        );

        let topic = Topic::new("sensors/ch").unwrap();
        let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
            .map(|i| broker_connectors::SinkBatchItem {
                topic: topic.clone(),
                payload: Bytes::from(format!("row-{i:02}")),
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let _ = runtime.send_batch(&items).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while delivered.lock().unwrap().len() < 16 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let got = delivered.lock().unwrap().clone();
        let expected: Vec<String> = (0..16).map(|i| format!("row-{i:02}")).collect();
        assert_eq!(
            got, expected,
            "clickhouse partial failure must only resend rows 10..16"
        );
        runtime.shutdown_outage_buffer(true).await;
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn invalid_row_in_clickhouse_batch_sends_remaining_15() {
        let dir = temp_dir("ch_invalid_11");
        let received = Arc::new(Mutex::new(Vec::<String>::new()));

        struct CaptureChTransport {
            received: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl broker_connectors::ClickHouseTransport for CaptureChTransport {
            async fn insert_rows(
                &self,
                rows: &[broker_connectors::ClickHouseRow],
            ) -> broker_connectors::Result<u64> {
                let mut guard = self.received.lock().unwrap();
                for r in rows {
                    guard.push(r.payload.clone());
                }
                Ok(rows.len() as u64)
            }
        }

        let cfg = broker_connectors::ClickHouseSinkConfig {
            endpoint: "http://127.0.0.1:8123".to_string(),
            database: "default".to_string(),
            table: "events".to_string(),
            format: "JSONEachRow".to_string(),
            username: "default".to_string(),
            password: String::new(),
            batch_size: 16,
            batch_timeout_ms: 500,
            request_timeout_ms: None,
        };
        let sink = Arc::new(
            broker_connectors::ClickHouseSink::new(
                cfg,
                Arc::new(CaptureChTransport {
                    received: Arc::clone(&received),
                }),
            )
            .expect("clickhouse sink")
            .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 16,
            batch_time: Duration::from_millis(20),
            worker_pool_size: 16,
            inflight_window: 1,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_ch_inv", "act_ch_inv")),
        );
        let topic = Topic::new("sensors/ch").unwrap();
        let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
            .map(|i| broker_connectors::SinkBatchItem {
                topic: topic.clone(),
                payload: if i == 10 {
                    Bytes::from_static(&[0xff, 0xfe])
                } else {
                    Bytes::from(format!("row-{i:02}"))
                },
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let _ = runtime.send_batch(&items).await;
        assert_eq!(received.lock().unwrap().len(), 15);
        assert_eq!(metrics.snapshot().success, 15);
        assert_eq!(metrics.snapshot().failed, 1);
        runtime.shutdown_outage_buffer(true).await;
    }

    #[tokio::test]
    async fn invalid_row_in_greptimedb_opentsdb_mqtt_influx_batches_send_remaining_15() {
        // 1. GreptimeDB
        {
            let dir = temp_dir("gt_invalid_11");
            let seen_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let seen_lines = Arc::new(Mutex::new(Vec::<String>::new()));

            struct CaptureGreptime {
                seen_calls: Arc<std::sync::atomic::AtomicUsize>,
                seen_lines: Arc<Mutex<Vec<String>>>,
            }

            #[async_trait::async_trait]
            impl broker_connectors::GreptimeDbTransport for CaptureGreptime {
                async fn post_sql(&self, sql: &str) -> broker_connectors::Result<()> {
                    self.seen_calls.fetch_add(1, Ordering::Relaxed);
                    self.seen_lines.lock().unwrap().push(sql.to_string());
                    Ok(())
                }
                async fn post_influx(
                    &self,
                    lines: &str,
                    _precision: &str,
                ) -> broker_connectors::Result<()> {
                    self.seen_calls.fetch_add(1, Ordering::Relaxed);
                    let mut guard = self.seen_lines.lock().unwrap();
                    for line in lines.lines().filter(|l| !l.is_empty()) {
                        guard.push(line.to_string());
                    }
                    Ok(())
                }
            }

            let cfg: broker_connectors::GreptimeDbConfig =
                serde_json::from_value(serde_json::json!({
                    "endpoint": "http://127.0.0.1:4000",
                    "database": "public",
                    "format": "influx_line_protocol",
                    "table_template": "telemetry",
                    "batch_size": 16
                }))
                .expect("greptime cfg");
            let sink = Arc::new(
                broker_connectors::GreptimeDbSink::new(
                    cfg,
                    Arc::new(CaptureGreptime {
                        seen_calls: Arc::clone(&seen_calls),
                        seen_lines: Arc::clone(&seen_lines),
                    }),
                )
                .expect("greptime sink")
                .with_external_outage_buffer(true),
            );
            let metrics = Arc::new(ActionMetrics::new());
            let opts = crate::v5::action_sinks::ActionResourceOpts {
                batch_size: 16,
                batch_time: Duration::from_millis(20),
                worker_pool_size: 16,
                inflight_window: 1,
                resend_interval_ms: 50,
                ..crate::v5::action_sinks::ActionResourceOpts::default()
            };
            let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
                sink as Arc<dyn Sink>,
                opts,
                Arc::clone(&metrics),
                None,
                Arc::new(broker_config::SsrfConf::default),
                Some((&dir, "t_gt_inv", "act_gt_inv")),
            );
            let topic = Topic::new("sensors/gt").unwrap();
            let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
                .map(|i| broker_connectors::SinkBatchItem {
                    topic: topic.clone(),
                    payload: if i == 10 {
                        Bytes::from_static(b"not-json")
                    } else {
                        Bytes::from(format!(r#"{{"v":{i}}}"#))
                    },
                    qos: QoS::AtLeastOnce,
                    raw_payload: None,
                })
                .collect();
            let _ = runtime.send_batch(&items).await;
            assert_eq!(seen_lines.lock().unwrap().len(), 15);
            assert_eq!(metrics.snapshot().success, 15);
            assert_eq!(metrics.snapshot().failed, 1);
            runtime.shutdown_outage_buffer(true).await;
        }

        // 2. OpenTSDB
        {
            let dir = temp_dir("ot_invalid_11");
            let seen_points = Arc::new(std::sync::atomic::AtomicUsize::new(0));

            struct CaptureOpenTsdb {
                seen_points: Arc<std::sync::atomic::AtomicUsize>,
            }

            #[async_trait::async_trait]
            impl broker_connectors::OpenTsdbTransport for CaptureOpenTsdb {
                async fn put_http(
                    &self,
                    points: &[broker_connectors::OpenTsdbDataPoint],
                    _gzip: bool,
                ) -> broker_connectors::Result<broker_connectors::OpenTsdbSummaryResponse>
                {
                    self.seen_points.fetch_add(points.len(), Ordering::Relaxed);
                    Ok(broker_connectors::OpenTsdbSummaryResponse {
                        success: points.len(),
                        failed: 0,
                        errors: Vec::new(),
                    })
                }
                async fn put_telnet(&self, _lines: &str) -> broker_connectors::Result<()> {
                    Ok(())
                }
            }

            let cfg: broker_connectors::OpenTsdbConfig =
                serde_json::from_value(serde_json::json!({
                    "endpoint": "http://127.0.0.1:4242",
                    "protocol": "http",
                    "metric_template": "telemetry.m",
                    "value_field": "value",
                    "batch_size": 16
                }))
                .expect("opentsdb cfg");
            let sink = Arc::new(
                broker_connectors::OpenTsdbSink::new(
                    cfg,
                    Arc::new(CaptureOpenTsdb {
                        seen_points: Arc::clone(&seen_points),
                    }),
                )
                .expect("opentsdb sink")
                .with_external_outage_buffer(true),
            );
            let metrics = Arc::new(ActionMetrics::new());
            let opts = crate::v5::action_sinks::ActionResourceOpts {
                batch_size: 16,
                batch_time: Duration::from_millis(20),
                worker_pool_size: 16,
                inflight_window: 1,
                resend_interval_ms: 50,
                ..crate::v5::action_sinks::ActionResourceOpts::default()
            };
            let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
                sink as Arc<dyn Sink>,
                opts,
                Arc::clone(&metrics),
                None,
                Arc::new(broker_config::SsrfConf::default),
                Some((&dir, "t_ot_inv", "act_ot_inv")),
            );
            let topic = Topic::new("sensors/ot").unwrap();
            let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
                .map(|i| broker_connectors::SinkBatchItem {
                    topic: topic.clone(),
                    payload: if i == 10 {
                        Bytes::from_static(b"not-json")
                    } else {
                        Bytes::from(format!(r#"{{"metric":"m","value":{i}}}"#))
                    },
                    qos: QoS::AtLeastOnce,
                    raw_payload: None,
                })
                .collect();
            let _ = runtime.send_batch(&items).await;
            assert_eq!(seen_points.load(Ordering::Relaxed), 15);
            assert_eq!(metrics.snapshot().success, 15);
            assert_eq!(metrics.snapshot().failed, 1);
            runtime.shutdown_outage_buffer(true).await;
        }

        // 3. MQTT Bridge (invalid item 11: unrenderable payload template)
        {
            let dir = temp_dir("br_invalid_11");
            let transport = Arc::new(broker_connectors::MemoryMqttBridgeTransport::new());
            let cfg = broker_connectors::MqttBridgeSinkConfig {
                broker_address: "127.0.0.1:1883".to_string(),
                client_id: "indra-bridge-test".to_string(),
                clean_start: true,
                username: None,
                password: None,
                keep_alive_secs: 60,
                topic_prefix: None,
                topic_template: Some("out/${topic}".to_string()),
                payload_template: Some("${v}".to_string()),
                qos_override: None,
                retain_override: None,
                max_inflight: Some(10_000),
                max_batch_size: Some(16),
                linger_ms: Some(10),
                protocol: broker_connectors::MqttBridgeProtocol::V311,
                tls: None,
            };
            let sink = Arc::new(
                broker_connectors::MqttBridgeSink::new(
                    cfg,
                    Arc::clone(&transport) as Arc<dyn broker_connectors::MqttBridgeTransport>,
                )
                .expect("mqtt_bridge sink")
                .with_external_outage_buffer(true),
            );
            let metrics = Arc::new(ActionMetrics::new());
            let opts = crate::v5::action_sinks::ActionResourceOpts {
                batch_size: 16,
                batch_time: Duration::from_millis(20),
                worker_pool_size: 16,
                inflight_window: 1,
                resend_interval_ms: 50,
                ..crate::v5::action_sinks::ActionResourceOpts::default()
            };
            let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
                sink as Arc<dyn Sink>,
                opts,
                Arc::clone(&metrics),
                None,
                Arc::new(broker_config::SsrfConf::default),
                Some((&dir, "t_br_inv", "act_br_inv")),
            );
            let topic = Topic::new("sensors/br").unwrap();
            let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
                .map(|i| broker_connectors::SinkBatchItem {
                    topic: topic.clone(),
                    payload: if i == 10 {
                        Bytes::from_static(b"not-json")
                    } else {
                        Bytes::from(format!(r#"{{"v":{i}}}"#))
                    },
                    qos: QoS::AtLeastOnce,
                    raw_payload: None,
                })
                .collect();
            let _ = runtime.send_batch(&items).await;
            assert_eq!(transport.packets().len(), 15);
            assert_eq!(metrics.snapshot().success, 15);
            assert_eq!(metrics.snapshot().failed, 1);
            runtime.shutdown_outage_buffer(true).await;
        }

        // 4. InfluxDB (invalid item 11: non-UTF-8 payload)
        {
            let dir = temp_dir("if_invalid_11");
            let seen_lines = Arc::new(Mutex::new(Vec::<String>::new()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let lines_clone = Arc::clone(&seen_lines);
            let app = axum::Router::new().route(
                "/api/v2/write",
                axum::routing::post(move |body: axum::body::Bytes| {
                    let lines_clone = Arc::clone(&lines_clone);
                    async move {
                        let text = String::from_utf8_lossy(&body).to_string();
                        let mut guard = lines_clone.lock().unwrap();
                        for l in text.lines().filter(|l| !l.is_empty()) {
                            guard.push(l.to_string());
                        }
                        axum::http::StatusCode::NO_CONTENT
                    }
                }),
            );
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            let cfg = broker_connectors::InfluxDbSinkConfig {
                endpoint: format!("http://127.0.0.1:{port}"),
                org: "o".to_string(),
                bucket: "b".to_string(),
                token: "t".to_string(),
                measurement_template: "m".to_string(),
                precision: "ns".to_string(),
                batch_size: 16,
                batch_timeout_ms: 500,
                request_timeout_ms: Some(5000),
            };
            let ssrf = broker_config::SsrfConf {
                allow_cidrs: vec!["127.0.0.1/32".to_string()],
                ..broker_config::SsrfConf::default()
            };
            let sink = Arc::new(
                broker_connectors::InfluxDbSink::new_with_ssrf(cfg, &ssrf)
                    .expect("influxdb sink")
                    .with_external_outage_buffer(true),
            );
            let metrics = Arc::new(ActionMetrics::new());
            let opts = crate::v5::action_sinks::ActionResourceOpts {
                batch_size: 16,
                batch_time: Duration::from_millis(20),
                worker_pool_size: 16,
                inflight_window: 1,
                resend_interval_ms: 50,
                ..crate::v5::action_sinks::ActionResourceOpts::default()
            };
            let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
                sink as Arc<dyn Sink>,
                opts,
                Arc::clone(&metrics),
                None,
                Arc::new(move || ssrf.clone()),
                Some((&dir, "t_if_inv", "act_if_inv")),
            );
            let topic = Topic::new("sensors/if").unwrap();
            let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
                .map(|i| broker_connectors::SinkBatchItem {
                    topic: topic.clone(),
                    payload: if i == 10 {
                        Bytes::from_static(&[0xff, 0xfe])
                    } else {
                        Bytes::from(format!(r#"{{"v":{i}}}"#))
                    },
                    qos: QoS::AtLeastOnce,
                    raw_payload: None,
                })
                .collect();
            let _ = runtime.send_batch(&items).await;
            assert_eq!(seen_lines.lock().unwrap().len(), 15);
            assert_eq!(metrics.snapshot().success, 15);
            assert_eq!(metrics.snapshot().failed, 1);
            runtime.shutdown_outage_buffer(true).await;
            server.abort();
        }
    }

    #[tokio::test]
    async fn influxdb_preserves_raw_payload_on_send_and_outage_replay() {
        let dir = temp_dir("if_raw_payload");
        let down = Arc::new(AtomicBool::new(false));
        let seen_bodies = Arc::new(Mutex::new(Vec::<String>::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let down_clone = Arc::clone(&down);
        let bodies_clone = Arc::clone(&seen_bodies);
        let app = axum::Router::new().route(
            "/api/v2/write",
            axum::routing::post(move |body: axum::body::Bytes| {
                let down_clone = Arc::clone(&down_clone);
                let bodies_clone = Arc::clone(&bodies_clone);
                async move {
                    if down_clone.load(Ordering::SeqCst) {
                        return axum::http::StatusCode::SERVICE_UNAVAILABLE;
                    }
                    bodies_clone
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&body).to_string());
                    axum::http::StatusCode::NO_CONTENT
                }
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = broker_connectors::InfluxDbSinkConfig {
            endpoint: format!("http://127.0.0.1:{port}"),
            org: "o".to_string(),
            bucket: "b".to_string(),
            token: "t".to_string(),
            measurement_template: "m".to_string(),
            precision: "ns".to_string(),
            batch_size: 1,
            batch_timeout_ms: 50,
            request_timeout_ms: Some(5000),
        };
        let ssrf = broker_config::SsrfConf {
            allow_cidrs: vec!["127.0.0.1/32".to_string()],
            ..broker_config::SsrfConf::default()
        };
        let sink = Arc::new(
            broker_connectors::InfluxDbSink::new_with_ssrf(cfg, &ssrf)
                .expect("influxdb sink")
                .with_external_outage_buffer(true)
                .with_write_syntax("m,topic=${topic} raw_keep=${payload.raw_keep} ${timestamp}"),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            inflight_window: 1,
            resend_interval_ms: 25,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(move || ssrf.clone()),
            Some((&dir, "t_if_raw", "act_if_raw")),
        );

        let topic = Topic::new("sensors/raw").unwrap();
        let projected = Bytes::from_static(br#"{"temp":21}"#);
        let raw = Bytes::from_static(br#"{"temp":21,"raw_keep":"yes"}"#);

        // Initial delivery.
        broker_connectors::with_raw_payload(
            raw.clone(),
            runtime.send(&topic, &projected, QoS::AtLeastOnce),
        )
        .await
        .expect("initial influx send succeeds");

        // Outage delivery followed by recovery replay.
        down.store(true, Ordering::SeqCst);
        let _ = broker_connectors::with_raw_payload(
            raw.clone(),
            runtime.send(&topic, &projected, QoS::AtLeastOnce),
        )
        .await;
        down.store(false, Ordering::SeqCst);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while seen_bodies.lock().unwrap().len() < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let bodies = seen_bodies.lock().unwrap().clone();
        assert_eq!(bodies.len(), 2, "expected initial + replayed write");
        for (i, body) in bodies.iter().enumerate() {
            assert!(
                body.contains("raw_keep=yes"),
                "write {i} lost raw_payload field: {body}"
            );
        }
        runtime.shutdown_outage_buffer(true).await;
        server.abort();
    }

    #[cfg(feature = "elasticsearch")]
    #[tokio::test]
    async fn invalid_row_in_elasticsearch_batch_sends_remaining_15() {
        let dir = temp_dir("es_invalid_11");
        let transport = Arc::new(broker_connectors::MockElasticsearchTransport::new());
        transport.script_statuses(vec![200]);
        let cfg = broker_connectors::ElasticsearchSinkConfig {
            endpoint: "http://127.0.0.1:9200".to_string(),
            index_template: "iot-events".to_string(),
            doc_id_template: None,
            operation: broker_connectors::ElasticsearchOperation::Index,
            doc_template: Some("${payload}".to_string()),
            overwrite: true,
            doc_as_upsert: false,
            require_alias: false,
            routing: None,
            auth: broker_connectors::ElasticsearchAuth::None,
            batch_size: 16,
            batch_timeout_ms: 500,
            max_retries: 0,
            request_timeout_ms: None,
        };
        let sink = Arc::new(
            broker_connectors::ElasticsearchSink::new(
                cfg,
                Arc::clone(&transport) as Arc<dyn broker_connectors::ElasticsearchTransport>,
            )
            .expect("elasticsearch sink")
            .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 16,
            batch_time: Duration::from_millis(20),
            worker_pool_size: 16,
            inflight_window: 1,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_es_inv", "act_es_inv")),
        );
        let topic = Topic::new("sensors/es").unwrap();
        let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
            .map(|i| broker_connectors::SinkBatchItem {
                topic: topic.clone(),
                payload: if i == 10 {
                    Bytes::from_static(&[0xff, 0xfe])
                } else {
                    Bytes::from(format!(r#"{{"v":{i}}}"#))
                },
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let _ = runtime.send_batch(&items).await;
        let captured = transport.captured();
        assert_eq!(captured.len(), 1);
        let ndjson = String::from_utf8_lossy(&captured[0].body);
        let lines = ndjson.lines().filter(|l| !l.trim().is_empty()).count();
        assert_eq!(lines, 30, "expected 15 action+source pairs, got:\n{ndjson}");
        assert_eq!(metrics.snapshot().success, 15);
        assert_eq!(metrics.snapshot().failed, 1);
        runtime.shutdown_outage_buffer(true).await;
    }

    #[cfg(feature = "clickhouse")]
    #[tokio::test]
    async fn clickhouse_preserves_raw_payload_on_send_and_outage_replay() {
        let dir = temp_dir("ch_raw_payload");
        let down = Arc::new(AtomicBool::new(false));
        let seen_bodies = Arc::new(Mutex::new(Vec::<String>::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let down_clone = Arc::clone(&down);
        let bodies_clone = Arc::clone(&seen_bodies);
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(
                move |axum::extract::Query(params): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >,
                      body: axum::body::Bytes| {
                    let down_clone = Arc::clone(&down_clone);
                    let bodies_clone = Arc::clone(&bodies_clone);
                    async move {
                        if down_clone.load(Ordering::SeqCst) {
                            return axum::http::StatusCode::SERVICE_UNAVAILABLE;
                        }
                        let query = params.get("query").cloned().unwrap_or_default();
                        let combined = format!("{query}\n{}", String::from_utf8_lossy(&body));
                        bodies_clone.lock().unwrap().push(combined);
                        axum::http::StatusCode::OK
                    }
                },
            ),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = broker_connectors::ClickHouseSinkConfig {
            endpoint: format!("http://127.0.0.1:{port}"),
            database: "default".to_string(),
            table: "events".to_string(),
            format: "JSONEachRow".to_string(),
            username: "default".to_string(),
            password: String::new(),
            batch_size: 1,
            batch_timeout_ms: 50,
            request_timeout_ms: Some(5000),
        };
        let ssrf = broker_config::SsrfConf {
            allow_cidrs: vec!["127.0.0.1/32".to_string()],
            ..broker_config::SsrfConf::default()
        };
        let transport = broker_connectors::HttpClickHouseTransport::with_client_and_ssrf(
            &cfg,
            reqwest::Client::new(),
            ssrf.clone(),
        )
        .expect("clickhouse transport")
        .with_sql_template(
            "INSERT INTO events (topic, keep) VALUES (${topic}, ${payload.raw_keep})",
        );
        let sink = Arc::new(
            broker_connectors::ClickHouseSink::new(cfg, Arc::new(transport))
                .expect("clickhouse sink")
                .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            inflight_window: 1,
            resend_interval_ms: 25,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(move || ssrf.clone()),
            Some((&dir, "t_ch_raw", "act_ch_raw")),
        );

        let topic = Topic::new("sensors/raw").unwrap();
        let projected = Bytes::from_static(br#"{"temp":21}"#);
        let raw = Bytes::from_static(br#"{"temp":21,"raw_keep":"yes"}"#);

        broker_connectors::with_raw_payload(
            raw.clone(),
            runtime.send(&topic, &projected, QoS::AtLeastOnce),
        )
        .await
        .expect("initial clickhouse send succeeds");

        down.store(true, Ordering::SeqCst);
        let _ = broker_connectors::with_raw_payload(
            raw.clone(),
            runtime.send(&topic, &projected, QoS::AtLeastOnce),
        )
        .await;
        down.store(false, Ordering::SeqCst);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while seen_bodies.lock().unwrap().len() < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let bodies = seen_bodies.lock().unwrap().clone();
        assert_eq!(
            bodies.len(),
            2,
            "expected initial + replayed clickhouse write"
        );
        for (i, body) in bodies.iter().enumerate() {
            assert!(
                body.contains("yes"),
                "clickhouse write {i} lost raw_payload field: {body}"
            );
        }
        runtime.shutdown_outage_buffer(true).await;
        server.abort();
    }

    #[tokio::test]
    async fn postgres_rejected_rows_count_as_failed_not_success() {
        let dir = temp_dir("pg_rejected_failed");
        let transport = Arc::new(broker_connectors::MemoryPgTransport::new());
        transport.fail_batches_containing(
            b"BAD_PG_ROW",
            "postgres driver error: 23514: new row violates check constraint",
        );
        let cfg = broker_connectors::PostgreSqlSinkConfig {
            connection_url: "postgresql://u:p@127.0.0.1:5432/db".to_string(),
            sql_template: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
            pool_size: 1,
            batch_size: 16,
            batch_timeout_ms: 500,
        };
        let sink = Arc::new(
            broker_connectors::PostgreSqlSink::new(cfg, transport)
                .expect("pg sink")
                .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 16,
            batch_time: Duration::from_millis(20),
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_pg_rej", "act_pg_rej")),
        );
        let topic = Topic::new("sensors/pg").unwrap();

        // Batch of 16 with row 11 rejected -> success = 15, failed = 1.
        let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
            .map(|i| broker_connectors::SinkBatchItem {
                topic: topic.clone(),
                payload: if i == 10 {
                    Bytes::from_static(b"BAD_PG_ROW")
                } else {
                    Bytes::from(format!("ok-{i}"))
                },
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let _ = runtime.send_batch(&items).await;
        assert_eq!(metrics.snapshot().success, 15);
        assert_eq!(metrics.snapshot().failed, 1);
        runtime.shutdown_outage_buffer(true).await;

        // Single rejected row -> failed = 1, success = 0.
        let dir2 = temp_dir("pg_rejected_single");
        let transport2 = Arc::new(broker_connectors::MemoryPgTransport::new());
        transport2.fail_batches_containing(
            b"BAD_PG_ROW",
            "postgres driver error: 23514: new row violates check constraint",
        );
        let cfg2 = broker_connectors::PostgreSqlSinkConfig {
            connection_url: "postgresql://u:p@127.0.0.1:5432/db".to_string(),
            sql_template: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
            pool_size: 1,
            batch_size: 1,
            batch_timeout_ms: 0,
        };
        let sink2 = Arc::new(
            broker_connectors::PostgreSqlSink::new(cfg2, transport2)
                .expect("pg sink2")
                .with_external_outage_buffer(true),
        );
        let metrics2 = Arc::new(ActionMetrics::new());
        let opts2 = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime2 = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink2 as Arc<dyn Sink>,
            opts2,
            Arc::clone(&metrics2),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir2, "t_pg_rej2", "act_pg_rej2")),
        );
        let _ = runtime2
            .send(&topic, &Bytes::from_static(b"BAD_PG_ROW"), QoS::AtLeastOnce)
            .await;
        assert_eq!(metrics2.snapshot().success, 0);
        assert_eq!(metrics2.snapshot().failed, 1);
        runtime2.shutdown_outage_buffer(true).await;
    }

    #[tokio::test]
    async fn mysql_rejected_rows_count_as_failed_not_success() {
        struct RejectOneMySqlTransport;

        #[async_trait::async_trait]
        impl broker_connectors::MySqlTransport for RejectOneMySqlTransport {
            async fn execute_batch(
                &self,
                batch: &broker_connectors::MySqlBatch,
            ) -> broker_connectors::mysql::MySqlBatchOutcome {
                let mut rejected = Vec::new();
                for (i, row) in batch.rows.iter().enumerate() {
                    if row.get(2).is_some_and(|p| p == b"BAD_MYSQL_ROW") {
                        rejected.push((i, "mysql: 1062 Duplicate entry".to_string()));
                    }
                }
                broker_connectors::mysql::MySqlBatchOutcome {
                    processed: batch.rows.len(),
                    rejected,
                    error: None,
                }
            }
        }

        let dir = temp_dir("mysql_rejected_failed");
        let cfg = broker_connectors::MySqlSinkConfig {
            connection_url: "mysql://u:p@127.0.0.1:3306/db".to_string(),
            sql_template: "INSERT INTO t (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
            pool_size: 1,
            batch_size: 16,
            batch_timeout_ms: 500,
        };
        let sink = Arc::new(
            broker_connectors::MySqlSink::new(cfg, Arc::new(RejectOneMySqlTransport))
                .expect("mysql sink")
                .with_external_outage_buffer(true),
        );
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 16,
            batch_time: Duration::from_millis(20),
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_my_rej", "act_my_rej")),
        );
        let topic = Topic::new("sensors/mysql").unwrap();

        // Batch of 16 with row 11 rejected -> success = 15, failed = 1.
        let items: Vec<broker_connectors::SinkBatchItem> = (0..16)
            .map(|i| broker_connectors::SinkBatchItem {
                topic: topic.clone(),
                payload: if i == 10 {
                    Bytes::from_static(b"BAD_MYSQL_ROW")
                } else {
                    Bytes::from(format!("ok-{i}"))
                },
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let _ = runtime.send_batch(&items).await;
        assert_eq!(metrics.snapshot().success, 15);
        assert_eq!(metrics.snapshot().failed, 1);
        runtime.shutdown_outage_buffer(true).await;

        // Single rejected row -> failed = 1, success = 0.
        let dir2 = temp_dir("mysql_rejected_single");
        let cfg2 = broker_connectors::MySqlSinkConfig {
            connection_url: "mysql://u:p@127.0.0.1:3306/db".to_string(),
            sql_template: "INSERT INTO t (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
            pool_size: 1,
            batch_size: 1,
            batch_timeout_ms: 0,
        };
        let sink2 = Arc::new(
            broker_connectors::MySqlSink::new(cfg2, Arc::new(RejectOneMySqlTransport))
                .expect("mysql sink2")
                .with_external_outage_buffer(true),
        );
        let metrics2 = Arc::new(ActionMetrics::new());
        let opts2 = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 50,
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime2 = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            sink2 as Arc<dyn Sink>,
            opts2,
            Arc::clone(&metrics2),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir2, "t_my_rej2", "act_my_rej2")),
        );
        let _ = runtime2
            .send(
                &topic,
                &Bytes::from_static(b"BAD_MYSQL_ROW"),
                QoS::AtLeastOnce,
            )
            .await;
        assert_eq!(metrics2.snapshot().success, 0);
        assert_eq!(metrics2.snapshot().failed, 1);
        runtime2.shutdown_outage_buffer(true).await;
    }

    #[tokio::test]
    async fn resend_worker_treats_batch_partial_outcome_failed_as_final_even_with_pool_text() {
        struct RejectPoolNameSink {
            down: AtomicBool,
        }

        #[async_trait::async_trait]
        impl Sink for RejectPoolNameSink {
            fn kind(&self) -> &'static str {
                "pgsql"
            }

            async fn send(
                &self,
                _topic: &Topic,
                payload: &Bytes,
                _qos: QoS,
            ) -> Result<(), ConnectorError> {
                if self.down.load(Ordering::SeqCst) {
                    return Err(ConnectorError::Connection("connection refused".to_string()));
                }
                if payload.as_ref() == b"BAD_POOL_ROW" {
                    return Err(ConnectorError::BatchPartialOutcome {
                        succeeded: Vec::new(),
                        failed: vec![0],
                        retryable: Vec::new(),
                        source: Box::new(ConnectorError::Dispatch(
                            "null value in column \"pool_id\" violates not-null constraint"
                                .to_string(),
                        )),
                    });
                }
                Ok(())
            }
        }

        let dir = temp_dir("resend_batch_partial_pool");
        let sink = Arc::new(RejectPoolNameSink {
            down: AtomicBool::new(true),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::ZERO,
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 50,
            request_ttl: Some(Duration::from_secs(30)),
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };
        let runtime = crate::v5::action_sinks::ActionRuntimeSink::with_outage_context(
            Arc::clone(&sink) as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
            Arc::new(broker_config::SsrfConf::default),
            Some((&dir, "t_pool_rej", "act_pool_rej")),
        );
        let topic = Topic::new("t/pool").unwrap();
        let _ = runtime
            .send(
                &topic,
                &Bytes::from_static(b"BAD_POOL_ROW"),
                QoS::AtLeastOnce,
            )
            .await;
        let _ = runtime
            .send(&topic, &Bytes::from_static(b"GOOD_ROW"), QoS::AtLeastOnce)
            .await;
        assert_eq!(metrics.snapshot().queuing, 2);

        sink.down.store(false, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            let snap = metrics.snapshot();
            if snap.failed == 1 && snap.success == 1 && snap.queuing == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.failed, 1, "expected rejected row failed: {snap:?}");
        assert_eq!(snap.success, 1, "expected good row delivered: {snap:?}");
        assert_eq!(snap.queuing, 0, "queue must not stay blocked: {snap:?}");
        runtime.shutdown_outage_buffer(true).await;
    }

    #[tokio::test]
    async fn action_update_preserves_outage_metrics_without_double_counting() {
        let dir = temp_dir("update_no_double_count");
        let engine =
            broker_rules::RuleEngine::new(16, broker_rules::BackpressurePolicy::DropOldest);
        let key = broker_config::v5_action_sink_key("act_upd_cnt");
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::from_millis(10),
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 100,
            request_ttl: Some(Duration::from_secs(30)),
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };

        // Initial generation with target down.
        let tx1 = Arc::new(TogglePgTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner1 = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&tx1) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("pg sink 1")
            .with_kind("pgsql"),
        );
        let rt1 = crate::v5::action_sinks::wrap_action_runtime(
            &engine,
            &key,
            Arc::clone(&inner1) as Arc<dyn Sink>,
            opts.clone(),
            None,
            Some((&dir, "t_upd_cnt", "act_upd_cnt")),
        );
        engine.connectors().register(key.clone(), Arc::clone(&rt1));

        let metrics = engine
            .action_metrics_record(&key)
            .expect("action metrics record");
        let topic = Topic::new("t/upd").unwrap();
        let _ = rt1
            .send(
                &topic,
                &Bytes::from_static(br#"{"seq":1}"#),
                QoS::AtLeastOnce,
            )
            .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            let snap = metrics.snapshot();
            if snap.queuing == 1 && snap.inflight == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.total, 1, "initial total: {snap:?}");
        assert_eq!(snap.matched, 1, "initial matched: {snap:?}");
        assert_eq!(snap.queuing, 1, "initial queuing: {snap:?}");

        // Two live updates while target remains down: counters must stay 1.
        for gen in 2..=3 {
            let old = engine.connectors().get(&key).expect("prior sink");
            old.shutdown_outage_buffer(false).await;
            let tx = Arc::new(TogglePgTransport {
                down: AtomicBool::new(true),
                rows: Mutex::new(Vec::new()),
            });
            let inner = Arc::new(
                broker_connectors::postgres::PostgreSqlSink::new(
                    pg_test_config(),
                    Arc::clone(&tx) as Arc<dyn broker_connectors::postgres::PgTransport>,
                )
                .expect("pg sink update")
                .with_kind("pgsql"),
            );
            let rt = crate::v5::action_sinks::wrap_action_runtime(
                &engine,
                &key,
                Arc::clone(&inner) as Arc<dyn Sink>,
                opts.clone(),
                None,
                Some((&dir, "t_upd_cnt", "act_upd_cnt")),
            );
            engine.connectors().register(key.clone(), rt);
            let snap = metrics.snapshot();
            assert_eq!(snap.total, 1, "after update {gen} total: {snap:?}");
            assert_eq!(snap.matched, 1, "after update {gen} matched: {snap:?}");
            assert_eq!(snap.queuing, 1, "after update {gen} queuing: {snap:?}");
        }

        // Third replacement brings the target back up: message delivers once, queuing drops to 0.
        let old = engine.connectors().get(&key).expect("prior sink");
        old.shutdown_outage_buffer(false).await;
        let tx_up = Arc::new(TogglePgTransport {
            down: AtomicBool::new(false),
            rows: Mutex::new(Vec::new()),
        });
        let inner_up = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&tx_up) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("pg sink up")
            .with_kind("pgsql"),
        );
        let rt_up = crate::v5::action_sinks::wrap_action_runtime(
            &engine,
            &key,
            Arc::clone(&inner_up) as Arc<dyn Sink>,
            opts,
            None,
            Some((&dir, "t_upd_cnt", "act_upd_cnt")),
        );
        engine
            .connectors()
            .register(key.clone(), Arc::clone(&rt_up));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            let snap = metrics.snapshot();
            if snap.success == 1 && snap.queuing == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.total, 1, "final total: {snap:?}");
        assert_eq!(snap.matched, 1, "final matched: {snap:?}");
        assert_eq!(snap.success, 1, "final success: {snap:?}");
        assert_eq!(snap.queuing, 0, "final queuing: {snap:?}");
        assert_eq!(tx_up.rows.lock().unwrap().len(), 1);
        rt_up.shutdown_outage_buffer(true).await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn action_update_with_zero_disk_limit_drops_queued_message_from_metrics() {
        let dir = temp_dir("update_zero_disk_drop");
        let engine =
            broker_rules::RuleEngine::new(16, broker_rules::BackpressurePolicy::DropOldest);
        let key = broker_config::v5_action_sink_key("act_zero_disk");
        let opts = crate::v5::action_sinks::ActionResourceOpts {
            batch_size: 1,
            batch_time: Duration::from_millis(10),
            worker_pool_size: 1,
            inflight_window: 1,
            resend_interval_ms: 100,
            buffer_disk_limit: 0,
            request_ttl: Some(Duration::from_secs(30)),
            ..crate::v5::action_sinks::ActionResourceOpts::default()
        };

        let tx1 = Arc::new(TogglePgTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner1 = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&tx1) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("pg sink 1")
            .with_kind("pgsql"),
        );
        let rt1 = crate::v5::action_sinks::wrap_action_runtime(
            &engine,
            &key,
            Arc::clone(&inner1) as Arc<dyn Sink>,
            opts.clone(),
            None,
            Some((&dir, "t_zero_disk", "act_zero_disk")),
        );
        engine.connectors().register(key.clone(), Arc::clone(&rt1));

        let metrics = engine
            .action_metrics_record(&key)
            .expect("action metrics record");
        let topic = Topic::new("t/zero").unwrap();
        let _ = rt1
            .send(
                &topic,
                &Bytes::from_static(br#"{"seq":1}"#),
                QoS::AtLeastOnce,
            )
            .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            let snap = metrics.snapshot();
            if snap.queuing == 1 && snap.inflight == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.queuing, 1, "initial queuing: {snap:?}");
        assert_eq!(snap.dropped, 0, "initial dropped: {snap:?}");

        // Live update with buffer_disk_limit = 0 cannot persist the queued row.
        let old = engine.connectors().get(&key).expect("prior sink");
        old.shutdown_outage_buffer(false).await;
        let tx2 = Arc::new(TogglePgTransport {
            down: AtomicBool::new(true),
            rows: Mutex::new(Vec::new()),
        });
        let inner2 = Arc::new(
            broker_connectors::postgres::PostgreSqlSink::new(
                pg_test_config(),
                Arc::clone(&tx2) as Arc<dyn broker_connectors::postgres::PgTransport>,
            )
            .expect("pg sink 2")
            .with_kind("pgsql"),
        );
        let rt2 = crate::v5::action_sinks::wrap_action_runtime(
            &engine,
            &key,
            Arc::clone(&inner2) as Arc<dyn Sink>,
            opts,
            None,
            Some((&dir, "t_zero_disk", "act_zero_disk")),
        );
        engine.connectors().register(key.clone(), Arc::clone(&rt2));

        let snap = metrics.snapshot();
        assert_eq!(snap.total, 1, "total after update: {snap:?}");
        assert_eq!(snap.matched, 1, "matched after update: {snap:?}");
        assert_eq!(snap.queuing, 0, "queuing after update: {snap:?}");
        assert_eq!(snap.dropped, 1, "dropped after update: {snap:?}");
        assert_eq!(
            snap.dropped_resource_stopped, 1,
            "dropped_resource_stopped after update: {snap:?}"
        );
        rt2.shutdown_outage_buffer(true).await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn restart_double_rebuild_all_action_sinks_counts_recovered_messages_once() {
        let dir = temp_dir("restart_double_rebuild");
        let cache_dir = action_cache_dir(&dir, "default", "act_restart_dbl");
        let quota = global_tenant_disk_quotas().tracker_for("default");
        let mut seed_buf = OutageBuffer::open(
            OutageBufferConfig::default(),
            "default".to_string(),
            "act_restart_dbl".to_string(),
            cache_dir,
            Arc::clone(&quota),
        );
        let topic = Topic::new("t/restart").unwrap();
        for seq in 0..3 {
            let rec = OutageRecord::from_message_with_raw(
                &topic,
                &Bytes::from(format!(r#"{{"seq":{seq}}}"#)),
                QoS::AtLeastOnce,
                None,
            );
            let pushed = seed_buf.push(rec, None);
            assert!(pushed.accepted, "seed push {seq} must be accepted");
        }
        let persisted = seed_buf.close_and_persist();
        assert_eq!(persisted.total_dropped(), 0, "no seeded rows dropped");

        // Fresh engine + registry + stores, matching cold boot.
        let registry = Arc::new(
            broker_config::ConfigRegistry::load(&dir).expect("load config registry for test"),
        );
        let engine =
            broker_rules::RuleEngine::new(16, broker_rules::BackpressurePolicy::DropOldest);
        let connectors = crate::v5::rules::ConnectorStore::from_registry(&registry, &engine);
        let actions = crate::v5::actions::ActionStore::from_registry(&registry);
        let alarms = crate::v5::alarms::AlarmStore::new();

        connectors.upsert(serde_json::json!({
            "name": "conn_restart_dbl",
            "type": "webhook",
            "url": "http://127.0.0.1:1",
            "enable": true
        }));
        actions
            .insert(crate::v5::actions::ActionRecord {
                id: "act_restart_dbl".to_string(),
                name: "act_restart_dbl".to_string(),
                action_type: "webhook".to_string(),
                enable: true,
                tenant: "default".to_string(),
                connector: "conn_restart_dbl".to_string(),
                parameters: serde_json::json!({ "path": "/hook" }),
                resource_opts: serde_json::json!({
                    "resend_interval_ms": 60000
                }),
                params: serde_json::json!({}),
            })
            .expect("insert action record");

        let key = broker_config::v5_action_sink_key("act_restart_dbl");
        // Boot calls rebuild_all_action_sinks twice (ApiState::new and serve_api).
        let replaced_1 = crate::v5::action_sinks::rebuild_all_action_sinks(
            &engine,
            &connectors,
            &actions,
            &alarms,
        );
        let replaced_2 = crate::v5::action_sinks::rebuild_all_action_sinks(
            &engine,
            &connectors,
            &actions,
            &alarms,
        );

        let snap = engine
            .action_metrics_record(&key)
            .expect("metrics record created on boot")
            .snapshot();
        assert_eq!(snap.total, 3, "total after double rebuild: {snap:?}");
        assert_eq!(snap.matched, 3, "matched after double rebuild: {snap:?}");
        assert_eq!(snap.queuing, 3, "queuing after double rebuild: {snap:?}");

        for old in replaced_1.into_iter().chain(replaced_2) {
            old.shutdown_outage_buffer(true).await;
        }
        if let Some(active) = engine.connectors().get(&key) {
            active.shutdown_outage_buffer(true).await;
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
