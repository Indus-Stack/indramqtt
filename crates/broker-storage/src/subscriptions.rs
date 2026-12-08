//! Durable backing for per-session topic subscriptions.
//!
//! Each durable session stores its active topic filters on disk so a
//! broker restart restores routing before listeners accept traffic.
//! One file per `(tenant, client id)` pair lives under
//! `<dir>/<encoded-client>.subs` for default-tenant sessions and
//! `<dir>/<encoded-tenant>+<encoded-client>.subs` for named tenants.
//!
//! Frame layout per file: `[u32 len][record bytes][u32 crc32(record)]`,
//! all integers little-endian. Every rewrite writes a unique
//! `.<key>.<pid>.<seq>.tmp` file and renames it into place. `open_with_config`
//! removes orphan `*.tmp` files before returning.

use super::stream::FsyncPolicy;
use crate::{Result, StorageError};
use broker_protocol::{QoS, TopicFilter};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const DEFAULT_TENANT_ID: &str = "default";

/// Maximum subscriptions stored across a tenant or restore pass.
pub const MAX_SUBSCRIPTIONS: usize = 100_000;

/// Maximum persisted subscription sessions tracked per tenant.
pub const MAX_SESSIONS_PER_TENANT: usize = 100_000;

/// Largest single subscription frame accepted on recovery.
const MAX_FRAME_BYTES: usize = 128 * 1024;

/// Minimum record bytes: qos(1) + no_local(1) + rap(1) + rh(1) + filter_len(4).
const MIN_RECORD_BYTES: usize = 1 + 1 + 1 + 1 + 4;

/// Longest topic filter accepted from a subscription file.
const MAX_FILTER_BYTES: usize = 65_535;

/// Tuning for [`SubscriptionStore::open_with_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionConfig {
    /// When bytes are forced to stable storage.
    pub fsync: FsyncPolicy,
}

impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            fsync: FsyncPolicy::EveryWrite,
        }
    }
}

impl SubscriptionConfig {
    /// Override the fsync policy.
    pub fn with_fsync(mut self, fsync: FsyncPolicy) -> Self {
        self.fsync = fsync;
        self
    }
}

/// One persisted subscription record for a durable session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionRecord {
    pub filter: TopicFilter,
    pub qos: QoS,
    pub no_local: u8,
    pub rap: u8,
    pub rh: u8,
}

/// Disk-backed store for durable session subscriptions.
pub struct SubscriptionStore {
    dir: PathBuf,
    fsync: FsyncPolicy,
    recovery_torn: AtomicU64,
    persist_failed: AtomicU64,
    tmp_seq: AtomicU64,
}

impl SubscriptionStore {
    /// Open or create a subscription store at `dir` with `EveryWrite` fsync.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_config(dir, SubscriptionConfig::default())
    }

    /// Open or create a subscription store at `dir` with `config`.
    pub fn open_with_config(dir: impl AsRef<Path>, config: SubscriptionConfig) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir).map_err(|e| {
            StorageError::Engine(format!(
                "cannot create subscriptions dir {}: {e}",
                dir.display()
            ))
        })?;
        sweep_orphan_tmps(&dir);
        Ok(Self {
            dir,
            fsync: config.fsync,
            recovery_torn: AtomicU64::new(0),
            persist_failed: AtomicU64::new(0),
            tmp_seq: AtomicU64::new(0),
        })
    }

    /// Backing directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Torn tails discarded by [`load_in_tenant`](SubscriptionStore::load_in_tenant) so far.
    pub fn recovery_torn(&self) -> u64 {
        self.recovery_torn.load(Ordering::Relaxed)
    }

    /// File writes that failed.
    pub fn persist_failed(&self) -> u64 {
        self.persist_failed.load(Ordering::Relaxed)
    }

    /// List all valid `(tenant, client_id)` pairs with a `.subs` file on disk,
    /// bounded per tenant by [`MAX_SESSIONS_PER_TENANT`].
    pub fn session_keys(&self) -> Vec<(String, String)> {
        let mut keys = Vec::new();
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return keys;
        };
        let mut per_tenant: HashMap<String, usize> = HashMap::new();
        for entry in entries.flatten() {
            if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(stem) = name.strip_suffix(".subs") else {
                continue;
            };
            let Some((tenant, client_id)) = decode_key(stem) else {
                continue;
            };
            let count = per_tenant.entry(tenant.clone()).or_insert(0);
            if *count >= MAX_SESSIONS_PER_TENANT {
                continue;
            }
            *count += 1;
            keys.push((tenant, client_id));
        }
        keys.sort();
        keys
    }

    /// Load persisted subscriptions for `(tenant, client_id)`.
    /// Returns `(records, torn_frames)`.
    pub fn load_in_tenant(&self, tenant: &str, client_id: &str) -> (Vec<SubscriptionRecord>, u64) {
        let path = self.session_path(tenant, client_id);
        let Ok(mut file) = std::fs::File::open(&path) else {
            return (Vec::new(), 0);
        };
        let mut bytes = Vec::new();
        if file.read_to_end(&mut bytes).is_err() {
            return (Vec::new(), 0);
        }
        let mut records = Vec::new();
        let mut offset = 0usize;
        let mut torn = 0u64;
        while offset < bytes.len() {
            if bytes.len() - offset < 4 {
                torn += 1;
                break;
            }
            let len = u32::from_le_bytes([
                bytes[offset],
                bytes[offset + 1],
                bytes[offset + 2],
                bytes[offset + 3],
            ]) as usize;
            if !(MIN_RECORD_BYTES..=MAX_FRAME_BYTES).contains(&len)
                || bytes.len() - offset < 4 + len + 4
            {
                torn += 1;
                break;
            }
            let rec_start = offset + 4;
            let rec_end = rec_start + len;
            let crc_end = rec_end + 4;
            let expected_crc = u32::from_le_bytes([
                bytes[rec_end],
                bytes[rec_end + 1],
                bytes[rec_end + 2],
                bytes[rec_end + 3],
            ]);
            if crc32(&bytes[rec_start..rec_end]) != expected_crc {
                torn += 1;
                break;
            }
            let Some(rec) = decode_record(&bytes[rec_start..rec_end]) else {
                torn += 1;
                break;
            };
            if records.len() >= MAX_SUBSCRIPTIONS {
                break;
            }
            records.push(rec);
            offset = crc_end;
        }
        if torn > 0 {
            self.recovery_torn.fetch_add(torn, Ordering::Relaxed);
            if let Ok(mut f) = std::fs::OpenOptions::new().write(true).open(&path) {
                let _ = f.set_len(offset as u64);
                let _ = f.flush();
            }
        }
        (records, torn)
    }

    /// Atomically rewrite the subscription file for `(tenant, client_id)`.
    /// Removes the file when `records` is empty.
    pub fn rewrite_in_tenant(
        &self,
        tenant: &str,
        client_id: &str,
        records: &[SubscriptionRecord],
    ) -> Result<()> {
        if records.is_empty() {
            self.remove_in_tenant(tenant, client_id);
            return Ok(());
        }
        if records.len() > MAX_SUBSCRIPTIONS {
            self.persist_failed.fetch_add(1, Ordering::Relaxed);
            return Err(StorageError::Engine(format!(
                "subscription count {} exceeds MAX_SUBSCRIPTIONS {}",
                records.len(),
                MAX_SUBSCRIPTIONS
            )));
        }
        let mut buf = Vec::new();
        for rec in records {
            let encoded = encode_record(rec);
            let len = u32::try_from(encoded.len()).map_err(|_| {
                self.persist_failed.fetch_add(1, Ordering::Relaxed);
                StorageError::Engine("subscription record exceeds u32".into())
            })?;
            let crc = crc32(&encoded);
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(&encoded);
            buf.extend_from_slice(&crc.to_le_bytes());
        }
        let stem = encode_key(tenant, client_id);
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".{stem}.{}.{seq}.tmp", std::process::id());
        let tmp_path = self.dir.join(tmp_name);
        let target_path = self.session_path(tenant, client_id);
        let write_res = (|| -> std::io::Result<()> {
            let mut file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&tmp_path)?;
            file.write_all(&buf)?;
            file.flush()?;
            if self.fsync == FsyncPolicy::EveryWrite {
                file.sync_data()?;
            }
            drop(file);
            std::fs::rename(&tmp_path, &target_path)?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp_path);
            self.persist_failed.fetch_add(1, Ordering::Relaxed);
            return Err(StorageError::Engine(format!(
                "failed to rewrite subscription file {}: {e}",
                target_path.display()
            )));
        }
        Ok(())
    }

    /// Remove the subscription file for `(tenant, client_id)`.
    pub fn remove_in_tenant(&self, tenant: &str, client_id: &str) {
        let path = self.session_path(tenant, client_id);
        if let Err(e) = std::fs::remove_file(&path) {
            if e.kind() != std::io::ErrorKind::NotFound {
                self.persist_failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn session_path(&self, tenant: &str, client_id: &str) -> PathBuf {
        let stem = encode_key(tenant, client_id);
        self.dir.join(format!("{stem}.subs"))
    }
}

fn sweep_orphan_tmps(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".tmp") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn encode_key_part(part: &str) -> String {
    let mut out = String::with_capacity(part.len());
    for b in part.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn decode_key_part(enc: &str) -> Option<String> {
    let bytes = enc.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 3 > bytes.len() {
                return None;
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            let b = u8::from_str_radix(hex, 16).ok()?;
            out.push(b);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn encode_key(tenant: &str, client_id: &str) -> String {
    if tenant == DEFAULT_TENANT_ID {
        encode_key_part(client_id)
    } else {
        format!("{}+{}", encode_key_part(tenant), encode_key_part(client_id))
    }
}

fn decode_key(stem: &str) -> Option<(String, String)> {
    match stem.split_once('+') {
        None => decode_key_part(stem).map(|c| (DEFAULT_TENANT_ID.to_string(), c)),
        Some((tenant_enc, client_enc)) => {
            if tenant_enc.is_empty() || client_enc.is_empty() || client_enc.contains('+') {
                return None;
            }
            let tenant = decode_key_part(tenant_enc)?;
            let client_id = decode_key_part(client_enc)?;
            if tenant.is_empty() || client_id.is_empty() {
                return None;
            }
            Some((tenant, client_id))
        }
    }
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            if crc & 1 == 1 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

fn encode_record(rec: &SubscriptionRecord) -> Vec<u8> {
    let filter_bytes = rec.filter.as_str().as_bytes();
    let mut out = Vec::with_capacity(MIN_RECORD_BYTES + filter_bytes.len());
    out.push(u8::from(rec.qos));
    out.push(rec.no_local);
    out.push(rec.rap);
    out.push(rec.rh);
    out.extend_from_slice(&(filter_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(filter_bytes);
    out
}

fn decode_record(buf: &[u8]) -> Option<SubscriptionRecord> {
    if buf.len() < MIN_RECORD_BYTES {
        return None;
    }
    let qos = QoS::try_from(buf[0]).ok()?;
    let no_local = buf[1];
    let rap = buf[2];
    let rh = buf[3];
    let filter_len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    if filter_len == 0
        || filter_len > MAX_FILTER_BYTES
        || buf.len() != MIN_RECORD_BYTES + filter_len
    {
        return None;
    }
    let filter_str = std::str::from_utf8(&buf[8..]).ok()?;
    let filter = TopicFilter::new(filter_str).ok()?;
    Some(SubscriptionRecord {
        filter,
        qos,
        no_local,
        rap,
        rh,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "indra-subs-test-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn roundtrip_and_tenant_isolation() {
        let dir = temp_dir("roundtrip");
        let store = SubscriptionStore::open(&dir).expect("open");
        let r1 = SubscriptionRecord {
            filter: TopicFilter::new("sensors/+/temp").unwrap(),
            qos: QoS::AtLeastOnce,
            no_local: 1,
            rap: 0,
            rh: 1,
        };
        let r2 = SubscriptionRecord {
            filter: TopicFilter::new("alerts/#").unwrap(),
            qos: QoS::ExactlyOnce,
            no_local: 0,
            rap: 1,
            rh: 2,
        };
        store
            .rewrite_in_tenant("default", "cli+1", std::slice::from_ref(&r1))
            .expect("rewrite default");
        store
            .rewrite_in_tenant("acme", "cli+1", std::slice::from_ref(&r2))
            .expect("rewrite acme");

        let reopened = SubscriptionStore::open(&dir).expect("reopen");
        let keys = reopened.session_keys();
        assert_eq!(
            keys,
            vec![
                ("acme".to_string(), "cli+1".to_string()),
                ("default".to_string(), "cli+1".to_string()),
            ]
        );
        assert_eq!(reopened.load_in_tenant("default", "cli+1"), (vec![r1], 0));
        assert_eq!(reopened.load_in_tenant("acme", "cli+1"), (vec![r2], 0));

        reopened.remove_in_tenant("default", "cli+1");
        assert_eq!(reopened.load_in_tenant("default", "cli+1"), (vec![], 0));
        assert_eq!(reopened.session_keys().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sweeps_orphan_tmp_and_recovers_torn_tail() {
        let dir = temp_dir("torn");
        let store = SubscriptionStore::open(&dir).expect("open");
        let r1 = SubscriptionRecord {
            filter: TopicFilter::new("a/b").unwrap(),
            qos: QoS::AtMostOnce,
            no_local: 0,
            rap: 0,
            rh: 0,
        };
        store
            .rewrite_in_tenant("default", "c1", std::slice::from_ref(&r1))
            .expect("rewrite");
        std::fs::write(dir.join(".c1.1.0.tmp"), b"orphan").expect("write tmp");

        let path = dir.join("c1.subs");
        let mut data = std::fs::read(&path).expect("read");
        data.extend_from_slice(b"\x09\x00\x00\x00corrupt");
        std::fs::write(&path, data).expect("append torn");

        let reopened = SubscriptionStore::open(&dir).expect("reopen");
        assert!(!dir.join(".c1.1.0.tmp").exists(), "orphan tmp swept");
        let (loaded, torn) = reopened.load_in_tenant("default", "c1");
        assert_eq!(loaded, vec![r1]);
        assert_eq!(torn, 1);
        assert_eq!(reopened.recovery_torn(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
