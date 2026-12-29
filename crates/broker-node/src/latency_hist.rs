//! Opt-in lock-free latency histograms for internal broker stages.
//!
//! Compiled only when the `latency-hist` Cargo feature is enabled.
//! Default builds do not compile this module and incur zero overhead.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Number of log2-microsecond buckets per histogram.
pub(crate) const HIST_BUCKETS: usize = 32;

/// Minimum elapsed time in microseconds before logging a slow write event.
const SLOW_EVENT_THRESHOLD_US: u64 = 50_000;

/// Minimum interval in milliseconds between consecutive slow-event logs.
const SLOW_LOG_INTERVAL_MS: u64 = 1_000;

static PROCESS_EPOCH: OnceLock<Instant> = OnceLock::new();
static LAST_SLOW_LOG_MS: AtomicU64 = AtomicU64::new(0);

static READ_TO_ROUTE: LatencyHistogram = LatencyHistogram::new();
static ROUTE_TO_DEQUEUE: LatencyHistogram = LatencyHistogram::new();
static DEQUEUE_TO_WRITE: LatencyHistogram = LatencyHistogram::new();
static READ_TO_PUBACK_WRITE: LatencyHistogram = LatencyHistogram::new();

/// Stamps `enqueue_ns` on an outgoing frame before routing.
#[inline]
pub(crate) fn stamp_enqueue(mut frame: brokerlink::BrokerFrame) -> brokerlink::BrokerFrame {
    frame.enqueue_ns = now_ns();
    frame
}

/// Spawns a detached Unix task that resets all histograms on `SIGUSR1`.
#[cfg(unix)]
pub(crate) fn spawn_reset_on_usr1() {
    tokio::spawn(async {
        if let Ok(mut usr1) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())
        {
            while usr1.recv().await.is_some() {
                reset();
            }
        }
    });
}

/// Returns monotonic nanoseconds elapsed since the process epoch.
#[inline]
pub(crate) fn now_ns() -> u64 {
    let epoch = PROCESS_EPOCH.get_or_init(Instant::now);
    epoch.elapsed().as_nanos() as u64
}

/// Maps elapsed microseconds to a log2 bucket index in `0..=31`.
#[inline]
pub(crate) fn bucket_index(us: u64) -> usize {
    (64 - us.max(1).leading_zeros() as usize)
        .saturating_sub(1)
        .min(HIST_BUCKETS - 1)
}

/// Lock-free fixed-size log2-microsecond histogram.
pub(crate) struct LatencyHistogram {
    buckets: [AtomicU64; HIST_BUCKETS],
    total: AtomicU64,
}

impl LatencyHistogram {
    /// Creates a zeroed histogram.
    pub(crate) const fn new() -> Self {
        #[allow(clippy::declare_interior_mutable_const)]
        const ZERO: AtomicU64 = AtomicU64::new(0);
        Self {
            buckets: [ZERO; HIST_BUCKETS],
            total: AtomicU64::new(0),
        }
    }

    /// Records one duration in nanoseconds.
    #[inline]
    pub(crate) fn record_ns(&self, elapsed_ns: u64) {
        let idx = bucket_index(elapsed_ns / 1_000);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed);
    }

    /// Resets the total count and every bucket to zero.
    pub(crate) fn reset(&self) {
        self.total.store(0, Ordering::Relaxed);
        for bucket in &self.buckets {
            bucket.store(0, Ordering::Relaxed);
        }
    }

    /// Returns a snapshot of `(total, buckets)`.
    pub(crate) fn snapshot(&self) -> (u64, [u64; HIST_BUCKETS]) {
        let total = self.total.load(Ordering::Relaxed);
        let mut buckets = [0u64; HIST_BUCKETS];
        for (slot, src) in buckets.iter_mut().zip(&self.buckets) {
            *slot = src.load(Ordering::Relaxed);
        }
        (total, buckets)
    }
}

/// Records `read_to_route` latency in nanoseconds.
#[inline]
pub(crate) fn record_read_to_route_ns(elapsed_ns: u64) {
    READ_TO_ROUTE.record_ns(elapsed_ns);
}

/// Records `route_to_dequeue` latency from a stamped `enqueue_ns`.
///
/// Unstamped frames (`enqueue_ns == 0`) are skipped so they do not pollute
/// the histogram.
#[inline]
pub(crate) fn record_route_to_dequeue(enqueue_ns: u64) {
    if enqueue_ns == 0 {
        return;
    }
    let elapsed_ns = now_ns().saturating_sub(enqueue_ns);
    ROUTE_TO_DEQUEUE.record_ns(elapsed_ns);
}

/// Records `dequeue_to_write` latency in nanoseconds.
#[inline]
pub(crate) fn record_dequeue_to_write_ns(elapsed_ns: u64) {
    DEQUEUE_TO_WRITE.record_ns(elapsed_ns);
}

/// Records `read_to_puback_write` latency in nanoseconds.
#[inline]
pub(crate) fn record_read_to_puback_write_ns(elapsed_ns: u64) {
    READ_TO_PUBACK_WRITE.record_ns(elapsed_ns);
}

/// Logs a rate-limited warning (at most once per second) when a write exceeds 50 ms.
pub(crate) fn maybe_log_slow_event(
    stage: &str,
    batch_frames: usize,
    batch_bytes: usize,
    write_us: u64,
) {
    if write_us <= SLOW_EVENT_THRESHOLD_US {
        return;
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let last_ms = LAST_SLOW_LOG_MS.load(Ordering::Relaxed);
    if now_ms.saturating_sub(last_ms) < SLOW_LOG_INTERVAL_MS {
        return;
    }
    if LAST_SLOW_LOG_MS
        .compare_exchange(last_ms, now_ms, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        tracing::warn!(
            stage,
            batch_frames,
            batch_bytes,
            write_us,
            "slow broker egress write"
        );
    }
}

/// Resets all four latency histograms to zero.
pub(crate) fn reset() {
    READ_TO_ROUTE.reset();
    ROUTE_TO_DEQUEUE.reset();
    DEQUEUE_TO_WRITE.reset();
    READ_TO_PUBACK_WRITE.reset();
}

fn write_hist_json(out: &mut String, name: &str, hist: &LatencyHistogram, leading_comma: bool) {
    let (total, buckets) = hist.snapshot();
    if leading_comma {
        out.push(',');
    }
    let _ = write!(out, "\"{name}\":{{\"total\":{total},\"buckets\":[");
    for (idx, count) in buckets.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{count}");
    }
    out.push_str("]}");
}

/// Serializes all four histograms using the exact JSON schema.
pub(crate) fn dump_json() -> String {
    let mut out = String::with_capacity(512);
    out.push('{');
    write_hist_json(&mut out, "read_to_route", &READ_TO_ROUTE, false);
    write_hist_json(&mut out, "route_to_dequeue", &ROUTE_TO_DEQUEUE, true);
    write_hist_json(&mut out, "dequeue_to_write", &DEQUEUE_TO_WRITE, true);
    write_hist_json(
        &mut out,
        "read_to_puback_write",
        &READ_TO_PUBACK_WRITE,
        true,
    );
    out.push('}');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn bucket_index_clamps_expected_values() {
        assert_eq!(bucket_index(0), 0);
        assert_eq!(bucket_index(1), 0);
        assert_eq!(bucket_index(1_000), 9);
        assert_eq!(bucket_index(10_000_001), 23);
        assert_eq!(bucket_index(u64::MAX), 31);
    }

    #[test]
    fn reset_zeroes_all_totals_and_buckets() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        record_read_to_route_ns(1_000_000);
        record_route_to_dequeue(now_ns().saturating_sub(2_000_000));
        record_dequeue_to_write_ns(3_000_000);
        record_read_to_puback_write_ns(4_000_000);

        reset();

        for hist in [
            &READ_TO_ROUTE,
            &ROUTE_TO_DEQUEUE,
            &DEQUEUE_TO_WRITE,
            &READ_TO_PUBACK_WRITE,
        ] {
            let (total, buckets) = hist.snapshot();
            assert_eq!(total, 0);
            assert!(buckets.iter().all(|&count| count == 0));
        }
    }

    #[test]
    fn unstamped_route_to_dequeue_is_skipped() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset();
        record_route_to_dequeue(0);
        let (total, buckets) = ROUTE_TO_DEQUEUE.snapshot();
        assert_eq!(total, 0);
        assert!(buckets.iter().all(|&count| count == 0));
    }

    #[test]
    fn dump_json_has_all_four_keys_and_32_buckets() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        reset();
        record_read_to_route_ns(500_000);
        let raw = dump_json();
        let parsed: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
        let obj = parsed.as_object().expect("JSON object");
        assert_eq!(obj.len(), 4);
        for key in [
            "read_to_route",
            "route_to_dequeue",
            "dequeue_to_write",
            "read_to_puback_write",
        ] {
            let entry = obj.get(key).expect("histogram key present");
            assert!(entry.get("total").and_then(|v| v.as_u64()).is_some());
            let buckets = entry
                .get("buckets")
                .and_then(|v| v.as_array())
                .expect("buckets array");
            assert_eq!(buckets.len(), 32);
        }
    }
}
