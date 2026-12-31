//! Rule action counter synchronization for buffered action sinks.
//!
//! Action sinks buffer items across async flushes. These helpers claim the
//! originating rule counter handle at enqueue time and credit `success`,
//! `failed`, or `discarded` when the batch flushes or drops.

use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::Mutex;

use broker_connectors::{Sink, SinkBatchItem};
use broker_rules::action_counters::{current_rule_counters, RuleActionCounters};
use broker_rules::ActionMetrics;
use tokio::sync::RwLock;

use super::action_sinks::QueuedMessage;

/// Maximum deferred inner-sink counter handles held per action runtime.
/// Reason: bounds per-action memory when an inner driver buffers rows across
/// calls (`RULEBOOK` `R-CLARIFY-1121` #6 default bound).
pub(crate) const MAX_DEFERRED_INNER_ROWS: usize = 10_000;

/// Claim the current task's rule counter handle and mark it as deferred.
pub(crate) fn claim_current_rule_counters() -> Option<RuleActionCounters> {
    let counters = current_rule_counters()?;
    counters.mark_deferred();
    Some(counters)
}

/// Split queued messages into driver batch items (with per-item raw payload) and rule counter handles.
pub(super) fn split_batch(
    rows: Vec<QueuedMessage>,
) -> (Vec<SinkBatchItem>, Vec<Option<RuleActionCounters>>) {
    let mut items = Vec::with_capacity(rows.len());
    let mut counters = Vec::with_capacity(rows.len());
    for row in rows {
        items.push(SinkBatchItem {
            topic: row.topic,
            payload: row.payload,
            qos: row.qos,
            raw_payload: row.raw_payload,
        });
        counters.push(row.rule_counters);
    }
    (items, counters)
}

/// Credit `success` or `failed` for each item in a flushed batch.
pub(crate) fn record_batch_outcome(counters: &[Option<RuleActionCounters>], succeeded: bool) {
    for entry in counters.iter().flatten() {
        if succeeded {
            entry.record_success();
        } else {
            entry.record_failed();
        }
    }
}

/// Credit `discarded` for one dropped message's originating rule.
pub(crate) fn record_discarded(counters: Option<&RuleActionCounters>) {
    if let Some(entry) = counters {
        entry.record_discarded();
    }
}

/// Credit `discarded` for every dropped message in a slice or iterator.
pub(crate) fn record_discarded_iter<'a, I>(counters: I)
where
    I: IntoIterator<Item = Option<&'a RuleActionCounters>>,
{
    for entry in counters.into_iter().flatten() {
        entry.record_discarded();
    }
}

/// Bounded FIFO queue of deferred rule counter handles for buffered inner sinks.
///
/// The `RwLock` serializes `inner.flush()` against `inner.send_batch()`.
/// Buffering sinks (`s3` or `azure_blob` with `batch_size > 1`) serialize sends
/// with exclusive write locks. Sinks with pending or deferred rows also use
/// exclusive write locks. Non-buffering sinks keep concurrent sends on shared
/// read locks so `inflight_window` concurrency stays intact.
#[derive(Default)]
pub(crate) struct DeferredInnerCounters {
    io_gate: RwLock<()>,
    queue: Mutex<VecDeque<Option<RuleActionCounters>>>,
}

impl DeferredInnerCounters {
    fn has_deferred(&self) -> bool {
        !self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Settle deferred and live counter handles after one `send_batch` or `flush`.
    ///
    /// On success, pop `candidate - pending_after.min(candidate)` entries as `success`.
    /// Enqueue remaining live handles so the queue holds at most `MAX_DEFERRED_INNER_ROWS`.
    /// Refuse overflow handles immediately as `failed`.
    /// On failure, drain all candidate entries and credit `failed` once per entry.
    pub(crate) fn settle_send_outcome(
        &self,
        succeeded: bool,
        pending_after: usize,
        live_counters: Vec<Option<RuleActionCounters>>,
        metrics: &ActionMetrics,
    ) {
        if !succeeded {
            let drained = {
                let mut queue = self
                    .queue
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let mut all: Vec<Option<RuleActionCounters>> = queue.drain(..).collect();
                all.extend(live_counters);
                all
            };
            let failed = drained.len() as u64;
            if failed > 0 {
                record_batch_outcome(&drained, false);
                metrics.failed.fetch_add(failed, Ordering::Relaxed);
            }
            return;
        }

        let (flushed_entries, overflow_entries) = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let candidate = queue.len().saturating_add(live_counters.len());
            let remaining = pending_after.min(candidate);
            let flushed_count = candidate.saturating_sub(remaining);

            let mut flushed = Vec::with_capacity(flushed_count);
            let mut live_iter = live_counters.into_iter();
            for _ in 0..flushed_count {
                if let Some(entry) = queue.pop_front() {
                    flushed.push(entry);
                } else if let Some(entry) = live_iter.next() {
                    flushed.push(entry);
                }
            }
            let mut overflow = Vec::new();
            for entry in live_iter {
                if queue.len() < MAX_DEFERRED_INNER_ROWS {
                    queue.push_back(entry);
                } else {
                    overflow.push(entry);
                }
            }
            (flushed, overflow)
        };

        let succeeded_count = flushed_entries.len() as u64;
        if succeeded_count > 0 {
            record_batch_outcome(&flushed_entries, true);
            metrics
                .success
                .fetch_add(succeeded_count, Ordering::Relaxed);
        }
        let refused_count = overflow_entries.len() as u64;
        if refused_count > 0 {
            record_batch_outcome(&overflow_entries, false);
            metrics.failed.fetch_add(refused_count, Ordering::Relaxed);
        }
    }

    /// Settle deferred counter handles after one `inner.flush()` call.
    pub(crate) fn settle_flush_outcome(
        &self,
        succeeded: bool,
        pending_after: usize,
        metrics: &ActionMetrics,
    ) {
        self.settle_send_outcome(succeeded, pending_after, Vec::new(), metrics);
    }

    /// Return true when `inner` buffers rows across `send_batch` calls under `batch_size > 1`.
    fn inner_buffers_batches(inner: &dyn Sink, action_batch_enabled: bool) -> bool {
        action_batch_enabled && matches!(inner.kind(), "s3" | "azure_blob")
    }

    /// Send one batch through `inner` and settle deferred and live counters.
    ///
    /// When `defer_retryable` is true and `inner.send_batch` fails with a retryable
    /// error (and no inner-buffered deferred rows are pending), the live counters are
    /// returned unsettled inside `Err((error, Some(live_counters)))` so the caller can
    /// enqueue the batch into the outage buffer without crediting `failed`.
    pub(crate) async fn send_and_settle_or_retry(
        &self,
        inner: &dyn Sink,
        live: &[SinkBatchItem],
        mut live_counters: Vec<Option<RuleActionCounters>>,
        action_batch_enabled: bool,
        metrics: &ActionMetrics,
        defer_retryable: bool,
    ) -> Result<
        (),
        (
            broker_connectors::ConnectorError,
            Option<Vec<(usize, Option<RuleActionCounters>)>>,
        ),
    > {
        let (_exclusive, _shared) = if Self::inner_buffers_batches(inner, action_batch_enabled)
            || inner.pending_rows() > 0
            || self.has_deferred()
        {
            (Some(self.io_gate.write().await), None)
        } else {
            (None, Some(self.io_gate.read().await))
        };
        let outcome = inner.send_batch(live).await;
        let pending_after = inner.pending_rows();
        match outcome {
            Ok(()) => {
                self.settle_send_outcome(true, pending_after, live_counters, metrics);
                Ok(())
            }
            Err(broker_connectors::ConnectorError::BatchPartialOutcome {
                succeeded,
                failed,
                retryable,
                source,
            }) => {
                let mut slots: Vec<Option<Option<RuleActionCounters>>> =
                    live_counters.into_iter().map(Some).collect();
                let mut ok_counters = Vec::with_capacity(succeeded.len());
                for idx in succeeded {
                    if let Some(c) = slots.get_mut(idx).and_then(Option::take) {
                        ok_counters.push(c);
                    }
                }
                if !ok_counters.is_empty() {
                    record_batch_outcome(&ok_counters, true);
                    metrics
                        .success
                        .fetch_add(ok_counters.len() as u64, Ordering::Relaxed);
                }

                let mut fail_counters = Vec::with_capacity(failed.len());
                for idx in failed {
                    if let Some(c) = slots.get_mut(idx).and_then(Option::take) {
                        fail_counters.push(c);
                    }
                }
                if !fail_counters.is_empty() {
                    record_batch_outcome(&fail_counters, false);
                    metrics
                        .failed
                        .fetch_add(fail_counters.len() as u64, Ordering::Relaxed);
                }

                let mut retry_items = Vec::with_capacity(retryable.len());
                for idx in retryable {
                    if let Some(c) = slots.get_mut(idx).and_then(Option::take) {
                        retry_items.push((idx, c));
                    }
                }
                if !retry_items.is_empty()
                    && defer_retryable
                    && !self.has_deferred()
                    && super::action_sinks::outage_buffer::is_retryable_error(&source)
                {
                    return Err((*source, Some(retry_items)));
                }
                if !retry_items.is_empty() {
                    let retry_counters: Vec<Option<RuleActionCounters>> =
                        retry_items.into_iter().map(|(_, c)| c).collect();
                    self.settle_send_outcome(false, pending_after, retry_counters, metrics);
                }
                Err((*source, None))
            }
            Err(err) => {
                let (processed, inner_err) = err.into_partial();
                let processed = processed.min(live_counters.len());
                let remaining_counters = live_counters.split_off(processed);
                let finished_counters = live_counters;
                if processed > 0 {
                    record_batch_outcome(&finished_counters, true);
                    metrics
                        .success
                        .fetch_add(processed as u64, Ordering::Relaxed);
                }
                if defer_retryable
                    && !self.has_deferred()
                    && super::action_sinks::outage_buffer::is_retryable_error(&inner_err)
                {
                    let retry_items = remaining_counters
                        .into_iter()
                        .enumerate()
                        .map(|(offset, c)| (processed + offset, c))
                        .collect();
                    return Err((inner_err, Some(retry_items)));
                }
                self.settle_send_outcome(false, pending_after, remaining_counters, metrics);
                Err((inner_err, None))
            }
        }
    }

    /// Flush `inner` unconditionally and settle deferred counters.
    pub(crate) async fn flush_inner(
        &self,
        inner: &dyn Sink,
        metrics: &ActionMetrics,
    ) -> broker_connectors::Result<()> {
        let _exclusive = self.io_gate.write().await;
        let outcome = inner.flush().await;
        let pending_after = inner.pending_rows();
        self.settle_flush_outcome(outcome.is_ok(), pending_after, metrics);
        outcome
    }

    /// Flush `inner` when buffered rows remain and settle deferred counters.
    pub(crate) async fn flush_if_pending(
        &self,
        inner: &dyn Sink,
        metrics: &ActionMetrics,
    ) -> broker_connectors::Result<()> {
        if inner.pending_rows() == 0 {
            return Ok(());
        }
        let _exclusive = self.io_gate.write().await;
        if inner.pending_rows() == 0 {
            return Ok(());
        }
        let outcome = inner.flush().await;
        let pending_after = inner.pending_rows();
        self.settle_flush_outcome(outcome.is_ok(), pending_after, metrics);
        outcome
    }

    /// Drain remaining deferred counters on runtime drop and credit discards.
    pub(crate) fn drop_remaining(&self, metrics: &ActionMetrics) {
        let remaining: Vec<Option<RuleActionCounters>> = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            queue.drain(..).collect()
        };
        let count = remaining.len() as u64;
        if count == 0 {
            return;
        }
        record_discarded_iter(remaining.iter().map(Option::as_ref));
        metrics.dropped.fetch_add(count, Ordering::Relaxed);
        metrics.dropped_other.fetch_add(count, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    use std::sync::Arc;

    use broker_protocol::{QoS, Topic};
    use broker_rules::action_counters::with_rule_counters;
    use bytes::Bytes;

    use super::super::action_sinks::{ActionResourceOpts, ActionRuntimeSink};

    /// Excess rows deferred above `MAX_DEFERRED_INNER_ROWS` to verify overflow refusal.
    /// Reason: three rows prove multi-entry overflow refusal without inflating runtime.
    const OVERFLOW_TEST_ROWS: usize = 3;

    /// Buffered rows held across sends before dropping the runtime.
    /// Reason: three rows verify multi-entry discard accounting on `Drop`.
    const DROP_TEST_ROWS: usize = 3;

    /// Batch size above `DROP_TEST_ROWS` so the test runtime keeps rows deferred.
    /// Reason: ten exceeds `DROP_TEST_ROWS` while matching standard action batch defaults.
    const DROP_TEST_BATCH_SIZE: usize = 10;

    fn test_rule_counters() -> (
        RuleActionCounters,
        Arc<AtomicU64>,
        Arc<AtomicU64>,
        Arc<AtomicU64>,
    ) {
        let success = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let discarded = Arc::new(AtomicU64::new(0));
        let handle = RuleActionCounters::new(
            Arc::clone(&success),
            Arc::clone(&failed),
            Arc::clone(&discarded),
        );
        (handle, success, failed, discarded)
    }

    struct BufferingTestSink {
        pending: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Sink for BufferingTestSink {
        async fn send(
            &self,
            _topic: &Topic,
            _payload: &Bytes,
            _qos: QoS,
        ) -> broker_connectors::Result<()> {
            self.pending.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send_batch(&self, items: &[SinkBatchItem]) -> broker_connectors::Result<()> {
            self.pending.fetch_add(items.len(), Ordering::SeqCst);
            Ok(())
        }

        async fn flush(&self) -> broker_connectors::Result<()> {
            self.pending.store(0, Ordering::SeqCst);
            Ok(())
        }

        fn pending_rows(&self) -> usize {
            self.pending.load(Ordering::SeqCst)
        }

        fn kind(&self) -> &'static str {
            "test_buffering"
        }
    }

    #[test]
    fn deferred_inner_counters_enforce_cap_and_credit_overflow_as_failed() {
        let deferred = DeferredInnerCounters::default();
        let metrics = ActionMetrics::new();
        let (rule_handle, rule_ok, rule_fail, rule_disc) = test_rule_counters();

        let full_batch = vec![Some(rule_handle.clone()); MAX_DEFERRED_INNER_ROWS];
        deferred.settle_send_outcome(true, MAX_DEFERRED_INNER_ROWS, full_batch, &metrics);
        assert_eq!(deferred.len(), MAX_DEFERRED_INNER_ROWS);
        assert_eq!(metrics.snapshot().success, 0);
        assert_eq!(metrics.snapshot().failed, 0);
        assert_eq!(rule_ok.load(Ordering::Relaxed), 0);
        assert_eq!(rule_fail.load(Ordering::Relaxed), 0);

        let overflow_batch = vec![Some(rule_handle); OVERFLOW_TEST_ROWS];
        deferred.settle_send_outcome(
            true,
            MAX_DEFERRED_INNER_ROWS + OVERFLOW_TEST_ROWS,
            overflow_batch,
            &metrics,
        );
        assert_eq!(deferred.len(), MAX_DEFERRED_INNER_ROWS);
        assert_eq!(metrics.snapshot().failed, OVERFLOW_TEST_ROWS as u64);
        assert_eq!(rule_fail.load(Ordering::Relaxed), OVERFLOW_TEST_ROWS as u64);
        assert_eq!(metrics.snapshot().success, 0);
        assert_eq!(rule_ok.load(Ordering::Relaxed), 0);

        deferred.settle_flush_outcome(true, 0, &metrics);
        assert_eq!(deferred.len(), 0);
        assert_eq!(metrics.snapshot().success, MAX_DEFERRED_INNER_ROWS as u64);
        assert_eq!(
            rule_ok.load(Ordering::Relaxed),
            MAX_DEFERRED_INNER_ROWS as u64
        );
        assert_eq!(metrics.snapshot().failed, OVERFLOW_TEST_ROWS as u64);
        assert_eq!(rule_fail.load(Ordering::Relaxed), OVERFLOW_TEST_ROWS as u64);
        assert_eq!(rule_disc.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn deferred_inner_counters_drop_settlement_credits_dropped_and_discarded() {
        let inner = Arc::new(BufferingTestSink {
            pending: AtomicUsize::new(0),
        });
        let metrics = Arc::new(ActionMetrics::new());
        let opts = ActionResourceOpts {
            batch_size: DROP_TEST_BATCH_SIZE,
            ..ActionResourceOpts::default()
        };
        let runtime = ActionRuntimeSink::new(
            Arc::clone(&inner) as Arc<dyn Sink>,
            opts,
            Arc::clone(&metrics),
            None,
        );
        let (rule_handle, rule_ok, rule_fail, rule_disc) = test_rule_counters();
        let topic = Topic::new("mn31/drop").expect("valid topic");
        let payload = Bytes::from_static(br#"{"v":1}"#);

        for _ in 0..DROP_TEST_ROWS {
            with_rule_counters(
                rule_handle.clone(),
                runtime.send(&topic, &payload, QoS::AtMostOnce),
            )
            .await
            .expect("buffered row succeeds");
        }

        assert_eq!(inner.pending_rows(), DROP_TEST_ROWS);
        let before = metrics.snapshot();
        assert_eq!(before.matched, DROP_TEST_ROWS as u64);
        assert_eq!(before.success, 0);
        assert_eq!(before.failed, 0);
        assert_eq!(before.dropped, 0);
        assert_eq!(before.dropped_other, 0);
        assert_eq!(rule_ok.load(Ordering::Relaxed), 0);
        assert_eq!(rule_fail.load(Ordering::Relaxed), 0);
        assert_eq!(rule_disc.load(Ordering::Relaxed), 0);

        drop(runtime);

        let after = metrics.snapshot();
        assert_eq!(after.dropped, DROP_TEST_ROWS as u64);
        assert_eq!(after.dropped_other, DROP_TEST_ROWS as u64);
        assert_eq!(after.success, 0);
        assert_eq!(after.failed, 0);
        assert_eq!(rule_disc.load(Ordering::Relaxed), DROP_TEST_ROWS as u64);
        assert_eq!(rule_ok.load(Ordering::Relaxed), 0);
        assert_eq!(rule_fail.load(Ordering::Relaxed), 0);
    }
}
