/// Cap the sweep sleep at 30 s so live `await_rel_timeout` updates take effect promptly without busy-polling.
const AWAIT_REL_SWEEP_SECS: u64 = 30;

/// Periodically check all sessions for QoS 2 inbound entries whose
/// `arrival_at` timestamp plus `await_rel_timeout` has elapsed.
/// Expired entries are dropped, `messages_dropped` is incremented,
/// and `awaiting_rel_cnt` is decremented. When all entries for a session
/// are expired, `awaiting_rel_cnt` is reset to zero.
///
/// This function spawns a tokio background task that checks every sweep,
/// reading the current `await_rel_timeout` from the session manager live
/// on every iteration so runtime PUT updates take effect without restart.
/// Sleeps `min(30s, live_timeout)` between sweeps with a prompt first tick.
/// Wakes early when the timeout is reconfigured via the watch channel.
pub fn run_await_rel_loop(
    sessions: std::sync::Arc<broker_session::SessionManager>,
    metrics: std::sync::Arc<broker_observability::Metrics>,
) {
    let mut rx = sessions.subscribe_await_rel_timeout();
    let mut await_rel_timeout = *rx.borrow();
    tokio::spawn(async move {
        // Prompt first tick: check immediately with the current timeout.
        if await_rel_timeout != 0 {
            check_await_rel_expirations(&sessions, &metrics, await_rel_timeout);
        }
        loop {
            let sleep_for = if await_rel_timeout == 0 {
                std::time::Duration::from_secs(AWAIT_REL_SWEEP_SECS)
            } else {
                std::time::Duration::from_secs(AWAIT_REL_SWEEP_SECS)
                    .min(std::time::Duration::from_secs(await_rel_timeout))
            };
            tokio::select! {
                _ = tokio::time::sleep(sleep_for) => {
                    // Periodic tick: check with the current timeout.
                    if await_rel_timeout != 0 {
                        check_await_rel_expirations(&sessions, &metrics, await_rel_timeout);
                    }
                }
                Ok(_) = rx.changed() => {
                    // Timeout was updated: re-read and check immediately.
                    await_rel_timeout = *rx.borrow();
                    if await_rel_timeout != 0 {
                        check_await_rel_expirations(&sessions, &metrics, await_rel_timeout);
                    }
                }
            }
        }
    });
}

/// One tick of the awaiting-PUBREL expiration check.
fn check_await_rel_expirations(
    sessions: &std::sync::Arc<broker_session::SessionManager>,
    metrics: &std::sync::Arc<broker_observability::Metrics>,
    await_rel_timeout: u64,
) {
    let now = std::time::Instant::now();

    // Check every session for expired QoS 2 inbound entries.
    for session_arc in sessions.all_sessions() {
        let inbound = session_arc.qos2_inbound.read();

        let mut expired_ids: Vec<u16> = Vec::new();
        for (pid, entry) in inbound.iter() {
            let elapsed = now.duration_since(entry.arrival_at);
            let secs = elapsed.as_secs();
            if secs >= await_rel_timeout {
                expired_ids.push(*pid);
            }
        }

        drop(inbound); // release read lock before writing

        for pid in &expired_ids {
            if let Some(_removed) = session_arc.take_qos2_inbound(*pid) {
                metrics.inc_messages_dropped();
            }
        }

        // If no entries remain, reset the counter.
        let remaining = session_arc.qos2_inbound.read().len();
        if remaining == 0 {
            session_arc
                .awaiting_rel_cnt
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }
}
