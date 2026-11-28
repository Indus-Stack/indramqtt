//! Recovery helpers for poisoned locks and corrupted configuration.
//!
//! Provides functions to recover state when threads panic or files corrupt.

use crate::Shared;
use broker_config::ConfigRegistry;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::warn;

/// Load configuration registry with safe fallback for corrupted state.
///
/// Attempts to load the registry from the given directory. If loading
/// fails, logs a warning and falls back to a clean scratch registry.
pub(crate) fn load_defaults_registry_fallback(dir: &std::path::Path) -> ConfigRegistry {
    match ConfigRegistry::load(dir) {
        Ok(registry) => registry,
        Err(err) => {
            warn!(
                "Failed to load registry from {}: {err}. Falling back to default registry.",
                dir.display()
            );
            static FALLBACK_COUNTER: AtomicU64 = AtomicU64::new(0);
            let mut attempt = 0u64;
            loop {
                let slot = FALLBACK_COUNTER.fetch_add(1, Ordering::Relaxed);
                let nanos = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_nanos())
                    .unwrap_or(0);
                let fallback_dir = std::env::temp_dir().join(format!(
                    "indramqtt-fallback-{nanos}-{}-{slot}-{attempt}",
                    std::process::id()
                ));
                if let Ok(reg) = ConfigRegistry::load(&fallback_dir) {
                    return reg;
                }
                attempt += 1;
                if attempt > 5 {
                    if let Ok(reg) = ConfigRegistry::load_for_boot(&fallback_dir) {
                        return reg;
                    }
                }
            }
        }
    }
}

/// Copies shared listener and startup configuration onto API state.
///
/// Recovers cleanly if any RwLock was poisoned by a panicked thread.
pub(crate) fn copy_startup_locks_to_api_state(shared: &Shared, state: &mut broker_api::ApiState) {
    let maybe_listeners = match shared.api_listeners.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };
    if let Some(listeners) = maybe_listeners {
        state.listeners = listeners;
    }
    let maybe_startup = match shared.api_startup_config.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };
    if let Some(startup) = maybe_startup {
        // MC-02: apply the `mcp` section to the management switch.
        // Disabled answers 404 on `POST /mcp`. Read-only lists and runs
        // read tools only.
        let mcp = startup.config().mcp.clone();
        state.mcp.apply(mcp.enabled, mcp.read_only);
        match state.startup_config.write() {
            Ok(mut guard) => *guard = Some(startup),
            Err(poisoned) => *poisoned.into_inner() = Some(startup),
        }
    }
}

/// Updates shared listener and startup configuration locks.
///
/// Recovers cleanly if any RwLock was poisoned by a panicked thread.
pub(crate) fn update_startup_locks(
    shared: &Shared,
    listeners: broker_config::schema::ListenersConf,
    layered: broker_config::layers::LayeredConfig,
) {
    match shared.api_listeners.write() {
        Ok(mut guard) => *guard = Some(Arc::new(listeners)),
        Err(poisoned) => *poisoned.into_inner() = Some(Arc::new(listeners)),
    }
    match shared.api_startup_config.write() {
        Ok(mut guard) => *guard = Some(Arc::new(layered)),
        Err(poisoned) => *poisoned.into_inner() = Some(Arc::new(layered)),
    }
}
