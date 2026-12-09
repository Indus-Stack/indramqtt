//! Live enforcement gate for `retainer.enable`.
//!
//! Reads the shared [`RetainerConfigStore`] on retained publish and
//! subscribe paths only; non-retained fan-out and fan-in never touch it.

use broker_api::v5::retainer::RetainerConfigStore;

/// Returns `true` when the broker retainer is enabled.
///
/// Uses one atomic load with no lock or allocation.
#[inline]
pub(crate) fn is_enabled(config: &RetainerConfigStore) -> bool {
    config.is_enabled()
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_api::v5::retainer::RetainerConfig;

    #[test]
    fn gate_reflects_enable_flag() {
        let store = RetainerConfigStore::new();
        assert!(is_enabled(&store));

        let disabled = RetainerConfig {
            enable: false,
            ..Default::default()
        };
        store.replace(disabled).expect("disable retainer");

        assert!(!is_enabled(&store));
    }
}
