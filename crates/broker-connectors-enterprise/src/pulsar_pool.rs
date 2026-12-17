//! Bounded producer cache and token authentication for Apache Pulsar.

use broker_config::secrets::{is_secret_ref, resolve_maybe_secret, FILE_PREFIX};
use broker_connectors::{ConnectorError, Result};
use pulsar::error::{ConnectionError, ProducerError};
use pulsar::{Authentication, Pulsar, TokioExecutor};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Maximum number of cached producers per transport.
/// Reason: bounds per-topic producer state for dynamic templated topics.
pub const MAX_CACHED_PRODUCERS: usize = 128;

/// Default timeout for Pulsar client and producer handshakes in milliseconds.
/// Reason: matches the default `PulsarSinkConfig::timeout()` bound of 5 s.
const DEFAULT_TIMEOUT_MS: u64 = 5_000;

/// Cached producer entry with monotonic LRU sequence number.
struct CachedProducer {
    producer: Arc<Mutex<pulsar::producer::Producer<TokioExecutor>>>,
    last_used: u64,
}

/// Internal cache map and monotonic access counter.
struct ProducerCacheState {
    entries: HashMap<String, CachedProducer>,
    clock: u64,
}

impl ProducerCacheState {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            clock: 0,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.clock = self.clock.wrapping_add(1);
        self.clock
    }
}

/// Authenticated Pulsar client with a bounded per-topic producer cache.
pub struct PulsarClientPool {
    client: Arc<Pulsar<TokioExecutor>>,
    producers: Mutex<ProducerCacheState>,
    timeout: Duration,
}

impl PulsarClientPool {
    /// Create a pool from an authenticated client with the default timeout.
    pub fn new(client: Pulsar<TokioExecutor>) -> Self {
        Self::with_timeout(client, Duration::from_millis(DEFAULT_TIMEOUT_MS))
    }

    /// Create a pool from an authenticated client with a custom timeout.
    pub fn with_timeout(client: Pulsar<TokioExecutor>, timeout: Duration) -> Self {
        Self {
            client: Arc::new(client),
            producers: Mutex::new(ProducerCacheState::new()),
            timeout,
        }
    }

    /// Get a cached producer for the topic or create and cache a new one.
    pub async fn get_or_create_producer(
        &self,
        topic_path: &str,
    ) -> Result<Arc<Mutex<pulsar::producer::Producer<TokioExecutor>>>> {
        {
            let mut state = self.producers.lock().await;
            let tick = state.next_tick();
            if let Some(cached) = state.entries.get_mut(topic_path) {
                cached.last_used = tick;
                return Ok(Arc::clone(&cached.producer));
            }
        }

        // Build the producer outside the cache lock so cached topics stay unblocked
        // and a failed build never evicts an existing healthy entry.
        let timeout = self.timeout;
        let producer = tokio::time::timeout(
            timeout,
            self.client.producer().with_topic(topic_path).build(),
        )
        .await
        .map_err(|_| {
            ConnectorError::Connection(format!(
                "pulsar driver producer timed out after {timeout:?}"
            ))
        })?
        .map_err(|e| ConnectorError::Connection(format!("pulsar driver producer failed: {e:?}")))?;

        let mut state = self.producers.lock().await;
        let tick = state.next_tick();
        if let Entry::Occupied(mut entry) = state.entries.entry(topic_path.to_string()) {
            let cached = entry.get_mut();
            cached.last_used = tick;
            return Ok(Arc::clone(&cached.producer));
        }

        if state.entries.len() >= MAX_CACHED_PRODUCERS {
            if let Some(lru_topic) = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(topic, _)| topic.clone())
            {
                state.entries.remove(&lru_topic);
            }
        }

        let producer_arc = Arc::new(Mutex::new(producer));
        state.entries.insert(
            topic_path.to_string(),
            CachedProducer {
                producer: Arc::clone(&producer_arc),
                last_used: tick,
            },
        );
        Ok(producer_arc)
    }

    /// Remove one topic producer from the cache after a send error.
    pub async fn evict_producer(&self, topic_path: &str) {
        self.producers.lock().await.entries.remove(topic_path);
    }

    /// Clear all cached producers on reconnect or transport failure.
    pub async fn clear(&self) {
        self.producers.lock().await.entries.clear();
    }

    /// Return the current count of cached producers.
    pub async fn len(&self) -> usize {
        self.producers.lock().await.entries.len()
    }

    /// Return true when the cache holds no producers.
    pub async fn is_empty(&self) -> bool {
        self.producers.lock().await.entries.is_empty()
    }

    /// Return true when the cache holds a producer for the given topic.
    pub async fn contains_topic(&self, topic_path: &str) -> bool {
        self.producers.lock().await.entries.contains_key(topic_path)
    }
}

/// Return true when a driver error signals a dropped client transport.
pub fn is_transport_error(error: &pulsar::Error) -> bool {
    matches!(
        error,
        pulsar::Error::Connection(_)
            | pulsar::Error::Producer(ProducerError::Connection(
                ConnectionError::Disconnected
                    | ConnectionError::Io(_)
                    | ConnectionError::Shutdown
                    | ConnectionError::Canceled,
            ))
    )
}

/// Build an authenticated Pulsar client from the sink configuration.
pub async fn build_authenticated_client(
    config: &crate::pulsar::PulsarSinkConfig,
) -> Result<Pulsar<TokioExecutor>> {
    let url = config.service_url.clone();
    if !url.starts_with("pulsar://") && !url.starts_with("pulsar+ssl://") {
        return Err(ConnectorError::Dispatch(format!(
            "pulsar driver needs a pulsar:// service_url, got {url:?}"
        )));
    }

    let builder = Pulsar::builder(url.as_str(), TokioExecutor);

    let auth = match &config.auth {
        crate::pulsar::PulsarAuth::None => None,
        crate::pulsar::PulsarAuth::Token { token } => {
            let resolved_token = resolve_token(token)?;
            Some(Authentication {
                name: "token".to_string(),
                data: resolved_token.into_bytes(),
            })
        }
    };

    let builder = if let Some(auth) = auth {
        builder.with_auth(auth)
    } else {
        builder
    };

    let build_timeout = config.timeout();
    let client = tokio::time::timeout(build_timeout, builder.build())
        .await
        .map_err(|_| {
            ConnectorError::Connection(format!(
                "pulsar driver connect timed out after {build_timeout:?}"
            ))
        })?
        .map_err(|e| ConnectorError::Connection(format!("pulsar driver connect failed: {e:?}")))?;

    Ok(client)
}

/// Resolve a token string, handling `file:` and `env:` secret references.
fn resolve_token(token: &str) -> Result<String> {
    let is_file_ref = token.starts_with(FILE_PREFIX);
    let bytes = if is_secret_ref(token) {
        resolve_maybe_secret(token).map_err(|e| {
            ConnectorError::Dispatch(format!("pulsar token secret resolution failed: {e}"))
        })?
    } else {
        token.as_bytes().to_vec()
    };

    let mut token_str = String::from_utf8(bytes).map_err(|_| {
        ConnectorError::Dispatch("pulsar token secret is not valid UTF-8".to_string())
    })?;

    if is_file_ref {
        token_str = token_str.trim_end_matches(['\r', '\n']).to_string();
    }

    if token_str.trim().is_empty() {
        return Err(ConnectorError::Dispatch(
            "pulsar token must not be empty".to_string(),
        ));
    }

    Ok(token_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_resolve_token_plain() {
        let result = resolve_token("my-jwt-token").unwrap();
        assert_eq!(result, "my-jwt-token");
    }

    #[tokio::test]
    async fn test_resolve_token_empty_fails() {
        let result = resolve_token("");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("empty"));
    }

    #[tokio::test]
    async fn test_resolve_token_whitespace_fails() {
        let result = resolve_token("   ");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("empty"));
    }

    #[tokio::test]
    async fn test_resolve_token_file_ref() {
        let dir =
            std::env::temp_dir().join(format!("pulsar-pool-unit-file-ref-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("token.txt");
        std::fs::write(&path, "file-token\r\n\n").unwrap();

        let reference = format!("file:{}", path.display());
        let result = resolve_token(&reference).unwrap();
        assert_eq!(result, "file-token");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_resolve_token_env_ref() {
        std::env::set_var("PULSAR_POOL_UNIT_TEST_TOKEN", "env-token-value");
        let result = resolve_token("env:PULSAR_POOL_UNIT_TEST_TOKEN").unwrap();
        assert_eq!(result, "env-token-value");
        std::env::remove_var("PULSAR_POOL_UNIT_TEST_TOKEN");
    }

    #[tokio::test]
    async fn test_resolve_token_missing_file_fails() {
        let result = resolve_token("file:/definitely/not/here");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("file:"));
    }

    #[tokio::test]
    async fn test_resolve_token_missing_env_fails() {
        let result = resolve_token("env:PULSAR_DEFINITELY_UNSET_VAR_9F3A");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("PULSAR_DEFINITELY_UNSET_VAR_9F3A"));
    }

    #[test]
    fn test_resolve_token_plain_passes_through_verbatim() {
        let result = resolve_token("token-with-space ").unwrap();
        assert_eq!(result, "token-with-space ");
    }
}
