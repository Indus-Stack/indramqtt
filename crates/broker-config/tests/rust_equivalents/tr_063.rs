//! Configuration schema, loader, secret-masking and listener tests.

use broker_config::layers::Layer;
use broker_config::secrets::{masked_secrets, SECRET_MASK};
use broker_config::{load_layered_with_env, BrokerConfig, CliOverrides, ConfigError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "broker-config-tr063-{label}-{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp config dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[test]
fn tr_063_sensitive_config_hidden() {
    let doc = serde_json::json!({
        "bucket": "bucket",
        "host": "s3.us-east-1.endpoint.com",
        "port": 443,
        "access_key_id": "access_key_id",
        "secret_access_key": "secret_access_key",
    });
    let masked = masked_secrets(&doc);
    assert_eq!(masked["bucket"], "bucket");
    assert_eq!(masked["host"], "s3.us-east-1.endpoint.com");
    assert_eq!(masked["port"], 443);
    assert_eq!(masked["access_key_id"], "access_key_id");
    assert_eq!(masked["secret_access_key"], SECRET_MASK);
}

#[test]
fn tr_063_verify_mqtt_default_values() {
    let dir = TempDir::new("mqtt-defaults");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("empty config dir loads defaults");
    let session = &resolved.config().session;
    assert_eq!(session.max_session_expiry_secs, 86_400);
    assert_eq!(session.max_offline_queue, 50_000);
    assert_eq!(session.max_inflight_messages, 65_535);
    assert_eq!(session.max_qos0_backlog, 1_000);
    assert_eq!(session.max_qos1_inflight, 100);
    assert_eq!(session.max_qos1_spill, 1_000);
    assert_eq!(session.topic_alias_maximum, 10);
    assert_eq!(session.max_packet_size, 1_048_576);
    assert!((session.keep_alive_grace - 1.5).abs() < f64::EPSILON);
}

#[test]
fn tr_063_verify_persistence_default_values() {
    let dir = TempDir::new("persistence-defaults");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("empty config dir loads defaults");
    assert_eq!(resolved.config().persistence.stream_dir, "");
}

#[test]
fn tr_063_verify_restrictions_default_values() {
    let dir = TempDir::new("restrictions-defaults");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("empty config dir loads defaults");
    let quotas = &resolved.config().quotas;
    assert_eq!(quotas.default_max_connections, 10_000);
    assert_eq!(quotas.default_max_publish_rate, 50_000);
    assert!((quotas.burst_multiplier - 2.0).abs() < f64::EPSILON);
    assert_eq!(quotas.max_connections_per_tenant, 0);
    assert_eq!(quotas.max_sessions_per_tenant, 0);
    assert_eq!(quotas.max_retained_per_tenant, 0);
}

#[test]
fn tr_063_verify_security_default_values() {
    let dir = TempDir::new("security-defaults");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("empty config dir loads defaults");
    let auth = &resolved.config().auth;
    assert!(auth.enabled);
    assert_eq!(auth.password_hash, "sha256");
    assert!(!auth.allow_anonymous);
    assert_eq!(
        auth.superusers,
        vec!["admin".to_string(), "root".to_string()]
    );
}

#[test]
fn tr_063_conf_file_does_not_exist() {
    let dir = TempDir::new("missing-file");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("existing dir without indra.toml starts on defaults");
    assert_eq!(*resolved.config(), BrokerConfig::default());
    assert_eq!(
        resolved.layer_of("session.max_qos0_backlog"),
        Layer::Defaults
    );
}

#[test]
fn tr_063_conf_file_is_a_folder() {
    let dir = TempDir::new("file-is-folder");
    let main_file = dir.path().join("indra.toml");
    std::fs::create_dir_all(&main_file).expect("create dir at indra.toml");
    let err = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect_err("directory at indra.toml must fail");
    assert!(
        matches!(err, ConfigError::Load { .. }),
        "expected ConfigError::Load, got {err:?}"
    );
    assert!(err.to_string().contains("indra.toml"), "got: {err}");
}

#[test]
fn tr_063_conf_file_not_writable() {
    let dir = TempDir::new("readonly-file");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(&main_file, "[session]\nmax_qos0_backlog = 250\n").expect("write indra.toml");
    let mut perms = std::fs::metadata(&main_file)
        .expect("read metadata")
        .permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(&main_file, perms).expect("set readonly");

    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("read-only indra.toml must still load");
    assert_eq!(resolved.config().session.max_qos0_backlog, 250);
}

#[test]
fn tr_063_read_tcp_listener() {
    let dir = TempDir::new("tcp-listener");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(&main_file, "[listeners.tcp]\nbind = \"0.0.0.0:1883\"\n")
        .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("valid tcp listener config loads");
    assert!(resolved.config().listeners.tcp.enabled);
    assert_eq!(resolved.config().listeners.tcp.bind, "0.0.0.0:1883");
}

#[test]
fn tr_063_conf_folder_is_a_file() {
    let dir = TempDir::new("folder-is-file");
    let fragments_path = dir.path().join("conf.d");
    std::fs::write(&fragments_path, "not a directory").expect("create file at conf.d");
    let err = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect_err("regular file at conf.d must fail");
    assert!(
        matches!(err, ConfigError::Load { .. }),
        "expected ConfigError::Load, got {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("conf.d") && msg.contains("must be a directory"),
        "got: {msg}"
    );
}
