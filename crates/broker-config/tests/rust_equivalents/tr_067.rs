//! Config path lookup, default filling, and save failure tests.

use broker_config::layers::Layer;
use broker_config::runtime::explain_schema_key;
use broker_config::schema::BrokerConfig;
use broker_config::{load_layered_with_env, CliOverrides, ConfigError, ConfigRegistry};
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
            "broker-config-tr067-{label}-{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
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
fn tr_067_get_config_by_path() {
    let dir = TempDir::new("get-config");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");
    let result = explain_schema_key(
        resolved.config(),
        resolved.provenance(),
        "auth.allow_anonymous",
    );
    assert_eq!(result, Some(("false".to_string(), Layer::Defaults)));
}

#[test]
fn tr_067_get_config_with_default_when_present() {
    let dir = TempDir::new("get-config-default-present");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");
    let value = explain_schema_key(
        resolved.config(),
        resolved.provenance(),
        "auth.allow_anonymous",
    )
    .map(|(v, _)| v)
    .unwrap_or_else(|| "fallback".to_string());
    assert_eq!(value, "false");
}

#[test]
fn tr_067_get_config_with_default_when_missing() {
    let dir = TempDir::new("get-config-default-missing");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");

    let missing_leaf = explain_schema_key(
        resolved.config(),
        resolved.provenance(),
        "auth._no_such_key_",
    );
    assert_eq!(missing_leaf, None);
    let leaf_or_default = missing_leaf
        .map(|(v, _)| v)
        .unwrap_or_else(|| "fallback".to_string());
    assert_eq!(leaf_or_default, "fallback");

    let missing_root = explain_schema_key(
        resolved.config(),
        resolved.provenance(),
        "doesnotexist.db_backend",
    );
    assert_eq!(missing_root, None);
    let root_or_default = missing_root
        .map(|(v, _)| v)
        .unwrap_or_else(|| "fallback".to_string());
    assert_eq!(root_or_default, "fallback");
}

#[test]
fn tr_067_save_failure_when_parent_is_regular_file() {
    let dir = TempDir::new("save-failure");
    let blocker = dir.path().join("blocker");
    std::fs::write(&blocker, b"").expect("create blocker file");
    let nested_dir = blocker.join("nested");

    let registry = ConfigRegistry::load(&nested_dir).expect("load without existing dir succeeds");
    let err = registry
        .save()
        .expect_err("save must fail when parent path is a regular file");
    match err {
        ConfigError::Save { file, reason } => {
            assert!(
                file.ends_with("state.toml"),
                "expected state.toml in error file, got: {file}"
            );
            assert!(!reason.is_empty(), "expected non-empty error reason");
        }
        other => panic!("expected ConfigError::Save, got: {other:?}"),
    }
    assert!(blocker.is_file(), "blocker must remain a regular file");
}

#[test]
fn tr_067_fill_default_values() {
    let partial_toml = "[listeners.tcp]\nenabled = false\n\n[session]\n";
    let cfg = BrokerConfig::parse_toml(partial_toml).expect("partial config parses");
    assert!(!cfg.listeners.tcp.enabled);
    assert_eq!(cfg.listeners.tcp.bind, "0.0.0.0:1883");
    assert_eq!(cfg.session.max_qos1_inflight, 100);
    assert_eq!(cfg.node.id, "indra-node-1");

    let json = serde_json::to_string(&cfg).expect("config serialises to JSON");
    assert!(json.contains("\"enabled\":false"));
}

#[test]
fn tr_067_get_deep_path() {
    let dir = TempDir::new("deep-path");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");
    let cfg = resolved.config();
    let prov = resolved.provenance();

    assert_eq!(
        explain_schema_key(cfg, prov, "listeners.tcp.enabled"),
        Some(("true".to_string(), Layer::Defaults))
    );
    let (table_val, table_layer) =
        explain_schema_key(cfg, prov, "listeners.tcp").expect("table lookup succeeds");
    assert_eq!(table_layer, Layer::Defaults);
    assert!(table_val.contains("bind = \"0.0.0.0:1883\""));

    assert_eq!(
        explain_schema_key(cfg, prov, "listeners.tcp.no_such_leaf"),
        None
    );
    assert_eq!(
        explain_schema_key(cfg, prov, "listeners.tcp.enabled.nested"),
        None
    );
    assert_eq!(explain_schema_key(cfg, prov, "node.id.nested"), None);
    assert_eq!(explain_schema_key(cfg, prov, "no_such_root.a"), None);
}
