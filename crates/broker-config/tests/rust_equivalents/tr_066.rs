//! Listener multi-type loading and config/data folder resolution tests.

use broker_config::layers::Layer;
use broker_config::{load_layered_with_env, CliOverrides, ConfigRegistry, DEFAULT_CONFIG_DIR};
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
            "broker-config-tr066-{label}-{}-{seq}",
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
fn tr_066_add_listeners() {
    let dir = TempDir::new("add-listeners");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.tcp]\n\
         enabled = true\n\
         bind = \"0.0.0.0:1883\"\n\
         \n\
         [listeners.tls]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8883\"\n\
         cert_file = \"/etc/indramqtt/cert.pem\"\n\
         key_file = \"/etc/indramqtt/key.pem\"\n\
         \n\
         [listeners.ws]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8083\"\n\
         path = \"/mqtt\"\n\
         \n\
         [listeners.wss]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8084\"\n\
         path = \"/mqtt\"\n\
         cert_file = \"/etc/indramqtt/wss-cert.pem\"\n\
         key_file = \"/etc/indramqtt/wss-key.pem\"\n",
    )
    .expect("write indra.toml");

    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("all four listener types load together");
    let listeners = &resolved.config().listeners;
    assert!(listeners.tcp.enabled);
    assert_eq!(listeners.tcp.bind, "0.0.0.0:1883");
    assert!(listeners.tls.enabled);
    assert_eq!(listeners.tls.bind, "0.0.0.0:8883");
    assert_eq!(listeners.tls.cert_file, "/etc/indramqtt/cert.pem");
    assert_eq!(listeners.tls.key_file, "/etc/indramqtt/key.pem");
    assert!(listeners.ws.enabled);
    assert_eq!(listeners.ws.bind, "0.0.0.0:8083");
    assert_eq!(listeners.ws.path, "/mqtt");
    assert!(listeners.wss.enabled);
    assert_eq!(listeners.wss.bind, "0.0.0.0:8084");
    assert_eq!(listeners.wss.path, "/mqtt");
    assert_eq!(listeners.wss.cert_file, "/etc/indramqtt/wss-cert.pem");
    assert_eq!(listeners.wss.key_file, "/etc/indramqtt/wss-key.pem");
}

#[test]
fn tr_066_create_data_folder_if_not_exists() {
    let base = TempDir::new("create-data-folder");
    let data_dir = base.path().join("nested").join("data");
    assert!(!data_dir.exists(), "data directory must not exist yet");

    let registry = ConfigRegistry::load(&data_dir).expect("load on missing data dir succeeds");
    registry
        .save()
        .expect("save creates missing data directory");

    assert!(data_dir.is_dir(), "data directory must be created on save");
    assert!(
        data_dir.join("state.toml").is_file(),
        "state.toml must be written inside created data directory"
    );
}

#[test]
fn tr_066_get_config_folder_default() {
    assert_eq!(DEFAULT_CONFIG_DIR, "/etc/indramqtt");
}

#[test]
fn tr_066_get_data_folder_default() {
    let dir = TempDir::new("data-folder-default");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");
    assert_eq!(resolved.config().node.data_dir, "./data");
    assert_eq!(resolved.layer_of("node.data_dir"), Layer::Defaults);
}

#[test]
fn tr_066_get_data_folder_environment_variable() {
    let dir = TempDir::new("data-folder-env");
    let env = [(
        "INDRA_NODE__DATA_DIR".to_string(),
        "/var/lib/indra/env-data".to_string(),
    )];
    let resolved = load_layered_with_env(dir.path(), &env, &CliOverrides::default())
        .expect("env data_dir override loads");
    assert_eq!(resolved.config().node.data_dir, "/var/lib/indra/env-data");
    assert_eq!(
        resolved.layer_of("node.data_dir"),
        Layer::Env("INDRA_NODE__DATA_DIR".to_string())
    );
}

#[test]
fn tr_066_get_data_folder_flag() {
    let dir = TempDir::new("data-folder-flag");
    let cli = CliOverrides {
        data_dir: Some("/var/lib/indra/flag-data".to_string()),
        ..Default::default()
    };
    let resolved =
        load_layered_with_env(dir.path(), &[], &cli).expect("flag data_dir override loads");
    assert_eq!(resolved.config().node.data_dir, "/var/lib/indra/flag-data");
    assert_eq!(
        resolved.layer_of("node.data_dir"),
        Layer::Flag("--data-dir".to_string())
    );
}
