//! Initial empty-file load, root update, and default listener bind tests.

use broker_config::layers::Layer;
use broker_config::{
    load_layered_with_env, BrokerConfig, CliOverrides, ConfigRegistry, GlobalZoneConf,
};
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
            "broker-config-tr068-{label}-{}-{seq}",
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
fn tr_068_init_load() {
    let dir = TempDir::new("init-load");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(&main_file, "").expect("write empty indra.toml");

    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("empty indra.toml loads defaults");
    assert_eq!(*resolved.config(), BrokerConfig::default());
    assert_eq!(resolved.layer_of("listeners.tcp.bind"), Layer::Defaults);

    let state_dir = dir.path().join("state");
    let registry = ConfigRegistry::load(&state_dir).expect("state dir loads defaults");

    registry
        .commit_global_zone(GlobalZoneConf {
            max_inflight: 256,
            ..GlobalZoneConf::default()
        })
        .expect("first global zone update commits");
    assert_eq!(registry.snapshot().global_zone.max_inflight, 256);

    registry
        .commit_global_zone(GlobalZoneConf {
            max_inflight: 128,
            ..GlobalZoneConf::default()
        })
        .expect("second global zone update commits");
    assert_eq!(registry.snapshot().global_zone.max_inflight, 128);
}

#[test]
fn tr_068_default_binds() {
    let dir = TempDir::new("default-binds");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");
    let listeners = &resolved.config().listeners;

    assert_eq!(listeners.tcp.bind, "0.0.0.0:1883");
    assert_eq!(listeners.tls.bind, "0.0.0.0:8883");
    assert_eq!(listeners.ws.bind, "0.0.0.0:8083");
    assert_eq!(listeners.wss.bind, "0.0.0.0:8084");
    assert_eq!(listeners.api.bind, "0.0.0.0:18083");
    assert_eq!(resolved.config().node.brokerlink_bind, "127.0.0.1:18883");

    assert_eq!(resolved.layer_of("listeners.tcp.bind"), Layer::Defaults);
    assert_eq!(resolved.layer_of("listeners.tls.bind"), Layer::Defaults);
    assert_eq!(resolved.layer_of("listeners.ws.bind"), Layer::Defaults);
    assert_eq!(resolved.layer_of("listeners.wss.bind"), Layer::Defaults);
    assert_eq!(resolved.layer_of("listeners.api.bind"), Layer::Defaults);
    assert_eq!(resolved.layer_of("node.brokerlink_bind"), Layer::Defaults);
}
