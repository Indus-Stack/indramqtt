//! Max packet size reload and invalid listener type rejection tests.

use broker_config::{load_layered_with_env, CliOverrides, ConfigError};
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
            "broker-config-tr065-{label}-{}-{seq}",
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
fn tr_065_init_load_with_changed_max_packet_size() {
    let dir = TempDir::new("max-packet-size-reload");
    let initial = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("default config loads");
    let initial_max = initial.config().session.max_packet_size;
    assert_eq!(initial_max, 1_048_576);

    let conf_d = dir.path().join("conf.d");
    std::fs::create_dir_all(&conf_d).expect("create conf.d");
    std::fs::write(
        conf_d.join("10-override.toml"),
        "[session]\nmax_packet_size = 4194304\n",
    )
    .expect("write override fragment");

    // Existing loaded snapshot stays unchanged until config is reloaded.
    assert_eq!(initial.config().session.max_packet_size, 1_048_576);

    let reloaded = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("reloaded config loads");
    assert_eq!(reloaded.config().session.max_packet_size, 4_194_304);
}

#[test]
fn tr_065_add_invalid_listener_type() {
    let dir = TempDir::new("invalid-listener-type");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.invalid_proto]\n\
         enabled = true\n\
         bind = \"0.0.0.0:1999\"\n",
    )
    .expect("write indra.toml");

    let err = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect_err("unknown listener type must be rejected");
    assert!(
        matches!(err, ConfigError::Load { .. }),
        "expected ConfigError::Load, got: {err:?}"
    );
    let text = err.to_string();
    assert!(
        text.contains("listeners.invalid_proto"),
        "error must name the invalid listener section, got: {text}"
    );
}
