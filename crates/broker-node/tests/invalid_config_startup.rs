//! Tests for broker startup failure on invalid configuration path parents.

use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn kernel_binary() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return PathBuf::from(built);
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
        manifest.join("../../target/release/indramqtt"),
        manifest.join("../target/debug/indramqtt"),
        manifest.join("../target/release/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

#[test]
fn test_broker_startup_with_conflicting_path_parents_exits_one() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temp_dir = std::env::temp_dir().join(format!(
        "indra_test_startup_invalid_{}_{}",
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&temp_dir).expect("create temp dir");
    std::fs::write(temp_dir.join("indra.toml"), "listeners = \"invalid\"\n")
        .expect("write indra.toml");

    let output = Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&temp_dir)
        .env("INDRA_LISTENERS__TCP__BIND", "127.0.0.1:1883")
        .output()
        .expect("execute broker binary");

    let _ = std::fs::remove_dir_all(&temp_dir);

    assert_eq!(
        output.status.code(),
        Some(1),
        "broker binary must exit with code 1"
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("path parent 'listeners' in 'listeners.tcp.bind' is not a table"),
        "stderr must contain path parent error, got: {stderr}"
    );
    assert!(
        !stderr.contains("panic"),
        "stderr must not contain panic text, got: {stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "stderr must not contain panicked text, got: {stderr}"
    );
}
