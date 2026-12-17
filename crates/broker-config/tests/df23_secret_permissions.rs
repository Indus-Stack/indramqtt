//! Integration tests for secret file permissions and shared SSRF policy helpers.

use broker_config::ssrf_policy::{host_matches_deny_hosts, ip_allowed, is_target_allowed};
use broker_config::{AdminUser, AdminUsersConf, ConfigRegistry, SsrfConf, STATE_FILE_NAME};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_test_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "indramqtt-df23-perms-{label}-{}-{nanos}-{seq}",
        std::process::id()
    ))
}

#[cfg(unix)]
fn mode_bits(path: &std::path::Path) -> u32 {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::metadata(path)
        .expect("read file metadata")
        .permissions()
        .mode()
        & 0o777
}

#[cfg(unix)]
#[test]
fn new_data_dir_state_and_history_files_have_strict_permissions() {
    let dir = unique_test_dir("fresh");
    assert!(!dir.exists());

    let registry = ConfigRegistry::load(&dir).expect("load missing data dir");
    registry
        .commit_admin_users(AdminUsersConf {
            users: vec![AdminUser {
                username: "secadmin".to_string(),
                password_hash: "argon2id-hash-placeholder".to_string(),
                role: "administrator".to_string(),
                description: "Test admin".to_string(),
                ..Default::default()
            }],
        })
        .expect("commit admin users");
    registry.save().expect("save state.toml");

    let state_file = dir.join(STATE_FILE_NAME);
    let history_file = dir.join(broker_config::runtime::HISTORY_FILE_NAME);
    assert!(state_file.exists(), "state.toml must exist");
    assert!(history_file.exists(), "config-history.json must exist");
    assert_eq!(mode_bits(&dir), 0o700, "data_dir must have mode 0700");
    assert_eq!(
        mode_bits(&state_file),
        0o600,
        "state.toml must have mode 0600"
    );
    assert_eq!(
        mode_bits(&history_file),
        0o600,
        "config-history.json must have mode 0600"
    );

    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .expect("read data dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "atomic save must leave no temp files");

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn existing_world_readable_files_are_tightened_on_load_and_save() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = unique_test_dir("tighten");
    let registry = ConfigRegistry::load(&dir).expect("load fresh dir");
    registry
        .commit_admin_users(AdminUsersConf {
            users: vec![AdminUser {
                username: "owner".to_string(),
                password_hash: "hash-value".to_string(),
                role: "administrator".to_string(),
                description: "Owner".to_string(),
                ..Default::default()
            }],
        })
        .expect("commit admin users");
    registry.save().expect("save initial files");

    let state_file = dir.join(STATE_FILE_NAME);
    let history_file = dir.join(broker_config::runtime::HISTORY_FILE_NAME);

    // Widen permissions to simulate legacy 0755/0644 files on disk.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))
        .expect("widen dir to 0755");
    std::fs::set_permissions(&state_file, std::fs::Permissions::from_mode(0o644))
        .expect("widen state.toml to 0644");
    std::fs::set_permissions(&history_file, std::fs::Permissions::from_mode(0o644))
        .expect("widen history to 0644");
    assert_eq!(mode_bits(&dir), 0o755);
    assert_eq!(mode_bits(&state_file), 0o644);
    assert_eq!(mode_bits(&history_file), 0o644);

    // Load tightens data_dir, state.toml, and config-history.json.
    let reloaded = ConfigRegistry::load(&dir).expect("reload legacy permissions");
    assert_eq!(mode_bits(&dir), 0o700, "load must tighten data_dir to 0700");
    assert_eq!(
        mode_bits(&state_file),
        0o600,
        "load must tighten state.toml to 0600"
    );
    assert_eq!(
        mode_bits(&history_file),
        0o600,
        "load must tighten history file to 0600"
    );

    // Widen again and verify save() tightens data_dir, state.toml, and sibling history.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))
        .expect("widen dir again");
    std::fs::set_permissions(&state_file, std::fs::Permissions::from_mode(0o644))
        .expect("widen state.toml again");
    std::fs::set_permissions(&history_file, std::fs::Permissions::from_mode(0o644))
        .expect("widen history again");

    reloaded.save().expect("save tightens existing files");
    assert_eq!(mode_bits(&dir), 0o700, "save must tighten data_dir to 0700");
    assert_eq!(
        mode_bits(&state_file),
        0o600,
        "save must write state.toml with mode 0600"
    );
    assert_eq!(
        mode_bits(&history_file),
        0o600,
        "save must tighten sibling history file to 0600"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn save_fails_closed_on_permission_tighten_and_atomic_write_errors() {
    let dir = unique_test_dir("failclosed");
    let registry = ConfigRegistry::load(&dir).expect("load fresh dir");
    registry
        .save()
        .expect("initial save creates dir and state.toml");

    let state_file = dir.join(STATE_FILE_NAME);
    let history_file = dir.join(broker_config::runtime::HISTORY_FILE_NAME);

    // 1. Exercise set_mode_strict failure on save (even under root on Linux via /proc/version)
    //    while verifying load logs a warning and continues on chmod failure.
    #[cfg(target_os = "linux")]
    if std::path::Path::new("/proc/version").exists() {
        let _ = std::fs::remove_file(&history_file);
        std::os::unix::fs::symlink("/proc/version", &history_file)
            .expect("symlink history to un-chmodable /proc/version");
        let reloaded = ConfigRegistry::load(&dir)
            .expect("load must warn and continue when chmod fails on history file");
        let err = reloaded
            .save()
            .expect_err("save must fail closed when set_mode_strict fails");
        assert!(
            err.to_string().contains("cannot set file permissions"),
            "expected set_mode_strict permission error, got: {err}"
        );
        std::fs::remove_file(&history_file).expect("remove blocker symlink");
    }

    // 2. Exercise restricted atomic write failure with data_dir still present (works even under root):
    //    a directory at state.toml forces rename of the 0600 temp file to fail and clean up .tmp.
    std::fs::remove_file(&state_file).expect("remove state.toml before placing blocker dir");
    std::fs::create_dir(&state_file).expect("create blocker dir at state.toml");
    let err = registry
        .save()
        .expect_err("save must fail closed when atomic restricted write cannot commit state.toml");
    assert!(
        err.to_string().contains("cannot write file"),
        "expected restricted write error, got: {err}"
    );
    assert_eq!(
        mode_bits(&dir),
        0o700,
        "data_dir must remain tightened to 0700"
    );
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .expect("read data dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "failed atomic restricted write must leave no temp files"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn shared_ssrf_policy_evaluates_hosts_and_cidrs() {
    let disabled = SsrfConf {
        enable: false,
        ..SsrfConf::default()
    };
    assert!(ip_allowed(IpAddr::V4(Ipv4Addr::LOCALHOST), &disabled));
    assert!(is_target_allowed("127.0.0.1", &disabled));

    let enabled = SsrfConf {
        enable: true,
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        deny_cidrs: vec!["127.0.0.0/8".to_string()],
        deny_hosts: vec!["*.internal.corp".to_string()],
    };
    assert!(ip_allowed(
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
        &enabled
    ));
    assert!(!ip_allowed(
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
        &enabled
    ));
    assert!(!ip_allowed(
        IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x7f00, 0x0002)),
        &enabled
    ));
    assert!(host_matches_deny_hosts(
        "api.internal.corp.",
        &enabled.deny_hosts
    ));
    assert!(!host_matches_deny_hosts(
        "internal.corp",
        &enabled.deny_hosts
    ));
    assert!(!is_target_allowed("127.0.0.2", &enabled));
    assert!(is_target_allowed("127.0.0.1", &enabled));
}
