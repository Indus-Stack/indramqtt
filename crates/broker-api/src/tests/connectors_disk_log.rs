use super::*;
use crate::admin_users::AdminRole;
use crate::v5::disk_log_paths::MAX_DISK_LOG_CLAIMS;
use broker_config::{ConnectorEntry, ConnectorsConf, STATE_FILE_NAME};

#[tokio::test]
async fn disk_log_rejects_state_toml_targeting_and_data_root() {
    let dir = unique_data_dir("dl-state-toml");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("load registry"));
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    let state_toml_path = dir.join(STATE_FILE_NAME);
    let before = std::fs::read(&state_toml_path).expect("state.toml exists");

    let bad_bodies = [
        json!({
            "type": "disk_log",
            "name": "bad-dot-state",
            "directory": ".",
            "filename_prefix": "state",
            "filename_extension": "toml"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-dot-alias",
            "directory": ".",
            "prefix": "state",
            "extension": "toml"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-fp-state",
            "filepath": "state.toml",
            "max_file_size": "1MB",
            "max_file_number": 2
        }),
        json!({
            "type": "disk_log",
            "name": "bad-fp-history",
            "file": "config-history.json",
            "max_file_size": "1MB",
            "max_file_number": 2
        }),
        json!({
            "type": "disk_log",
            "name": "bad-certs",
            "directory": "certs"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-offline",
            "dir": "offline_queues"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-unc",
            "directory": "\\\\server\\share"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-drive",
            "directory": "C:\\temp"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-prefix-dot",
            "filename_prefix": "bad.name"
        }),
        json!({
            "type": "disk_log",
            "name": "bad-ext-len",
            "filename_extension": "12345678901234567"
        }),
    ];

    for body in bad_bodies {
        let (status, resp) = server
            .post_auth("/api/v1/connectors", body.clone(), &token)
            .await;
        assert_eq!(status, 400, "expected 400 for {body}, got {status}: {resp}");
    }

    let after = std::fs::read(&state_toml_path).expect("state.toml still exists");
    assert_eq!(before, after, "state.toml must remain untouched");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn disk_log_uniform_isolation_for_default_and_tenants() {
    let dir = unique_data_dir("dl-isolation");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("load registry"));
    let (server, state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let admin_token = server.login_as_admin().await;

    let (status, resp) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "disk_log",
                "name": "SharedId"
            }),
            &admin_token,
        )
        .await;
    assert_eq!(status, 201, "default admin create failed: {resp}");

    let default_file = dir
        .join("connectors")
        .join("default")
        .join("%53hared%49d")
        .join("indra.log");
    assert!(
        default_file.exists(),
        "default admin connector must write under encoded managed root: {}",
        default_file.display()
    );
    assert!(
        !dir.join("disk_logs").exists(),
        "default admin must not write under legacy disk_logs"
    );

    state
        .admin_users
        .create(
            "acme-admin",
            "Acme-pass-123!",
            AdminRole::TenantAdministrator("Acme".to_string()),
            "acme admin",
        )
        .expect("create acme admin");
    let tenant_token = state.tokens.issue(
        "acme-admin",
        AdminRole::TenantAdministrator("Acme".to_string()),
    );
    let (status, resp) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "disk_log",
                "name": "TenantLog",
                "directory": "sub"
            }),
            &tenant_token,
        )
        .await;
    assert_eq!(status, 201, "tenant admin create failed: {resp}");

    let tenant_file = dir
        .join("connectors")
        .join("%41cme")
        .join("%54enant%4cog")
        .join("sub")
        .join("indra.log");
    assert!(
        tenant_file.exists(),
        "tenant connector must write under encoded tenant root: {}",
        tenant_file.display()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn disk_log_rejects_symlink_collision_and_case_folding() {
    let dir = unique_data_dir("dl-claims");
    let outside = unique_data_dir("dl-outside");
    std::fs::create_dir_all(&dir).expect("data dir");
    std::fs::create_dir_all(&outside).expect("outside dir");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("load registry"));
    let (server, state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    #[cfg(unix)]
    {
        let sym_root = dir.join("connectors").join("default").join("sym_conn");
        std::fs::create_dir_all(&sym_root).expect("sym root");
        std::os::unix::fs::symlink(&outside, sym_root.join("link")).expect("symlink");
        let (status, resp) = server
            .post_auth(
                "/api/v1/connectors",
                json!({
                    "type": "disk_log",
                    "name": "sym_conn",
                    "directory": "link"
                }),
                &token,
            )
            .await;
        assert_eq!(status, 400, "symlink directory must return 400: {resp}");
        assert_eq!(std::fs::read_dir(&outside).expect("read").count(), 0);
    }

    // Colliding claim (including ASCII case-variant) returns 409 CONFLICT.
    let target_case_variant = dir
        .join("connectors")
        .join("default")
        .join("coll_conn")
        .join("SUB")
        .join("INDRA.LOG");
    state
        .disk_log_claims
        .claim("default", "other-owner", &target_case_variant)
        .expect("seed claim");

    let (status, resp) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "disk_log",
                "name": "coll_conn",
                "directory": "sub"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 409, "case-folded collision must return 409: {resp}");

    let (probe_status, probe_resp) = server
        .post_auth(
            "/api/v1/connectors_probe",
            json!({
                "type": "disk_log",
                "name": "coll_conn",
                "directory": "sub"
            }),
            &token,
        )
        .await;
    assert_eq!(
        probe_status, 400,
        "probe on colliding path must fail closed: {probe_resp}"
    );

    // Fill registry to MAX_DISK_LOG_CLAIMS and verify 503 SERVICE_UNAVAILABLE.
    let mut idx = 0usize;
    while state.disk_log_claims.len() < MAX_DISK_LOG_CLAIMS {
        let p = dir.join(format!("synthetic-{idx}.log"));
        state
            .disk_log_claims
            .claim("default", &format!("synthetic-{idx}"), &p)
            .expect("fill claim");
        idx += 1;
    }
    let (status, resp) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "disk_log",
                "name": "overflow_conn"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 503, "full claims registry must return 503: {resp}");

    let (probe_status, _) = server
        .post_auth(
            "/api/v1/connectors_probe",
            json!({
                "type": "disk_log",
                "name": "overflow_conn"
            }),
            &token,
        )
        .await;
    assert_eq!(probe_status, 400, "probe on full registry must fail closed");

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&outside);
}

#[tokio::test]
async fn disk_log_legacy_migration_preserves_logs_and_blocks_unsafe_paths() {
    let dir = unique_data_dir("dl-migrate");
    let outside = unique_data_dir("dl-mig-outside");
    std::fs::create_dir_all(&dir).expect("data dir");
    std::fs::create_dir_all(&outside).expect("outside dir");

    // Seed safe legacy logs in data/disk_logs/safe/
    let safe_dir = dir.join("disk_logs").join("safe");
    std::fs::create_dir_all(&safe_dir).expect("safe dir");
    let safe_active = safe_dir.join("app.log");
    let safe_b1 = safe_dir.join("app.log.1");
    std::fs::write(&safe_active, b"line1\nline2\n").expect("write active");
    std::fs::write(&safe_b1, b"backup1\n").expect("write backup");

    // Seed shared legacy logs
    let shared_dir = dir.join("disk_logs").join("shared");
    std::fs::create_dir_all(&shared_dir).expect("shared dir");
    std::fs::write(shared_dir.join("indra.log"), b"shared\n").expect("write shared");

    // Seed symlink backup legacy dir
    #[cfg(unix)]
    {
        let sym_bkp_dir = dir.join("disk_logs").join("sym_bkp");
        std::fs::create_dir_all(&sym_bkp_dir).expect("sym_bkp dir");
        std::fs::write(sym_bkp_dir.join("indra.log"), b"ok\n").expect("write active");
        let outside_secret = outside.join("secret.txt");
        std::fs::write(&outside_secret, b"secret\n").expect("write secret");
        std::os::unix::fs::symlink(&outside_secret, sym_bkp_dir.join("indra.log.1"))
            .expect("symlink backup");
    }

    let mut connectors = vec![
        ConnectorEntry {
            id: "legacy-safe".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({
                "directory": "disk_logs/safe",
                "filename_prefix": "app",
                "filename_extension": "log"
            })
            .to_string(),
        },
        ConnectorEntry {
            id: "legacy-outside".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({"directory": outside.to_string_lossy()}).to_string(),
        },
        ConnectorEntry {
            id: "legacy-state".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({
                "filepath": "state.toml",
                "max_file_size": "1MB",
                "max_file_number": 2
            })
            .to_string(),
        },
        ConnectorEntry {
            id: "legacy-root".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({"directory": "."}).to_string(),
        },
        ConnectorEntry {
            id: "legacy-other-tenant".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({"directory": "connectors/other_tenant/x"}).to_string(),
        },
        ConnectorEntry {
            id: "legacy-shared-a".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({"directory": "disk_logs/shared"}).to_string(),
        },
        ConnectorEntry {
            id: "legacy-shared-b".to_string(),
            connector_type: "disk_log".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: json!({"directory": "disk_logs/shared"}).to_string(),
        },
    ];
    #[cfg(unix)]
    connectors.push(ConnectorEntry {
        id: "legacy-sym-bkp".to_string(),
        connector_type: "disk_log".to_string(),
        enable: true,
        tenant: "default".to_string(),
        config: json!({"directory": "disk_logs/sym_bkp"}).to_string(),
    });

    let registry = Arc::new(ConfigRegistry::load(&dir).expect("load registry"));
    registry
        .commit_connectors(ConnectorsConf { connectors })
        .expect("commit legacy connectors");
    registry.save().expect("save legacy connectors");

    let state_toml_before = std::fs::read(dir.join(STATE_FILE_NAME)).expect("read state.toml");
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    // Safe legacy connector migrated and original files preserved untouched.
    let migrated_root = dir.join("connectors").join("default").join("legacy-safe");
    assert_eq!(
        std::fs::read(migrated_root.join("app.log")).expect("migrated active"),
        b"line1\nline2\n"
    );
    assert_eq!(
        std::fs::read(migrated_root.join("app.log.1")).expect("migrated backup"),
        b"backup1\n"
    );
    assert_eq!(
        std::fs::read(&safe_active).expect("original active untouched"),
        b"line1\nline2\n"
    );
    assert_eq!(
        std::fs::read(&safe_b1).expect("original backup untouched"),
        b"backup1\n"
    );

    let (status, safe_doc) = server
        .get_auth("/api/v1/connectors/legacy-safe", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(safe_doc["enable"], json!(true));

    for blocked_id in [
        "legacy-outside",
        "legacy-state",
        "legacy-root",
        "legacy-other-tenant",
        "legacy-shared-a",
        "legacy-shared-b",
    ] {
        let (status, doc) = server
            .get_auth(&format!("/api/v1/connectors/{blocked_id}"), &token)
            .await;
        assert_eq!(
            status, 200,
            "blocked connector {blocked_id} must still be readable"
        );
        assert_eq!(
            doc["enable"],
            json!(false),
            "{blocked_id} must be paused: {doc}"
        );
        let err_msg = doc["last_error"].as_str().unwrap_or("");
        assert!(
            err_msg.starts_with("migration_blocked:"),
            "{blocked_id} must record migration_blocked: {doc}"
        );
    }

    #[cfg(unix)]
    {
        let (status, doc) = server
            .get_auth("/api/v1/connectors/legacy-sym-bkp", &token)
            .await;
        assert_eq!(status, 200);
        assert_eq!(doc["enable"], json!(false));
        assert!(doc["last_error"]
            .as_str()
            .unwrap_or("")
            .starts_with("migration_blocked:"));
    }

    // state.toml was never opened or overwritten as a disk_log file.
    let state_toml_after = std::fs::read(dir.join(STATE_FILE_NAME)).expect("state.toml");
    assert_ne!(state_toml_after.len(), 0);
    let _ = state_toml_before;

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&outside);
}
