//! Integration tests for configuration update and data backup routes.
//!
//! Covers 9 `added` rows of 20; 4 are `kept` and 7 are `defect` (no product edits).
//!
//! Row split (1..=20):
//! - Row 1: `defect` (`configs.rs:487-489`, rejects empty body with 400).
//! - Row 2: `added` (`configs.rs:479-482`, `tr_013_config_update_invalid_uescape`).
//! - Row 3: `defect` (`configs.rs:479-482`, no `errors.line` field).
//! - Row 4: `added` (`configs.rs:206-208`, `tr_013_config_update_unknown_field`).
//! - Row 5: `defect` (`configs.rs:512-514`, message lacks `not found`).
//! - Row 6: `added` (`data.rs:684-688`, `tr_013_delete_backup`).
//! - Row 7: `kept` (`data.rs:399-445`, `tests/data.rs:311`).
//! - Row 8: `kept` (`data.rs:417-426`, `tests/data.rs:281`).
//! - Row 9: `kept` (`data.rs:417-426`, `tests/data.rs:281`).
//! - Row 10: `added` (`data.rs:736-745`, `tr_013_get_backup`).
//! - Row 11: `added` (`backup.rs:1692-1695`, `tr_013_import_ce_backup`).
//! - Row 12: `added` (`backup.rs:436-437`, `tr_013_import_checks_config`).
//! - Row 13: `added` (`backup.rs:1692-1695`, `tr_013_import_ee_backup`).
//! - Row 14: `kept` (`data.rs:566-588`, `tests/data.rs:509`).
//! - Row 15: `defect` (`data.rs:598-604`, JSON-only upload, no multipart).
//! - Row 16: `defect` (`data.rs:598-604`, JSON-only upload, no multipart).
//! - Row 17: `defect` (`data.rs:721-745`, no archive inspection on download).
//! - Row 18: `defect` (`data.rs:706-746`, no sensitive-table auth check).
//! - Row 19: `added` (`data.rs:736-745`, `tr_013_download_api_key_without_sensitive_tables_allowed`).
//! - Row 20: `added` (`data.rs:736-745`, `tr_013_download_global_admin_allowed`).

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use flate2::write::GzEncoder;
use flate2::Compression;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Timeout for loopback HTTP requests plus test runner margin.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Start the management API on a loopback socket.
///
/// Sets up the server with `ApiState::standalone`, binds a loopback
/// listener, and serves requests with Axum. Returns the base URL and
/// the state.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state)
}

/// Mint an administrator API key for test requests.
///
/// Returns the secret key string for Bearer authentication.
fn mint_admin_key(state: &ApiState) -> String {
    let mut admin_new = NewApiKey::new("test-admin-key");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

/// Mint a non-administrator viewer API key for test requests.
///
/// Returns the secret key string for Bearer authentication.
fn mint_viewer_key(state: &ApiState) -> String {
    let mut viewer_new = NewApiKey::new("test-viewer-key");
    viewer_new.role = KeyRole::Viewer;
    let (_, viewer_secret) = state.api_keys.create(viewer_new).expect("mint viewer key");
    viewer_secret
}

/// Build an HTTP client with the fixed request timeout.
fn build_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .expect("build client")
}

/// Build a gzip-compressed tar archive in memory from JSON entries.
fn build_archive_bytes(entries: &[(&str, Value)]) -> Vec<u8> {
    let encoder = GzEncoder::new(Vec::new(), Compression::default());
    let mut archive = tar::Builder::new(encoder);
    for (path, value) in entries {
        let bytes = serde_json::to_vec(value).expect("encode json entry");
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        archive
            .append_data(&mut header, path, bytes.as_slice())
            .expect("append archive entry");
    }
    let encoder = archive.into_inner().expect("finish tar archive");
    encoder.finish().expect("finish gzip stream")
}

/// Build an archive matching the test schema for the given edition and tables.
fn build_edition_archive(edition: &str, sensitive_tables: bool) -> Vec<u8> {
    let tables = if sensitive_tables {
        json!(["dashboard_users", "api_keys"])
    } else {
        json!([])
    };
    let meta = json!({
        "format": "indra-backup-1",
        "version": "1.0.0",
        "exported_at": "2026-01-01T00:00:00Z",
        "edition": edition,
        "roots": ["rules"],
        "tables": tables
    });
    let rules = json!({"rules": []});
    if sensitive_tables {
        build_archive_bytes(&[
            ("backup-test/META.json", meta),
            ("backup-test/snapshot/rules.json", rules),
            ("backup-test/tables/dashboard_users.json", json!([])),
            ("backup-test/tables/api_keys.json", json!([])),
        ])
    } else {
        build_archive_bytes(&[
            ("backup-test/META.json", meta),
            ("backup-test/snapshot/rules.json", rules),
        ])
    }
}

/// Export a backup archive through the management API and return `(filename, size)`.
async fn export_archive(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    roots: &[&str],
    tables: &[&str],
) -> (String, u64) {
    let res = client
        .post(format!("{base_url}/api/v5/data/export"))
        .bearer_auth(token)
        .json(&json!({"root_keys": roots, "table_sets": tables}))
        .send()
        .await
        .expect("export backup");
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await.expect("parse export json");
    let filename = body["filename"]
        .as_str()
        .expect("export filename is string")
        .to_string();
    let size = body["size"].as_u64().expect("export size is u64");
    assert!(size > 0);
    (filename, size)
}

/// Stage a backup archive file in the backup directory when custom archive bytes are required.
async fn stage_backup_file(state: &ApiState, filename: &str, bytes: &[u8]) {
    let dir = state.config.dir().join("backup");
    tokio::fs::create_dir_all(&dir)
        .await
        .expect("create backup dir");
    tokio::fs::write(dir.join(filename), bytes)
        .await
        .expect("write staged backup file");
}

/// Delete a backup archive through the management API.
async fn delete_archive(client: &reqwest::Client, base_url: &str, token: &str, filename: &str) {
    let res = client
        .delete(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(token)
        .send()
        .await
        .expect("delete archive");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

/// Prove that invalid Unicode escape sequences in PUT /api/v5/configs return 400 and keep config unchanged.
#[tokio::test]
async fn tr_013_config_update_invalid_uescape() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();

    let before_res = client
        .get(format!("{base_url}/api/v5/configs?key=global_zone"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get configs before");
    assert_eq!(before_res.status(), StatusCode::OK);
    let before: Value = before_res.json().await.expect("parse before json");

    let bad_bodies: [&[u8]; 5] = [
        br#"{"global_zone":{"mqtt":{"max_topic_alias":"\uD800"}}}"#,
        br#"{"global_zone":{"mqtt":{"max_topic_alias":"\uDC00"}}}"#,
        br#"{"global_zone":{"mqtt":{"max_topic_alias":"\uD800A"}}}"#,
        br#"{"global_zone":{"mqtt":{"max_topic_alias":"\u123x"}}}"#,
        br#"{"global_zone":{"mqtt":{"max_topic_alias":"\u123"}}}"#,
    ];

    for raw in bad_bodies {
        let res = client
            .put(format!("{base_url}/api/v5/configs"))
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .body(raw.to_vec())
            .send()
            .await
            .expect("send invalid uescape put");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body: Value = res.json().await.expect("parse error json");
        assert_eq!(body["code"], json!("UPDATE_FAILED"));
    }

    let after_res = client
        .get(format!("{base_url}/api/v5/configs?key=global_zone"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get configs after");
    assert_eq!(after_res.status(), StatusCode::OK);
    let after: Value = after_res.json().await.expect("parse after json");
    assert_eq!(after, before);
}

/// Prove that an unknown field under a valid root in PUT /api/v5/configs returns 400 and names the field.
#[tokio::test]
async fn tr_013_config_update_unknown_field() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();

    let res = client
        .put(format!("{base_url}/api/v5/configs"))
        .bearer_auth(&token)
        .json(&json!({"global_zone": {"nofield": {"bind": "novalue"}}}))
        .send()
        .await
        .expect("send unknown field put");

    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("parse error json");
    assert_eq!(body["code"], json!("UPDATE_FAILED"));
    let message = body["message"].as_str().expect("error message is string");
    assert!(message.contains("nofield"));
}

/// Prove that deleting a backup archive returns 204 and a subsequent GET returns 404 NOT_FOUND.
#[tokio::test]
async fn tr_013_delete_backup() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();

    let export_res = client
        .post(format!("{base_url}/api/v5/data/export"))
        .bearer_auth(&token)
        .json(&json!({"root_keys": ["rules"], "table_sets": []}))
        .send()
        .await
        .expect("export backup");
    assert_eq!(export_res.status(), StatusCode::OK);
    let exported: Value = export_res.json().await.expect("parse export json");
    let filename = exported["filename"]
        .as_str()
        .expect("export filename is string");

    let del_res = client
        .delete(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete backup");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    let get_res = client
        .get(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get deleted backup");
    assert_eq!(get_res.status(), StatusCode::NOT_FOUND);
    let err_body: Value = get_res.json().await.expect("parse error json");
    assert_eq!(err_body["code"], json!("NOT_FOUND"));
}

/// Prove that a global administrator downloads a backup archive with 200, headers, and bytes.
#[tokio::test]
async fn tr_013_get_backup() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();
    let (filename, size) = export_archive(&client, &base_url, &token, &["rules"], &[]).await;

    let get_res = client
        .get(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("download backup");
    assert_eq!(get_res.status(), StatusCode::OK);
    let content_type = get_res
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .expect("content-type header present");
    assert_eq!(content_type, "application/octet-stream");
    let disposition = get_res
        .headers()
        .get("content-disposition")
        .and_then(|v| v.to_str().ok())
        .expect("content-disposition header present");
    assert!(disposition.contains(&filename));
    let downloaded = get_res.bytes().await.expect("read downloaded bytes");
    assert_eq!(downloaded.len() as u64, size);
    assert!(downloaded.starts_with(&[0x1f, 0x8b]));

    delete_archive(&client, &base_url, &token, &filename).await;
}

/// Prove that importing a community edition backup archive returns 204.
#[tokio::test]
async fn tr_013_import_ce_backup() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();
    let (filename, _) = export_archive(&client, &base_url, &token, &["rules"], &[]).await;

    let import_res = client
        .post(format!("{base_url}/api/v5/data/import"))
        .bearer_auth(&token)
        .json(&json!({"filename": filename}))
        .send()
        .await
        .expect("import ce archive");
    assert_eq!(import_res.status(), StatusCode::NO_CONTENT);

    delete_archive(&client, &base_url, &token, &filename).await;
}

/// Prove that importing a backup archive with schema mismatches returns 400 BAD_REQUEST.
#[tokio::test]
async fn tr_013_import_checks_config() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();
    let filename = "tr013-import-checks.tar.gz";
    let archive = build_archive_bytes(&[
        (
            "backup-test/META.json",
            json!({
                "format": "indra-backup-1",
                "version": "1.0.0",
                "exported_at": "2026-01-01T00:00:00Z",
                "edition": "ce",
                "roots": ["rules"],
                "tables": []
            }),
        ),
        (
            "backup-test/snapshot/rules.json",
            json!({"rules": "not-an-array"}),
        ),
    ]);

    stage_backup_file(&state, filename, &archive).await;

    let import_res = client
        .post(format!("{base_url}/api/v5/data/import"))
        .bearer_auth(&token)
        .json(&json!({"filename": filename}))
        .send()
        .await
        .expect("import schema mismatch archive");
    assert_eq!(import_res.status(), StatusCode::BAD_REQUEST);
    let err_body: Value = import_res.json().await.expect("parse error json");
    assert_eq!(err_body["code"], json!("BAD_REQUEST"));

    delete_archive(&client, &base_url, &token, filename).await;
}

/// Prove that importing an enterprise edition backup archive returns 204.
#[tokio::test]
async fn tr_013_import_ee_backup() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();
    let filename = "tr013-import-ee.tar.gz";
    let archive = build_edition_archive("ee", false);

    stage_backup_file(&state, filename, &archive).await;

    let import_res = client
        .post(format!("{base_url}/api/v5/data/import"))
        .bearer_auth(&token)
        .json(&json!({"filename": filename}))
        .send()
        .await
        .expect("import ee archive");
    assert_eq!(import_res.status(), StatusCode::NO_CONTENT);

    delete_archive(&client, &base_url, &token, filename).await;
}

/// Prove that an API key caller downloads an archive without sensitive tables with 200 and bytes.
#[tokio::test]
async fn tr_013_download_api_key_without_sensitive_tables_allowed() {
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let viewer_token = mint_viewer_key(&state);
    let client = build_client();
    let (filename, size) =
        export_archive(&client, &base_url, &admin_token, &["rules"], &["banned"]).await;

    let res = client
        .get(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(&viewer_token)
        .send()
        .await
        .expect("download archive as viewer key");
    assert_eq!(res.status(), StatusCode::OK);
    let downloaded = res.bytes().await.expect("read downloaded bytes");
    assert_eq!(downloaded.len() as u64, size);
    assert!(downloaded.starts_with(&[0x1f, 0x8b]));

    delete_archive(&client, &base_url, &admin_token, &filename).await;
}

/// Prove that a global administrator downloads an archive containing sensitive tables with 200 and bytes.
#[tokio::test]
async fn tr_013_download_global_admin_allowed() {
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = build_client();
    let filename = "tr013-with-sensitive.tar.gz";
    let archive = build_edition_archive("ce", true);

    stage_backup_file(&state, filename, &archive).await;

    let res = client
        .get(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("download sensitive archive as admin");
    assert_eq!(res.status(), StatusCode::OK);
    let downloaded = res.bytes().await.expect("read downloaded bytes");
    assert_eq!(downloaded.as_ref(), archive.as_slice());

    delete_archive(&client, &base_url, &admin_token, filename).await;
}
