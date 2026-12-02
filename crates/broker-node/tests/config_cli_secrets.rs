//! Integration tests for PV-12: config CLI secret masking and export.
//!
//! Exercises `indra ctl config show`, `indra ctl config export`,
//! `indra ctl config validate`, and the underlying `/api/v5/configs` and
//! `/api/v5/mt/ns/{ns}/config` endpoints against a running management API.

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use broker_config::secrets::{masked_secrets, redact_value, SECRET_FIELD_NAMES, SECRET_MASK};
use broker_rules::{BackpressurePolicy, RuleEngine};
use reqwest::StatusCode;
use serde_json::json;

const MASK_HEADER: &str = "# Some configuration items are masked with '******'";

fn indra_bin() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indra") {
        return PathBuf::from(built);
    }
    let exe = if cfg!(windows) { "indra.exe" } else { "indra" };
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join(format!("../../target/debug/{exe}")),
        manifest.join(format!("../../target/ci-check/debug/{exe}")),
        manifest.join(format!("target/debug/{exe}")),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from(env!("CARGO_BIN_EXE_indra"))
}

async fn start_server() -> (String, ApiState, String) {
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let state = ApiState::standalone(engine);
    let (_record, secret) = state
        .api_keys
        .create(NewApiKey {
            name: "pv12-admin".to_string(),
            description: String::new(),
            enable: true,
            expired_at: None,
            role: KeyRole::Administrator,
            scopes: None,
            namespace: None,
        })
        .expect("create global admin key");
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state, secret)
}

async fn run_indra(endpoint: &str, api_key: &str, args: &[&str]) -> Output {
    let bin = indra_bin();
    let endpoint = endpoint.to_string();
    let api_key = api_key.to_string();
    let owned_args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    tokio::task::spawn_blocking(move || {
        Command::new(&bin)
            .arg("ctl")
            .arg("--endpoint")
            .arg(&endpoint)
            .arg("--api-key")
            .arg(&api_key)
            .args(&owned_args)
            .output()
            .expect("run indra ctl")
    })
    .await
    .expect("join indra ctl")
}

async fn create_tenant(client: &reqwest::Client, base: &str, key: &str, ns: &str) {
    let res = client
        .post(format!("{base}/api/v5/mt/ns/{ns}"))
        .bearer_auth(key)
        .json(&json!({}))
        .send()
        .await
        .expect("create tenant");
    assert_eq!(res.status(), StatusCode::NO_CONTENT, "create tenant {ns}");
}

async fn put_tenant_config(
    client: &reqwest::Client,
    base: &str,
    key: &str,
    ns: &str,
    cfg: serde_json::Value,
) {
    let res = client
        .put(format!("{base}/api/v5/mt/ns/{ns}/config"))
        .bearer_auth(key)
        .json(&cfg)
        .send()
        .await
        .expect("put tenant config");
    assert_eq!(res.status(), StatusCode::OK, "put tenant {ns} config");
}

#[test]
fn secret_field_names_include_bind_password_and_cookie_and_mask_defaults() {
    for required in [
        "password",
        "bind_password",
        "client_secret",
        "secret",
        "token",
        "cookie",
        "jwt",
        "shared_access_key",
    ] {
        assert!(
            SECRET_FIELD_NAMES.contains(&required),
            "SECRET_FIELD_NAMES must include {required}"
        );
    }

    let doc = json!({
        "ldap": {
            "bind_password": "${password}",
            "server_url": "ldap://directory.example:389"
        },
        "auth": {
            "cookie": "session-cookie-secret",
            "password": "plain-password",
            "client_secret": "plain-client-secret",
            "secret": "plain-secret",
            "token": "plain-token",
            "jwt": "plain-jwt",
            "shared_access_key": "plain-sak"
        }
    });
    let masked = masked_secrets(&doc);
    assert_eq!(masked["ldap"]["bind_password"], json!(SECRET_MASK));
    assert_eq!(
        masked["ldap"]["server_url"],
        json!("ldap://directory.example:389")
    );
    for field in [
        "cookie",
        "password",
        "client_secret",
        "secret",
        "token",
        "jwt",
        "shared_access_key",
    ] {
        assert_eq!(masked["auth"][field], json!(SECRET_MASK));
    }

    assert_eq!(
        redact_value("file:/etc/indramqtt/secret.txt"),
        "<redacted:file:/etc/indramqtt/secret.txt>"
    );
    assert_eq!(
        redact_value("env:INDRA_LDAP_PW"),
        "<redacted:env:INDRA_LDAP_PW>"
    );
}

#[tokio::test]
async fn cli_config_show_masks_secrets_and_validates_root_and_json_flag() {
    let (base, _state, key) = start_server().await;

    // 1 & 2: default `indra ctl config show` has header line + pretty JSON.
    let out = run_indra(&base, &key, &["config", "show"]).await;
    assert!(
        out.status.success(),
        "config show failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let (first_line, rest) = stdout.split_once('\n').expect("header line + json");
    assert_eq!(first_line, MASK_HEADER);
    let parsed: serde_json::Value = serde_json::from_str(rest).expect("valid JSON body");
    assert!(parsed.get("global_zone").is_some(), "has global_zone root");

    // 3: `--json` prints only valid JSON with no header line.
    let out_json = run_indra(&base, &key, &["config", "show", "--json"]).await;
    assert!(out_json.status.success());
    let stdout_json = String::from_utf8_lossy(&out_json.stdout);
    assert!(
        !stdout_json.starts_with(MASK_HEADER),
        "must not emit header with --json"
    );
    let parsed_json: serde_json::Value =
        serde_json::from_str(&stdout_json).expect("valid JSON with --json");
    assert_eq!(parsed_json, parsed);

    // 6: `indra ctl config show <root>` prints only that root.
    let out_root = run_indra(&base, &key, &["config", "show", "global_zone", "--json"]).await;
    assert!(out_root.status.success());
    let root_json: serde_json::Value =
        serde_json::from_str(&String::from_utf8_lossy(&out_root.stdout)).expect("valid root JSON");
    assert!(root_json.get("mqtt").is_some(), "global_zone has mqtt");
    assert!(
        root_json.get("alarm").is_none(),
        "root output omits other roots"
    );

    // 7: unknown root exits with code 3 and `error: not found: ... config not found: <root>`.
    let out_missing = run_indra(&base, &key, &["config", "show", "unknown_root_pv12"]).await;
    assert_eq!(out_missing.status.code(), Some(3));
    let stderr = String::from_utf8_lossy(&out_missing.stderr);
    assert!(
        stderr.contains("error: not found:")
            && stderr.contains("config not found: unknown_root_pv12"),
        "unexpected stderr: {stderr}"
    );
}

#[tokio::test]
async fn cli_config_show_namespace_isolation_secret_refs_and_flag_positions() {
    let (base, _state, key) = start_server().await;
    let client = reqwest::Client::new();

    let secret_dir = tempfile::tempdir().expect("temp dir");
    let secret_file = secret_dir.path().join("ldap_pw.txt");
    let file_secret_contents = "super-secret-file-contents-pv12";
    std::fs::write(&secret_file, file_secret_contents).expect("write secret file");
    let file_ref = format!("file:{}", secret_file.display());

    create_tenant(&client, &base, &key, "tenant-a").await;
    create_tenant(&client, &base, &key, "tenant-b").await;

    put_tenant_config(
        &client,
        &base,
        &key,
        "tenant-a",
        json!({
            "connectors": {
                "shared_conn": {
                    "password": "tenant-a-raw-password",
                    "cookie": "tenant-a-cookie",
                    "token": file_ref,
                    "jwt": "env:PV12_TENANT_A_JWT"
                }
            },
            "directory": {
                "bind_password": "${password}"
            }
        }),
    )
    .await;

    put_tenant_config(
        &client,
        &base,
        &key,
        "tenant-b",
        json!({
            "connectors": {
                "shared_conn": {
                    "password": "tenant-b-only-secret"
                }
            },
            "tenant_b_only_key": {
                "secret": "tenant-b-secret-value"
            }
        }),
    )
    .await;

    // 4, 5, 8, 9, 10: tenant-a shows masked secrets, redacted file:/env: refs,
    // masked `${password}`, and no tenant-b or global keys.
    let out_a = run_indra(
        &base,
        &key,
        &["config", "show", "--namespace", "tenant-a", "connectors"],
    )
    .await;
    assert!(
        out_a.status.success(),
        "show tenant-a failed: {}",
        String::from_utf8_lossy(&out_a.stderr)
    );
    let stdout_a = String::from_utf8_lossy(&out_a.stdout);
    let (header_a, body_a) = stdout_a.split_once('\n').expect("header + json");
    assert_eq!(header_a, MASK_HEADER);
    assert!(!stdout_a.contains("tenant-a-raw-password"));
    assert!(!stdout_a.contains("tenant-a-cookie"));
    assert!(!stdout_a.contains(file_secret_contents));
    assert!(!stdout_a.contains("tenant-b-only-secret"));
    assert!(!stdout_a.contains("global_zone"));

    let json_a: serde_json::Value =
        serde_json::from_str(body_a).expect("parse tenant-a connectors");
    assert_eq!(json_a["shared_conn"]["password"], json!(SECRET_MASK));
    assert_eq!(json_a["shared_conn"]["cookie"], json!(SECRET_MASK));
    assert_eq!(
        json_a["shared_conn"]["token"],
        json!(format!("<redacted:{file_ref}>"))
    );
    assert_eq!(
        json_a["shared_conn"]["jwt"],
        json!("<redacted:env:PV12_TENANT_A_JWT>")
    );

    // 8: LDAP default `${password}` in `bind_password` shows `******`.
    let out_ldap = run_indra(
        &base,
        &key,
        &[
            "config",
            "show",
            "--namespace",
            "tenant-a",
            "directory",
            "--json",
        ],
    )
    .await;
    assert!(out_ldap.status.success());
    let ldap_json: serde_json::Value =
        serde_json::from_str(&String::from_utf8_lossy(&out_ldap.stdout)).expect("ldap JSON");
    assert_eq!(ldap_json["bind_password"], json!(SECRET_MASK));

    // 11: global output holds no key belonging only to a tenant namespace.
    let out_global = run_indra(&base, &key, &["config", "show", "--json"]).await;
    assert!(out_global.status.success());
    let global_stdout = String::from_utf8_lossy(&out_global.stdout);
    assert!(!global_stdout.contains("tenant_b_only_key"));
    assert!(!global_stdout.contains("tenant-a-raw-password"));
    assert!(!global_stdout.contains("tenant-b-only-secret"));

    // 12: `--namespace` and `--json` accepted in any position after `show`.
    for args in [
        vec![
            "config",
            "show",
            "--namespace",
            "tenant-a",
            "--json",
            "connectors",
        ],
        vec![
            "config",
            "show",
            "--json",
            "--namespace",
            "tenant-a",
            "connectors",
        ],
        vec![
            "config",
            "show",
            "connectors",
            "--namespace",
            "tenant-a",
            "--json",
        ],
        vec![
            "config",
            "show",
            "connectors",
            "--json",
            "--namespace",
            "tenant-a",
        ],
    ] {
        let out = run_indra(&base, &key, &args).await;
        assert!(
            out.status.success(),
            "flag order {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            !text.starts_with(MASK_HEADER),
            "flag order {args:?} must omit header"
        );
        let parsed: serde_json::Value =
            serde_json::from_str(&text).expect("valid JSON for flag order");
        assert_eq!(parsed, json_a);
    }

    // Unknown root inside namespace also exits 3.
    let out_ns_missing = run_indra(
        &base,
        &key,
        &["config", "show", "--namespace", "tenant-a", "missing_root"],
    )
    .await;
    assert_eq!(out_ns_missing.status.code(), Some(3));
    let stderr_ns = String::from_utf8_lossy(&out_ns_missing.stderr);
    assert!(
        stderr_ns.contains("error: not found:")
            && stderr_ns.contains("config not found: missing_root"),
        "unexpected stderr: {stderr_ns}"
    );
}

#[tokio::test]
async fn cli_config_export_writes_valid_json_readable_by_validate() {
    let (base, _state, key) = start_server().await;
    let dir = tempfile::tempdir().expect("temp dir");
    let export_path = dir.path().join("exported.json");
    let export_str = export_path.to_str().expect("utf8 path");

    // 13: export writes JSON with no header line, readable by `config validate`.
    let out = run_indra(&base, &key, &["config", "export", "--file", export_str]).await;
    assert!(
        out.status.success(),
        "config export failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let exported = std::fs::read_to_string(&export_path).expect("read exported file");
    assert!(
        !exported.starts_with('#'),
        "exported file must have no header line"
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&exported).expect("exported file is valid JSON");
    assert!(parsed.get("global_zone").is_some());

    let val = run_indra(&base, &key, &["config", "validate", "--file", export_str]).await;
    assert!(
        val.status.success(),
        "config validate failed on exported file: {}",
        String::from_utf8_lossy(&val.stderr)
    );
}

#[tokio::test]
async fn http_configs_and_namespace_config_mask_secrets_and_return_not_found() {
    let (base, _state, key) = start_server().await;
    let client = reqwest::Client::new();

    // 14: GET /api/v5/configs -> 200
    let res_all = client
        .get(format!("{base}/api/v5/configs"))
        .bearer_auth(&key)
        .send()
        .await
        .expect("get configs");
    assert_eq!(res_all.status(), StatusCode::OK);
    let body_all: serde_json::Value = res_all.json().await.expect("json");
    assert!(body_all.get("global_zone").is_some());

    // 14: GET /api/v5/configs?key=global_zone -> 200
    let res_key = client
        .get(format!("{base}/api/v5/configs?key=global_zone"))
        .bearer_auth(&key)
        .send()
        .await
        .expect("get configs key");
    assert_eq!(res_key.status(), StatusCode::OK);
    let body_key: serde_json::Value = res_key.json().await.expect("json");
    assert!(body_key.get("mqtt").is_some());

    // 14: GET /api/v5/configs?key=unknown -> 404 with code NOT_FOUND
    let res_unknown = client
        .get(format!("{base}/api/v5/configs?key=unknown"))
        .bearer_auth(&key)
        .send()
        .await
        .expect("get unknown key");
    assert_eq!(res_unknown.status(), StatusCode::NOT_FOUND);
    let body_unknown: serde_json::Value = res_unknown.json().await.expect("json");
    assert_eq!(body_unknown["code"], json!("NOT_FOUND"));

    // 14: GET /api/v5/mt/ns/{ns}/config -> 200 with every secret masked as ******
    create_tenant(&client, &base, &key, "http-mask-ns").await;
    put_tenant_config(
        &client,
        &base,
        &key,
        "http-mask-ns",
        json!({
            "connectors": {
                "password": "raw-password",
                "bind_password": "${password}",
                "cookie": "raw-cookie",
                "client_secret": "raw-cs",
                "secret": "raw-secret",
                "token": "raw-token",
                "jwt": "raw-jwt",
                "shared_access_key": "raw-sak"
            }
        }),
    )
    .await;
    let res_ns = client
        .get(format!("{base}/api/v5/mt/ns/http-mask-ns/config"))
        .bearer_auth(&key)
        .send()
        .await
        .expect("get ns config");
    assert_eq!(res_ns.status(), StatusCode::OK);
    let body_ns: serde_json::Value = res_ns.json().await.expect("json");
    for field in [
        "password",
        "bind_password",
        "cookie",
        "client_secret",
        "secret",
        "token",
        "jwt",
        "shared_access_key",
    ] {
        assert_eq!(
            body_ns["connectors"][field],
            json!(SECRET_MASK),
            "field {field} must be masked"
        );
    }
}
