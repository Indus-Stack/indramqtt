//! Integration tests for the node readiness flag and status endpoints.

use std::sync::Arc;

use broker_api::ApiState;
use broker_observability::NodeReadiness;
use broker_rules::{BackpressurePolicy, RuleEngine};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::time::timeout;

use crate::support::{boot_kernel, API_KEY, STEP};

/// Bounded rule-engine channel capacity for the standalone management API test server.
const RULE_ENGINE_CHANNEL_CAP: usize = 32;

/// Expected number of JSON keys in `GET /api/v1/status?format=json`.
const STATUS_JSON_FIELD_COUNT: usize = 4;

/// Expected number of local node entries in `GET /api/v1/nodes`.
const SINGLE_NODE_COUNT: usize = 1;

/// Expected number of lines in the plain-text `GET /status` response body.
const STATUS_TEXT_LINE_COUNT: usize = 2;

/// Expected number of JSON keys in management error payloads (`code` and `message`).
const ERROR_JSON_FIELD_COUNT: usize = 2;

/// Expected second line of plain-text `GET /status` while the node serves traffic.
const STATUS_APP_RUNNING_LINE: &str = "indramqtt is running";

/// Expected second line of plain-text `GET /status` while the node is not ready.
const STATUS_APP_STOPPED_LINE: &str = "indramqtt is not_running";

/// Non-existent archive filename that passes `.tar.gz` validation so the readiness gate runs first.
const PROBE_IMPORT_ARCHIVE: &str = "tc072-readiness-probe.tar.gz";

/// Default dashboard admin username that `ApiState::standalone` creates.
const DEFAULT_ADMIN_USER: &str = "admin";

/// Default dashboard admin password that `ApiState::standalone` creates.
const DEFAULT_ADMIN_PASS: &str = "public";

/// Rotated dashboard admin password that clears `must_change_password` on standalone login.
const ROTATED_ADMIN_PASS: &str = "Tc072-Readiness-9!";

/// Booted kernel tag name passed to `support::boot_kernel`.
const KERNEL_BOOT_NAME: &str = "tc-072-readiness";

/// Expected node name prefix (`boot_kernel` prepends `lc-` to `support::tag`, which prepends `lc-`).
const KERNEL_NODE_PREFIX: &str = "lc-lc-tc-072-readiness-";

/// Builds an HTTP client whose requests fail if no response arrives within `STEP`.
fn bounded_http_client() -> Client {
    let Ok(client) = Client::builder().timeout(STEP).build() else {
        panic!("build bounded HTTP client");
    };
    client
}

/// Starts a standalone management API server on a loopback socket and returns its URL, state, and task handle.
async fn start_standalone_api() -> (String, ApiState, tokio::task::JoinHandle<()>) {
    let engine = Arc::new(RuleEngine::new(
        RULE_ENGINE_CHANNEL_CAP,
        BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let app = broker_api::router(state.clone());
    let Ok(listener) = TcpListener::bind("127.0.0.1:0").await else {
        panic!("bind loopback API listener");
    };
    let Ok(addr) = listener.local_addr() else {
        panic!("read loopback API listener address");
    };
    let handle = tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            panic!("serve standalone API: {err}");
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), state, handle)
}

/// Authenticates through `POST /api/v1/login`, rotates the initial password, and returns the admin bearer token.
async fn login_admin_token(http: &Client, base: &str) -> String {
    let Ok(Ok(initial_resp)) = timeout(
        STEP,
        http.post(format!("{base}/api/v1/login"))
            .json(&json!({
                "username": DEFAULT_ADMIN_USER,
                "password": DEFAULT_ADMIN_PASS,
            }))
            .send(),
    )
    .await
    else {
        panic!("send initial POST /api/v1/login");
    };
    assert_eq!(initial_resp.status(), StatusCode::OK);
    let Ok(Ok(initial_body)) = timeout(STEP, initial_resp.json::<Value>()).await else {
        panic!("parse initial login response JSON");
    };
    let Some(initial_token) = initial_body["token"].as_str() else {
        panic!("missing initial token field in login response: {initial_body}");
    };

    let Ok(Ok(change_resp)) = timeout(
        STEP,
        http.put(format!("{base}/api/v1/users/admin/change_pwd"))
            .header("Authorization", format!("Bearer {initial_token}"))
            .json(&json!({
                "old_pwd": DEFAULT_ADMIN_PASS,
                "new_pwd": ROTATED_ADMIN_PASS,
            }))
            .send(),
    )
    .await
    else {
        panic!("send PUT /api/v1/users/admin/change_pwd");
    };
    assert_eq!(change_resp.status(), StatusCode::NO_CONTENT);

    let Ok(Ok(resp)) = timeout(
        STEP,
        http.post(format!("{base}/api/v1/login"))
            .json(&json!({
                "username": DEFAULT_ADMIN_USER,
                "password": ROTATED_ADMIN_PASS,
            }))
            .send(),
    )
    .await
    else {
        panic!("send post-rotation POST /api/v1/login");
    };
    assert_eq!(resp.status(), StatusCode::OK);
    let Ok(Ok(body)) = timeout(STEP, resp.json::<Value>()).await else {
        panic!("parse post-rotation login response JSON");
    };
    assert_eq!(body["must_change_password"], json!(false));
    let Some(token) = body["token"].as_str() else {
        panic!("missing token field in login response: {body}");
    };
    assert!(!token.is_empty());
    token.to_string()
}

/// Queries `GET /status` and asserts the HTTP status, content type, and exact two-line text body.
async fn assert_plain_status(
    http: &Client,
    base: &str,
    expected_code: StatusCode,
    expected_broker_state: &str,
    expected_app_line: &str,
) -> String {
    let Ok(Ok(resp)) = timeout(STEP, http.get(format!("{base}/status")).send()).await else {
        panic!("send GET /status");
    };
    assert_eq!(resp.status(), expected_code);
    let Some(content_type) = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    else {
        panic!("missing Content-Type header");
    };
    assert!(
        content_type.starts_with("text/plain"),
        "unexpected content type: {content_type}"
    );
    let Ok(Ok(text)) = timeout(STEP, resp.text()).await else {
        panic!("read GET /status body");
    };
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), STATUS_TEXT_LINE_COUNT);
    assert_eq!(lines[1], expected_app_line);
    let suffix = format!(" is {expected_broker_state}");
    let Some(without_prefix) = lines[0].strip_prefix("Node ") else {
        panic!("unexpected first status line: {}", lines[0]);
    };
    let Some(node_name) = without_prefix.strip_suffix(&suffix) else {
        panic!("unexpected broker state in line: {}", lines[0]);
    };
    assert!(node_name.contains('@'));
    assert_eq!(
        text,
        format!("Node {node_name} is {expected_broker_state}\n{expected_app_line}\n")
    );
    node_name.to_string()
}

/// Queries `GET /api/v1/status?format=json` and asserts exact status fields.
async fn assert_json_status(
    http: &Client,
    base: &str,
    expected_code: StatusCode,
    expected_node: &str,
    expected_broker_status: &str,
    expected_app_status: &str,
) {
    let Ok(Ok(resp)) = timeout(
        STEP,
        http.get(format!("{base}/api/v1/status?format=json")).send(),
    )
    .await
    else {
        panic!("send GET /api/v1/status?format=json");
    };
    assert_eq!(resp.status(), expected_code);
    let Some(content_type) = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    else {
        panic!("missing Content-Type header");
    };
    assert!(
        content_type.starts_with("application/json"),
        "unexpected content type: {content_type}"
    );
    let Ok(Ok(body)) = timeout(STEP, resp.json::<Value>()).await else {
        panic!("parse GET /api/v1/status?format=json body");
    };
    let Some(obj) = body.as_object() else {
        panic!("status JSON body is not an object: {body}");
    };
    assert_eq!(obj.len(), STATUS_JSON_FIELD_COUNT);
    assert_eq!(body["node_name"], json!(expected_node));
    assert_eq!(body["broker_status"], json!(expected_broker_status));
    assert_eq!(body["app_status"], json!(expected_app_status));
    assert_eq!(
        body["rel_vsn"],
        json!(format!("v{}", env!("CARGO_PKG_VERSION")))
    );
}

/// Queries `GET /api/v1/nodes` and asserts the local node name and `node_status`.
async fn assert_node_list_status(
    http: &Client,
    base: &str,
    auth_header: &str,
    expected_node: &str,
    expected_node_status: &str,
) {
    let Ok(Ok(resp)) = timeout(
        STEP,
        http.get(format!("{base}/api/v1/nodes"))
            .header("Authorization", auth_header)
            .send(),
    )
    .await
    else {
        panic!("send GET /api/v1/nodes");
    };
    assert_eq!(resp.status(), StatusCode::OK);
    let Ok(Ok(body)) = timeout(STEP, resp.json::<Value>()).await else {
        panic!("parse GET /api/v1/nodes body");
    };
    let Some(nodes) = body.as_array() else {
        panic!("nodes body is not an array: {body}");
    };
    assert_eq!(nodes.len(), SINGLE_NODE_COUNT);
    assert_eq!(nodes[0]["node"], json!(expected_node));
    assert_eq!(nodes[0]["node_status"], json!(expected_node_status));
}

/// Posts a missing archive name to `POST /api/v1/data/import` and asserts the readiness gate outcome.
async fn assert_import_gate(
    http: &Client,
    base: &str,
    auth_header: &str,
    expected_status: StatusCode,
    expected_code: &str,
) {
    let Ok(Ok(resp)) = timeout(
        STEP,
        http.post(format!("{base}/api/v1/data/import"))
            .header("Authorization", auth_header)
            .json(&json!({ "filename": PROBE_IMPORT_ARCHIVE }))
            .send(),
    )
    .await
    else {
        panic!("send POST /api/v1/data/import");
    };
    assert_eq!(resp.status(), expected_status);
    let Ok(Ok(body)) = timeout(STEP, resp.json::<Value>()).await else {
        panic!("parse POST /api/v1/data/import body");
    };
    let Some(obj) = body.as_object() else {
        panic!("import error body is not an object: {body}");
    };
    assert_eq!(obj.len(), ERROR_JSON_FIELD_COUNT);
    assert_eq!(body["code"], json!(expected_code));
}

/// Readiness flag defaults to true, isolates separate instances, and toggles HTTP status and import gates.
#[tokio::test]
async fn tc_072_readiness_flag_defaults_true_and_toggles_status_endpoints() {
    // Direct readiness flag checks cover default construction, toggle, and instance isolation.
    let flag_new = NodeReadiness::new();
    let flag_default = NodeReadiness::default();
    assert!(flag_new.is_ready());
    assert!(flag_default.is_ready());

    flag_new.mark_not_ready();
    assert!(!flag_new.is_ready());
    assert!(flag_default.is_ready());

    flag_new.mark_ready();
    assert!(flag_new.is_ready());
    assert!(flag_default.is_ready());

    flag_default.mark_not_ready();
    assert!(!flag_default.is_ready());
    assert!(flag_new.is_ready());

    flag_default.mark_ready();
    assert!(flag_default.is_ready());

    // Loopback management API checks verify default ready, not-ready, and restored ready transitions.
    let http = bounded_http_client();
    let (api_base, state, server_handle) = start_standalone_api().await;
    let readiness = Arc::clone(&state.readiness);
    assert!(readiness.is_ready());

    let admin_token = login_admin_token(&http, &api_base).await;
    let bearer_admin = format!("Bearer {admin_token}");

    let api_node = assert_plain_status(
        &http,
        &api_base,
        StatusCode::OK,
        "started",
        STATUS_APP_RUNNING_LINE,
    )
    .await;
    assert_json_status(
        &http,
        &api_base,
        StatusCode::OK,
        &api_node,
        "started",
        "running",
    )
    .await;
    assert_node_list_status(&http, &api_base, &bearer_admin, &api_node, "running").await;
    assert_import_gate(
        &http,
        &api_base,
        &bearer_admin,
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
    )
    .await;

    readiness.mark_not_ready();
    assert!(!readiness.is_ready());
    let stopped_node = assert_plain_status(
        &http,
        &api_base,
        StatusCode::SERVICE_UNAVAILABLE,
        "stopped",
        STATUS_APP_STOPPED_LINE,
    )
    .await;
    assert_eq!(stopped_node, api_node);
    assert_json_status(
        &http,
        &api_base,
        StatusCode::SERVICE_UNAVAILABLE,
        &api_node,
        "stopped",
        "not_running",
    )
    .await;
    assert_node_list_status(&http, &api_base, &bearer_admin, &api_node, "stopped").await;
    assert_import_gate(
        &http,
        &api_base,
        &bearer_admin,
        StatusCode::BAD_REQUEST,
        "STORE_NOT_READY",
    )
    .await;

    readiness.mark_ready();
    assert!(readiness.is_ready());
    let restored_node = assert_plain_status(
        &http,
        &api_base,
        StatusCode::OK,
        "started",
        STATUS_APP_RUNNING_LINE,
    )
    .await;
    assert_eq!(restored_node, api_node);
    assert_json_status(
        &http,
        &api_base,
        StatusCode::OK,
        &api_node,
        "started",
        "running",
    )
    .await;
    assert_node_list_status(&http, &api_base, &bearer_admin, &api_node, "running").await;
    assert_import_gate(
        &http,
        &api_base,
        &bearer_admin,
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
    )
    .await;

    server_handle.abort();

    // Booted kernel checks prove the live binary initializes its shared readiness flag to true.
    let kernel = boot_kernel(KERNEL_BOOT_NAME, None, "").await;
    let kernel_base = format!("http://127.0.0.1:{}", kernel.api_port);
    let bearer_key = format!("Bearer {API_KEY}");

    let kernel_node = assert_plain_status(
        &http,
        &kernel_base,
        StatusCode::OK,
        "started",
        STATUS_APP_RUNNING_LINE,
    )
    .await;
    assert!(
        kernel_node.starts_with(KERNEL_NODE_PREFIX),
        "unexpected kernel node name: {kernel_node}"
    );
    assert_json_status(
        &http,
        &kernel_base,
        StatusCode::OK,
        &kernel_node,
        "started",
        "running",
    )
    .await;
    assert_node_list_status(&http, &kernel_base, &bearer_key, &kernel_node, "running").await;

    kernel.finish().await;
}
