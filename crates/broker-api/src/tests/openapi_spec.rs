use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::mcp::route_scan::scan_routes;
use crate::openapi::{build_openapi_document, openapi_spec_json};

fn src_path(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src").join(rel)
}

fn read_src(rel: &str) -> String {
    let path = src_path(rel);
    fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()))
}

fn normalize_axum_path(path: &str) -> String {
    path.split('/')
        .map(|seg| {
            if let Some(name) = seg.strip_prefix(':') {
                format!("{{{name}}}")
            } else {
                seg.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[test]
fn openapi_document_covers_100_percent_of_v1_router_and_healthz() {
    let doc = build_openapi_document();
    assert_eq!(doc["openapi"], "3.1.0");
    assert!(
        !openapi_spec_json().is_empty(),
        "embedded OpenAPI spec JSON must not be empty"
    );

    let paths_obj = doc["paths"]
        .as_object()
        .expect("OpenAPI document must contain a paths object");
    assert_eq!(paths_obj.len(), 268, "expected 268 OpenAPI paths");

    let legacy_prefix = concat!("/api/", "v5");
    for path in paths_obj.keys() {
        assert!(
            !path.contains(legacy_prefix),
            "legacy path prefix found in OpenAPI spec: {path}"
        );
    }

    let mut openapi_ops = BTreeSet::new();
    for (path, methods_val) in paths_obj {
        let methods = methods_val
            .as_object()
            .unwrap_or_else(|| panic!("path {path} must map to an object"));
        for method in methods.keys() {
            openapi_ops.insert((method.to_ascii_uppercase(), path.clone()));
        }
    }

    let mut router_ops = BTreeSet::new();
    for rel in [
        "v1/mod.rs",
        "v1/access.rs",
        "v1/mqtt.rs",
        "v1/integration.rs",
        "v1/ops.rs",
    ] {
        for route in scan_routes(&read_src(rel), "/api/v1") {
            router_ops.insert((route.method, normalize_axum_path(&route.path)));
        }
    }
    for route in scan_routes(&read_src("lib.rs"), "") {
        if route.path == "/healthz" || route.path.starts_with("/api/v1") {
            router_ops.insert((route.method, normalize_axum_path(&route.path)));
        }
    }

    let missing_from_openapi: Vec<_> = router_ops.difference(&openapi_ops).collect();
    let missing_from_router: Vec<_> = openapi_ops.difference(&router_ops).collect();
    assert!(
        missing_from_openapi.is_empty() && missing_from_router.is_empty(),
        "router/OpenAPI parity mismatch: missing_from_openapi={missing_from_openapi:?}, missing_from_router={missing_from_router:?}"
    );
}

#[test]
fn openapi_json_matches_generator() {
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new("python3")
        .args(["tools/gen_openapi.py", "--check"])
        .current_dir(&workspace_root)
        .output()
        .unwrap_or_else(|err| panic!("failed to run tools/gen_openapi.py --check: {err}"));
    assert!(
        output.status.success(),
        "tools/gen_openapi.py --check failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn openapi_module_obeys_sizegate_budget() {
    let path = src_path("openapi/mod.rs");
    let lines = fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()))
        .lines()
        .count();
    assert!(
        lines < 880,
        "crates/broker-api/src/openapi/mod.rs has {lines} lines, must stay under 880"
    );
}
