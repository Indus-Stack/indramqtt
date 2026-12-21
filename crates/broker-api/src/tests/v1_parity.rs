use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const V1_ROUTER_FILES: &[&str] = &[
    "v1/mod.rs",
    "v1/access.rs",
    "v1/mqtt.rs",
    "v1/integration.rs",
    "v1/ops.rs",
];

fn src_path(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src").join(rel)
}

fn read_src(rel: &str) -> String {
    let path = src_path(rel);
    fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()))
}

fn scan_set(source: &str) -> BTreeSet<(String, String)> {
    crate::mcp::route_scan::scan_routes(source, "")
        .into_iter()
        .map(|route| (route.method, route.path))
        .collect()
}

fn extract_fn_body(source: &str, signature_prefix: &str) -> String {
    let start = source
        .find(signature_prefix)
        .unwrap_or_else(|| panic!("missing `{signature_prefix}`"));
    let rest = &source[start..];
    let open_rel = rest
        .find('{')
        .unwrap_or_else(|| panic!("missing opening brace for `{signature_prefix}`"));
    let mut depth = 0usize;
    for (idx, ch) in rest[open_rel..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return rest[..open_rel + idx + 1].to_string();
                }
            }
            _ => {}
        }
    }
    panic!("unterminated `{signature_prefix}` body");
}

#[test]
fn v5_mod_has_zero_routes_and_v1_defines_all_operations() {
    let v5_src = read_src("v5/mod.rs");
    assert!(
        !v5_src.contains(".route("),
        "v5/mod.rs must contain 0 .route(...) registrations"
    );
    let v5_routes = scan_set(&v5_src);
    assert!(
        v5_routes.is_empty(),
        "expected 0 routes in v5/mod.rs, found {}: {v5_routes:?}",
        v5_routes.len()
    );

    let mut v1_routes = BTreeSet::new();
    for rel in V1_ROUTER_FILES {
        v1_routes.extend(scan_set(&read_src(rel)));
    }
    assert!(
        v1_routes.len() >= 367,
        "expected >= 367 operations in v1/*.rs, found {}",
        v1_routes.len()
    );
    assert_eq!(
        v1_routes.len(),
        373,
        "expected 373 total operations in v1/*.rs (including 6 /direct/* ops), found {}",
        v1_routes.len()
    );
    assert!(
        v1_routes.contains(&("GET".to_string(), "/prometheus/node".to_string())),
        "v1/*.rs must mount GET /prometheus/node"
    );
    for (method, path) in [
        ("GET", "/direct/connectors"),
        ("POST", "/direct/connectors"),
        ("GET", "/direct/rules"),
        ("POST", "/direct/rules"),
        ("GET", "/direct/rules/:id"),
        ("DELETE", "/direct/rules/:id"),
    ] {
        assert!(
            v1_routes.contains(&(method.to_string(), path.to_string())),
            "v1/*.rs must mount {method} {path}"
        );
    }
}

#[test]
fn v1_public_routes_lock_exact_11_op_boundary() {
    let v5_src = read_src("v5/mod.rs");
    assert!(
        !v5_src.contains("public_router"),
        "v5/mod.rs must not define public_router()"
    );
    assert!(
        !v5_src.contains("protected_router"),
        "v5/mod.rs must not define protected_router()"
    );

    let v1_mod_public = extract_fn_body(&read_src("v1/mod.rs"), "pub fn public_router(");
    let v1_access_public =
        extract_fn_body(&read_src("v1/access.rs"), "pub(super) fn public_router(");
    let v1_ops_public = extract_fn_body(&read_src("v1/ops.rs"), "pub(super) fn public_router(");
    let v1_mqtt_src = read_src("v1/mqtt.rs");
    let v1_integration_src = read_src("v1/integration.rs");

    assert!(
        scan_set(&v1_mod_public).is_empty() && !v1_mod_public.contains(".route("),
        "v1/mod.rs::public_router() must not define direct .route(...) calls"
    );
    assert!(
        !v1_mod_public.contains("protected_router"),
        "v1/mod.rs::public_router() must never merge protected_router()"
    );
    assert!(
        !v1_mqtt_src.contains("public_router"),
        "v1/mqtt.rs must not define public_router"
    );
    assert!(
        !v1_integration_src.contains("public_router"),
        "v1/integration.rs must not define public_router"
    );

    let mut v1_public = scan_set(&v1_access_public);
    v1_public.extend(scan_set(&v1_ops_public));
    assert_eq!(
        v1_public.len(),
        11,
        "expected 11 public operations in v1 public_router(), found {}: {v1_public:?}",
        v1_public.len()
    );

    let expected_public: BTreeSet<(String, String)> = [
        ("POST", "/login/challenge"),
        ("POST", "/login/verify"),
        ("POST", "/login"),
        ("POST", "/sso/login/:backend"),
        ("GET", "/sso/oidc/callback"),
        ("GET", "/sso/running"),
        ("POST", "/sso/saml/acs"),
        ("GET", "/sso/saml/metadata"),
        ("POST", "/sso/token_exchange"),
        ("GET", "/status"),
        ("GET", "/load_rebalance/availability_check"),
    ]
    .into_iter()
    .map(|(method, path)| (method.to_string(), path.to_string()))
    .collect();

    assert_eq!(
        v1_public, expected_public,
        "v1 public routes must match the exact 11-op public_router() boundary"
    );
}

#[test]
fn v1_router_files_obey_sizegate_budget() {
    for rel in V1_ROUTER_FILES {
        let path = src_path(rel);
        assert!(path.is_file(), "missing v1 router file: {}", path.display());
        let lines = read_src(rel).lines().count();
        assert!(
            lines <= 880,
            "{rel} has {lines} lines, exceeding the 880-line sizegate budget"
        );
    }
}
