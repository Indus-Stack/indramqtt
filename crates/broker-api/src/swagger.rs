//! OpenAPI 3.1 specification and Swagger UI handler for IndraMQTT management API.

/// Returns the OpenAPI 3.1.0 specification in JSON format.
pub fn openapi_spec_json() -> &'static str {
    crate::openapi::openapi_spec_json()
}

pub fn swagger_ui_html() -> &'static str {
    r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>IndraMQTT - Interactive Swagger API Explorer</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
  <style>
    body {
      margin: 0;
      background: #0d1117;
      color: #e6edf3;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }
    .topbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 12px 24px;
      background: #161b22;
      border-bottom: 1px solid #30363d;
    }
    .topbar h1 {
      margin: 0;
      font-size: 18px;
      font-weight: 600;
      display: flex;
      align-items: center;
      gap: 8px;
    }
    .topbar a {
      color: #58a6ff;
      text-decoration: none;
      font-size: 14px;
    }
    .topbar a:hover {
      text-decoration: underline;
    }
    .swagger-ui {
      filter: invert(88%) hue-rotate(180deg);
    }
    .swagger-ui .topbar { display: none !important; }
  </style>
</head>
<body>
  <div class="topbar">
    <h1>
      <span>⚡</span> IndraMQTT OpenAPI 3.1 Interactive Explorer
    </h1>
  </div>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = () => {
      window.ui = SwaggerUIBundle({
        url: '/api-docs/openapi.json',
        dom_id: '#swagger-ui',
        deepLinking: true,
        presets: [
          SwaggerUIBundle.presets.apis,
          SwaggerUIBundle.SwaggerUIStandalonePreset
        ],
        layout: "BaseLayout"
      });
    };
  </script>
</body>
</html>"#
}

#[cfg(test)]
mod docs_reference_drift_tests {
    //! Drift test for the generated API pages (DOC-02).
    //!
    //! The generator owns the pages. This test runs it in check mode.
    //! It then checks each page against the served document in both
    //! directions, so no operation is missing and none is invented.
    //! It then checks the served document against the router in
    //! `lib.rs` in both directions over `/api/v1` and `/healthz`:
    //! each served operation names one `.route` literal and method,
    //! and each router route names one served operation. Only exact
    //! literal matches count, never substring matches.

    use std::path::PathBuf;

    use super::openapi_spec_json;

    /// Locates the workspace root from this crate directory.
    fn workspace_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
    }

    /// Runs the generator in check mode for one artefact.
    fn generator_check(artefact: &str) -> std::process::Output {
        std::process::Command::new("python3")
            .arg("tools/gen_reference_docs.py")
            .arg("--check")
            .arg(artefact)
            .current_dir(workspace_root())
            .output()
            .expect("python3 runs the generator")
    }

    /// Runs the generator against one served OpenAPI JSON file.
    fn generator_check_served(artefact: &str, served: &std::path::Path) -> std::process::Output {
        std::process::Command::new("python3")
            .arg("tools/gen_reference_docs.py")
            .arg("--check")
            .arg(artefact)
            .arg("--openapi-json")
            .arg(served)
            .current_dir(workspace_root())
            .output()
            .expect("python3 runs the generator")
    }

    /// Maps one Axum literal to OpenAPI path form.
    ///
    /// `/api/v1/rules/:id` becomes `/api/v1/rules/{id}`.
    fn openapi_form(literal: &str) -> String {
        literal
            .split('/')
            .map(|part| match part.strip_prefix(':') {
                Some(name) => format!("{{{name}}}"),
                None => part.to_string(),
            })
            .collect::<Vec<_>>()
            .join("/")
    }

    /// Checks one method name of a path item.
    fn is_method(name: &str) -> bool {
        matches!(name, "get" | "post" | "put" | "delete" | "patch" | "head")
    }

    /// Reads one committed page.
    fn read_page(name: &str) -> String {
        let path = workspace_root()
            .join("docs")
            .join("reference")
            .join("api")
            .join(name);
        std::fs::read_to_string(&path).expect("committed page exists")
    }

    #[test]
    fn generated_api_pages_match_served_document() {
        // The broker serves this document at /api-docs/openapi.json.
        // Write what the broker serves to a file. Run the generator on
        // that file. The pages match the served product, not a copy.
        let served_text = openapi_spec_json();
        let dir = std::env::temp_dir().join(format!("doc-api-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir exists");
        let served_file = dir.join("served-openapi.json");
        std::fs::write(&served_file, served_text).expect("served doc writes");
        let output = generator_check_served("api", &served_file);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            output.status.success(),
            "generator check on served document failed:\n{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let output = generator_check("api");
        assert!(
            output.status.success(),
            "generator check failed:\n{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let spec: serde_json::Value =
            serde_json::from_str(served_text).expect("served document parses");
        let inventory_openapi = std::fs::read_to_string(
            workspace_root()
                .join("docs")
                .join("_inventory")
                .join("openapi.json"),
        )
        .expect("docs/_inventory/openapi.json reads");
        assert_eq!(
            served_text, inventory_openapi,
            "served OpenAPI JSON must be byte-identical to docs/_inventory/openapi.json"
        );
        // The router registers each served path across `lib.rs` and `v1/*.rs`.
        let src_dir = workspace_root()
            .join("crates")
            .join("broker-api")
            .join("src");
        let mut routes: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        let lib_src = std::fs::read_to_string(src_dir.join("lib.rs")).expect("lib.rs reads");
        for scanned in crate::mcp::route_scan::scan_routes(&lib_src, "") {
            if scanned.path == "/healthz" || scanned.path.starts_with("/api/v1") {
                routes
                    .entry(scanned.path)
                    .or_default()
                    .push(scanned.method.to_ascii_lowercase());
            }
        }
        for rel in [
            "v1/mod.rs",
            "v1/access.rs",
            "v1/mqtt.rs",
            "v1/integration.rs",
            "v1/ops.rs",
        ] {
            let v1_src = std::fs::read_to_string(src_dir.join(rel)).expect("v1 router reads");
            for scanned in crate::mcp::route_scan::scan_routes(&v1_src, "/api/v1") {
                routes
                    .entry(scanned.path)
                    .or_default()
                    .push(scanned.method.to_ascii_lowercase());
            }
        }
        let paths = spec
            .get("paths")
            .and_then(|paths| paths.as_object())
            .expect("served document has paths");
        // Each served operation names one router route and method.
        for (path, item) in paths {
            let item = item.as_object().expect("path item is an object");
            for method in item.keys().filter(|name| is_method(name)) {
                let found = routes
                    .iter()
                    .find(|(literal, _)| &openapi_form(literal) == path);
                let found = found.unwrap_or_else(|| panic!("router registers served path {path}"));
                assert!(found.1.contains(method), "router serves {method} {path}");
            }
        }
        // Each `/api/v1` router route and `/healthz` names one served operation.
        // `/schemas` is a separate surface.
        for (literal, methods) in &routes {
            if literal != "/healthz" && !literal.starts_with("/api/v1") {
                continue;
            }
            let path = openapi_form(literal);
            let item = paths
                .get(&path)
                .unwrap_or_else(|| panic!("served document lists router route {literal}"));
            let item = item.as_object().expect("path item is an object");
            for method in methods {
                assert!(
                    item.contains_key(method),
                    "served document lists {method} {literal}"
                );
            }
        }
        let dir = workspace_root().join("docs").join("reference").join("api");
        let mut pages = String::new();
        let mut names: Vec<String> = Vec::new();
        for entry in std::fs::read_dir(&dir).expect("api dir exists") {
            let entry = entry.expect("dir entry reads");
            let name = entry.file_name().to_string_lossy().to_string();
            names.push(name.clone());
            pages.push_str(&std::fs::read_to_string(entry.path()).expect("page reads"));
            pages.push('\n');
        }
        assert!(
            names.contains(&"index.md".to_string()),
            "api index page exists"
        );
        // Each served operation owns one section in the pages.
        for (path, item) in paths {
            let methods = item.as_object().expect("path item is an object");
            for method in methods.keys().filter(|name| is_method(name)) {
                let header = format!("### `{method} {path}`").to_uppercase();
                assert!(
                    pages.to_uppercase().contains(&header),
                    "pages document {method} {path}"
                );
            }
        }
        // Each documented section names a served operation.
        for line in pages.lines() {
            let line = line.trim();
            if !line.starts_with("### `") || !line.ends_with('`') {
                continue;
            }
            let inner = line.trim_start_matches("### `").trim_end_matches('`');
            let mut parts = inner.splitn(2, ' ');
            let method = parts.next().unwrap_or("").to_lowercase();
            let path = parts.next().unwrap_or("");
            let item = paths.get(path).expect("documented path is served");
            assert!(
                item.as_object()
                    .is_some_and(|item| item.contains_key(&method)),
                "documented method is served: {line}"
            );
        }
        let _ = read_page("index.md");
    }
}
