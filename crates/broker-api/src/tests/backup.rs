use super::*;

#[tokio::test]
async fn backup_import_round_trip_through_broker() {
    // W5-29 broker-through: create users and rules, export, change
    // them, import, and read them again. Every step goes through the
    // served management API on `ApiState` (the same state the kernel
    // shares in `crates/broker-node/src/main.rs`, `serve_api`).
    // Management-plane only: the import takes short management locks
    // and never the publish or deliver path.
    let dir = unique_data_dir("data-import-roundtrip");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    // One MQTT user, one rule, one ban and one ACL entry.
    let (status, _) = server
        .post_auth(
            "/api/v1/authentication",
            json!({"mechanism": "password_based", "backend": "built_in_database"}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    let (status, _) = server
        .post_auth(
            "/api/v1/authentication/password_based:built_in_database/users",
            json!({"user_id": "rt-user", "password": "RtPass123!"}),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    let (status, created) = server
            .post_auth(
                "/api/v1/rules",
                json!({"name": "rt-rule", "sql": "SELECT * FROM \"rt/#\"", "enable": true, "actions": []}),
                &token,
            )
            .await;
    assert_eq!(status, 201);
    let rule_id = created["id"].as_str().expect("rule id").to_string();
    let (status, _) = server
        .post_auth(
            "/api/v1/banned",
            json!({"as": "clientid", "who": "rt-banned", "reason": "round trip"}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    let (status, _) = server
        .post_auth(
            "/api/v1/authorization/sources/built_in_database/rules/all",
            json!({"rules": [{"topic": "rt/#", "permission": "allow", "action": "publish"}]}),
            &token,
        )
        .await;
    assert_eq!(status, 204);

    // Export the live state through the API.
    let (status, body) = server
        .post_auth("/api/v1/data/export", json!({}), &token)
        .await;
    assert_eq!(status, 200);
    let filename = body["filename"]
        .as_str()
        .expect("export names file")
        .to_string();

    // Change everything the file carries in full: drop the rule, the
    // ban and the ACL; recreate the user with other quotas.
    let (status, _) = server
        .delete_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth("/api/v1/banned/clientid/rt-banned", &token)
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth(
            "/api/v1/authorization/sources/built_in_database/rules/all",
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .delete_auth(
            "/api/v1/authentication/password_based:built_in_database/users/rt-user",
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                json!({"username": "rt-user", "password": "RtPass123!", "quotas": {"max_connections": 3}}),
                &token,
            )
            .await;
    assert_eq!(status, 201);
    let (status, _) = server
        .get_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 404);

    // Import the exported file through the API.
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": filename.as_str()}),
            &token,
        )
        .await;
    assert_eq!(status, 204);

    // The rule is back with its SQL; the ban is back; the ACL is back.
    let (status, fetched) = server
        .get_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(fetched["sql"], json!("SELECT * FROM \"rt/#\""));
    let (status, body) = server.get_auth("/api/v1/banned", &token).await;
    assert_eq!(status, 200);
    let bans = body["data"].as_array().expect("ban list reads");
    assert!(bans.iter().any(|entry| entry["who"] == json!("rt-banned")));
    let (status, body) = server
        .get_auth(
            "/api/v1/authorization/sources/built_in_database/rules/all",
            &token,
        )
        .await;
    assert_eq!(status, 200);
    let acls = body["rules"].as_array().expect("acl list reads");
    assert_eq!(acls.len(), 1);
    assert_eq!(acls[0]["topic"], json!("rt/#"));
    // The user is back with the exported quotas (the file carries no
    // password, so the live verifier stays).
    let (status, body) = server.get_auth("/api/v1/auth/users", &token).await;
    assert_eq!(status, 200);
    let users = body.as_array().expect("user list reads");
    let user = users
        .iter()
        .find(|entry| entry["username"] == json!("rt-user"))
        .expect("user restored");
    assert!(user["quotas"]["max_connections"].is_null());

    // The restore persists: a registry reload from the same data dir
    // still holds the rule, the user and the ACL.
    drop(server);
    drop(registry);
    let reloaded = ConfigRegistry::load(&dir).expect("reload data dir");
    let snapshot = reloaded.snapshot();
    assert!(snapshot.rules.rules.iter().any(|rule| rule.id == rule_id));
    assert!(snapshot
        .mqtt_users
        .users
        .iter()
        .any(|user| user.username == "rt-user"));
    assert_eq!(snapshot.mqtt_users.acls.len(), 1);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn backup_import_unknown_file_is_404() {
    // An unknown filename answers 404 with the documented shape.
    // Broker-through: the request goes through the served API.
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "missing-file.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 404);
    assert_eq!(body["code"], json!("NOT_FOUND"));
    assert!(body["message"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(body.as_object().expect("error shape").len(), 2);

    // A missing filename is a client error with the same shape.
    let (status, body) = server
        .post_auth("/api/v1/data/import", json!({}), &token)
        .await;
    assert_eq!(status, 400);
    assert_eq!(body["code"], json!("BAD_REQUEST"));
}

#[tokio::test]
async fn backup_import_corrupt_file_keeps_prior_state() {
    // A corrupt file is refused whole: 400 plus the state before the
    // import stays. Broker-through: upload and import go through the
    // served API; the rule read proves the state is intact.
    use base64::Engine as _;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, created) = server
        .post_auth(
            "/api/v1/rules",
            json!({"name": "keep-me", "sql": "SELECT * FROM \"keep/#\"", "actions": []}),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    let rule_id = created["id"].as_str().expect("rule id").to_string();
    let garbage = base64::engine::general_purpose::STANDARD.encode(b"not a gzip file");
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-corrupt.tar.gz", "content": garbage}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-corrupt.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(body["code"], json!("BAD_REQUEST"));
    assert!(body["message"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(body.as_object().expect("error shape").len(), 2);
    let (status, fetched) = server
        .get_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(fetched["sql"], json!("SELECT * FROM \"keep/#\""));
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-corrupt.tar.gz", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn backup_import_without_admin_is_refused() {
    // An import without any administrator is refused and changes
    // nothing. Broker-through: the file is built in the test, stored
    // through the served upload API and imported through the API.
    use base64::Engine as _;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, _) = server
        .post_auth(
            "/api/v1/users",
            json!({"username": "v-user", "password": "V-us3r-pass!", "role": "viewer"}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    // One admin-less file: only the viewer, no administrator.
    let file = build_test_backup(
        "noadmin-0",
        &["admin_users"],
        &[(
            "snapshot/admin_users.json",
            json!({"users": [{"username": "v-user", "role": "viewer", "description": "", "must_change_password": false}]}),
        )],
    );
    let content = base64::engine::general_purpose::STANDARD.encode(&file);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-noadmin.tar.gz", "content": content}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-noadmin.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(body["code"], json!("VALIDATION_FAILED"));
    assert!(body["message"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(body.as_object().expect("error shape").len(), 2);
    // Both users are still there, including the administrator.
    let (status, body) = server.get_auth("/api/v1/users", &token).await;
    assert_eq!(status, 200);
    let users = body.as_array().expect("user list reads");
    assert!(users
        .iter()
        .any(|entry| entry["username"] == json!("admin")));
    assert!(users
        .iter()
        .any(|entry| entry["username"] == json!("v-user")));
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-noadmin.tar.gz", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn backup_import_rights_change_needs_full_administrator() {
    // SR-01 item 2: a system-scoped administrator cannot raise its
    // own rights through an import. The same archive applies for a
    // full administrator. Broker-through: user create, login, upload
    // and import all use the served API.
    use base64::Engine as _;
    let dir = unique_data_dir("sr01-import-rights");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(registry).await;
    let admin = server.login_as_admin().await;
    let (status, body) = server
        .post_auth(
            "/api/v1/users",
            json!({"username": "sr01-scoped", "password": "Scoped-pass-1a",
                       "role": "administrator", "scopes": ["system"]}),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "scoped user create: {body}");
    let (status, body) = server
        .post(
            "/api/v1/login",
            json!({"username": "sr01-scoped", "password": "Scoped-pass-1a"}),
        )
        .await;
    assert_eq!(status, 200, "scoped login: {body}");
    let scoped = body["token"].as_str().expect("scoped token").to_string();

    let file = build_test_backup(
        "sr01-rights-0",
        &["admin_users"],
        &[(
            "snapshot/admin_users.json",
            json!({"users": [
                {"username": "admin", "role": "administrator", "description": "",
                 "must_change_password": false, "scopes": null, "scopes_set": false},
                {"username": "sr01-scoped", "role": "administrator", "description": "",
                 "must_change_password": false, "scopes": null, "scopes_set": false},
            ]}),
        )],
    );
    let content = base64::engine::general_purpose::STANDARD.encode(&file);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-sr01-rights.tar.gz", "content": content}),
            &admin,
        )
        .await;
    assert_eq!(status, 204);

    // The scoped administrator may not widen its own row.
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-sr01-rights.tar.gz"}),
            &scoped,
        )
        .await;
    assert_eq!(status, 403, "scoped import must be refused: {body}");
    assert_eq!(body["code"], json!("FORBIDDEN"));
    assert_eq!(body.as_object().expect("error shape").len(), 2);
    let (status, users) = server.get_auth("/api/v1/users", &admin).await;
    assert_eq!(status, 200);
    let row = users
        .as_array()
        .expect("user list")
        .iter()
        .find(|entry| entry["username"] == json!("sr01-scoped"))
        .expect("scoped user stays");
    assert_eq!(row["scopes"], json!(["system"]), "the old scopes stay");

    // A full administrator applies the same archive.
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-sr01-rights.tar.gz"}),
            &admin,
        )
        .await;
    assert_eq!(status, 204, "full administrator import: {body}");
    let (status, users) = server.get_auth("/api/v1/users", &admin).await;
    assert_eq!(status, 200);
    let row = users
        .as_array()
        .expect("user list")
        .iter()
        .find(|entry| entry["username"] == json!("sr01-scoped"))
        .expect("scoped user stays");
    assert_eq!(
        row["scopes"],
        json!("unset"),
        "the full administrator import applies the new default"
    );
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-sr01-rights.tar.gz", &admin)
        .await;
    assert_eq!(status, 204);
    drop(server);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn backup_export_and_old_import_keep_dashboard_scopes() {
    // SR-01 item 3: the export writes the explicit scopes and the
    // flag, so a round trip keeps a restricted administrator
    // restricted. An archive from an older release carries no scope
    // field and keeps the stored scopes. Broker-through: every step
    // uses the served API or the export file it wrote.
    let dir = unique_data_dir("sr01-export-scopes");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(registry).await;
    let admin = server.login_as_admin().await;
    let (status, body) = server
        .post_auth(
            "/api/v1/users",
            json!({"username": "sr01-restricted", "password": "Restricted-pass-1a",
                       "role": "administrator", "scopes": ["system"]}),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "restricted user create: {body}");

    let (status, body) = server
        .post_auth("/api/v1/data/export", json!({}), &admin)
        .await;
    assert_eq!(status, 200);
    let filename = body["filename"].as_str().expect("export names file");
    let path = dir.join("backup").join(filename);
    let parts = read_backup_file(&path);
    let admin_part = parts
        .iter()
        .find(|(name, _)| name.ends_with("/snapshot/admin_users.json"))
        .expect("admin users part ships");
    let exported: Value = serde_json::from_str(&admin_part.1).expect("admin part is JSON");
    let row = exported["users"]
        .as_array()
        .expect("users array")
        .iter()
        .find(|entry| entry["username"] == json!("sr01-restricted"))
        .expect("restricted user ships");
    assert_eq!(row["scopes"], json!(["system"]), "the export keeps scopes");
    assert_eq!(row["scopes_set"], json!(true), "the export names the list");

    // Import the unchanged archive: the restriction stays.
    let (status, body) = server
        .post_auth("/api/v1/data/import", json!({"filename": filename}), &admin)
        .await;
    assert_eq!(status, 204, "round-trip import: {body}");
    let (status, users) = server.get_auth("/api/v1/users", &admin).await;
    assert_eq!(status, 200);
    let row = users
        .as_array()
        .expect("user list")
        .iter()
        .find(|entry| entry["username"] == json!("sr01-restricted"))
        .expect("restricted user stays");
    assert_eq!(
        row["scopes"],
        json!(["system"]),
        "the round trip keeps the restriction"
    );

    // An archive with no scope field keeps the stored scopes.
    let old = build_test_backup(
        "sr01-old-scopes-0",
        &["admin_users"],
        &[(
            "snapshot/admin_users.json",
            json!({"users": [
                {"username": "admin", "role": "administrator", "description": "",
                 "must_change_password": false},
                {"username": "sr01-restricted", "role": "administrator", "description": "",
                 "must_change_password": false},
            ]}),
        )],
    );
    use base64::Engine as _;
    let content = base64::engine::general_purpose::STANDARD.encode(&old);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-sr01-old.tar.gz", "content": content}),
            &admin,
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-sr01-old.tar.gz"}),
            &admin,
        )
        .await;
    assert_eq!(status, 204, "old archive import: {body}");
    let (status, users) = server.get_auth("/api/v1/users", &admin).await;
    assert_eq!(status, 200);
    let row = users
        .as_array()
        .expect("user list")
        .iter()
        .find(|entry| entry["username"] == json!("sr01-restricted"))
        .expect("restricted user stays");
    assert_eq!(
        row["scopes"],
        json!(["system"]),
        "an old archive never widens stored scopes"
    );
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-sr01-old.tar.gz", &admin)
        .await;
    assert_eq!(status, 204);
    drop(server);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn backup_import_unknown_root_is_refused_through_broker() {
    // An unknown root is refused whole through the API.
    // Broker-through: upload and import go through the served API.
    // The prior rule stays, so validation precedes any apply.
    use base64::Engine as _;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, created) = server
            .post_auth(
                "/api/v1/rules",
                json!({"name": "keep-unknown", "sql": "SELECT * FROM \"keep/unknown/#\"", "actions": []}),
                &token,
            )
            .await;
    assert_eq!(status, 201);
    let rule_id = created["id"].as_str().expect("rule id").to_string();
    let file = build_test_backup(
        "unknown-root-0",
        &["no-such-root"],
        &[("snapshot/no-such-root.json", json!({}))],
    );
    let content = base64::engine::general_purpose::STANDARD.encode(&file);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-unknown-root.tar.gz", "content": content}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-unknown-root.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert!(body["message"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(body.as_object().expect("error shape").len(), 2);
    let (status, fetched) = server
        .get_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(fetched["sql"], json!("SELECT * FROM \"keep/unknown/#\""));
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-unknown-root.tar.gz", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn backup_import_missing_part_is_refused_through_broker() {
    // A listed part without bytes is refused whole through the API.
    // Broker-through: upload and import go through the served API.
    // The prior rule stays, so validation precedes any apply.
    use base64::Engine as _;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, created) = server
            .post_auth(
                "/api/v1/rules",
                json!({"name": "keep-missing", "sql": "SELECT * FROM \"keep/missing/#\"", "actions": []}),
                &token,
            )
            .await;
    assert_eq!(status, 201);
    let rule_id = created["id"].as_str().expect("rule id").to_string();
    let file = build_test_backup("missing-part-0", &["rules"], &[]);
    let content = base64::engine::general_purpose::STANDARD.encode(&file);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-missing-part.tar.gz", "content": content}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-missing-part.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert!(body["message"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(body.as_object().expect("error shape").len(), 2);
    let (status, fetched) = server
        .get_auth(&format!("/api/v1/rules/{rule_id}"), &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(fetched["sql"], json!("SELECT * FROM \"keep/missing/#\""));
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-missing-part.tar.gz", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn backup_import_not_ready_is_refused() {
    // The import refuses while the node is not ready.
    // The handler is the production entry for the route.
    // A ready node passes the gate and reads the backup dir.
    let engine = std::sync::Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    state.readiness.mark_not_ready();
    assert!(!state.readiness.is_ready());
    let body = bytes::Bytes::from(
        serde_json::to_vec(&json!({"filename": "any.tar.gz"})).expect("body is JSON"),
    );
    let response =
        crate::v5::backup::import_data(axum::extract::State(state.clone()), None, body).await;
    assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    let raw = axum::body::to_bytes(response.into_body(), 16 * 1024)
        .await
        .expect("error body reads");
    let parsed: Value = serde_json::from_slice(&raw).expect("error body is JSON");
    assert_eq!(parsed["code"], json!("STORE_NOT_READY"));
    assert!(parsed["message"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(parsed.as_object().expect("error shape").len(), 2);
    state.readiness.mark_ready();
    assert!(state.readiness.is_ready());
    let body = bytes::Bytes::from(
        serde_json::to_vec(&json!({"filename": "missing-file.tar.gz"})).expect("body is JSON"),
    );
    let response = crate::v5::backup::import_data(axum::extract::State(state), None, body).await;
    assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
    let raw = axum::body::to_bytes(response.into_body(), 16 * 1024)
        .await
        .expect("error body reads");
    let parsed: Value = serde_json::from_slice(&raw).expect("error body is JSON");
    assert_eq!(parsed["code"], json!("NOT_FOUND"));
}

#[tokio::test]
async fn backup_import_retained_round_trip_through_broker() {
    // A retained table restores through the API and replaces live rows.
    // Broker-through: publish, upload and import go through the API.
    // The retained read proves the restore; the old row is gone.
    use base64::Engine as _;
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, _) = server
        .post_auth(
            "/api/v1/publish",
            json!({"topic": "rt-import-old", "payload": "old", "qos": 0, "retain": true}),
            &token,
        )
        .await;
    assert_eq!(status, 202);
    let payload_new = base64::engine::general_purpose::STANDARD.encode(b"new-retained");
    let file = build_test_backup_with_tables(
        "retained-rt-0",
        &[],
        &["retained"],
        &[(
            "tables/retained.json",
            json!([{"topic": "rt-import-new", "qos": 1, "payload": payload_new}]),
        )],
    );
    let content = base64::engine::general_purpose::STANDARD.encode(&file);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({"filename": "conf-retained-rt.tar.gz", "content": content}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "conf-retained-rt.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, fetched) = server
        .get_auth("/api/v1/mqtt/retainer/message/rt-import-new", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(fetched["topic"], json!("rt-import-new"));
    assert_eq!(fetched["qos"], json!(1));
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(fetched["payload"].as_str().expect("payload is string"))
        .expect("payload is base64");
    assert_eq!(decoded, b"new-retained");
    let (status, _) = server
        .get_auth("/api/v1/mqtt/retainer/message/rt-import-old", &token)
        .await;
    assert_eq!(status, 404);
    let (status, _) = server
        .delete_auth("/api/v1/data/files/conf-retained-rt.tar.gz", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn reload_and_restore_reconcile_all_roots_and_global_zone_live() {
    let dir = unique_data_dir("df17-reload-restore");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    let baseline = (*state.config.snapshot()).clone();
    let (status, base_body) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({
                "snapshot": baseline,
                "actor": "df17-test",
                "summary": "baseline after admin password change",
            }),
            &token,
        )
        .await;
    assert_eq!(status, 200, "baseline reload must succeed: {base_body}");
    let baseline_version = base_body["version"]
        .as_u64()
        .expect("baseline reload returns version");

    let mut candidate = (*state.config.snapshot()).clone();
    candidate
        .namespaces
        .namespaces
        .push(broker_config::NamespaceEntry {
            name: "ns-reload".to_string(),
            created_at: 1_700_000_000,
            config_json: r#"{"limits":{"tenant":{"max_retained":2}}}"#.to_string(),
        });
    candidate.authz_settings.no_match = "allow".to_string();
    candidate.authz_settings.deny_action = "disconnect".to_string();
    candidate.actions.actions.push(broker_config::ActionEntry {
        id: "act-reload".to_string(),
        action_type: "console".to_string(),
        enable: true,
        tenant: "default".to_string(),
        config: "{}".to_string(),
    });
    candidate.rule_engine.ssrf.enable = false;
    candidate.rule_engine.ssrf.allow_cidrs = vec!["10.0.0.0/8".to_string()];
    candidate.global_zone.max_inflight = 64;
    candidate.global_zone.max_mqueue_len = Some(250);
    candidate.global_zone.max_topic_alias = 16;
    candidate.global_zone.max_awaiting_rel = 42;
    candidate.global_zone.await_rel_timeout = 120;

    let (status, body) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({
                "snapshot": candidate,
                "actor": "df17-test",
                "summary": "reconcile all roots",
            }),
            &token,
        )
        .await;
    assert_eq!(status, 200, "reload must succeed: {body}");
    let version_id = body["version"].as_u64().expect("reload returns version");
    assert!(version_id >= 1);

    // Verify all reconciled roots take effect live without restart.
    let (status, ns_cfg) = server
        .get_auth("/api/v1/mt/ns/ns-reload/config", &token)
        .await;
    assert_eq!(status, 200, "reloaded namespace visible live: {ns_cfg}");
    assert_eq!(ns_cfg["limits"]["tenant"]["max_retained"], 2);

    let (status, authz) = server
        .get_auth("/api/v1/authorization/settings", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(authz["no_match"], "allow");
    assert_eq!(authz["deny_action"], "disconnect");

    let (status, action) = server.get_auth("/api/v1/actions/act-reload", &token).await;
    assert_eq!(status, 200, "reloaded action visible live: {action}");
    assert_eq!(action["enable"], true);

    let (status, re_cfg) = server.get_auth("/api/v1/rule_engine", &token).await;
    assert_eq!(status, 200);
    assert_eq!(re_cfg["ssrf"]["enable"], false);
    assert_eq!(re_cfg["ssrf"]["allow_cidrs"], json!(["10.0.0.0/8"]));

    let (status, gz) = server.get_auth("/api/v1/configs/global_zone", &token).await;
    assert_eq!(status, 200);
    assert_eq!(gz["mqtt"]["max_inflight"], 64);
    assert_eq!(gz["mqtt"]["max_mqueue_len"], 250);
    assert_eq!(gz["mqtt"]["max_topic_alias"], 16);
    assert_eq!(gz["mqtt"]["max_awaiting_rel"], 42);
    assert_eq!(gz["mqtt"]["await_rel_timeout"], "120s");

    // Restore baseline version and verify every root and global_zone field rolls back live.
    let (status, body) = server
        .post_auth(
            &format!("/api/v1/config/history/{baseline_version}/restore"),
            json!({"actor": "df17-test"}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "restore baseline version must succeed: {body}");

    // History restore preserves live namespaces while rolling back operator roots.
    let (status, ns_cfg) = server
        .get_auth("/api/v1/mt/ns/ns-reload/config", &token)
        .await;
    assert_eq!(
        status, 200,
        "history restore preserves live namespace: {ns_cfg}"
    );

    let (status, authz) = server
        .get_auth("/api/v1/authorization/settings", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(authz["no_match"], "deny");
    assert_eq!(authz["deny_action"], "ignore");

    let (status, _) = server.get_auth("/api/v1/actions/act-reload", &token).await;
    assert_eq!(status, 404, "restored snapshot drops reloaded action");

    let (status, re_cfg) = server.get_auth("/api/v1/rule_engine", &token).await;
    assert_eq!(status, 200);
    assert_eq!(re_cfg["ssrf"]["enable"], true);

    let (status, gz) = server.get_auth("/api/v1/configs/global_zone", &token).await;
    assert_eq!(status, 200);
    assert_eq!(gz["mqtt"]["max_awaiting_rel"], 100);
    assert_eq!(gz["mqtt"]["await_rel_timeout"], "300s");
}

#[tokio::test]
async fn reload_and_backup_import_roll_back_on_error() {
    use base64::Engine as _;

    let dir = unique_data_dir("df17-rollback");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    // 1. Reload failure mid-apply: mqtt_users has a new user, but rules
    // has a filter that passes registry validation and fails live engine
    // apply after mqtt_users applied -> mqtt_users and config must roll back.
    let mut bad_candidate = (*state.config.snapshot()).clone();
    bad_candidate
        .mqtt_users
        .users
        .push(broker_config::MqttUser {
            username: "rollback-user".to_string(),
            password_hash: "$2b$12$000000000000000000000u0000000000000000000000000000000"
                .to_string(),
            max_connections: None,
            max_publish_rate: None,
            max_publish_burst: None,
        });
    bad_candidate.rules.rules.push(broker_config::RuleEntry {
        id: "bad-filter-rule".to_string(),
        name: "bad-filter-rule".to_string(),
        topic_filter: "t/#/bogus".to_string(),
        sql_query: Some(r#"SELECT * FROM "t/#/bogus""#.to_string()),
        actions: vec![broker_config::RuleActionEntry::Log],
        enabled: true,
        description: String::new(),
        tenant: "default".to_string(),
        ..Default::default()
    });

    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": bad_candidate}),
            &token,
        )
        .await;
    assert_eq!(status, 500, "invalid live rule filter fails backend apply");
    assert!(
        !state
            .config
            .snapshot()
            .mqtt_users
            .users
            .iter()
            .any(|u| u.username == "rollback-user"),
        "failed reload leaves config snapshot unchanged"
    );
    let (status, users) = server.get_auth("/api/v1/auth/users", &token).await;
    assert_eq!(status, 200);
    assert!(
        !users
            .as_array()
            .expect("user list reads")
            .iter()
            .any(|entry| entry["username"] == json!("rollback-user")),
        "rolled-back mqtt_users is not live"
    );

    // 2. Backup import: banned, authz_settings, rule_engine.ssrf,
    // namespaces, actions, and global_zone apply live, and a later invalid
    // import rolls back completely.
    let good_backup = build_test_backup_with_tables(
        "df17-good-0",
        &[
            "authz_settings",
            "rule_engine",
            "namespaces",
            "actions",
            "global_zone",
        ],
        &["banned"],
        &[
            (
                "snapshot/authz_settings.json",
                json!({"no_match": "allow", "deny_action": "disconnect"}),
            ),
            (
                "snapshot/rule_engine.json",
                json!({"ssrf": {"enable": true, "allow_cidrs": ["10.0.0.0/8"]}}),
            ),
            (
                "snapshot/namespaces.json",
                json!({"namespaces": [{"name": "ns-import", "created_at": 1700000000, "config_json": r#"{"limits":{"tenant":{"max_retained":3}}}"#}]}),
            ),
            (
                "snapshot/actions.json",
                json!({"actions": [{"id": "act-import", "action_type": "console", "enable": true, "tenant": "default", "config": "{}"}]}),
            ),
            (
                "snapshot/global_zone.json",
                json!({
                    "max_inflight": 48,
                    "max_mqueue_len": 150,
                    "max_topic_alias": 12,
                    "max_awaiting_rel": 33,
                    "await_rel_timeout": "90s"
                }),
            ),
            (
                "tables/banned.json",
                json!([{"as": "clientid", "who": "ban-live", "by": "api", "reason": "df17", "at": "2026-01-01T00:00:00Z", "until": "infinity"}]),
            ),
        ],
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({
                "filename": "df17-good.tar.gz",
                "content": base64::engine::general_purpose::STANDARD.encode(&good_backup),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "df17-good.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 204);

    let (status, bans) = server.get_auth("/api/v1/banned", &token).await;
    assert_eq!(status, 200);
    assert_eq!(bans["data"].as_array().map(Vec::len), Some(1));
    assert_eq!(bans["data"][0]["who"], "ban-live");
    let (status, re_cfg) = server.get_auth("/api/v1/rule_engine", &token).await;
    assert_eq!(status, 200);
    assert_eq!(re_cfg["ssrf"]["enable"], true);
    let (status, ns_cfg) = server
        .get_auth("/api/v1/mt/ns/ns-import/config", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(ns_cfg["limits"]["tenant"]["max_retained"], 3);
    let (status, action) = server.get_auth("/api/v1/actions/act-import", &token).await;
    assert_eq!(status, 200);
    assert_eq!(action["enable"], true);
    let (status, gz) = server.get_auth("/api/v1/configs/global_zone", &token).await;
    assert_eq!(status, 200);
    assert_eq!(gz["mqtt"]["max_inflight"], 48);
    assert_eq!(gz["mqtt"]["max_mqueue_len"], 150);
    assert_eq!(gz["mqtt"]["max_topic_alias"], 12);
    assert_eq!(gz["mqtt"]["max_awaiting_rel"], 33);
    assert_eq!(gz["mqtt"]["await_rel_timeout"], "90s");

    let bad_backup = build_test_backup_with_tables(
        "df17-bad-0",
        &["authz_settings", "namespaces", "actions", "global_zone"],
        &["banned"],
        &[
            (
                "snapshot/authz_settings.json",
                json!({"no_match": "invalid_value"}),
            ),
            (
                "snapshot/namespaces.json",
                json!({"namespaces": [{"name": "ns-bad", "created_at": 1700000001, "config_json": "{}"}]}),
            ),
            (
                "snapshot/actions.json",
                json!({"actions": [{"id": "act-bad", "action_type": "console", "enable": true, "tenant": "default", "config": "{}"}]}),
            ),
            (
                "snapshot/global_zone.json",
                json!({
                    "max_inflight": 99,
                    "max_mqueue_len": 500,
                    "max_topic_alias": 8,
                    "max_awaiting_rel": 77,
                    "await_rel_timeout": "200s"
                }),
            ),
            (
                "tables/banned.json",
                json!([{"as": "clientid", "who": "ban-never", "by": "api", "reason": "bad", "at": "2026-01-01T00:00:00Z", "until": "infinity"}]),
            ),
        ],
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({
                "filename": "df17-bad.tar.gz",
                "content": base64::engine::general_purpose::STANDARD.encode(&bad_backup),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "df17-bad.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 400);

    let (status, bans) = server.get_auth("/api/v1/banned", &token).await;
    assert_eq!(status, 200);
    assert_eq!(bans["data"][0]["who"], "ban-live");
    let (status, authz) = server
        .get_auth("/api/v1/authorization/settings", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(authz["no_match"], "allow");
    let (status, _) = server
        .get_auth("/api/v1/mt/ns/ns-import/config", &token)
        .await;
    assert_eq!(status, 200);
    let (status, _) = server.get_auth("/api/v1/mt/ns/ns-bad/config", &token).await;
    assert_eq!(status, 404);
    let (status, _) = server.get_auth("/api/v1/actions/act-import", &token).await;
    assert_eq!(status, 200);
    let (status, _) = server.get_auth("/api/v1/actions/act-bad", &token).await;
    assert_eq!(status, 404);
    let (status, gz) = server.get_auth("/api/v1/configs/global_zone", &token).await;
    assert_eq!(status, 200);
    assert_eq!(gz["mqtt"]["max_inflight"], 48);
    assert_eq!(gz["mqtt"]["max_awaiting_rel"], 33);
    assert_eq!(gz["mqtt"]["await_rel_timeout"], "90s");
}
