//! HTTP API regression tests for authorization cache reconcile after
//! committed auth changes (Behaviour 3, DF-37).
//!
//! Proves that POST /api/v1/config/reload, POST /api/v1/config/history/{id}/restore,
//! and POST /api/v1/data/import clear GET /api/v1/clients/{clientid}/authorization/cache
//! when authorization roots (authz_node_cache, authz_settings, authz_sources,
//! mqtt_users) change, and leave it intact when only unrelated roots change
//! or validation fails.

use super::*;
use base64::Engine as _;

async fn connect_and_populate_cache(
    server: &TestServer,
    token: &str,
    client_id: &str,
    topic: &str,
) -> (WsClient, usize) {
    let mut subscriber = WsClient::connect(server.port).await;
    subscriber
        .send_bin(&mqtt_connect(client_id, None, None))
        .await;
    let connack = subscriber.recv_msg().await.expect("connack");
    assert_eq!(mqtt_packet_type(&connack), 2);
    assert_eq!(connack[3], 0);

    subscriber.send_bin(&mqtt_subscribe(7, &[(topic, 0)])).await;
    let suback = subscriber.recv_msg().await.expect("suback");
    assert_eq!(mqtt_packet_type(&suback), 9);

    let len = authz_cache_len(server, token, client_id).await;
    assert!(len > 0, "cache must be populated before mutation");
    (subscriber, len)
}

async fn repopulate_cache(
    server: &TestServer,
    token: &str,
    subscriber: &mut WsClient,
    client_id: &str,
    packet_id: u16,
    topic: &str,
) -> usize {
    subscriber
        .send_bin(&mqtt_subscribe(packet_id, &[(topic, 0)]))
        .await;
    let suback = subscriber.recv_msg().await.expect("suback");
    assert_eq!(mqtt_packet_type(&suback), 9);
    let len = authz_cache_len(server, token, client_id).await;
    assert!(len > 0, "cache must be populated");
    len
}

async fn authz_cache_len(server: &TestServer, token: &str, client_id: &str) -> usize {
    let (status, body) = server
        .get_auth(
            &format!("/api/v1/clients/{client_id}/authorization/cache"),
            token,
        )
        .await;
    assert_eq!(status, 200);
    body.as_array().expect("cache is a bare list").len()
}

#[tokio::test]
async fn config_reload_clears_authz_cache_when_authz_roots_change() {
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (_subscriber, _before) =
        connect_and_populate_cache(&server, &token, "df37-cache-1", "df37/authz/1").await;

    let mut candidate = (*state.config.snapshot()).clone();
    candidate.authz_settings.no_match = if candidate.authz_settings.no_match == "allow" {
        "deny".to_string()
    } else {
        "allow".to_string()
    };

    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": candidate}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "config reload accepts changed authz settings");

    assert_eq!(
        authz_cache_len(&server, &token, "df37-cache-1").await,
        0,
        "cache must be cleared when authz_settings changes"
    );
}

#[tokio::test]
async fn config_reload_clears_cache_when_authz_node_cache_and_sources_change() {
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (mut subscriber, _before) =
        connect_and_populate_cache(&server, &token, "df37-cache-roots", "df37/authz/roots1").await;

    // Mutate authz_node_cache and reload.
    let mut candidate = (*state.config.snapshot()).clone();
    candidate.authz_node_cache.max_count = 40_000;
    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": candidate}),
            &token,
        )
        .await;
    assert_eq!(
        status, 200,
        "config reload accepts changed authz_node_cache"
    );
    assert_eq!(
        authz_cache_len(&server, &token, "df37-cache-roots").await,
        0,
        "cache must be cleared when authz_node_cache changes"
    );

    // Re-populate cache, mutate authz_sources, and reload.
    repopulate_cache(
        &server,
        &token,
        &mut subscriber,
        "df37-cache-roots",
        8,
        "df37/authz/roots2",
    )
    .await;
    let mut candidate = (*state.config.snapshot()).clone();
    assert!(
        !candidate.authz_sources.sources.is_empty(),
        "default authz_sources has at least one entry"
    );
    candidate.authz_sources.sources[0].enable = !candidate.authz_sources.sources[0].enable;
    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": candidate}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "config reload accepts changed authz_sources");
    assert_eq!(
        authz_cache_len(&server, &token, "df37-cache-roots").await,
        0,
        "cache must be cleared when authz_sources changes"
    );
}

#[tokio::test]
async fn config_reload_leaves_cache_intact_when_only_unrelated_roots_change() {
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (_subscriber, before) =
        connect_and_populate_cache(&server, &token, "df37-cache-2", "df37/authz/2").await;

    let mut candidate = (*state.config.snapshot()).clone();
    candidate.global_zone.max_awaiting_rel = 200;

    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": candidate}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "config reload accepts unrelated changes");

    assert_eq!(
        authz_cache_len(&server, &token, "df37-cache-2").await,
        before,
        "cache must remain intact when only unrelated roots change"
    );
}

#[tokio::test]
async fn config_reload_clears_cache_when_mqtt_users_change() {
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (_subscriber, _before) =
        connect_and_populate_cache(&server, &token, "df37-cache-3", "df37/authz/3").await;

    let mut candidate = (*state.config.snapshot()).clone();
    candidate.mqtt_users.users.push(broker_config::MqttUser {
        username: "df37-reload-user".to_string(),
        password_hash: "$2b$12$000000000000000000000u0000000000000000000000000000000".to_string(),
        max_connections: None,
        max_publish_rate: None,
        max_publish_burst: None,
    });

    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": candidate}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "config reload accepts changed mqtt_users");

    assert_eq!(
        authz_cache_len(&server, &token, "df37-cache-3").await,
        0,
        "cache must be cleared when mqtt_users change"
    );
}

#[tokio::test]
async fn failed_reload_leaves_cache_intact() {
    let (server, state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (_subscriber, before) =
        connect_and_populate_cache(&server, &token, "df37-cache-4", "df37/authz/4").await;

    let mut bad_candidate = (*state.config.snapshot()).clone();
    bad_candidate.rules.rules.push(broker_config::RuleEntry {
        id: "df37-bad-rule".to_string(),
        name: "df37-bad-rule".to_string(),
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
    assert_eq!(status, 500, "invalid reload fails backend apply");

    assert_eq!(
        authz_cache_len(&server, &token, "df37-cache-4").await,
        before,
        "cache must be preserved after failed reload"
    );
}

#[tokio::test]
async fn config_history_restore_clears_cache_when_authz_roots_change() {
    let dir = unique_data_dir("df37-history-restore-clear");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    // Record baseline version.
    let mut base = (*state.config.snapshot()).clone();
    base.authz_settings.no_match = "deny".to_string();
    let (status, body) = server
        .post_auth("/api/v1/config/reload", json!({"snapshot": base}), &token)
        .await;
    assert_eq!(status, 200);
    let base_version = body["version"].as_u64().expect("baseline version id");

    // Change authz_settings, authz_node_cache, and authz_sources in newer versions.
    let mut changed_settings = (*state.config.snapshot()).clone();
    changed_settings.authz_settings.no_match = "allow".to_string();
    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": changed_settings}),
            &token,
        )
        .await;
    assert_eq!(status, 200);

    let (mut subscriber, _) =
        connect_and_populate_cache(&server, &token, "df37-restore-1", "df37/restore/1").await;

    // Restore baseline (changes authz_settings): cache must clear.
    let (status, _) = server
        .post_auth(
            &format!("/api/v1/config/history/{base_version}/restore"),
            json!({"actor": "df37-test"}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "history restore succeeds for authz_settings");
    assert_eq!(
        authz_cache_len(&server, &token, "df37-restore-1").await,
        0,
        "cache must clear when history restore changes authz_settings"
    );

    // Change authz_node_cache, populate cache, then restore baseline.
    let mut changed_cache = (*state.config.snapshot()).clone();
    changed_cache.authz_node_cache.max_count = 35_000;
    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": changed_cache}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    repopulate_cache(
        &server,
        &token,
        &mut subscriber,
        "df37-restore-1",
        9,
        "df37/restore/2",
    )
    .await;

    let (status, _) = server
        .post_auth(
            &format!("/api/v1/config/history/{base_version}/restore"),
            json!({"actor": "df37-test"}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "history restore succeeds for authz_node_cache");
    assert_eq!(
        authz_cache_len(&server, &token, "df37-restore-1").await,
        0,
        "cache must clear when history restore changes authz_node_cache"
    );

    // Change authz_sources, populate cache, then restore baseline.
    let mut changed_sources = (*state.config.snapshot()).clone();
    changed_sources.authz_sources.sources[0].enable =
        !changed_sources.authz_sources.sources[0].enable;
    let (status, _) = server
        .post_auth(
            "/api/v1/config/reload",
            json!({"snapshot": changed_sources}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    repopulate_cache(
        &server,
        &token,
        &mut subscriber,
        "df37-restore-1",
        10,
        "df37/restore/3",
    )
    .await;

    let (status, _) = server
        .post_auth(
            &format!("/api/v1/config/history/{base_version}/restore"),
            json!({"actor": "df37-test"}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "history restore succeeds for authz_sources");
    assert_eq!(
        authz_cache_len(&server, &token, "df37-restore-1").await,
        0,
        "cache must clear when history restore changes authz_sources"
    );
}

#[tokio::test]
async fn config_history_restore_leaves_cache_intact_on_unrelated_and_failed_restore() {
    let dir = unique_data_dir("df37-history-restore-preserve");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    let mut v1 = (*state.config.snapshot()).clone();
    v1.global_zone.max_awaiting_rel = 111;
    let (status, body) = server
        .post_auth("/api/v1/config/reload", json!({"snapshot": v1}), &token)
        .await;
    assert_eq!(status, 200);
    let v1_id = body["version"].as_u64().expect("v1 id");

    let mut v2 = (*state.config.snapshot()).clone();
    v2.global_zone.max_awaiting_rel = 222;
    let (status, _) = server
        .post_auth("/api/v1/config/reload", json!({"snapshot": v2}), &token)
        .await;
    assert_eq!(status, 200);

    let (_subscriber, before) =
        connect_and_populate_cache(&server, &token, "df37-restore-2", "df37/restore/preserve")
            .await;

    // Restoring v1 changes only global_zone: cache stays intact.
    let (status, _) = server
        .post_auth(
            &format!("/api/v1/config/history/{v1_id}/restore"),
            json!({"actor": "df37-test"}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "unrelated history restore succeeds");
    assert_eq!(
        authz_cache_len(&server, &token, "df37-restore-2").await,
        before,
        "cache must remain intact on unrelated history restore"
    );

    // Restoring an unknown version fails with 404: cache stays intact.
    let (status, _) = server
        .post_auth(
            "/api/v1/config/history/999999/restore",
            json!({"actor": "df37-test"}),
            &token,
        )
        .await;
    assert_eq!(status, 404, "unknown history version returns 404");
    assert_eq!(
        authz_cache_len(&server, &token, "df37-restore-2").await,
        before,
        "cache must remain intact after failed history restore"
    );
}

#[tokio::test]
async fn backup_import_clears_cache_when_authz_roots_change() {
    let dir = unique_data_dir("df37-import-clear");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    let (mut subscriber, _) =
        connect_and_populate_cache(&server, &token, "df37-import-1", "df37/import/1").await;

    // 1. Backup import changing authz_settings clears cache.
    let settings_backup = build_test_backup_with_tables(
        "df37-settings",
        &["authz_settings"],
        &[],
        &[(
            "snapshot/authz_settings.json",
            json!({"no_match": "allow", "deny_action": "ignore"}),
        )],
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({
                "filename": "df37-settings.tar.gz",
                "content": base64::engine::general_purpose::STANDARD.encode(&settings_backup),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "df37-settings.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    assert_eq!(
        authz_cache_len(&server, &token, "df37-import-1").await,
        0,
        "cache must clear when backup import changes authz_settings"
    );

    // 2. Backup import changing authz_node_cache clears cache.
    repopulate_cache(
        &server,
        &token,
        &mut subscriber,
        "df37-import-1",
        11,
        "df37/import/2",
    )
    .await;
    let cache_backup = build_test_backup_with_tables(
        "df37-node-cache",
        &["authz_node_cache"],
        &[],
        &[(
            "snapshot/authz_node_cache.json",
            json!({"enable": true, "max_count": 30000}),
        )],
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({
                "filename": "df37-node-cache.tar.gz",
                "content": base64::engine::general_purpose::STANDARD.encode(&cache_backup),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "df37-node-cache.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    assert_eq!(
        authz_cache_len(&server, &token, "df37-import-1").await,
        0,
        "cache must clear when backup import changes authz_node_cache"
    );
}

#[tokio::test]
async fn backup_import_leaves_cache_intact_on_unrelated_and_failed_import() {
    let dir = unique_data_dir("df37-import-preserve");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;

    let (_subscriber, before) =
        connect_and_populate_cache(&server, &token, "df37-import-2", "df37/import/preserve").await;

    // Unrelated root import (global_zone only): cache stays intact.
    let unrelated_backup = build_test_backup_with_tables(
        "df37-unrelated",
        &["global_zone"],
        &[],
        &[(
            "snapshot/global_zone.json",
            json!({
                "max_inflight": 48,
                "max_mqueue_len": 150,
                "max_topic_alias": 12,
                "max_awaiting_rel": 33,
                "await_rel_timeout": "90s"
            }),
        )],
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({
                "filename": "df37-unrelated.tar.gz",
                "content": base64::engine::general_purpose::STANDARD.encode(&unrelated_backup),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "df37-unrelated.tar.gz"}),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    assert_eq!(
        authz_cache_len(&server, &token, "df37-import-2").await,
        before,
        "cache must remain intact when backup import changes only unrelated roots"
    );

    // Failed backup import (invalid authz_settings value): cache stays intact.
    let bad_backup = build_test_backup_with_tables(
        "df37-bad",
        &["authz_settings"],
        &[],
        &[(
            "snapshot/authz_settings.json",
            json!({"no_match": "invalid_value"}),
        )],
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/data/files",
            json!({
                "filename": "df37-bad.tar.gz",
                "content": base64::engine::general_purpose::STANDARD.encode(&bad_backup),
            }),
            &token,
        )
        .await;
    assert_eq!(status, 204);
    let (status, _) = server
        .post_auth(
            "/api/v1/data/import",
            json!({"filename": "df37-bad.tar.gz"}),
            &token,
        )
        .await;
    assert!(
        status >= 400,
        "invalid backup import must fail, got {status}"
    );
    assert_eq!(
        authz_cache_len(&server, &token, "df37-import-2").await,
        before,
        "cache must remain intact after failed backup import"
    );
}
