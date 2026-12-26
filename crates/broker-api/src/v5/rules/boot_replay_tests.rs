use super::*;

#[test]
fn boot_replay_registers_enabled_unreachable_connector_as_disconnected() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "indra-boot-replay-{}-{}",
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).expect("create temp registry dir");

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let closed_port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let registry =
        Arc::new(broker_config::ConfigRegistry::load(&dir).expect("load fresh config registry"));
    let mut next = registry.snapshot().as_ref().clone();
    next.connectors
        .connectors
        .push(broker_config::ConnectorEntry {
            id: "pg-offline-boot".to_string(),
            connector_type: "pgsql".to_string(),
            enable: true,
            tenant: "default".to_string(),
            config: serde_json::json!({
                "type": "pgsql",
                "server": format!("127.0.0.1:{closed_port}"),
                "database": "postgres",
                "username": "postgres",
            })
            .to_string(),
        });
    registry
        .commit_whole(next, "test", "persist unreachable pgsql connector")
        .expect("commit unreachable connector snapshot");

    let engine = broker_rules::RuleEngine::new(16, broker_rules::BackpressurePolicy::DropOldest);
    let store = ConnectorStore::new();
    store.seed_from_registry(&registry, &engine);

    let stored = store
        .get("pg-offline-boot")
        .expect("persisted connector must be loaded into store");
    assert_eq!(
        stored.get("status").and_then(|v| v.as_str()),
        Some("disconnected"),
        "unreachable connector must remain marked disconnected"
    );
    assert_eq!(store.tenant_of("pg-offline-boot"), "default");
    assert!(
        engine.connectors().get("pg-offline-boot").is_some(),
        "enabled unreachable connector must be registered as a live sink"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
