//! CN-05: Redis connector Docker E2E against `redis:7-alpine`.

use std::collections::HashMap;

use redis::AsyncCommands;
use serde_json::json;

use crate::support::{
    action_diagnostics, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    wait_until, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "redis:7-alpine";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn05_redis_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_REDIS_PORT", 16379);
    let port_map = format!("{port}:6379");
    let _guard = DockerGuard::start_with_cmd(
        "indra-e2e-redis",
        IMAGE,
        &["-p", &port_map],
        &["redis-server", "--requirepass", "indrapass"],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let redis_url = format!("redis://:indrapass@{host}:{port}/0");
    let rclient = redis::Client::open(redis_url).expect("redis client");
    wait_until("redis ready", READY_TIMEOUT, || async {
        match rclient.get_multiplexed_async_connection().await {
            Ok(mut c) => redis::cmd("PING")
                .query_async::<_, String>(&mut c)
                .await
                .is_ok_and(|s| s == "PONG"),
            Err(_) => false,
        }
    })
    .await;
    let mut rconn = rclient
        .get_multiplexed_async_connection()
        .await
        .expect("redis conn");
    let _: () = redis::cmd("FLUSHDB")
        .query_async(&mut rconn)
        .await
        .expect("flushdb");

    let servers = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn05-redis-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "redis",
            "redis_type": "single",
            "servers": servers,
            "password": "indrapass",
            "database": 0,
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "redis",
            "redis_type": "single",
            "servers": servers,
            "password": "wrong-password",
            "database": 0,
        }),
    )
    .await;
    assert!(
        (400..600).contains(&st_bad),
        "expected error status for wrong password, got {st_bad}"
    );

    create_connector(
        &api,
        broker.api_port(),
        json!({
            "name": "cn05-redis-conn",
            "type": "redis",
            "redis_type": "single",
            "servers": servers,
            "password": "indrapass",
            "database": 0,
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn05-redis-act",
            "type": "redis",
            "connector": "cn05-redis-conn",
            "command_template": ["HSET", "cn05:${seq}", "clientid", "${clientid}", "temp", "${temp}", "note", "${note}"],
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn05-redis-rule",
        r#"SELECT clientid, payload.seq AS seq, payload.temp AS temp, payload.note AS note FROM "e2e/cn05/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn05");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn05-pub", &messages).await;

    let deadline = tokio::time::Instant::now() + DELIVERY_TIMEOUT;
    loop {
        let keys: Vec<String> = rconn.keys("cn05:*").await.unwrap_or_default();
        if keys.len() >= MESSAGE_COUNT {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            let diag = action_diagnostics(&api, broker.api_port(), &action_id).await;
            panic!(
                "timed out waiting for 20 redis hashes; keys={}; {diag}",
                keys.len()
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    let entry: HashMap<String, String> = rconn.hgetall("cn05:0").await.expect("hgetall cn05:0");
    assert_eq!(entry.get("clientid").map(String::as_str), Some("cn05-pub"));
    assert_eq!(entry.get("temp").map(String::as_str), Some("20.5"));
    assert!(
        entry.get("note").is_some_and(|n| n.contains("O'Reilly")),
        "expected apostrophe note in Redis hash: {entry:?}"
    );

    broker.stop();
}
