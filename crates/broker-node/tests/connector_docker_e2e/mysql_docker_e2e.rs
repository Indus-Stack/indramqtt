//! CN-04: MySQL connector Docker E2E against `mysql:8.4`.

use mysql_async::prelude::Queryable;
use serde_json::json;

use crate::support::{
    action_diagnostics, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    wait_until, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "mysql:8.4";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn04_mysql_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_MYSQL_PORT", 13306);
    let port_map = format!("{port}:3306");
    let _guard = DockerGuard::start(
        "indra-e2e-mysql",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "MYSQL_ROOT_PASSWORD=indrapass",
            "-e",
            "MYSQL_DATABASE=telemetry",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let url = format!("mysql://root:indrapass@{host}:{port}/telemetry");
    let pool = mysql_async::Pool::new(url.as_str());
    wait_until("mysql ready", READY_TIMEOUT, || async {
        match pool.get_conn().await {
            Ok(mut conn) => conn.query_drop("SELECT 1").await.is_ok(),
            Err(_) => false,
        }
    })
    .await;

    let mut conn = pool.get_conn().await.expect("mysql conn");
    conn.query_drop("DROP TABLE IF EXISTS telemetry")
        .await
        .expect("drop table");
    conn.query_drop(
        "CREATE TABLE telemetry (clientid VARCHAR(128) NOT NULL, temp DOUBLE, note TEXT)",
    )
    .await
    .expect("create table");

    let server = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn04-mysql-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "mysql",
            "server": server,
            "database": "telemetry",
            "username": "root",
            "password": "indrapass",
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "mysql",
            "server": server,
            "database": "telemetry",
            "username": "root",
            "password": "wrong-password",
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
            "name": "cn04-mysql-conn",
            "type": "mysql",
            "server": server,
            "database": "telemetry",
            "username": "root",
            "password": "indrapass",
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn04-mysql-act",
            "type": "mysql",
            "connector": "cn04-mysql-conn",
            "sql": "INSERT INTO telemetry (clientid, temp, note) VALUES (${clientid}, ${temp}, ${note})",
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn04-mysql-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn04/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn04");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn04-pub", &messages).await;

    let deadline = tokio::time::Instant::now() + DELIVERY_TIMEOUT;
    loop {
        let count: Option<u64> = conn
            .query_first("SELECT COUNT(*) FROM telemetry")
            .await
            .unwrap_or(None);
        if count.is_some_and(|c| c >= MESSAGE_COUNT as u64) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            let diag = action_diagnostics(&api, broker.api_port(), &action_id).await;
            panic!("timed out waiting for 20 mysql rows; rows={count:?}; {diag}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }

    let rows: Vec<(String, f64, String)> = conn
        .query("SELECT clientid, temp, note FROM telemetry")
        .await
        .expect("select rows");
    assert_eq!(rows.len(), MESSAGE_COUNT, "expected 20 rows in MySQL");
    assert!(
        rows.iter().any(|(cid, temp, note)| cid == "cn04-pub"
            && (*temp - 20.5).abs() < f64::EPSILON
            && note.contains("DROP TABLE telemetry")),
        "expected parameterized SQL injection string stored verbatim with temp=20.5"
    );

    drop(conn);
    let _ = pool.disconnect().await;
    broker.stop();
}
