//! CN-03: PostgreSQL connector Docker E2E against `postgres:17-alpine`.

use serde_json::json;
use tokio_postgres::NoTls;

use crate::support::{
    create_action, create_connector, create_rule, mqtt_publish_qos1_batch, probe_connector,
    start_broker, target_host, target_port, telemetry_messages, wait_for_tcp, wait_until_action,
    DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "postgres:17-alpine";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn03_pgsql_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_PGSQL_PORT", 15432);
    let port_map = format!("{port}:5432");
    let _guard = DockerGuard::start(
        "indra-e2e-pgsql",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "POSTGRES_PASSWORD=indrapass",
            "-e",
            "POSTGRES_DB=telemetry",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let dsn = format!("host={host} port={port} user=postgres password=indrapass dbname=telemetry");
    let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
    let pg = loop {
        if let Ok((client, conn)) = tokio_postgres::connect(&dsn, NoTls).await {
            tokio::spawn(async move {
                let _ = conn.await;
            });
            break client;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for postgres ready"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    pg.batch_execute(
        "DROP TABLE IF EXISTS telemetry; \
         CREATE TABLE telemetry (clientid TEXT NOT NULL, temp DOUBLE PRECISION, note TEXT);",
    )
    .await
    .expect("create telemetry table");

    let server = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn03-pgsql-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "pgsql",
            "server": server,
            "database": "telemetry",
            "username": "postgres",
            "password": "indrapass",
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "pgsql",
            "server": server,
            "database": "telemetry",
            "username": "postgres",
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
            "name": "cn03-pgsql-conn",
            "type": "pgsql",
            "server": server,
            "database": "telemetry",
            "username": "postgres",
            "password": "indrapass",
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn03-pgsql-act",
            "type": "pgsql",
            "connector": "cn03-pgsql-conn",
            "sql": "INSERT INTO telemetry (clientid, temp, note) VALUES (${clientid}, ${temp}, ${note})",
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn03-pgsql-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn03/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn03");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn03-pub", &messages).await;

    wait_until_action(
        "20 postgres rows",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            match pg
                .query_one("SELECT COUNT(*)::bigint FROM telemetry", &[])
                .await
            {
                Ok(row) => {
                    let c = row.get::<_, i64>(0);
                    (c >= MESSAGE_COUNT as i64, format!("rows={c}"))
                }
                Err(e) => (false, format!("query_error={e}")),
            }
        },
    )
    .await;

    let rows = pg
        .query("SELECT clientid, temp, note FROM telemetry", &[])
        .await
        .expect("select rows");
    assert_eq!(rows.len(), MESSAGE_COUNT, "expected 20 rows in PostgreSQL");
    assert!(
        rows.iter().any(|r| {
            let cid: String = r.get(0);
            let temp: f64 = r.get(1);
            let note: String = r.get(2);
            cid == "cn03-pub"
                && (temp - 20.5).abs() < f64::EPSILON
                && note.contains("DROP TABLE telemetry")
        }),
        "expected parameterized SQL injection string stored verbatim with temp=20.5"
    );

    broker.stop();
}
