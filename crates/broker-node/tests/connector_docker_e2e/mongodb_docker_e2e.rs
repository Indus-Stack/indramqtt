//! CN-06: MongoDB connector Docker E2E against `mongo:7`.

use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use serde_json::json;

use crate::support::{
    create_action, create_connector, create_rule, mqtt_publish_qos1_batch, probe_connector,
    start_broker, target_host, target_port, telemetry_messages, wait_for_tcp, wait_until,
    wait_until_action, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "mongo:7";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn06_mongodb_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_MONGODB_PORT", 27017);
    let port_map = format!("{port}:27017");
    let _guard = DockerGuard::start(
        "indra-e2e-mongodb",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "MONGO_INITDB_ROOT_USERNAME=admin",
            "-e",
            "MONGO_INITDB_ROOT_PASSWORD=indrapass",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let uri = format!("mongodb://admin:indrapass@{host}:{port}/?authSource=admin");
    let mclient = mongodb::Client::with_uri_str(&uri)
        .await
        .expect("mongodb client");
    wait_until("mongodb ping", READY_TIMEOUT, || async {
        mclient
            .database("admin")
            .run_command(doc! { "ping": 1 })
            .await
            .is_ok()
    })
    .await;

    let coll = mclient.database("telemetry").collection::<Document>("mqtt");
    let _ = coll.drop().await;

    let server = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn06-mongodb-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "mongodb",
            "mongo_type": "single",
            "server": server,
            "database": "telemetry",
            "username": "admin",
            "password": "indrapass",
            "auth_source": "admin",
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "mongodb",
            "mongo_type": "single",
            "server": server,
            "database": "telemetry",
            "username": "admin",
            "password": "wrong-password",
            "auth_source": "admin",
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
            "name": "cn06-mongodb-conn",
            "type": "mongodb",
            "mongo_type": "single",
            "server": server,
            "database": "telemetry",
            "username": "admin",
            "password": "indrapass",
            "auth_source": "admin",
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn06-mongodb-act",
            "type": "mongodb",
            "connector": "cn06-mongodb-conn",
            "collection": "mqtt",
            "payload_template": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn06-mongodb-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn06/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn06");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn06-pub", &messages).await;

    wait_until_action(
        "20 mongodb documents",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            match coll.count_documents(doc! {}).await {
                Ok(c) => (c >= MESSAGE_COUNT as u64, format!("docs={c}")),
                Err(e) => (false, format!("count_error={e}")),
            }
        },
    )
    .await;

    let docs: Vec<Document> = coll
        .find(doc! {})
        .await
        .expect("find docs")
        .try_collect()
        .await
        .expect("collect docs");
    assert_eq!(docs.len(), MESSAGE_COUNT, "expected 20 MongoDB docs");
    assert!(
        docs.iter().any(|d| {
            let s = d.to_string();
            s.contains("cn06-pub") && s.contains("20.5") && s.contains("O'Reilly")
        }),
        "expected clientid, temp=20.5, and apostrophe note in MongoDB documents"
    );

    broker.stop();
}
