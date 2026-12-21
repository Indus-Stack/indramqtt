use super::*;

/// Serialises in-process tests that bind GreptimeDB's fixed default port 127.0.0.1:4000.
static GREPTIMEDB_PORT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Binds GreptimeDB's fixed default port `127.0.0.1:4000`.
/// Retries on `AddrInUse` because separate test processes do not share `GREPTIMEDB_PORT_LOCK`.
async fn bind_greptimedb_default_port() -> Arc<tokio::net::TcpListener> {
    // 600 * 50 ms = 30 s bounded wait for a sibling test process to release port 4000.
    const MAX_ATTEMPTS: usize = 600;
    const RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(50);

    for attempt in 0..MAX_ATTEMPTS {
        match tokio::net::TcpListener::bind("127.0.0.1:4000").await {
            Ok(listener) => return Arc::new(listener),
            Err(err)
                if err.kind() == std::io::ErrorKind::AddrInUse && attempt + 1 < MAX_ATTEMPTS =>
            {
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(err) => panic!("GreptimeDB default port binds: {err:?}"),
        }
    }
    unreachable!("loop returns or panics on final attempt")
}

/// RO-01/B2-6: GreptimeDB defaults `server` to 127.0.0.1:4000 when absent.
/// The default is observed on the wire: a listener on 127.0.0.1:4000
/// receives the published row.
#[tokio::test]
async fn ro01_greptimedb_defaults_server() {
    let _port_guard = GREPTIMEDB_PORT_LOCK.lock();
    let listener = bind_greptimedb_default_port().await;
    let kernel = spawn_kernel("").await;
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/connectors",
        serde_json::json!({
            "name": "ro01-greptime-conn",
            "type": "greptimedb",
            "database": "demo",
            "table": "metrics",
        }),
    )
    .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::GET,
        "/api/v1/connectors/ro01-greptime-conn",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 200, "connector readable: {body}");
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/actions",
        serde_json::json!({
            "name": "ro01-greptime-action",
            "type": "greptimedb",
            "connector": "ro01-greptime-conn",
            "parameters": {"table": "metrics"},
        }),
    )
    .await;
    assert_eq!(status, 201, "action create: {body}");
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "ro01-greptime-rule",
            "sql": "SELECT * FROM \"ro01/greptime\"",
            "actions": ["ro01-greptime-action"],
        }),
    )
    .await;
    assert_eq!(status, 201, "rule create: {body}");
    let receiver = mv01_spawn_http_receiver(Arc::clone(&listener), 1);
    let mut publisher = mv00_connect(&kernel, "ro01-greptime-pub").await;
    let publish = sy02_publish311("ro01/greptime", 1, 1, false, b"{\"n\":1}");
    send_mqtt(&mut publisher, &publish).await;
    let (head, body) = tokio::time::timeout(STEP, read_mqtt_packet(&mut publisher))
        .await
        .expect("PUBACK in time")
        .expect("PUBACK");
    assert_eq!(head, 0x40, "publisher sees PUBACK");
    assert_eq!(body, vec![0, 1], "PUBACK mirrors packet id 1");
    let received = tokio::time::timeout(STEP, receiver)
        .await
        .expect("default-endpoint delivery in time")
        .expect("HTTP receiver task");
    assert_eq!(received.len(), 1, "one row reaches 127.0.0.1:4000");
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/rules/ro01-greptime-rule",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/actions/ro01-greptime-action",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/connectors/ro01-greptime-conn",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    kernel.finish().await;
}

/// GreptimeDB appends port 4000 to a bare host: a connector with
/// `server` 127.0.0.1 delivers to 127.0.0.1:4000.
#[tokio::test]
async fn mn05_greptimedb_bare_host_gains_8086() {
    let _port_guard = GREPTIMEDB_PORT_LOCK.lock();
    let listener = bind_greptimedb_default_port().await;
    let kernel = spawn_kernel("").await;
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/connectors",
        serde_json::json!({
            "name": "mn05-greptime-bare-conn",
            "type": "greptimedb",
            "server": "127.0.0.1",
            "database": "demo",
            "table": "metrics",
        }),
    )
    .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/actions",
        serde_json::json!({
            "name": "mn05-greptime-bare-action",
            "type": "greptimedb",
            "connector": "mn05-greptime-bare-conn",
            "parameters": {"table": "metrics"},
        }),
    )
    .await;
    assert_eq!(status, 201, "action create: {body}");
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "mn05-greptime-bare-rule",
            "sql": "SELECT * FROM \"mn05/greptime-bare\"",
            "actions": ["mn05-greptime-bare-action"],
        }),
    )
    .await;
    assert_eq!(status, 201, "rule create: {body}");
    let receiver = mv01_spawn_http_receiver(Arc::clone(&listener), 1);
    let mut publisher = mv00_connect(&kernel, "mn05-greptime-bare-pub").await;
    let publish = sy02_publish311("mn05/greptime-bare", 1, 1, false, b"{\"n\":1}");
    send_mqtt(&mut publisher, &publish).await;
    let (head, body) = tokio::time::timeout(STEP, read_mqtt_packet(&mut publisher))
        .await
        .expect("PUBACK in time")
        .expect("PUBACK");
    assert_eq!(head, 0x40, "publisher sees PUBACK");
    assert_eq!(body, vec![0, 1], "PUBACK mirrors packet id 1");
    let received = tokio::time::timeout(STEP, receiver)
        .await
        .expect("bare-host delivery in time")
        .expect("HTTP receiver task");
    assert_eq!(received.len(), 1, "one row reaches 127.0.0.1:4000");
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/rules/mn05-greptime-bare-rule",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/actions/mn05-greptime-bare-action",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/connectors/mn05-greptime-bare-conn",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    kernel.finish().await;
}

/// RO-01/B2-6: Datalayers defaults `server` to 127.0.0.1:8361 when absent.
/// The default is observed on the wire: a listener on 127.0.0.1:8361
/// receives the published row.
#[tokio::test]
async fn ro01_datalayers_defaults_server() {
    let listener = Arc::new(
        tokio::net::TcpListener::bind("127.0.0.1:8361")
            .await
            .expect("Datalayers default port binds"),
    );
    let kernel = spawn_kernel("").await;
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/connectors",
        serde_json::json!({
            "name": "ro01-datalayers-conn",
            "type": "datalayers",
            "database": "demo",
            "table": "metrics",
        }),
    )
    .await;
    assert_eq!(status, 201, "connector create: {body}");
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::GET,
        "/api/v1/connectors/ro01-datalayers-conn",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 200, "connector readable: {body}");
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/actions",
        serde_json::json!({
            "name": "ro01-datalayers-action",
            "type": "datalayers",
            "connector": "ro01-datalayers-conn",
            "parameters": {"table": "metrics"},
        }),
    )
    .await;
    assert_eq!(status, 201, "action create: {body}");
    let (status, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "ro01-datalayers-rule",
            "sql": "SELECT * FROM \"ro01/datalayers\"",
            "actions": ["ro01-datalayers-action"],
        }),
    )
    .await;
    assert_eq!(status, 201, "rule create: {body}");
    let receiver = mv01_spawn_http_receiver(Arc::clone(&listener), 1);
    let mut publisher = mv00_connect(&kernel, "ro01-datalayers-pub").await;
    let publish = sy02_publish311("ro01/datalayers", 1, 1, false, b"{\"n\":1}");
    send_mqtt(&mut publisher, &publish).await;
    let (head, body) = tokio::time::timeout(STEP, read_mqtt_packet(&mut publisher))
        .await
        .expect("PUBACK in time")
        .expect("PUBACK");
    assert_eq!(head, 0x40, "publisher sees PUBACK");
    assert_eq!(body, vec![0, 1], "PUBACK mirrors packet id 1");
    let received = tokio::time::timeout(STEP, receiver)
        .await
        .expect("default-endpoint delivery in time")
        .expect("HTTP receiver task");
    assert_eq!(received.len(), 1, "one row reaches 127.0.0.1:8361");
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/rules/ro01-datalayers-rule",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/actions/ro01-datalayers-action",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    let (status, _) = mv00_api(
        &kernel,
        reqwest::Method::DELETE,
        "/api/v1/connectors/ro01-datalayers-conn",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    kernel.finish().await;
}
