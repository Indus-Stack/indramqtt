//! Docker-backed end-to-end tests for the Batch 1 Core 12 connectors (`CN-01`..`CN-12`).
//!
//! Each module tests a real pinned Docker container (no `:latest` tags, no mocks):
//! create connector -> probe -> create action + rule -> MQTT QoS 1 publish ->
//! real downstream readback verification.
//!
//! When `docker` is available on `PATH` and `E2E_EXTERNAL_CONTAINERS` is not set,
//! each test starts its container and removes it on drop (including on panic).
//! When `E2E_EXTERNAL_CONTAINERS=1` is set, tests connect to pre-started containers
//! reachable at `E2E_TARGET_HOST` (default `127.0.0.1`).
//!
//! All tests in this target are `#[ignore]`d by default so offline CI stays fast.
//! Run them sequentially with all connector features enabled:
//!
//! ```text
//! cargo test -p broker-node --features full --test connector_docker_e2e -- --ignored --test-threads=1
//! ```

#[path = "connector_docker_e2e/support.rs"]
mod support;

#[path = "connector_docker_e2e/clickhouse_docker_e2e.rs"]
mod clickhouse_docker_e2e;
#[path = "connector_docker_e2e/elasticsearch_docker_e2e.rs"]
mod elasticsearch_docker_e2e;
#[path = "connector_docker_e2e/http_docker_e2e.rs"]
mod http_docker_e2e;
#[path = "connector_docker_e2e/influxdb_docker_e2e.rs"]
mod influxdb_docker_e2e;
#[path = "connector_docker_e2e/kafka_docker_e2e.rs"]
mod kafka_docker_e2e;
#[path = "connector_docker_e2e/mongodb_docker_e2e.rs"]
mod mongodb_docker_e2e;
#[path = "connector_docker_e2e/mqtt_bridge_docker_e2e.rs"]
mod mqtt_bridge_docker_e2e;
#[path = "connector_docker_e2e/mysql_docker_e2e.rs"]
mod mysql_docker_e2e;
#[path = "connector_docker_e2e/pgsql_docker_e2e.rs"]
mod pgsql_docker_e2e;
#[path = "connector_docker_e2e/rabbitmq_docker_e2e.rs"]
mod rabbitmq_docker_e2e;
#[path = "connector_docker_e2e/redis_docker_e2e.rs"]
mod redis_docker_e2e;
#[path = "connector_docker_e2e/s3_docker_e2e.rs"]
mod s3_docker_e2e;
