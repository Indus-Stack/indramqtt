//! End-to-end tests for the connectors that need no external server.
//!
//! One test target shares one harness build.
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It reads the result where a user sees it.

#[path = "connector_e2e/cassandra_e2e.rs"]
mod cassandra_e2e;
#[path = "connector_e2e/couchbase_e2e.rs"]
mod couchbase_e2e;
#[path = "connector_e2e/e2e_support/mod.rs"]
mod e2e_support;
#[path = "connector_e2e/gcp_pubsub_e2e.rs"]
mod gcp_pubsub_e2e;
#[path = "connector_e2e/greptimedb_e2e.rs"]
mod greptimedb_e2e;
#[path = "connector_e2e/http_connector_e2e.rs"]
mod http_connector_e2e;
#[path = "connector_e2e/influxdb_e2e.rs"]
mod influxdb_e2e;
#[path = "connector_e2e/iotdb_e2e.rs"]
mod iotdb_e2e;
#[path = "connector_e2e/kafka_e2e.rs"]
mod kafka_e2e;
#[path = "connector_e2e/lf01_connector_core_e2e.rs"]
mod lf01_connector_core_e2e;
#[path = "connector_e2e/lf08_topic_path_e2e.rs"]
mod lf08_topic_path_e2e;
#[path = "connector_e2e/mn10_e2e.rs"]
mod mn10_e2e;
#[path = "connector_e2e/mongodb_e2e.rs"]
mod mongodb_e2e;
#[path = "connector_e2e/mqtt_bridge_e2e.rs"]
mod mqtt_bridge_e2e;
#[path = "connector_e2e/mssql_e2e.rs"]
mod mssql_e2e;
#[path = "connector_e2e/mysql_e2e.rs"]
mod mysql_e2e;
#[path = "connector_e2e/opc_ua_e2e.rs"]
mod opc_ua_e2e;
#[path = "connector_e2e/opentsdb_e2e.rs"]
mod opentsdb_e2e;
#[path = "connector_e2e/oracle_e2e.rs"]
mod oracle_e2e;
#[path = "connector_e2e/pending_bound_e2e.rs"]
mod pending_bound_e2e;
#[path = "connector_e2e/postgres_e2e.rs"]
mod postgres_e2e;
#[path = "connector_e2e/pulsar_e2e.rs"]
mod pulsar_e2e;
#[path = "connector_e2e/rabbitmq_e2e.rs"]
mod rabbitmq_e2e;
#[path = "connector_e2e/redis_e2e.rs"]
mod redis_e2e;
#[path = "connector_e2e/shutdown_flush_e2e.rs"]
mod shutdown_flush_e2e;
#[path = "connector_e2e/sparkplug_b_e2e.rs"]
mod sparkplug_b_e2e;
#[path = "connector_e2e/timescaledb_e2e.rs"]
mod timescaledb_e2e;
