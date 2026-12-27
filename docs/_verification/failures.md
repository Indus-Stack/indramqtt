# Verification failures

This file records each docs example that the docs run does not verify end to end. Each record names the item, the exact input, the expected source, what the broker gave, and the date. The CTO turns each record into a correction task.

```mermaid
flowchart LR
    Item["documented item"] -- "docs run" --> Verdict["verified or record"]
    Verdict -- "not run" --> Rec["record below"]
    Rec -- "later task" --> Fix["correction task"]
```

```mermaid
flowchart LR
    Op["operator"] -- "read record" --> F["failures.md"]
    F -- "file correction task" --> CTO["CTO"]
```

## Before you start
- Read the row of the connector in [Connectors](../connectors/index.md).
- Each record below covers the send path only. Creation validation runs in the docs run.
- A record is a good result. An unverified claim in a page is not.

## Connector send-path records (DOC-04)
### OPC-UA send path (2026-11-06)
- Item: `opc_ua` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint_url` `opc.tcp://127.0.0.1:4840`, then a publish through a forwarding rule.
- Expected from: the OPC-UA page of this documentation.
- Broker gave: 201 on creation. No write reached a server. No server ran in the docs run.
- State: not verified.

### Sparkplug B send path (2026-11-06)
- Item: `sparkplug_b` connector send path.
- Input: `POST /api/v1/connectors` with `mqtt_url` `mqtt://127.0.0.1:1883`, then a publish through a forwarding rule.
- Expected from: the Sparkplug B page of this documentation.
- Broker gave: 201 on creation. No frame reached a server. No server ran in the docs run.
- State: not verified.

### Kafka send path (2026-10-13)
- Item: `kafka` connector send path.
- Input: `POST /api/v1/connectors` with `bootstrap_servers` `127.0.0.1:9092`, then a publish through a forwarding rule.
- Expected from: the Kafka page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `kafka` feature without the feature build). No record reached a cluster. No cluster ran in the docs run.
- State: not verified.

### PostgreSQL send path (2026-10-13)
- Item: `postgres` connector send path.
- Input: `POST /api/v1/connectors` with `connection_url` `postgresql://u:p@127.0.0.1:5432/db`, then a publish through a forwarding rule.
- Expected from: the PostgreSQL page of this documentation.
- Broker gave: 201 on creation. No row reached a database. No database ran in the docs run.
- State: not verified.

### MySQL send path (2026-10-13)
- Item: `mysql` connector send path.
- Input: `POST /api/v1/connectors` with `connection_url` `mysql://u:p@127.0.0.1:3306/db`, then a publish through a forwarding rule.
- Expected from: the MySQL page of this documentation.
- Broker gave: 201 on creation. No row reached a database. No database ran in the docs run.
- State: not verified.

### MongoDB send path (2026-10-13)
- Item: `mongodb` connector send path.
- Input: `POST /api/v1/connectors` with `connection_string` `mongodb://u:p@127.0.0.1:27017`, then a publish through a forwarding rule.
- Expected from: the MongoDB page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `mongodb` feature without the feature build). No document reached a server. No server ran in the docs run.
- State: not verified.

### Redis send path (2026-10-13)
- Item: `redis` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint` `redis://127.0.0.1:6379` and an `xadd` command, then a publish through a forwarding rule.
- Expected from: the Redis page of this documentation.
- Broker gave: 201 on creation. No command reached a server. No server ran in the docs run.
- State: not verified.

### InfluxDB send path (2026-10-13)
- Item: `influxdb` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint` `http://127.0.0.1:8086`, then a publish through a forwarding rule.
- Expected from: the InfluxDB page of this documentation.
- Broker gave: 201 on creation. No point reached a server. No server ran in the docs run.
- State: not verified.

### ClickHouse send path (2026-10-13)
- Item: `clickhouse` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint` `http://127.0.0.1:8123`, then a publish through a forwarding rule.
- Expected from: the ClickHouse page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `clickhouse` feature without the feature build). No row reached a server. No server ran in the docs run.
- State: not verified.

### MQTT bridge send path (2026-10-13)
- Item: `mqtt_bridge` connector send path.
- Input: `POST /api/v1/connectors` with `broker_address` `mqtt://127.0.0.1:1883`, then a publish through a forwarding rule.
- Expected from: the MQTT bridge page of this documentation.
- Broker gave: 201 on creation. No message reached a remote broker. No remote broker ran in the docs run.
- State: not verified.

### S3 send path (2026-10-13)
- Item: `s3` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint` `http://127.0.0.1:9000`, then a publish through a forwarding rule.
- Expected from: the S3 page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `s3` feature without the feature build). No object reached a store. No store ran in the docs run.
- State: not verified.

### Cassandra send path (2026-10-27)
- Item: `cassandra` connector send path.
- Input: `POST /api/v1/connectors` with `servers` `127.0.0.1:9042`, `keyspace` `telemetry`, `table` `mqtt_events`, then a publish through a forwarding rule.
- Expected from: the Cassandra page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `cassandra` feature without the feature build). No row reached a server. No server ran in the docs run.
- State: not verified.

### TDengine send path (2026-10-27)
- Item: `tdengine` connector send path.
- Input: `POST /api/v1/connectors` with `server` `127.0.0.1:6041`, `database` `power`, `stable` `meters`, then a publish through a forwarding rule.
- Expected from: the TDengine page of this documentation.
- Broker gave: 201 on creation. No row reached a server. No server ran in the docs run.
- State: not verified.

### IoTDB send path (2026-10-27)
- Item: `iotdb` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint` `127.0.0.1:18080`, `device` `root.factory.d1`, then a publish through a forwarding rule.
- Expected from: the IoTDB page of this documentation.
- Broker gave: 201 on creation. No tablet reached a server. No server ran in the docs run.
- State: not verified.

### Timestream send path (2026-10-27)
- Item: `timestream` connector send path.
- Input: `POST /api/v1/connectors` with `database` `db`, `table` `metrics`, `region` `us-east-1`, then a publish through a forwarding rule.
- Expected from: the Timestream page of this documentation.
- Broker gave: 201 on creation. No write reached AWS. No endpoint ran in the docs run.
- State: not verified.

### Doris send path (2026-10-27)
- Item: `doris` connector send path.
- Input: `POST /api/v1/connectors` with `server` `127.0.0.1:8030`, `database` `db`, `table` `events`, then a publish through a forwarding rule.
- Expected from: the Doris page of this documentation.
- Broker gave: 201 on creation. No load reached a server. No server ran in the docs run.
- State: not verified.

### OpenTSDB send path (2026-10-27)
- Item: `opentsdb` connector send path.
- Input: `POST /api/v1/connectors` with `server` `http://127.0.0.1:4242`, `metric` `m`, then a publish through a forwarding rule.
- Expected from: the OpenTSDB page of this documentation.
- Broker gave: 201 on creation. No point reached a server. No server ran in the docs run.
- State: not verified.

### GreptimeDB send path (2026-10-27)
- Item: `greptimedb` connector send path.
- Input: `POST /api/v1/connectors` with `server` `127.0.0.1:4001`, `database` `public`, `table` `events`, then a publish through a forwarding rule.
- Expected from: the GreptimeDB page of this documentation.
- Broker gave: 201 on creation. No row reached a server. No server ran in the docs run.
- State: not verified.

### Datalayers send path (2026-10-27)
- Item: `datalayers` connector send path.
- Input: `POST /api/v1/connectors` with `server` `127.0.0.1:8361`, `database` `db`, `table` `events`, then a publish through a forwarding rule.
- Expected from: the Datalayers page of this documentation.
- Broker gave: 201 on creation. No row reached a server. No server ran in the docs run.
- State: not verified.

### Couchbase send path (2026-11-05)
- Item: `couchbase` connector send path.
- Input: `POST /api/v1/connectors` with `connection_string` `couchbase://127.0.0.1`, bucket `telemetry`, then a publish through a forwarding rule.
- Expected from: the Couchbase page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `couchbase` feature without the feature build). No document reached a cluster. No cluster ran in the docs run.
- State: not verified.

### GCP IoT send path (2026-11-05)
- Item: `gcp_iot` connector send path.
- Input: `POST /api/v1/connectors` with `project_id` `my-iot-project`, `device_id` `edge-7`, then a publish through a forwarding rule.
- Expected from: the GCP IoT page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `gcp_iot` feature without the feature build). No telemetry reached an endpoint. No endpoint ran in the docs run.
- State: not verified.

### GCP Pub/Sub send path (2026-11-05)
- Item: `gcp_pubsub` connector send path.
- Input: `POST /api/v1/connectors` with `project_id` `my-iot-project`, `topic_id` `telemetry-events`, then a publish through a forwarding rule.
- Expected from: the GCP Pub/Sub page of this documentation.
- Broker gave: 201 on creation (or 400 naming the `gcp_pubsub` feature without the feature build). No message reached a topic. No server ran in the docs run.
- State: not verified.

### GreptimeDB send path (2026-11-05)
- Item: `greptimedb` connector send path.
- Input: `POST /api/v1/connectors` with `endpoint` `http://127.0.0.1:4000/v1`, `database` `public`, `table_template` `metrics_${topic_segment_1}`, then a publish through a forwarding rule.
- Expected from: the GreptimeDB page of this documentation.
- Broker gave: 201 on creation. No row reached a server. No server ran in the docs run.
- State: not verified.

## Rule function evaluation records (DOC-04)
### Function call shapes (2026-10-15)

- Item: each `rules/functions.md` call shape except the sample calls.
- Input: `POST /api/v1/rules/test` with `SELECT <call> FROM "sensors/+"`, topic `sensors/kitchen`, payload `{"temperature": 72.5}`.
- Expected from: the call shape column of `rules/functions.md` and the `example` field of `builtin_function_metadata`.
- Broker gave: not run per item. The docs run checks each name against `GET /api/v1/rules/functions` and runs six sample calls (`abs`, `ceil`, `lower`, `upper`, `concat`, `length`). No other call shape ran against the broker.
- State: not verified.

## Next steps
- Verify one record per correction task with a real server.
- Flip the matching row in [Connectors](../connectors/index.md) to `tested end to end` when a repository test proves it.

## Management API records (DOC-02)
Each record names one item whose live call did not run. The page
shows the schema only for these items. The entry carries the
callout "Not verified: see `../_verification/failures.md`".

Drift tests still check each item: the served document matches the
router, and the pages match the served document. Only the live
call is missing.

## `GET /api/v1/clients/{id}`
- Input: `GET /api/v1/clients/1`.
- Expected: one session row. Source: `ClientInfo` in `broker-session`.
- Broker gave: not run. No gate ran this call with a live client.
- Date: 2026-10-13.

## `GET /api/v1/auth/verify_stats`
- Input: `GET /api/v1/auth/verify_stats`.
- Expected: verification counters. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `GET /api/v1/auth/acls`
- Input: `GET /api/v1/auth/acls`.
- Expected: the ordered rule list. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `POST /api/v1/auth/acls`
- Input: `POST /api/v1/auth/acls` with `client_pattern`, `action`, `topic_pattern`, `allow`.
- Expected: 201 with the stored rule. Source: `create_acl` in `broker-api`.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `DELETE /api/v1/auth/acls/{id}`
- Input: `DELETE /api/v1/auth/acls/1`.
- Expected: 204 on success, 404 on an unknown index. Source: `delete_acl` in `broker-api`.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `GET /api/v1/rules/sources`
- Input: `GET /api/v1/rules/sources`.
- Expected: the event source list. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `GET /api/v1/rules/functions`
- Input: `GET /api/v1/rules/functions`.
- Expected: the catalog of supported streaming SQL functions. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-12-03.

## `POST /api/v1/rules/test`
- Input: `POST /api/v1/rules/test` with `sql_query`, `topic`, and `payload`.
- Expected: 200 with `matched` and `projected`, or 400 on invalid SQL or topic. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-12-03.

## `POST /api/v1/config/validate`
- Input: `POST /api/v1/config/validate` with a candidate snapshot.
- Expected: 200 on a clean candidate, 400 naming offenders. Source: `validate_config` in `broker-api`.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `POST /api/v1/config/diff`
- Input: `POST /api/v1/config/diff` with a candidate snapshot.
- Expected: the redacted setting diff. Source: `diff_config` in `broker-api`.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `POST /api/v1/config/reload`
- Input: `POST /api/v1/config/reload` with a candidate snapshot.
- Expected: the new version with the applied diff. Source: `reload_config` in `broker-api`.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `GET /api/v1/config/history/{id}`
- Input: `GET /api/v1/config/history/1`.
- Expected: one version with `changes` and the redacted snapshot. Source: `get_history_version` in `broker-api`.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `POST /api/v1/config/history/{id}/restore`
- Input: `POST /api/v1/config/history/1/restore`.
- Expected: the restored version with the applied diff. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `GET /api/v1/config/explain`
- Input: `GET /api/v1/config/explain?key=session.max_qos0_backlog`.
- Expected: the effective value with its source layer. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `GET /api/v1/licence/request`
- Input: `GET /api/v1/licence/request`.
- Expected: the licence request. Source: served document.
- Broker gave: not run. No gate ran this call.
- Date: 2026-10-13.

## `POST /api/v1/licence/install`
- Input: `POST /api/v1/licence/install` with a token.
- Expected: 200 on a valid token, 400 on rejection, 409 on identity mismatch. Source: `install_licence` in `broker-api`.
- Broker gave: not run. No valid token exists for a docs run.
- Date: 2026-10-13.

## Command run examples
- Input: one `indramqtt --<flag> <value>` line per flag, one `indra ctl <command>` line per command.
- Expected: the documented behaviour. Source: the command definitions.
- Broker gave: not run per item. Presence of each flag and each command group is checked against live `--help` by the drift tests. The run lines are illustrative.
- Date: 2026-10-13.

## DX-01 command line records (2026-10-15)
The DX-01 verifier runs each CLI example through the real
binary (`indramqtt --help`, `indra ctl <group> --help`).
All 107 CLI items verify. No CLI item holds a failure
record. Each entry of `reference/cli.md` cites its file
under `docs/_verified/cli/`. Wave DX2 owns the other
areas. Their counts come from `entries.py --coverage`.

## DX2-002 item `fn-null`
- Input: rules/test `SELECT null() AS n FROM "sensors/+"` on `sensors/kitchen`.
- Expected: the cased match results in the example.
- Broker gave: `rules/test gave 400: {"error":"invalid sql_query: line 1, column 12: expected keyword FROM"}`.
- Date: 2026-10-17.

## Connector lifecycle stop call (2026-11-10)
- Item: `POST /api/v1/connectors/{id}/stop` example in `connectors/index.md`.
- Input: `curl -X POST http://127.0.0.1:18083/api/v1/connectors/hook-1/stop` with a bearer key.
- Expected: `204` with no body. Source: `docs/connectors/index.md` Lifecycle section.
- Broker gave: not run. No broker ran in this task. No tool captured output.
- State: not verified.

## DX2-016 item `action-gcp_pubsub_consumer`
- Input: POST /api/v1/actions type `gcp_pubsub_consumer` name `dx2-action-gcp_pubsub_consumer` wants 201; POST /api/v1/actions type `gcp_pubsub_consumer` name `dx2-action-gcp_pubsub_consumer` wants 400.
- Expected: the cased create results in the example.
- Broker gave: `create gcp_pubsub_consumer/dx2-action-gcp_pubsub_consumer gave 400: {'code': 'BAD_REQUEST', 'message': 'unknown action type: gcp_pubsub_consumer'}`.
- Date: 2026-11-05.

## DX2-017 item `action-test`
- Input: POST /api/v1/actions type `test` name `dx2-action-test` wants 201; POST /api/v1/actions type `test` name `dx2-action-test` wants 400.
- Expected: the cased create results in the example.
- Broker gave: `create test/dx2-action-test gave 400: {'code': 'BAD_REQUEST', 'message': 'unknown action type: test'}`.
- Date: 2026-11-05.

## DX2-019 item `couchbase`
- Input: `python3 docs/_tools/verify.py --area connectors --item couchbase` with `COUCHBASE_URL`, `COUCHBASE_USERNAME`, `COUCHBASE_PASSWORD`, `COUCHBASE_BUCKET` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/couchbase.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-05.

## DX2-020 item `gcp_iot`
- Input: `python3 docs/_tools/verify.py --area connectors --item gcp_iot` with `GCP_IOT_MQTT_URL`, `GCP_IOT_PRIVATE_KEY_FILE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/gcp_iot.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-05.

## DX2-021 item `gcp_pubsub`
- Input: `python3 docs/_tools/verify.py --area connectors --item gcp_pubsub` with `PUBSUB_EMULATOR_HOST`, `PUBSUB_PROJECT`, `PUBSUB_TOPIC`, `PUBSUB_SUBSCRIPTION` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/gcp_pubsub.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-05.

## DX2-022 item `greptimedb`
- Input: `python3 docs/_tools/verify.py --area connectors --item greptimedb` with `GREPTIMEDB_ENDPOINT`, `GREPTIMEDB_DATABASE`, `GREPTIMEDB_TABLE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/greptimedb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-05.

## DX2-023 item `influxdb`
- Input: `python3 docs/_tools/verify.py --area connectors --item influxdb` with `INFLUXDB_ENDPOINT`, `INFLUXDB_ORG`, `INFLUXDB_BUCKET`, `INFLUXDB_TOKEN` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/influxdb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-05.

## DX2-024 item `iotdb`
- Input: `python3 docs/_tools/verify.py --area connectors --item iotdb` with `IOTDB_ENDPOINT`, `IOTDB_USER`, `IOTDB_PASSWORD`, `IOTDB_DEVICE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/iotdb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-025 item `kafka`
- Input: `python3 docs/_tools/verify.py --area connectors --item kafka` with `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/kafka.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-026 item `mongodb`
- Input: `python3 docs/_tools/verify.py --area connectors --item mongodb` with `MONGODB_URL`, `MONGODB_DATABASE`, `MONGODB_COLLECTION` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/mongodb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-027 item `mqtt_bridge`
- Input: `python3 docs/_tools/verify.py --area connectors --item mqtt_bridge` with `MQTT_BRIDGE_URL`, `MQTT_BRIDGE_TOPIC`, `MQTT_BRIDGE_CLIENT_ID` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/mqtt_bridge.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-028 item `mssql`
- Input: `python3 docs/_tools/verify.py --area connectors --item mssql` with `MSSQL_HOST`, `MSSQL_PORT`, `MSSQL_DATABASE`, `MSSQL_TABLE`, `MSSQL_USER`, `MSSQL_PASSWORD` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/mssql.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-029 item `mysql`
- Input: `python3 docs/_tools/verify.py --area connectors --item mysql` with `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_DATABASE`, `MYSQL_TABLE`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_NATIVE_USER` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/mysql.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-030 item `opc_ua`
- Input: `python3 docs/_tools/verify.py --area connectors --item opc_ua` with `OPCUA_ENDPOINT`, `OPCUA_USERNAME`, `OPCUA_PASSWORD` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/opc_ua.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-031 item `opentsdb`
- Input: `python3 docs/_tools/verify.py --area connectors --item opentsdb` with `OPENTSDB_HTTP_URL`, `OPENTSDB_TELNET_ADDR`, `OPENTSDB_QUERY_URL` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/opentsdb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-032 item `oracle`
- Input: `python3 docs/_tools/verify.py --area connectors --item oracle` with `ORACLE_HOST`, `ORACLE_PORT`, `ORACLE_SERVICE`, `ORACLE_USER`, `ORACLE_PASSWORD`, `ORACLE_TABLE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/oracle.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-033 item `postgres`
- Input: `python3 docs/_tools/verify.py --area connectors --item postgres` with `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DATABASE`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_MD5_USER`, `POSTGRES_MD5_PASSWORD`, `POSTGRES_TABLE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/postgres.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-034 item `pulsar`
- Input: `python3 docs/_tools/verify.py --area connectors --item pulsar` with `PULSAR_URL`, `PULSAR_HTTP_URL`, `PULSAR_TOPIC`, `PULSAR_SUBSCRIPTION` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/pulsar.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-035 item `rabbitmq`
- Input: `python3 docs/_tools/verify.py --area connectors --item rabbitmq` with `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD`, `RABBITMQ_EXCHANGE`, `RABBITMQ_QUEUE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/rabbitmq.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-036 item `redis`
- Input: `python3 docs/_tools/verify.py --area connectors --item redis` with `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD`, `REDIS_DB` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/redis.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-06.

## DX2-038 item `sparkplug_b`
- Input: `python3 docs/_tools/verify.py --area connectors --item sparkplug_b` with `SPARKPLUG_MQTT_URL`, `SPARKPLUG_GROUP_ID`, `SPARKPLUG_NODE_ID` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/sparkplug_b.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-07.

## DX2-039 item `tdengine`
- Input: `python3 docs/_tools/verify.py --area connectors --item tdengine` with `TDENGINE_URL`, `TDENGINE_USER`, `TDENGINE_PASSWORD`, `TDENGINE_DATABASE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/tdengine.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-07.

## DX2-040 item `timescaledb`
- Input: `python3 docs/_tools/verify.py --area connectors --item timescaledb` with `TIMESCALEDB_HOST`, `TIMESCALEDB_PORT`, `TIMESCALEDB_DATABASE`, `TIMESCALEDB_USER`, `TIMESCALEDB_PASSWORD`, `TIMESCALEDB_TABLE` from a real server.
- Expected: the docs run writes `docs/_verified/connectors/timescaledb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-041 item `alloydb`
- Input: docs harness creation check `POST /api/v1/connectors` kind `alloydb`. No live server ran in this task.
- Expected: the docs run writes `docs/_verified/connectors/alloydb.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-041 item `aws_iot`
- Input: docs harness creation check `POST /api/v1/connectors` kind `aws_iot`. No live server ran in this task.
- Expected: the docs run writes `docs/_verified/connectors/aws_iot.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-041 item `aws_timestream`
- Input: docs harness creation check `POST /api/v1/connectors` kind `aws_timestream`. No live server ran in this task.
- Expected: the docs run writes `docs/_verified/connectors/aws_timestream.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-042 item `azure_blob`
- Input: docs harness creation check `POST /api/v1/connectors` kind `azure_blob`. No live server ran in this task.
- Expected: the docs run writes `docs/_verified/connectors/azure_blob.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-042 item `azure_blob_storage`
- Input: docs harness creation check `POST /api/v1/connectors` type `azure_blob_storage`. No live server ran in this task.
- Expected: the docs run writes `docs/_verified/connectors/azure_blob_storage.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-042 item `azure_event_grid`
- Input: docs harness creation check `POST /api/v1/connectors` kind `azure_event_grid` plus `POST /api/v1/actions` type `azure_event_grid`. No live server ran in this task.
- Expected: the docs run writes `docs/_verified/connectors/azure_event_grid.json` through the broker rule path.
- Broker gave: not run. No server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-043 item `azure_event_hub_producer`
- Input: docs harness creation check `POST /api/v1/connectors` kind `azure_event_hub_producer` and `POST /api/v1/connectors` type `azure_event_hub_producer`. No live server ran in this task.
- Expected: a real Event Hubs namespace accepts the batch through the broker rule path.
- Broker gave: not run. No Event Hubs namespace ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-043 item `azure_eventhubs`
- Input: docs harness creation check `POST /api/v1/connectors` type `azure_eventhubs` without a key, then `POST /api/v1/connectors` kind `azure_eventhubs` with the full config. No live server ran in this task.
- Expected: a real Event Hubs namespace accepts the batch through the broker rule path.
- Broker gave: not run. No Event Hubs namespace ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-043 item `azure_iot`
- Input: docs harness creation check `POST /api/v1/connectors` type `azure_iot` without a key, then `POST /api/v1/connectors` kind `azure_iot` with the full config. No live server ran in this task.
- Expected: a real IoT Hub accepts the device-to-cloud publish through the broker rule path.
- Broker gave: not run. No IoT Hub ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-044 item `bigquery`
- Input: docs harness creation check `POST /api/v1/connectors` kind `bigquery` with the full config. No live server ran in this task.
- Expected: a real BigQuery dataset accepts the rows through the broker rule path.
- Broker gave: not run. No BigQuery dataset ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-044 item `cassandra`
- Input: docs harness creation check `POST /api/v1/connectors` kind `cassandra` with the full config. No live server ran in this task.
- Expected: a real Cassandra cluster accepts the rows through the broker rule path.
- Broker gave: not run. No Cassandra cluster ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-044 item `clickhouse`
- Input: docs harness creation check `POST /api/v1/connectors` kind `clickhouse` with the full config. No live server ran in this task.
- Expected: a real ClickHouse server accepts the rows through the broker rule path.
- Broker gave: not run. No ClickHouse server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-045 item `cockroachdb`
- Input: docs harness creation check `POST /api/v1/connectors` kind `cockroachdb` with the full config, and `POST /api/v1/connectors` type `cockroachdb`. No live server ran in this task.
- Expected: a real CockroachDB cluster accepts the rows through the broker rule path.
- Broker gave: not run. No CockroachDB cluster ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-045 item `confluent`
- Input: docs harness creation check `POST /api/v1/connectors` kind `confluent` with the full config, and `POST /api/v1/connectors` type `confluent`. No live server ran in this task.
- Expected: a real Confluent cluster accepts the records through the broker rule path.
- Broker gave: not run. No Confluent cluster ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-045 item `confluent_producer`
- Input: docs harness creation check `POST /api/v1/connectors` kind `confluent_producer` and `POST /api/v1/connectors` type `confluent_producer`. No live server ran in this task.
- Expected: a real Confluent cluster accepts the records through the broker rule path.
- Broker gave: not run. No Confluent cluster ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-046 item `console`
- Input: docs harness creation check `POST /api/v1/connectors` kind `console` and `POST /api/v1/connectors` type `console`, plus a rule that forwards one published message to the connector.
- Expected: the broker log holds one INFO line `connector event` with the topic, the QoS, and the payload preview.
- Broker gave: the docs harness reads no broker log file. The page checks creation and the rule action counter only. The log line text stays not verified.
- Date: 2026-11-08.

## DX2-046 item `databricks`
- Input: docs harness creation check `POST /api/v1/connectors` kind `databricks` with the full config, and `POST /api/v1/connectors` type `databricks`. No live workspace ran in this task.
- Expected: a real Databricks workspace accepts the rows through the broker rule path.
- Broker gave: not run. No Databricks workspace ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-046 item `datalayers`
- Input: docs harness creation check `POST /api/v1/connectors` kind `datalayers` with the full config, and `POST /api/v1/connectors` type `datalayers`. No live server ran in this task.
- Expected: a real Datalayers server accepts the records through the broker rule path.
- Broker gave: not run. No Datalayers server ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-047 item `disk_log`
- Input: docs harness creation check `POST /api/v1/connectors` kind `disk_log` with the full config, and `POST /api/v1/connectors` type `disk_log`. The harness forwards one message through a rule and reads the active segment.
- Expected: the crash-recovery qualification writes 5000 rows through the connector manager, simulates a kill mid-write, reopens, and reads the retained rows back.
- Broker gave: not run. The docs run does not run the crash-recovery qualification. Rotation, gzip, and retention stay proven by repository unit tests only.
- Date: 2026-11-08.

## DX2-047 item `doris`
- Input: docs harness creation check `POST /api/v1/connectors` kind `doris` with the full config, and `POST /api/v1/connectors` type `doris`. No live cluster ran in this task.
- Expected: a real Apache Doris cluster accepts the rows through the broker rule path.
- Broker gave: not run. No Apache Doris cluster ran in this task. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-047 item `dynamo`
- Input: docs harness creation check `POST /api/v1/connectors` kind `dynamo` with the full config, and `POST /api/v1/connectors` type `dynamo`. No live table ran in this task.
- Expected: a real DynamoDB table accepts the items through the broker rule path.
- Broker gave: not run. No DynamoDB table ran in this task. The default build refuses the kind with 400 and names the `dynamodb` feature. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-048 item `dynamodb`
- Input: docs harness creation check `POST /api/v1/connectors` kind `dynamodb` with the full config, and `POST /api/v1/connectors` type `dynamodb`. No live table ran in this task.
- Expected: a real DynamoDB table accepts the items through the broker rule path.
- Broker gave: not run. No DynamoDB table ran in this task. The default build refuses the kind with 400 and names the `dynamodb` feature. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-048 item `elasticsearch`
- Input: docs harness creation check `POST /api/v1/connectors` kind `elasticsearch` with the full config, and `POST /api/v1/connectors` type `elasticsearch`. No live server ran in this task.
- Expected: a real Elasticsearch server accepts the documents through the broker rule path.
- Broker gave: not run. No Elasticsearch server ran in this task. The default build refuses the kind with 400 and names the `elasticsearch` feature. The page checks creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-048 item `gcp_pubsub_consumer`
- Input: docs harness check `POST /api/v1/sources` with type `gcp_pubsub_consumer`, and `POST /api/v1/connectors` type `gcp_pubsub_consumer`. No Pub/Sub service ran in this task.
- Expected: a real Google Cloud Pub/Sub subscription delivers messages through the broker rule path.
- Broker gave: not run. The source store keeps the registration and the enable flag, and this build has no Pub/Sub pull loop. The connector route maps the name to the `gcp_pubsub` sink runtime; the default build refuses it with 400 and names the `gcp_pubsub` feature. The page checks registration and creation only. The pull path and the send path stay not verified.
- Date: 2026-11-08.

## DX2-049 item `gcp_pubsub_producer`
- Input: docs harness check `POST /api/v1/connectors` kind `gcp_pubsub_producer` (refused) and `POST /api/v1/connectors` type `gcp_pubsub_producer`. No Pub/Sub service ran in this task.
- Expected: a real Google Cloud Pub/Sub topic accepts the published messages through the broker rule path.
- Broker gave: not run. The v1 route refuses the name with 400 because the name is an alias. The v5 route maps the name to the `gcp_pubsub` sink runtime; the default build refuses it with 400 and names the `gcp_pubsub` feature. The page checks the refusal and the creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-049 item `http`
- Input: docs harness check `POST /api/v1/connectors` kind `http` and `POST /api/v1/connectors` type `http`, then one publish through a forwarding rule to a local HTTP receiver. No external HTTP service ran in this task.
- Expected: an external HTTP endpoint accepts the posted batch through the broker rule path.
- Broker gave: the docs run posts one message to a local loopback receiver and prints `http`. The v1 route stores the runtime as `webhook`. The remote endpoint and its authentication stay not verified.
- Date: 2026-11-08.

## DX2-049 item `kafka_consumer`
- Input: docs harness check `POST /api/v1/sources` with type `kafka_consumer`, and `POST /api/v1/connectors` type `kafka_consumer`. No Kafka cluster ran in this task.
- Expected: a real Kafka cluster delivers records through the broker ingress and sink paths.
- Broker gave: not run. The source store keeps the registration and the enable flag, and this build has no Kafka pull loop. The v1 route refuses the name with 400 because the name is an alias. The v5 connector route maps the name to the `kafka` sink runtime; the default build refuses it with 400 and names the `kafka` feature. The page checks registration and creation only. The pull path and the send path stay not verified.
- Date: 2026-11-08.

## DX2-050 item `kafka_producer`
- Input: docs harness check `POST /api/v1/connectors` kind `kafka_producer` (refused) and `POST /api/v1/connectors` type `kafka_producer`. No Kafka cluster ran in this task.
- Expected: a real Kafka cluster accepts the records through the broker rule path. Source: the `kafka` sink code comment in `crates/broker-connectors/src/kafka.rs`.
- Broker gave: not run. The v1 route refuses the name with 400 because the name is an alias. The v5 route maps the name to the `kafka` sink runtime; the default build refuses it with 400 and names the `kafka` feature. The page checks the refusal and the creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-050 item `kinesis`
- Input: docs harness check `POST /api/v1/connectors` kind `kinesis` and `POST /api/v1/connectors` type `kinesis`. No Amazon Kinesis stream ran in this task.
- Expected: a real Kinesis stream accepts the `PutRecords` batches through the broker rule path. Source: the `kinesis` sink code comment in `crates/broker-connectors-enterprise/src/kinesis.rs`.
- Broker gave: not run. Both routes gate the kind behind the `kinesis` feature; the default build refuses it with 400 and names the feature. The page checks the refusal and the creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-050 item `mqtt`
- Input: docs harness check `POST /api/v1/connectors` kind `mqtt` (refused) and `POST /api/v1/connectors` type `mqtt`. No remote MQTT broker ran in this task.
- Expected: a remote MQTT broker accepts the PUBLISH frames through the broker rule path. Source: the `mqtt_bridge` sink code comment in `crates/broker-connectors/src/mqtt_bridge.rs`.
- Broker gave: not run. The v1 route refuses `mqtt`; it accepts `mqtt_bridge`. The v5 route maps `mqtt` to the `mqtt_bridge` runtime and creates the connector in the default build. No message reached a remote broker. The page checks the refusal and the creation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-051 item `oci_streaming`
- Input: docs harness check `POST /api/v1/connectors` kind `oci_streaming` and `POST /api/v1/connectors` type `oci_streaming`, then one publish through a forwarding rule to a local loopback receiver. No OCI tenancy ran in this task.
- Expected: a real OCI Streaming stream accepts the signed `PutMessages` bodies through the broker rule path. Source: the OCI Streaming sink module comment in `crates/broker-connectors-enterprise/src/oci_streaming.rs`.
- Broker gave: the docs run sends one signed `PutMessages` body to a local receiver and prints `delivered`. The receiver checks the stream path, the signature header, and the base64 key and value. The real service, its signature check, offset commit, and key rotation stay not verified.
- Date: 2026-11-08.

## DX2-051 item `opents`
- Input: docs check `POST /api/v1/connectors` kind `opents` (refused) and `POST /api/v1/connectors` type `opents`, then one publish through a forwarding rule to a local HTTP receiver. No external OpenTSDB server ran in this task.
- Expected: a real OpenTSDB server stores the points through the broker rule path. Source: the OpenTSDB sink module comment in `crates/broker-connectors/src/opentsdb.rs`.
- Broker gave: the docs run sends one `/api/put?summary` point to a local receiver and prints `delivered`. The receiver checks the metric, the value, and the tag. The real server stays not verified.
- Date: 2026-11-08.

## DX2-051 item `pgsql`
- Input: docs check `POST /api/v1/connectors` kind `pgsql` (refused) and `POST /api/v1/connectors` type `pgsql`, then one publish through a forwarding rule to a local TCP listener. No PostgreSQL server ran in this task.
- Expected: a real PostgreSQL server accepts the fixed insert through the broker rule path. Source: the PostgreSQL sink module comment and the v5 `pgsql` branch in `crates/broker-api/src/v5/rules.rs`.
- Broker gave: the docs run reads the PostgreSQL startup message from a local listener and prints `connected`. The listener checks the user and the database. No server completes authentication or the insert. The insert stays not verified.
- Date: 2026-11-08.

## DX2-052 item `redshift`
- Input: docs harness check `POST /api/v1/connectors` kind `redshift` and `POST /api/v1/connectors` type `redshift`, then one publish through a forwarding rule to a local Data API receiver. No Redshift cluster ran in this task.
- Expected: a real Redshift database executes the inserted rows through the broker rule path. Source: the Redshift sink module comment in `crates/broker-connectors-enterprise/src/redshift.rs`.
- Broker gave: the docs run sends one signed `BatchExecuteStatement` body to a local receiver and prints `delivered`. The receiver checks the database, the workgroup, the SQL, the topic, the client id, and the payload, and answers `FINISHED` to the status poll. The real service, its SQL execution, and its signature check stay not verified.
- Date: 2026-11-08.

## DX2-052 item `s3`
- Input: docs harness check `POST /api/v1/connectors` kind `s3` and `POST /api/v1/connectors` type `s3`. No object store ran in this task.
- Expected: a real S3 or S3-compatible bucket accepts the `PutObject` bodies through the broker rule path. Source: the S3 sink module comment in `crates/broker-connectors/src/s3.rs`.
- Broker gave: not run. The default build refuses the kind with 400 and names the `s3` feature. A feature build creates the connector. No object reached a bucket. The page checks the refusal, the creation, and the bucket validation only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-052 item `s3_tables`
- Input: docs harness check `POST /api/v1/connectors` kind `s3_tables` and `POST /api/v1/connectors` type `s3_tables`, then one publish through a forwarding rule to a local S3 receiver. No S3 Tables service ran in this task.
- Expected: a real S3 Tables table accepts the gzip data files and the table commit through the broker rule path. Source: the S3 Tables sink module comment in `crates/broker-connectors-enterprise/src/s3_tables.rs`.
- Broker gave: the docs run sends one signed gzip data file to a local receiver and prints `delivered`. The receiver checks the partition path, the gzip body, the content type, and the signature header. The real service, the table commit, and its signature check stay not verified.
- Date: 2026-11-08.

## DX2-053 item `s3tables`
- Input: docs harness check `POST /api/v1/connectors` kind `s3tables` and `POST /api/v1/connectors` type `s3tables`. It sends one publish through a forwarding rule to a local S3 receiver. No S3 Tables service ran in this task.
- Expected: a real S3 Tables table accepts the gzip data files and the table commit through the broker rule path. Source: the S3 Tables sink module comment in `crates/broker-connectors-enterprise/src/s3_tables.rs`.
- Broker gave: the docs run sends one signed gzip data file to a local receiver and prints `delivered`. The receiver checks the partition path, the gzip body, the content type, and the signature header. The real service, the table commit, and its signature check stay not verified.
- Date: 2026-11-08.

## DX2-053 item `snowflake`
- Input: docs harness check `POST /api/v1/connectors` kind `snowflake` and `POST /api/v1/connectors` type `snowflake`. It sends one publish through a forwarding rule to a local rows receiver. No Snowflake account ran in this task.
- Expected: a real Snowflake account accepts the JSON row arrays and commits the offset token through the broker rule path. Source: the Snowflake sink module comment in `crates/broker-connectors-enterprise/src/snowflake.rs`.
- Broker gave: the docs run sends one rows request to a local receiver and prints `delivered`. The receiver checks the channel path, the RS256 JWT issuer and subject, the role header, and the row body. The real service, its authentication, and its row ingest stay not verified.
- Date: 2026-11-08.

## DX2-053 item `snowflake_streaming`
- Input: docs harness check `POST /api/v1/connectors` kind `snowflake_streaming` and `POST /api/v1/connectors` type `snowflake_streaming`. No Snowflake account ran in this task.
- Expected: a connector create stores the name through the broker management route. Source: the connector type registry in `crates/broker-config/src/lib.rs`.
- Broker gave: not run. Both connector routes refuse the name with 400 because it is not a connector type. The v5 actions route accepts the name, stores the posted type, and registers no live sink. The page checks the refusals and the action create only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-054 item `sqlserver`
- Input: docs harness check `POST /api/v1/connectors` kind `sqlserver` with the full config, and `POST /api/v1/connectors` type `sqlserver`. No SQL Server instance ran in this task.
- Expected: a real SQL Server instance accepts the typed rows through the broker rule path. Source: the MSSQL sink module comment in `crates/broker-connectors-enterprise/src/mssql.rs`.
- Broker gave: not run. Creation validates the settings and opens no socket. The page checks creation, the aliases, and the empty-host refusal only. The send path stays not verified.
- Date: 2026-11-08.

## DX2-054 item `tablestore`
- Input: docs harness check `POST /api/v1/connectors` kind `tablestore` and `POST /api/v1/connectors` type `tablestore`, then one publish through a forwarding rule to a local OTS receiver. No Alibaba Cloud instance ran in this task.
- Expected: a real Tablestore instance accepts the signed `BatchWriteRow` bodies through the broker rule path. Source: the Tablestore sink module comment in `crates/broker-connectors-enterprise/src/tablestore.rs`.
- Broker gave: the docs run sends one signed `BatchWriteRow` body to a local receiver and prints `delivered`. The receiver checks the path, the headers, the signature, and the row body. The real service and its own signature check stay not verified.
- Date: 2026-11-08.

## DX2-054 item `test`
- Input: docs harness check `POST /api/v1/connectors` kind `test` (refused) and `POST /api/v1/connectors` type `test`, plus a rule that forwards one published message to the connector.
- Expected: the broker log holds one INFO line `connector event` with the topic, the QoS, and the payload preview. Source: the console logger sink in `crates/broker-connectors/src/lib.rs`.
- Broker gave: the v1 route answers 400 with `unknown connector kind`. The v5 route answers 201 and registers the console logger sink. The docs harness reads no broker log file. The page checks the refusal, the creation, and the rule action counter only. The log line text stays not verified.
- Date: 2026-11-08.

## DX2-055 item `timescale`
- Input: docs harness check `POST /api/v1/connectors` kind `timescale` with the full config, and `POST /api/v1/connectors` type `timescale`. No TimescaleDB instance ran in this task.
- Expected: a real TimescaleDB instance accepts the bound hypertable rows through the broker rule path. Source: the TimescaleDB sink module comment in `crates/broker-connectors/src/timescaledb.rs`.
- Broker gave: the v1 route answers 201 and registers the `timescaledb` runtime. The v5 route answers 201, stores the posted type, and registers no live sink, so it reads back `disconnected`. Creation validates only and writes no row. The send path stays not verified.
- Date: 2026-11-08.

## DX2-055 item `timestream`
- Input: docs harness check `POST /api/v1/connectors` kind `timestream` and `POST /api/v1/connectors` type `timestream`, then one publish through a forwarding rule to a local ingest receiver. No Amazon Timestream service ran in this task.
- Expected: the real Timestream service accepts the signed `WriteRecords` bodies through the broker rule path. Source: the Timestream sink module comment in `crates/broker-connectors-enterprise/src/timestream.rs`.
- Broker gave: the docs run sends one signed `WriteRecords` body to a local receiver and prints `delivered`. The receiver checks the target, the content type, the SigV4 signature, and the record body. The real service and its own signature check stay not verified.
- Date: 2026-11-08.

## DX2-055 item `webhook`
- Input: docs harness check `POST /api/v1/connectors` kind `webhook` with auth, a custom header, a URL template, and a signature. Also check `POST /api/v1/connectors` type `webhook` with a URL. Then publish once for each connector through a forwarding rule to a local receiver. No external HTTPS receiver ran in this task.
- Expected: an external HTTPS receiver accepts the requests and checks the HMAC signature. Source: the HTTP sink module comment in `crates/broker-connectors/src/http.rs`.
- Broker gave: the docs run sends the two requests to a local HTTP receiver and prints `delivered`. The receiver checks the v1 path, auth header, custom header, HMAC-SHA256 signature, and body. It checks the v5 path, topic header, QoS header, and body. The HTTPS path and a third-party signature check stay not verified.
- Date: 2026-11-08.

## DX2-056 item `session.keep_alive_grace`
- Input: the configuration in `docs/_examples/config/session.keep_alive_grace.toml` and this action: Read `GET /api/v1/configs/global_zone`.
- Expected: The live global zone reports the configured keepalive multiplier 5.0. Source: `crates/broker-node/src/native.rs` sets the keepalive deadline with a fixed 1.5 multiplier and does not read this field.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 5, in <module>
AssertionError: 1.5`.
- Date: 2026-11-09.

## DX2-056 item `session.max_inflight_messages`
- Input: the configuration in `docs/_examples/config/session.max_inflight_messages.toml` and this action: Connect a v5 client and read `GET /api/v1/clients/<id>`.
- Expected: A new session reports the configured inflight maximum of five. Source: The schema documents the field at `crates/broker-config/src/schema.rs`, and the live window is set in `crates/broker-node/src/main.rs`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 5, in <module>
AssertionError: 100`.
- Date: 2026-11-09.

## DX2-056 item `delayed.max_secs`
- Input: the configuration in `docs/_examples/config/delayed.max_secs.toml` and this action: Publish one `$delayed/1/...` and one `$delayed/10/...` message, then read the subscriber and the log.
- Expected: A one-second deferral arrives, and a ten-second deferral above the cap is dropped with a warning. Source: `crates/broker-node/src/main.rs` applies the bound, and `crates/broker-delayed/src/lib.rs` drops a request above it.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `gateway.coap_bind`
- Input: the configuration in `docs/_examples/config/gateway.coap_bind.toml` and this action: Send a CoAP POST to `/ps/docs/coap` and read the MQTT subscriber.
- Expected: A CoAP POST to `/ps/docs/coap` publishes on topic `docs/coap`, and a subscriber receives the payload. Source: `crates/broker-node/src/main.rs` binds the UDP gateway when the setting is not empty.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `logging.level`
- Input: the configuration in `docs/_examples/config/logging.level.toml` and this action: Start the broker and read its log file.
- Expected: At the info level, the broker log holds the startup info line. Source: `crates/broker-node/src/main.rs` starts the log output at the configured level.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `node.brokerlink_bind`
- Input: the configuration in `docs/_examples/config/node.brokerlink_bind.toml` and this action: Dial the configured address, then connect one MQTT client to the kernel.
- Expected: No socket listens on the configured address, and the kernel still serves MQTT. Source: `crates/broker-node/src/main.rs` warns about the deprecated setting and starts no edge socket.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `node.data_dir`
- Input: the configuration in `docs/_examples/config/node.data_dir.toml` and this action: Read the node list with `GET /api/v1/nodes` and check the directory.
- Expected: The node reports the configured state directory and the broker creates it. Source: `crates/broker-node/src/main.rs` loads the registry and the offline store from the configured directory at boot.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `node.id`
- Input: the configuration in `docs/_examples/config/node.id.toml` and this action: Read the node list with `GET /api/v1/nodes`.
- Expected: The v5 nodes list names the configured node `docs-node-7`. Source: `crates/broker-node/src/main.rs` fixes the node name at boot, and `crates/broker-api/src/v5/nodes.rs` renders it.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `observability.monitor_sample_secs`
- Input: the configuration in `docs/_examples/config/observability.monitor_sample_secs.toml` and this action: Wait two seconds and read `GET /api/v1/monitor`.
- Expected: The monitor list grows past one sample within three seconds at a one-second interval. Source: `crates/broker-node/src/main.rs` starts the sampler at the configured interval.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `persistence.stream_dir`
- Input: the configuration in `docs/_examples/config/persistence.stream_dir.toml` and this action: Publish one message and read the journal files in the configured directory.
- Expected: The configured directory holds a journal file with the published payload. Source: `crates/broker-node/src/main.rs` opens the journal when the setting is not empty.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.max_offline_queue`
- Input: the configuration in `docs/_examples/config/session.max_offline_queue.toml` and this action: Detach a v5 session, publish six QoS 1 messages, and read `GET /api/v1/clients/<id>`.
- Expected: A detached durable session keeps at most the configured three queued messages. Source: `crates/broker-node/src/main.rs` applies the bound to the session manager before any listener binds.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.max_packet_size`
- Input: the configuration in `docs/_examples/config/session.max_packet_size.toml` and this action: Connect a v5 client, read CONNACK property 0x27, then publish an oversize packet.
- Expected: The v5 CONNACK advertises 2048 bytes, and an oversize publish closes the connection. Source: `crates/broker-node/src/main.rs` applies the cap, and `crates/broker-node/src/native.rs` enforces the read limit.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.max_qos0_backlog`
- Input: the configuration in `docs/_examples/config/session.max_qos0_backlog.toml` and this action: Flood a stalled QoS 0 subscriber and read `GET /api/v1/metrics`.
- Expected: A flood to a subscriber that stops reading sheds QoS 0 frames, so the shed counter is above zero. Source: `crates/broker-node/src/main.rs` applies the bound, and `crates/broker-router/src/lib.rs` sheds the oldest frame past it.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.max_qos1_inflight`
- Input: the configuration in `docs/_examples/config/session.max_qos1_inflight.toml` and this action: Publish ten QoS 1 messages to a subscriber that does not acknowledge them, then read `GET /api/v1/clients/<id>`.
- Expected: The live session reports the configured window of five, and ten unacknowledged messages spill past it. Source: `crates/broker-node/src/main.rs` applies the window to the session manager before any listener binds.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.max_qos1_spill`
- Input: the configuration in `docs/_examples/config/session.max_qos1_spill.toml` and this action: Publish 150 QoS 1 messages to a subscriber that does not acknowledge them, then read `GET /api/v1/clients/<id>`.
- Expected: A session with the default window of 100 and a spill of two tracks at most 102 unacknowledged messages. Source: `crates/broker-node/src/main.rs` applies the spill bound to the session manager before any listener binds.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.max_session_expiry_secs`
- Input: the configuration in `docs/_examples/config/session.max_session_expiry_secs.toml` and this action: Connect a v5 client with session expiry 3600 and read `GET /api/v1/clients/<id>`.
- Expected: A v5 client that asks for 3600 seconds gets the configured cap of 60 seconds. Source: `crates/broker-node/src/main.rs` applies the cap, and `crates/broker-api/src/v5/clients.rs` reports the stored value.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-056 item `session.topic_alias_maximum`
- Input: the configuration in `docs/_examples/config/session.topic_alias_maximum.toml` and this action: Connect a v5 client and read the CONNACK property 0x22.
- Expected: The v5 CONNACK advertises Topic Alias Maximum 5. Source: `crates/broker-node/src/main.rs` applies the value, and `crates/broker-node/src/native.rs` writes it into CONNACK.
- Broker gave: `binary indramqtt is missing`.
- Date: 2026-11-09.

## DX2-057 item `licence.install_file`
- Input: the configuration in `docs/_examples/config/licence.install_file.toml` and this action: Start the broker with an install file path and check that it runs.
- Expected: The broker installs the licence token from the given path and exits. Source: `crates/broker-config/src/schema.rs` documents `licence.install_file` as the path to install the licence token from and exit.
- Broker gave: `broker exited at boot: Error: "cannot read licence file /tmp/docs-licence-install.key: No such file or directory (os error 2)"
; broker log: Error: "cannot read licence file /tmp/docs-licence-install.key: No such file or directory (os error 2)"
`.
- Date: 2026-11-09.

## DX2-057 item `licence.license_file`
- Input: the configuration in `docs/_examples/config/licence.license_file.toml` and this action: Start the broker with a license file path and check that `/healthz` answers OK.
- Expected: The broker accepts the license key file path and starts. Source: `crates/broker-config/src/schema.rs` documents `licence.license_file` as the path to the enterprise cryptographic license key file.
- Broker gave: `broker exited at boot: Error: Load { file: "/tmp/dx-config-uxp_5hf1/cfg/conf.d/99-example.toml", reason: "`licence.license_file` value \"/tmp/docs-license.key\" is not supported in this release: the broker keeps the stored licence and never reads this path (field `licence.license_file`)" }
; broker log: Error: Load { file: "/tmp/dx-config-uxp_5hf1/cfg/conf.d/99-example.toml", reason: "`licence.license_file` value \"/tmp/docs-license.key\" is not supported in this release: the broker keeps the stored licence and never reads this path (field `licence.license_file`)" }
`.
- Date: 2026-11-09.

## DX2-057 item `licence.request_out`
- Input: the configuration in `docs/_examples/config/licence.request_out.toml` and this action: Start the broker with a request output path and check that the request file exists.
- Expected: The broker writes the installation licence request to the given path and exits. Source: `crates/broker-config/src/schema.rs` documents `licence.request_out` as the path to write the installation licence request to and exit.
- Broker gave: `broker exited at boot: Licence request written to /tmp/docs-licence-request.json
Licence request for installation '02c8e234ddf60e04f2f3de7c60d701bddcca220f5f04d02ee4f71457aca84fd4af' (product 0.1.0): max_nodes=3, features=[clustering]. Send this file to sales to receive a licence bound to this installation.
; broker log: Licence request written to /tmp/docs-licence-request.json
Licence request for installation '02c8e234ddf60e04f2f3de7c60d701bddcca220f5f04d02ee4f71457aca84fd4af' (product 0.1.0): max_nodes=3, features=[clustering]. Send this file to sales to receive a licence bound to this installation.
`.
- Date: 2026-11-09.

## DX2-057 item `licence.trusted_keys_path`
- Input: the configuration in `docs/_examples/config/licence.trusted_keys_path.toml` and this action: Start the broker with a trusted keys path and check that `/healthz` answers OK.
- Expected: The broker accepts the trusted keys path and starts. Source: `crates/broker-config/src/schema.rs` documents `licence.trusted_keys_path` as trusted licence-signing keys: a JSON file or directory of JSON files.
- Broker gave: `broker exited at boot: Error: "cannot load trusted licence keys from /tmp/docs-trusted-keys.json: cannot open trusted keys at /tmp/docs-trusted-keys.json: No such file or directory (os error 2)"
; broker log: Error: "cannot load trusted licence keys from /tmp/docs-trusted-keys.json: cannot open trusted keys at /tmp/docs-trusted-keys.json: No such file or directory (os error 2)"
`.
- Date: 2026-11-09.

## DX2-057 item `licence.license_key`
- Input: the configuration in `docs/_examples/config/licence.license_key.toml` and this action: Start the broker with a license key and check that `/healthz` answers OK.
- Expected: The broker installs the enterprise license key at boot. Source: `crates/broker-node/src/main.rs` installs the file value into the licence store, and a bad key refuses boot.
- Broker gave: `broker exited at boot: Error: "licence.license_key install refused: malformed: unsupported licence token format (expected INDRA-ENT-V2)"; broker log: Error: "licence.license_key install refused: malformed: unsupported licence token format (expected INDRA-ENT-V2)"`.
- Date: 2026-11-09.

## DX2-062 item `jwks.issuer`
- Input: the configuration in `docs/_examples/config/jwks.issuer.toml` and this action: Connect with a JWT while the endpoint carries the configured issuer.
- Expected: A token that carries the configured issuer verifies against the live endpoint and the CONNECT succeeds. Source: `crates/broker-auth/src/jwks.rs` checks `iss` after signature verification against a cached key from the endpoint.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.audience`
- Input: the configuration in `docs/_examples/config/jwks.audience.toml` and this action: Connect with a JWT while the endpoint carries the configured audience.
- Expected: A token that carries the configured audience verifies against the live endpoint and the CONNECT succeeds. Source: `crates/broker-auth/src/jwks.rs` checks `aud` after signature verification against a cached key from the endpoint.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.refresh_period_secs`
- Input: the configuration in `docs/_examples/config/jwks.refresh_period_secs.toml` and this action: Connect with a JWT while the endpoint refreshes on a two-minute period.
- Expected: The background refresh keeps keys fresh on the configured period and a token verifies against the live endpoint. Source: `crates/broker-auth/src/jwks.rs` spawns the background refresh with `refresh_period_secs`, and CONNECT verifies against cached keys.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.fetch_timeout_ms`
- Input: the configuration in `docs/_examples/config/jwks.fetch_timeout_ms.toml` and this action: Connect with a JWT while one fetch may take three seconds.
- Expected: One fetch completes within the configured timeout against the live endpoint and the CONNECT succeeds. Source: `crates/broker-auth/src/jwks.rs` bounds each JWKS fetch with `fetch_timeout_ms` before it stores the keys.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.refresh_timeout_ms`
- Input: the configuration in `docs/_examples/config/jwks.refresh_timeout_ms.toml` and this action: Connect with a JWT while the CONNECT may wait three seconds for the refresh.
- Expected: A CONNECT waits up to the configured refresh bound while the live endpoint answers, then succeeds. Source: `crates/broker-auth/src/jwks.rs` polls the cache until `refresh_timeout_ms` while a fetch is in flight.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.cache_max_keys`
- Input: the configuration in `docs/_examples/config/jwks.cache_max_keys.toml` and this action: Connect with a JWT while the cache holds sixteen keys.
- Expected: The live endpoint serves rotation keys, the cache holds sixteen of them, and a token verifies. Source: `crates/broker-auth/src/jwks.rs` truncates each refresh to `cache_max_keys` entries sorted by key id.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.cache_ttl_secs`
- Input: the configuration in `docs/_examples/config/jwks.cache_ttl_secs.toml` and this action: Connect with a JWT while a cached key stays valid for two minutes.
- Expected: A cached key stays valid for two minutes against the live endpoint and a token verifies. Source: `crates/broker-auth/src/jwks.rs` treats entries older than `cache_ttl_secs` as a miss and refreshes them.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.clock_skew_secs`
- Input: the configuration in `docs/_examples/config/jwks.clock_skew_secs.toml` and this action: Connect with a JWT while the broker tolerates thirty seconds of drift.
- Expected: A token near expiry verifies against the live endpoint within the configured skew, and the CONNECT succeeds. Source: `crates/broker-auth/src/jwks.rs` applies `clock_skew_secs` as leeway to the token time checks.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `jwks.ca_cert`
- Input: the configuration in `docs/_examples/config/jwks.ca_cert.toml` and this action: Connect with a JWT while the broker trusts the private issuer CA.
- Expected: A token verifies against the private issuer that the configured CA signs, and the CONNECT succeeds. Source: `crates/broker-node/src/main.rs` hands `jwks.ca_cert` to the JWKS client as the extra trusted CA file.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 13, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `dbauth.connect_timeout_ms`
- Input: the configuration in `docs/_examples/config/dbauth.connect_timeout_ms.toml` and this action: Connect with a password while a database connect may take two seconds.
- Expected: A lookup reaches the live database within the configured connect bound and the CONNECT succeeds. Source: `crates/broker-auth/src/db.rs` bounds each source connect with `connect_timeout_ms` before it fails closed.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 12, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `dbauth.read_timeout_ms`
- Input: the configuration in `docs/_examples/config/dbauth.read_timeout_ms.toml` and this action: Connect with a password while one lookup may take two seconds.
- Expected: One lookup round-trip completes within the configured read bound and the CONNECT succeeds. Source: `crates/broker-auth/src/db.rs` bounds each authentication lookup with `read_timeout_ms` before it fails closed.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 12, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `dbauth.cache_size`
- Input: the configuration in `docs/_examples/config/dbauth.cache_size.toml` and this action: Connect twice with a password while the cache holds 512 verdicts.
- Expected: A second CONNECT with the same credentials hits the verdict cache and succeeds without a new lookup. Source: `crates/broker-auth/src/db.rs` keeps at most `cache_size` verdicts per source behind `cache_ttl_secs`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 16, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `dbauth.cache_ttl_secs`
- Input: the configuration in `docs/_examples/config/dbauth.cache_ttl_secs.toml` and this action: Connect twice with a password while a verdict stays valid for thirty seconds.
- Expected: A cached verdict stays valid for thirty seconds and a second CONNECT succeeds without a new lookup. Source: `crates/broker-auth/src/db.rs` treats cache entries older than `cache_ttl_secs` as a miss.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 16, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `webhook.pool_size`
- Input: the configuration in `docs/_examples/config/webhook.pool_size.toml` and this action: Connect with a password while the pool holds four requests.
- Expected: The endpoint verdict allows the CONNECT while four concurrent requests share the pool. Source: `crates/broker-node/src/main.rs` hands `webhook.pool_size` to the webhook client, and `crates/broker-auth/src/webhook.rs` permits that many in-flight checks.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 12, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `webhook.timeout_ms`
- Input: the configuration in `docs/_examples/config/webhook.timeout_ms.toml` and this action: Connect with a password while one request may take three seconds.
- Expected: One endpoint round-trip completes within the configured timeout and the CONNECT succeeds. Source: `crates/broker-auth/src/webhook.rs` bounds each verdict request with `timeout_ms` before it fails closed.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 12, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `webhook.breaker_reset_ms`
- Input: the configuration in `docs/_examples/config/webhook.breaker_reset_ms.toml` and this action: Open the breaker with a denied CONNECT, then connect again after the reset wait.
- Expected: An open breaker admits one probe after the configured wait, and the CONNECT succeeds when the endpoint answers. Source: `crates/broker-auth/src/webhook.rs` moves an open breaker to half-open after `breaker_reset_ms` and admits one probe.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 18, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `webhook.cache_size`
- Input: the configuration in `docs/_examples/config/webhook.cache_size.toml` and this action: Connect twice with a password while the cache holds 512 verdicts.
- Expected: A second CONNECT with the same credentials hits the verdict cache and succeeds without a new request. Source: `crates/broker-auth/src/webhook.rs` keeps at most `cache_size` verdicts and serves hits without network use.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 16, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-062 item `webhook.cache_ttl_secs`
- Input: the configuration in `docs/_examples/config/webhook.cache_ttl_secs.toml` and this action: Connect twice with a password while a verdict stays valid for thirty seconds.
- Expected: A cached verdict stays valid for thirty seconds and a second CONNECT succeeds without a new request. Source: `crates/broker-auth/src/webhook.rs` drops cache entries older than `cache_ttl_secs` on read.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 16, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-11-09.

## DX2-059 item `listeners.tcp.backlog`
- Input: the configuration in `docs/_examples/config/listeners.tcp.backlog.toml` and this action: Read the live listener value for the configured accept queue.
- Expected: The live listener reports the configured accept queue 2048. Source: `crates/broker-node/src/native.rs` passes the file value to the socket at bind.
- Broker gave: `GET /api/v1/listeners/tcp:default` returns 200. The body holds no `backlog` field. `detail_json` omits backlog for built-in rows and `tcp_options` is None.
- Date: 2026-11-10.

## DX2-059 item `listeners.api.enabled`
- Input: the configuration in `docs/_examples/config/listeners.api.enabled.toml` and this action: Dial the API port and the MQTT port with the API off.
- Expected: With the API off, the health endpoint refuses and MQTT accepts. Source: `crates/broker-node/src/main.rs` opens no socket when the flag is false.
- Broker gave: The docs runner waits for `/healthz` on the API port. A run with the flag off never reaches the action. The broker opens no API socket per `main.rs:12192`.
- Date: 2026-11-10.

## DX2-063 item `quotas.default_max_connections`
- Input: the configuration in `docs/_examples/config/quotas.default_max_connections.toml` and this action: Connect one client per username with a default cap of one.
- Expected: With a default cap of one, the second connection of a second username is refused. Source: `crates/broker-config/src/schema.rs` documents the default cap, but no CONNECT path reads it: per-user quotas stay unlimited unless the user row sets them.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0000')`.
- Date: 2026-11-11.

## DX2-063 item `quotas.default_max_publish_rate`
- Input: the configuration in `docs/_examples/config/quotas.default_max_publish_rate.toml` and this action: Publish a burst of ten and count the deliveries with a default rate of one.
- Expected: With a default rate of one message per second, a burst of ten loses most messages. Source: `crates/broker-config/src/schema.rs` documents the default rate, but no publish path reads it: per-user quotas stay unlimited unless the user row sets them.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 34, in <module>
AssertionError: 10`.
- Date: 2026-11-11.

## DX2-063 item `quotas.burst_multiplier`
- Input: the configuration in `docs/_examples/config/quotas.burst_multiplier.toml` and this action: Publish a burst of sixty and count the deliveries with a multiplier of 1.0.
- Expected: With a rate of ten and a burst multiplier of 1.0, a burst of sixty delivers only about ten. Source: `crates/broker-config/src/schema.rs` documents the burst multiplier, but no publish path reads it: the per-user burst defaults to the rate itself.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 34, in <module>
AssertionError: 60`.
- Date: 2026-11-11.

## DX2-072 item `indramqtt_dead_mailbox_dropped_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_dead_mailbox_dropped_total.toml` and this action: Publish a message and check `indramqtt_dead_mailbox_dropped_total`.
- Expected: indramqtt_dead_mailbox_dropped_total increments to at least 1 when its condition occurs. Source: `crates/broker-router/src/lib.rs` increments `dead_mailbox_dropped` only when a shard mailbox receiver is closed.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_dead_mailbox_dropped_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_detached_clean_dropped_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_detached_clean_dropped_total.toml` and this action: Disconnect a clean subscriber, publish, and check `indramqtt_detached_clean_dropped_total`.
- Expected: indramqtt_detached_clean_dropped_total increments to at least 1 when its condition occurs. Source: `crates/broker-node/src/main.rs` increments `detached_clean_dropped` only when routing hits a detached clean session.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_detached_clean_dropped_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_puback_deferred_released_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_puback_deferred_released_total.toml` and this action: Publish QoS 1 and check `indramqtt_puback_deferred_released_total`.
- Expected: indramqtt_puback_deferred_released_total increments to at least 1 when its condition occurs. Source: `crates/broker-observability/src/lib.rs` defines `inc_puback_deferred_released`; no runtime call site exists in `broker-node`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_puback_deferred_released_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_puback_deferred_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_puback_deferred_total.toml` and this action: Publish QoS 1 to an offline durable subscriber and check `indramqtt_puback_deferred_total`.
- Expected: indramqtt_puback_deferred_total increments to at least 1 when its condition occurs. Source: `crates/broker-node/src/main.rs` increments `puback_deferred` only when offline persistence fails.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_puback_deferred_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_rule_spill_dropped_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_rule_spill_dropped_total.toml` and this action: Start broker and check `indramqtt_rule_spill_dropped_total`.
- Expected: indramqtt_rule_spill_dropped_total increments to at least 1 when its condition occurs. Source: `crates/broker-rules/src/lib.rs` increments `rule_spill_dropped` only when spill refuses an overflow event.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_rule_spill_dropped_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_rule_spill_spilled_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_rule_spill_spilled_total.toml` and this action: Start broker with `rules_engine.spill_dir` and check `indramqtt_rule_spill_spilled_total`.
- Expected: indramqtt_rule_spill_spilled_total increments to at least 1 when its condition occurs. Source: `crates/broker-rules/src/lib.rs` increments `rule_spill_spilled` only when `try_push` overflows the 1024-entry rule input channel.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_rule_spill_spilled_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_transport_send_failed_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_transport_send_failed_total.toml` and this action: Publish a message and check `indramqtt_transport_send_failed_total`.
- Expected: indramqtt_transport_send_failed_total increments to at least 1 when its condition occurs. Source: `crates/broker-node/src/link_harness.rs` increments `transport_send_failed` only on a BrokerLink socket write failure.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_transport_send_failed_total remained 0`.
- Date: 2026-12-02.

## DX2-072 item `indramqtt_unknown_conn_dropped_total`

- Input: the configuration in `docs/_examples/metrics/indramqtt_unknown_conn_dropped_total.toml` and this action: Publish a message and check `indramqtt_unknown_conn_dropped_total`.
- Expected: indramqtt_unknown_conn_dropped_total increments to at least 1 when its condition occurs. Source: `crates/broker-router/src/lib.rs` increments `unknown_conn_dropped` only on an internal `conn_id` table miss.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 14, in <module>
AssertionError: indramqtt_unknown_conn_dropped_total remained 0`.
- Date: 2026-12-02.

## DX2-061 item `ldap.base_dn`

- Input: the configuration in `docs/_examples/config/ldap.base_dn.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Search under base_dn and accept a valid directory user. Source: `crates/broker-auth/src/ldap.rs` searches under `base_dn` for the connecting user.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.bind_dn`

- Input: the configuration in `docs/_examples/config/ldap.bind_dn.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Bind with bind_dn and accept a valid directory user. Source: `crates/broker-auth/src/ldap.rs` binds as `bind_dn` before searching.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.bind_password`

- Input: the configuration in `docs/_examples/config/ldap.bind_password.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Bind with bind_password and accept a valid directory user. Source: `crates/broker-auth/src/ldap.rs` supplies `bind_password` for the service bind.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.user_filter`

- Input: the configuration in `docs/_examples/config/ldap.user_filter.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Locate the user with user_filter and accept a valid directory user. Source: `crates/broker-auth/src/ldap.rs` substitutes `{username}` in `user_filter`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.group_attribute`

- Input: the configuration in `docs/_examples/config/ldap.group_attribute.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Read group_attribute and accept a directory member. Source: `crates/broker-auth/src/ldap.rs` reads `group_attribute` from the user entry.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.required_group`

- Input: the configuration in `docs/_examples/config/ldap.required_group.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Check required_group and accept a directory member. Source: `crates/broker-auth/src/ldap.rs` verifies `required_group` membership.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.ca_cert_path`

- Input: the configuration in `docs/_examples/config/ldap.ca_cert_path.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Verify the ldaps:// server against ca_cert_path and accept a valid user. Source: `crates/broker-auth/src/ldap.rs` adds `ca_cert_path` to TLS roots for `ldaps://`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.pool_size`

- Input: the configuration in `docs/_examples/config/ldap.pool_size.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Authenticate through a bounded pool of 4 concurrent directory slots. Source: `crates/broker-auth/src/ldap.rs` bounds concurrent directory binds with `pool_size`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.connect_timeout_ms`

- Input: the configuration in `docs/_examples/config/ldap.connect_timeout_ms.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Connect to the live directory within connect_timeout_ms and accept a valid user. Source: `crates/broker-auth/src/ldap.rs` bounds TCP/TLS connect with `connect_timeout_ms`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `ldap.read_timeout_ms`

- Input: the configuration in `docs/_examples/config/ldap.read_timeout_ms.toml` and this action: Connect with directory credentials while no LDAP server runs in the docs sandbox.
- Expected: Complete directory bind and search within read_timeout_ms and accept a valid user. Source: `crates/broker-auth/src/ldap.rs` bounds each bind/search round-trip with `read_timeout_ms`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0004')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.keytab_path`

- Input: the configuration in `docs/_examples/config/kerberos.keytab_path.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Load the keytab and accept a valid Kerberos AP-REQ token. Source: `crates/broker-auth/src/kerberos.rs` loads the service key from `keytab_path`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.service_principal`

- Input: the configuration in `docs/_examples/config/kerberos.service_principal.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Match the ticket service principal and accept a valid Kerberos token. Source: `crates/broker-auth/src/kerberos.rs` matches `service_principal` against the keytab and ticket.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.realm`

- Input: the configuration in `docs/_examples/config/kerberos.realm.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Verify the service realm and accept a valid Kerberos token. Source: `crates/broker-auth/src/kerberos.rs` checks the service realm against `realm`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.allowed_realms`

- Input: the configuration in `docs/_examples/config/kerberos.allowed_realms.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Accept a valid Kerberos token from an allowed client realm. Source: `crates/broker-auth/src/kerberos.rs` restricts client principals to `allowed_realms`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.clock_skew_secs`

- Input: the configuration in `docs/_examples/config/kerberos.clock_skew_secs.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Validate ticket timestamps within clock_skew_secs and accept a valid token. Source: `crates/broker-auth/src/kerberos.rs` applies `clock_skew_secs` to ticket and authenticator timestamps.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.role_map`

- Input: the configuration in `docs/_examples/config/kerberos.role_map.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Map the verified principal role via role_map and accept the CONNECT. Source: `crates/broker-auth/src/kerberos.rs` maps verified principals using `role_map`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.

## DX2-061 item `kerberos.replay_max_entries`

- Input: the configuration in `docs/_examples/config/kerberos.replay_max_entries.toml` and this action: Connect with a Kerberos AP-REQ-shaped password while no keytab or KDC runs in the docs sandbox.
- Expected: Track authenticators in a bounded replay cache of 256 entries and accept a fresh token. Source: `crates/broker-auth/src/kerberos.rs` bounds the authenticator replay cache to `replay_max_entries`.
- Broker gave: `Traceback (most recent call last):
  File "<stdin>", line 23, in <module>
AssertionError: (32, '0005')`.
- Date: 2026-12-02.
## DX2-056 item `gateway.coap_allow_insecure_network`

- Input: the configuration in `docs/_examples/config/gateway.coap_allow_insecure_network.toml` and this action: Send a CoAP POST to `/ps/docs/coap` and read the MQTT subscriber.
- Expected: With the value true, the gateway binds a non-loopback address, and a CoAP POST still reaches an MQTT subscriber. With false, the kernel refuses that bind. Source: `crates/broker-node/src/coap_auth.rs` check_coap_bind refuses a non-loopback bind unless the value is true.
- Broker gave: the broker started and the gateway listened on the non-loopback address, but the probe MQTT connect was refused with reason code 0x87 (not authorized). The `gateway.coap_bind` example gives the same refusal on the base commit, so the cause is the probe login, not this setting. A direct boot check passes: with `true` the log shows `CoAP gateway listening on 0.0.0.0`; with `false` the kernel exits 1 with the loopback error.
- Date: 2026-12-01.

## Consolidated /api/v1 operations pending live verification (API4-02b)

## `GET /api/v1/action_types`
- Operation id: `getActionTypes`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/actions`
- Operation id: `listActions`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/actions`
- Operation id: `createAction`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/actions/{id}`
- Operation id: `deleteAction`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/actions/{id}`
- Operation id: `getAction`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/actions/{id}`
- Operation id: `updateAction`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/actions/{id}/enable/{enable}`
- Operation id: `setActionEnabled`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/actions/{id}/metrics`
- Operation id: `getActionMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/actions/{id}/metrics/reset`
- Operation id: `resetActionMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/actions/{id}/{operation}`
- Operation id: `runActionOperation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/actions_probe`
- Operation id: `probeAction`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/actions_summary`
- Operation id: `getActionsSummary`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/ai/completion_profiles`
- Operation id: `listAiCompletionProfiles`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/ai/completion_profiles`
- Operation id: `createAiCompletionProfile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/ai/completion_profiles/{name}`
- Operation id: `deleteAiCompletionProfile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/ai/completion_profiles/{name}`
- Operation id: `getAiCompletionProfile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/ai/completion_profiles/{name}`
- Operation id: `updateAiCompletionProfile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/ai/models`
- Operation id: `listAiModels`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/ai/providers`
- Operation id: `listAiProviders`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/ai/providers`
- Operation id: `createAiProvider`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/ai/providers/{name}`
- Operation id: `deleteAiProvider`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/ai/providers/{name}`
- Operation id: `getAiProvider`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/ai/providers/{name}`
- Operation id: `updateAiProvider`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/ai/providers/{name}/models`
- Operation id: `listAiProviderModels`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/alarms`
- Operation id: `clearAlarms`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/alarms`
- Operation id: `listAlarms`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/alarms/force_deactivate`
- Operation id: `forceDeactivateAlarms`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/api_key`
- Operation id: `listApiKeys`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/api_key`
- Operation id: `createApiKey`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/api_key/{name}`
- Operation id: `deleteApiKey`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/api_key/{name}`
- Operation id: `getApiKey`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/api_key/{name}`
- Operation id: `updateApiKey`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/api_key_scopes`
- Operation id: `listApiKeyScopes`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/audit`
- Operation id: `listAuditLogs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication`
- Operation id: `listAuthnChain`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authentication`
- Operation id: `createAuthnChain`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authentication/node_cache/reset`
- Operation id: `resetAuthnNodeCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication/node_cache/status`
- Operation id: `getAuthnNodeCacheStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authentication/order`
- Operation id: `replaceAuthnOrder`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication/settings`
- Operation id: `getAuthnSettings`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authentication/settings`
- Operation id: `putAuthnSettings`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authentication/{id}`
- Operation id: `deleteAuthnEntry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication/{id}`
- Operation id: `getAuthnEntry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authentication/{id}`
- Operation id: `putAuthnEntry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authentication/{id}/import_users`
- Operation id: `importAuthnUsers`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authentication/{id}/metrics/reset`
- Operation id: `resetAuthnMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authentication/{id}/position/{position}`
- Operation id: `moveAuthnPosition`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication/{id}/status`
- Operation id: `getAuthnStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication/{id}/users`
- Operation id: `listAuthnUsers`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authentication/{id}/users`
- Operation id: `createAuthnUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authentication/{id}/users/{user_id}`
- Operation id: `deleteAuthnUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authentication/{id}/users/{user_id}`
- Operation id: `getAuthnUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authentication/{id}/users/{user_id}`
- Operation id: `updateAuthnUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/cache`
- Operation id: `clearAuthzCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/node_cache`
- Operation id: `getAuthzNodeCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authorization/node_cache`
- Operation id: `putAuthzNodeCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/node_cache/reset`
- Operation id: `resetAuthzNodeCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/node_cache/status`
- Operation id: `getAuthzNodeCacheStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/settings`
- Operation id: `getAuthzSettings`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authorization/settings`
- Operation id: `putAuthzSettings`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources`
- Operation id: `listAuthzSources`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources`
- Operation id: `createAuthzSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/sources/built_in_database/rules`
- Operation id: `clearBuiltInAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/built_in_database/rules`
- Operation id: `listBuiltInAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/built_in_database/rules`
- Operation id: `createBuiltInAuthzRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/sources/built_in_database/rules/all`
- Operation id: `clearCatchAllAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/built_in_database/rules/all`
- Operation id: `listCatchAllAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/built_in_database/rules/all`
- Operation id: `replaceCatchAllAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/built_in_database/rules/clients`
- Operation id: `listClientAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/built_in_database/rules/clients`
- Operation id: `createClientAuthzRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/sources/built_in_database/rules/clients/{clientid}`
- Operation id: `deleteClientAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/built_in_database/rules/clients/{clientid}`
- Operation id: `getClientAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authorization/sources/built_in_database/rules/clients/{clientid}`
- Operation id: `replaceClientAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/built_in_database/rules/users`
- Operation id: `listUserAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/built_in_database/rules/users`
- Operation id: `createUserAuthzRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/sources/built_in_database/rules/users/{username}`
- Operation id: `deleteUserAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/built_in_database/rules/users/{username}`
- Operation id: `getUserAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authorization/sources/built_in_database/rules/users/{username}`
- Operation id: `replaceUserAuthzRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authorization/sources/order`
- Operation id: `replaceAuthzOrder`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/sources/{type}`
- Operation id: `deleteAuthzSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/{type}`
- Operation id: `getAuthzSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/authorization/sources/{type}`
- Operation id: `putAuthzSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/{type}/metrics/reset`
- Operation id: `resetAuthzSourceMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/{type}/move`
- Operation id: `moveAuthzSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/{type}/rules`
- Operation id: `listAuthzSourceRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/authorization/sources/{type}/rules`
- Operation id: `createAuthzSourceRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/authorization/sources/{type}/rules/{index}`
- Operation id: `deleteAuthzSourceRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/authorization/sources/{type}/status`
- Operation id: `getAuthzSourceStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/banned`
- Operation id: `clearBanned`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/banned`
- Operation id: `listBanned`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/banned`
- Operation id: `createBanned`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/banned/{as}/{who}`
- Operation id: `deleteBannedOne`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/certs/global/list`
- Operation id: `listGlobalCertBundles`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/certs/global/name/{name}`
- Operation id: `deleteGlobalCertBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/certs/global/name/{name}`
- Operation id: `getGlobalCertBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/certs/global/name/{name}`
- Operation id: `uploadGlobalCertBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/certs/ns/{namespace}/list`
- Operation id: `listNamespaceCertBundles`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/certs/ns/{namespace}/name/{name}`
- Operation id: `deleteNamespaceCertBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/certs/ns/{namespace}/name/{name}`
- Operation id: `getNamespaceCertBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/certs/ns/{namespace}/name/{name}`
- Operation id: `uploadNamespaceCertBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/clients/kickout/bulk`
- Operation id: `batchKickClients`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/clients/{clientid}`
- Operation id: `kickClient`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/clients/{clientid}/authorization/cache`
- Operation id: `clearClientAuthzCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/clients/{clientid}/authorization/cache`
- Operation id: `getClientAuthzCache`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/clients/{clientid}/inflight_messages`
- Operation id: `getClientInflight`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/clients/{clientid}/keepalive`
- Operation id: `putClientKeepalive`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/clients/{clientid}/mqueue_messages`
- Operation id: `getClientMqueue`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/clients/{clientid}/subscribe`
- Operation id: `clientSubscribe`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/clients/{clientid}/subscribe/bulk`
- Operation id: `bulkSubscribe`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/clients/{clientid}/subscriptions`
- Operation id: `getClientSubscriptions`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/clients/{clientid}/unsubscribe`
- Operation id: `clientUnsubscribe`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/clients/{clientid}/unsubscribe/bulk`
- Operation id: `bulkUnsubscribe`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/clients_v2`
- Operation id: `listClientsV2`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/cluster`
- Operation id: `getCluster`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/cluster`
- Operation id: `updateCluster`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/cluster/links`
- Operation id: `listClusterLinks`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/cluster/links`
- Operation id: `createClusterLink`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/cluster/topology`
- Operation id: `getClusterTopology`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs`
- Operation id: `getConfigs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs`
- Operation id: `updateConfigs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/alarm`
- Operation id: `getAlarmConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/alarm`
- Operation id: `updateAlarmConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/broker`
- Operation id: `getBrokerConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/broker`
- Operation id: `updateBrokerConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/dashboard`
- Operation id: `getDashboardConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/dashboard`
- Operation id: `updateDashboardConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/global_zone`
- Operation id: `getGlobalZoneConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/global_zone`
- Operation id: `updateGlobalZoneConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/log`
- Operation id: `getLogConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/log`
- Operation id: `updateLogConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/sys_topics`
- Operation id: `getSysTopicsConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/sys_topics`
- Operation id: `updateSysTopicsConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/configs/sysmon`
- Operation id: `getSysmonConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/configs/sysmon`
- Operation id: `updateSysmonConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/configs_reset/{rootname}`
- Operation id: `resetConfigRoot`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/connectors/{id}`
- Operation id: `deleteConnector`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/connectors/{id}`
- Operation id: `getConnector`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/connectors/{id}`
- Operation id: `updateConnector`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/connectors/{id}/enable/{enable}`
- Operation id: `setConnectorEnabled`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/connectors/{id}/{operation}`
- Operation id: `runConnectorOperation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/connectors_probe`
- Operation id: `probeConnector`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/current_user`
- Operation id: `getCurrentUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/data/export`
- Operation id: `exportData`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/data/files`
- Operation id: `listBackupFiles`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/data/files`
- Operation id: `uploadBackupFile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/data/files/{filename}`
- Operation id: `deleteBackupFile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/data/files/{filename}`
- Operation id: `downloadBackupFile`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/data/import`
- Operation id: `importData`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/direct/connectors`
- Operation id: `listDirectConnectors`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/direct/connectors`
- Operation id: `createDirectConnector`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/direct/rules`
- Operation id: `listDirectRules`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/direct/rules`
- Operation id: `createDirectRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/direct/rules/{id}`
- Operation id: `deleteDirectRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/direct/rules/{id}`
- Operation id: `getDirectRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/error_codes`
- Operation id: `listErrorCodes`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/error_codes/{code}`
- Operation id: `getErrorCode`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/features`
- Operation id: `listFeatures`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/gateways`
- Operation id: `listGateways`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/gateways/{name}`
- Operation id: `getGateway`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/gateways/{name}`
- Operation id: `updateGateway`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/gateways/{name}/authentication`
- Operation id: `deleteGatewayAuthn`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/gateways/{name}/authentication`
- Operation id: `getGatewayAuthn`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/gateways/{name}/authentication`
- Operation id: `createGatewayAuthn`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/gateways/{name}/authentication`
- Operation id: `updateGatewayAuthn`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/gateways/{name}/enable/{enable}`
- Operation id: `setGatewayEnabled`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/license`
- Operation id: `getLicense`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/license`
- Operation id: `updateLicense`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/license/session_hwm_history`
- Operation id: `getLicenseSessionHwmHistory`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/license/setting`
- Operation id: `getLicenseSetting`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/license/setting`
- Operation id: `updateLicenseSetting`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/listeners`
- Operation id: `listListeners`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/listeners`
- Operation id: `createListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/listeners/{id}`
- Operation id: `deleteListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/listeners/{id}`
- Operation id: `getListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/listeners/{id}`
- Operation id: `createListenerWithId`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/listeners/{id}`
- Operation id: `updateListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/listeners/{id}/restart`
- Operation id: `restartListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/listeners/{id}/start`
- Operation id: `startListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/listeners/{id}/stop`
- Operation id: `stopListener`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/listeners_status`
- Operation id: `listenersStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/load_rebalance/availability_check`
- Operation id: `checkLoadRebalanceAvailability`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/load_rebalance/global_status`
- Operation id: `getLoadRebalanceGlobalStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/load_rebalance/status`
- Operation id: `getLoadRebalanceStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/load_rebalance/{node}/evacuation/start`
- Operation id: `startNodeEvacuation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/load_rebalance/{node}/evacuation/stop`
- Operation id: `stopNodeEvacuation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/load_rebalance/{node}/start`
- Operation id: `startLoadRebalance`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/load_rebalance/{node}/stop`
- Operation id: `stopLoadRebalance`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/login`
- Operation id: `login`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/login/challenge`
- Operation id: `scramChallenge`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/login/verify`
- Operation id: `scramVerify`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/logout`
- Operation id: `logout`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/message_transformations`
- Operation id: `listTransformations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/message_transformations`
- Operation id: `createTransformation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/message_transformations`
- Operation id: `replaceTransformations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/message_transformations/dryrun`
- Operation id: `dryrunTransformations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/message_transformations/reorder`
- Operation id: `reorderTransformations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/message_transformations/transformation/{name}`
- Operation id: `deleteTransformation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/message_transformations/transformation/{name}`
- Operation id: `getTransformation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/message_transformations/transformation/{name}/enable/{enable}`
- Operation id: `setTransformationEnabled`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/message_transformations/transformation/{name}/metrics`
- Operation id: `getTransformationMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/message_transformations/transformation/{name}/metrics/reset`
- Operation id: `resetTransformationMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/monitor`
- Operation id: `clearMonitor`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/monitor`
- Operation id: `listMonitor`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/monitor/nodes/{node}`
- Operation id: `getMonitorNode`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/monitor_current`
- Operation id: `getMonitorCurrent`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/monitor_current/nodes/{node}`
- Operation id: `getMonitorCurrentNode`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/auto_subscribe`
- Operation id: `getAutoSubscribe`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/mqtt/auto_subscribe`
- Operation id: `putAutoSubscribe`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/delayed`
- Operation id: `getDelayedConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/mqtt/delayed`
- Operation id: `putDelayedConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/delayed/messages`
- Operation id: `listDelayedMessages`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mqtt/delayed/messages/{node}/{msgid}`
- Operation id: `deleteDelayedMessage`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/delayed/messages/{node}/{msgid}`
- Operation id: `getDelayedMessage`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mqtt/delayed/messages/{topic}`
- Operation id: `deleteDelayedByTopic`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/retainer`
- Operation id: `getRetainerConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/mqtt/retainer`
- Operation id: `putRetainerConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mqtt/retainer/message/{topic}`
- Operation id: `deleteRetainerMessage`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/retainer/message/{topic}`
- Operation id: `getRetainerMessage`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mqtt/retainer/messages`
- Operation id: `clearRetainerMessages`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/retainer/messages`
- Operation id: `listRetainerMessages`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mqtt/topic_metrics2`
- Operation id: `deleteAllTopicMetricCollections`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/topic_metrics2`
- Operation id: `listTopicMetricCollections`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/mqtt/topic_metrics2`
- Operation id: `createTopicMetricCollection`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mqtt/topic_metrics2/{name}`
- Operation id: `deleteTopicMetricCollection`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/topic_metrics2/{name}`
- Operation id: `getTopicMetricCollection`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/mqtt/topic_metrics2/{name}/reset`
- Operation id: `resetTopicMetricCollection`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mqtt/topic_rewrite`
- Operation id: `listTopicRewrites`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/mqtt/topic_rewrite`
- Operation id: `putTopicRewrites`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mt/bulk_delete_ns`
- Operation id: `bulkDeleteNamespaces`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/mt/bulk_export_ns_configs`
- Operation id: `bulkExportNamespaceConfigs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/mt/bulk_import_configs`
- Operation id: `bulkImportConfigs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/mt/bulk_import_ns_configs`
- Operation id: `bulkImportNamespaceConfigs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/managed_ns_list`
- Operation id: `listManagedNamespaces`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/managed_ns_list_details`
- Operation id: `listManagedNamespaceDetails`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/mt/ns/{ns}`
- Operation id: `deleteNamespace`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/mt/ns/{ns}`
- Operation id: `createNamespace`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/ns/{ns}/client_count`
- Operation id: `getNamespaceClientCount`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/ns/{ns}/client_list`
- Operation id: `listNamespaceClients`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/ns/{ns}/config`
- Operation id: `getNamespaceConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/mt/ns/{ns}/config`
- Operation id: `putNamespaceConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/mt/ns/{ns}/kick_all_clients`
- Operation id: `kickNamespaceClients`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/ns/{ns}/metrics`
- Operation id: `getNamespaceMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/ns_list`
- Operation id: `listNamespaces`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/mt/ns_list_details`
- Operation id: `listNamespaceDetails`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/node_eviction/status`
- Operation id: `getNodeEvictionStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/nodes/{node}`
- Operation id: `getNode`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/nodes/{node}/actions/{id}/{operation}`
- Operation id: `runNodeActionOperation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/nodes/{node}/clients/{clientid}`
- Operation id: `getNodeClient`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/nodes/{node}/connectors/{id}/{operation}`
- Operation id: `runNodeConnectorOperation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/nodes/{node}/metrics`
- Operation id: `getNodeMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/nodes/{node}/sources/{id}/{operation}`
- Operation id: `runNodeSourceOperation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/nodes/{node}/stats`
- Operation id: `getNodeStats`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/opentelemetry`
- Operation id: `getOpenTelemetry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/opentelemetry`
- Operation id: `updateOpenTelemetry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus`
- Operation id: `getPrometheusConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/prometheus`
- Operation id: `updatePrometheusConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/auth`
- Operation id: `getPrometheusAuth`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/data_integration`
- Operation id: `getPrometheusDataIntegration`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/message_transformation`
- Operation id: `getPrometheusMessageTransformation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/namespaced_stats`
- Operation id: `getPrometheusNamespacedStats`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/schema_validation`
- Operation id: `getPrometheusSchemaValidation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/stats`
- Operation id: `getPrometheusStats`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/prometheus/topic_metrics`
- Operation id: `getPrometheusTopicMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/publish`
- Operation id: `publishMessage`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/publish/bulk`
- Operation id: `publishBulk`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/queue/{name}`
- Operation id: `deleteQueue`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/queue/{name}`
- Operation id: `getQueue`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/queue/{name}`
- Operation id: `updateQueue`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/queues`
- Operation id: `listQueues`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/queues`
- Operation id: `createQueue`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/queues/config`
- Operation id: `getQueueConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/queues/config`
- Operation id: `putQueueConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/rule_engine`
- Operation id: `getRuleEngine`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/rule_engine`
- Operation id: `putRuleEngine`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/rule_events`
- Operation id: `listRuleEvents`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/rule_test`
- Operation id: `testRuleOffline`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/rules/{id}`
- Operation id: `updateRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/rules/{id}/metrics`
- Operation id: `getRuleMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/rules/{id}/metrics/reset`
- Operation id: `resetRuleMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/rules/{id}/test`
- Operation id: `testStoredRule`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schema_registry`
- Operation id: `listSchemaRegistry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/schema_registry`
- Operation id: `createSchemaRegistry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/schema_registry/{name}`
- Operation id: `deleteSchemaRegistry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schema_registry/{name}`
- Operation id: `getSchemaRegistry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/schema_registry/{name}`
- Operation id: `updateSchemaRegistry`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/schema_registry_protobuf/bundle`
- Operation id: `createProtobufBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/schema_registry_protobuf/bundle`
- Operation id: `updateProtobufBundle`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schema_validations`
- Operation id: `listSchemaValidations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/schema_validations`
- Operation id: `createSchemaValidation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/schema_validations`
- Operation id: `replaceSchemaValidations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/schema_validations/reorder`
- Operation id: `reorderSchemaValidations`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/schema_validations/validation/{name}`
- Operation id: `deleteSchemaValidation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schema_validations/validation/{name}`
- Operation id: `getSchemaValidation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/schema_validations/validation/{name}/enable/{enable}`
- Operation id: `setSchemaValidationEnabled`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schema_validations/validation/{name}/metrics`
- Operation id: `getSchemaValidationMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/schema_validations/validation/{name}/metrics/reset`
- Operation id: `resetSchemaValidationMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schemas`
- Operation id: `listConnectorSchemas`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/schemas/{name}`
- Operation id: `getConnectorSchema`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sessions_count`
- Operation id: `getSessionsCount`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/slow_subscriptions`
- Operation id: `clearSlowSubscriptions`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/slow_subscriptions`
- Operation id: `listSlowSubscriptions`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/slow_subscriptions/settings`
- Operation id: `getSlowSubsSettings`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/slow_subscriptions/settings`
- Operation id: `putSlowSubsSettings`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/source_types`
- Operation id: `listSourceTypes`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sources`
- Operation id: `listSources`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sources`
- Operation id: `createSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/sources/{id}`
- Operation id: `deleteSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sources/{id}`
- Operation id: `getSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/sources/{id}`
- Operation id: `updateSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/sources/{id}/enable/{enable}`
- Operation id: `setSourceEnabled`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sources/{id}/metrics`
- Operation id: `getSourceMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/sources/{id}/metrics/reset`
- Operation id: `resetSourceMetrics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sources/{id}/{operation}`
- Operation id: `runSourceOperation`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sources_probe`
- Operation id: `probeSource`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sources_summary`
- Operation id: `getSourcesSummary`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sso`
- Operation id: `listSsoBackends`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sso/login/{backend}`
- Operation id: `ssoLogin`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sso/mfa/setup`
- Operation id: `setupSsoMfa`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sso/mfa/setup_info`
- Operation id: `getSsoMfaSetupInfo`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sso/mfa/verify`
- Operation id: `verifySsoMfa`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sso/oidc/callback`
- Operation id: `ssoOidcCallback`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sso/running`
- Operation id: `listRunningSso`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sso/saml/acs`
- Operation id: `ssoSamlAcs`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sso/saml/metadata`
- Operation id: `ssoSamlMetadata`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/sso/token_exchange`
- Operation id: `ssoTokenExchange`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/sso/{backend}`
- Operation id: `deleteSsoBackend`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/sso/{backend}`
- Operation id: `getSsoBackend`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/sso/{backend}`
- Operation id: `putSsoBackend`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/stats`
- Operation id: `getStats`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/status`
- Operation id: `getStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/stream/{name}`
- Operation id: `deleteStream`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/stream/{name}`
- Operation id: `getStream`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/stream/{name}`
- Operation id: `updateStream`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/streams`
- Operation id: `listStreams`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/streams`
- Operation id: `createStream`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/streams/config`
- Operation id: `getStreamConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/streams/config`
- Operation id: `putStreamConfig`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/subscriptions`
- Operation id: `listSubscriptions`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/telemetry/data`
- Operation id: `getTelemetryData`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/telemetry/status`
- Operation id: `getTelemetryStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/telemetry/status`
- Operation id: `updateTelemetryStatus`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/topics`
- Operation id: `listTopics`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/topics/{topic}`
- Operation id: `getTopic`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/trace`
- Operation id: `clearTraces`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/trace`
- Operation id: `listTraces`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/trace`
- Operation id: `createTrace`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/trace/{name}`
- Operation id: `deleteTrace`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/trace/{name}/download`
- Operation id: `downloadTrace`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/trace/{name}/log`
- Operation id: `getTraceLog`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/trace/{name}/log_detail`
- Operation id: `getTraceLogDetail`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/trace/{name}/stop`
- Operation id: `stopTrace`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/tracing`
- Operation id: `getTracing`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/tracing`
- Operation id: `updateTracing`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/user_scopes`
- Operation id: `getUserScopes`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/users`
- Operation id: `listDashboardUsers`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/users`
- Operation id: `createDashboardUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/users/{username}`
- Operation id: `deleteDashboardUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/users/{username}`
- Operation id: `updateDashboardUser`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/users/{username}/change_pwd`
- Operation id: `postDashboardUserPassword`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `PUT /api/v1/users/{username}/change_pwd`
- Operation id: `putDashboardUserPassword`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `DELETE /api/v1/users/{username}/mfa`
- Operation id: `disableUserMfa`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `POST /api/v1/users/{username}/mfa`
- Operation id: `enrolUserMfa`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-20.

## `GET /api/v1/tenants/{namespace}/limits`
- Operation id: `getTenantLimits`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-26.

## `PUT /api/v1/tenants/{namespace}/limits`
- Operation id: `putTenantLimits`.
- Input: consolidated `/api/v1` operation exposed in `docs/_inventory/openapi.json`.
- Expected: live API verification record under `docs/_verified/api/`.
- Broker gave: not run in docs harness yet; queued for Wave API5 live verification.
- Date: 2026-12-23.
