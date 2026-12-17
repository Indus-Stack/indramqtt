---
title: "Connector, action and source kinds"
description: "Every connector, action and source kind, and whether this build serves it."
---

# Connector, action and source kinds

Generated from the KC-00 capability map (`broker_config::capability`).

```mermaid
flowchart LR
    Request["v5 create / update / probe"] --> Map["KIND_ROWS capability map"]
    File["indra.toml / state.toml"] --> Map
    Map --> Ready["ready: runtime path runs"]
    Map --> Pending["pending ticket: refused"]
    Map --> Refused["refused decision: removed"]
    Ready --> Deliver["connector / action / source delivers"]
    Pending --> BadRequest["400 refusal"]
    Refused --> BadRequest
```

| kind | aliases | family | owner | state | connector | action | source | feature | default_build | full_build |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| alloydb | google_alloydb, alloy_db | relational | MV-02a | ready | yes | yes | yes | - | yes | yes |
| aws_iot | aws_iot_core | cloud-iot | SB-11 | pending SB-11 | yes | yes | yes | aws_iot | no | yes |
| azure_blob | azure_blob_storage, azureblob, azblob | object-store | MV-02d | ready | yes | yes | yes | azure_blob | no | yes |
| azure_eventhubs | azure_event_hubs, azure, eventhubs, azure_event_hub_producer | cloud-messaging | MV-03b | ready | yes | yes | yes | azure_eventhubs | no | yes |
| azure_iot | azure_iot_hub, azure_iothub, iothub | cloud-iot | SB-11 | pending SB-11 | yes | yes | yes | azure_iot | no | yes |
| bigquery | bq, gbq | object-store | MV-02d | ready | yes | yes | yes | bigquery | no | yes |
| cassandra | scylla, scylladb, cql | time-series | SB-27 | pending SB-27 | yes | yes | yes | cassandra | no | yes |
| clickhouse | ch | time-series | MV-02b | ready | yes | yes | yes | clickhouse | no | yes |
| cockroachdb | cockroach | relational | MV-02a | ready | yes | yes | yes | - | yes | yes |
| confluent | confluent_kafka, confluent_cloud, confluent_producer | message-broker | MV-03a | ready | yes | yes | yes | confluent | no | yes |
| console | logger | local | KC-00/D9 | ready | yes | yes | yes | - | yes | yes |
| couchbase | couch, cb | document-store | MV-02c | ready | yes | yes | yes | couchbase | no | yes |
| databricks | delta_lake, databricks_sql, delta | object-store | MV-02d | refused D3 | no | no | no | - | yes | yes |
| datalayers |  | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| disk_log | disk, disklog | object-store | MV-02d | ready | yes | yes | yes | - | yes | yes |
| doris |  | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| dynamodb | dynamo, ddb | object-store | MV-02d | ready | yes | yes | yes | dynamodb | no | yes |
| elasticsearch | elastic, es, opensearch | document-store | MV-02c | ready | yes | yes | yes | elasticsearch | no | yes |
| gcp_iot | gcp_iot_core, cloud_iot | cloud-iot | D3 | refused D3 | no | no | no | gcp_iot | no | yes |
| gcp_pubsub | gcp, pubsub, gcp_pubsub_consumer, gcp_pubsub_producer | cloud-messaging | MV-03b | ready | yes | yes | no | gcp_pubsub | no | yes |
| greptimedb | greptime | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| http | rest | http | MV-03c | ready | yes | yes | yes | - | yes | yes |
| influxdb | influx | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| iotdb |  | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| kafka | kafka_producer, kafka_consumer | message-broker | MV-03a | ready | yes | yes | yes | kafka | no | yes |
| kinesis | aws_kinesis | cloud-messaging | MV-03b | ready | yes | yes | yes | kinesis | no | yes |
| mongodb | mongo, documentdb | document-store | MV-02c | ready | yes | yes | yes | mongodb | no | yes |
| mqtt_bridge | mqtt, mqtt-bridge, bridge | message-broker | MV-03a | ready | yes | yes | yes | - | yes | yes |
| mssql | sqlserver | relational | MV-02a | ready | yes | yes | yes | - | yes | yes |
| mysql | mariadb | relational | MV-02a | ready | yes | yes | yes | - | yes | yes |
| oci_streaming | oci | cloud-messaging | SB-11 | pending SB-11 | yes | yes | yes | - | yes | yes |
| opc_ua | opcua | device | MV-03c | ready | yes | yes | yes | - | yes | yes |
| opentsdb | opents | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| oracle |  | relational | MV-02a | ready | yes | yes | yes | - | yes | yes |
| pgsql | postgres, postgresql | relational | MV-01 | ready | yes | yes | yes | - | yes | yes |
| pulsar |  | message-broker | MV-03a | ready | yes | yes | yes | - | yes | yes |
| rabbitmq | rabbit, amqp | message-broker | MV-03a | ready | yes | yes | yes | rabbitmq | no | yes |
| redis |  | message-broker | MV-03a | ready | yes | yes | yes | - | yes | yes |
| redshift |  | relational | MV-02a | ready | yes | yes | yes | - | yes | yes |
| rocketmq |  | message-broker | RM-01 | pending RM-01 | yes | yes | yes | - | yes | yes |
| s3 | minio | object-store | MV-02d | ready | yes | yes | yes | s3 | no | yes |
| snowflake | snowflake_streaming, snow, sf | object-store | MV-02d | ready | yes | yes | yes | - | yes | yes |
| snowflake_aggregated |  | object-store | CX-01 | refused CX-01 | no | no | no | - | yes | yes |
| sparkplug_b | sparkplug, spb | device | MV-03c | ready | yes | yes | yes | - | yes | yes |
| tablestore | ots | object-store | MV-02d | ready | yes | yes | yes | - | yes | yes |
| tdengine | td, taos | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| test |  | local | MV-03c | test-only | yes | no | no | - | yes | yes |
| timescaledb | timescale | time-series | CE2-22 | ready | yes | yes | yes | - | yes | yes |
| timestream | aws_timestream, ts | time-series | MV-02b | ready | yes | yes | yes | - | yes | yes |
| webhook |  | http | MV-01 | ready | yes | yes | yes | - | yes | yes |
| azure_event_grid |  | cloud-messaging | D3 | refused D3 | no | no | no | - | yes | yes |
| s3_tables | s3tables, iceberg | object-store | MV-04 | refused MV-04 | no | no | no | - | yes | yes |

## States

- `ready`: implemented with no invented target value and proved by tests. Only ready kinds may deliver through the v5 path. The v1 path and SQL `INTO` keep their old delivery.
- `pending <ticket>`: refused until the named family ticket sets the kind `ready`.
- `refused <decision>`: not kept for compatibility; D3 closed services and the MV-04 S3 Tables removal.
- `test-only`: the local `test` helper, present only in a test build (decision D9).

## Behaviour of a kind that is not ready

Connector, action and source create answer `400` for a kind that is not ready. The three IoT kinds `aws_iot`, `azure_iot` and `oci_streaming` answer `400 BAD_REQUEST` for create and update. The code is `ALREADY_EXISTS` for the other kinds when the connector credential fields pass. A missing credential names the field. `http`, `opc_ua`, `sparkplug_b` and the object, file and remaining cloud kinds answer `400 ALREADY_EXISTS`; other kinds answer `400 BAD_REQUEST`. Update answers `400 BAD_REQUEST`.

Probe answers `400 TEST_FAILED`. A non-ready refusal carries `connector type <kind> is not available in this broker`. Nothing is stored. A refused update keeps the old record. A strict config file load fails and names the file, key and kind. A stored record from an earlier version is kept and visible and reports `disconnected` with a `status_reason`.

A stored record raises `connector_unavailable:<id>` or `action_unavailable:<id>`. A rule that uses it stays enabled and counts the forward as failed. The schema, action-type and source-type listings show only ready kinds.
