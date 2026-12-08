---
title: "Kafka consumer source"
description: "Ingest Apache Kafka records into local MQTT topics."
sidebar:
  order: 52
---

# Kafka consumer source

The Kafka consumer source reads records from an Apache Kafka topic and publishes them to local MQTT subscribers. A bounded internal channel (`MAX_KAFKA_INFLIGHT = 1024`) applies backpressure to the reader loop when delivery slows down. Offsets commit only after local ingress accepts each record.

Use this source when external event streams must feed MQTT clients inside the broker. For outbound rule results to Kafka, see the [Kafka connector](./kafka.md). For the full connector list, see [Connectors](./index.md).

```mermaid
flowchart LR
    Kafka["Kafka topic"] -- "poll (rdkafka)" --> Loop["run_kafka_source"]
    Loop -- "reserve permit (1024 max)" --> Chan["bounded mpsc channel"]
    Chan -- "deliver + v5 headers" --> Handler["KafkaDeliveryHandler"]
    Handler -- "Topic::new + ingress" --> MQTT["MQTT subscribers"]
    Handler -- "store_offset + commit" --> Kafka
```

## Before you start

- Run a Kafka cluster and note its `bootstrap_hosts`.
- Create the Kafka topic you want to consume.
- Build with the `kafka` feature enabled (`default` on `broker-node`).

## Connector settings

Create a connector with `type` set to `kafka_consumer` via `POST /api/v5/connectors`.

| Setting | Required | Meaning |
|---|---|---|
| `name` | yes | Unique connector identifier. |
| `type` | yes | Must be `kafka_consumer`. |
| `bootstrap_hosts` | yes | Comma-separated `host:port` list. |
| `authentication` | no | SASL object (`mechanism`, `username`, `password`) or omitted. |
| `ssl` | no | TLS object with `enable` (`true` or `false`). |

## Source settings

Create a source with `type` set to `kafka_consumer` via `POST /api/v5/sources`. Each Kafka topic can belong to only one source on the same connector.

| Setting | Required | Default | Meaning |
|---|---|---|---|
| `name` | yes | — | Unique source identifier. |
| `type` | yes | — | Must be `kafka_consumer`. |
| `connector` | yes | — | Name of the `kafka_consumer` connector. |
| `parameters.topic` | yes | — | Kafka topic to consume. |
| `parameters.mqtt_topic` | no | `parameters.topic` | Target MQTT topic template (`${topic}`, `${key}`, `${partition}`, `${offset}`, `${headers.<name>}`, `${payload.<field>}`). |
| `parameters.group_id` | no | `indramqtt-<name>` | Consumer group ID. Generated from source name when omitted or empty. |
| `parameters.qos` | no | `1` | MQTT publish QoS (`0`, `1`, or `2`). |
| `parameters.key_encoding_mode` | no | `none` | Key encoding (`none` or `base64`). |
| `parameters.value_encoding_mode` | no | `none` | Value encoding (`none` or `base64`). |
| `parameters.offset_reset_policy` | no | `latest` | Initial offset policy (`latest` or `earliest`). |

## Bounded reader loop and offsets

- The reader reserves a slot in the `1024`-entry channel before polling `rdkafka`. When the channel is full, polling pauses without committing offsets.
- Invalid expanded MQTT topics drop the publish, increment the source `received` metric, and commit the offset so the partition does not stall.
- Disabling the source (`PUT /api/v5/sources/{id}` with `"enable": false`) or its connector stops the reader loop and sets status to `disconnected`.

## Verification

1. List supported source types:

```bash no-test
# Illustrative call; requires a running broker on port 18083.
curl -s http://127.0.0.1:18083/api/v5/source_types
```

Expected response (`200 OK`):

```json
["mqtt", "kafka_consumer"]
```

2. Probe a source before creation:

```bash no-test
# Illustrative call; requires a live broker and reachable Kafka cluster.
curl -i -X POST http://127.0.0.1:18083/api/v5/sources_probe \
  -H "Content-Type: application/json" \
  -d '{"type":"kafka_consumer","bootstrap_hosts":"127.0.0.1:9092","parameters":{"topic":"kafka-ingress-test"}}'
```

Expected response: `HTTP/1.1 204 No Content` when partition 0 is reachable, or `HTTP/1.1 400 Bad Request` with `{"code":"TEST_FAILED","message":"Failed to connect partition 0; topic=..."}` when unreachable.

3. Create the connector and source:

```bash no-test
# Illustrative call; requires a live broker and reachable Kafka cluster.
curl -i -X POST http://127.0.0.1:18083/api/v5/connectors \
  -H "Content-Type: application/json" \
  -d '{"type":"kafka_consumer","name":"kafka-in","bootstrap_hosts":"127.0.0.1:9092"}'

curl -i -X POST http://127.0.0.1:18083/api/v5/sources \
  -H "Content-Type: application/json" \
  -d '{"name":"src-in","type":"kafka_consumer","connector":"kafka-in","parameters":{"topic":"kafka-ingress-test","mqtt_topic":"ingress/${topic}"}}'
```

Expected response (`201 Created`):

```json
{
  "id": "src-in",
  "name": "src-in",
  "type": "kafka_consumer",
  "enable": true,
  "connector": "kafka-in",
  "parameters": {
    "topic": "kafka-ingress-test",
    "mqtt_topic": "ingress/${topic}",
    "group_id": "indramqtt-src-in"
  },
  "status": "connected"
}
```
