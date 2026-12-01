---
title: "Schema validation"
description: "Validate MQTT publish payloads against schemas and SQL conditions before routing."
sidebar:
  order: 36
---

# Schema validation

Schema validation examines MQTT publish payloads before message routing. It checks payloads against SQL expressions and schemas from the schema registry.

```mermaid
flowchart TD
    Pub["Publisher client"] -- "PUBLISH topic" --> Match{"Topic matches validation?"}
    Match -- "No" --> Route["Route message to subscribers"]
    Match -- "Yes" --> Exec["Run configured checks"]
    Exec -- "Pass" --> Route
    Exec -- "Fail: drop" --> Drop["Drop message and increment metrics"]
    Exec -- "Fail: disconnect" --> Disc["Send DISCONNECT 0x83 and close"]
    Exec -- "Fail: ignore" --> Route
    Exec -- "Fail" --> Evt["Fire $events/schema_validation_failed"]
```

## Before you start

- Read the overview in [Concepts](index.md).
- Configure the TCP listener in [Listeners](listeners.md).
- Ensure the management API is reachable.

## Configuration

Configure validations with `POST /api/v5/schema_validations`. Each validation specifies:

- `name`: Unique validation name.
- `topics`: List of topic filters to match.
- `checks`: One or more check definitions.
- `strategy`: `all_pass` or `any_pass`.
- `failure_action`: `drop`, `disconnect`, or `ignore`.

### Supported check types

| Type | Required fields | Description |
|---|---|---|
| `sql` | `sql` | SQL expression without a FROM clause. |
| `json` | `schema` | JSON schema registered in schema registry. |
| `avro` | `schema` | Avro schema registered in schema registry. |
| `protobuf` | `schema`, `message_type` | Protobuf schema and message definition. |
| `external_http` | `schema` | HTTP webhook definition in schema registry. |

## Failure actions

When validation checks fail, the broker applies `failure_action`:

- `drop`: Drops the message and returns PUBACK for QoS 1 publishes.
- `disconnect`: Drops the message and closes publisher connection with DISCONNECT 0x83.
- `ignore`: Delivers the message to matching subscribers.

Every validation failure increments `messages.validation_failed` and fires the rule event `$events/schema_validation_failed`.

## Metrics

Read validation counters with `GET /api/v5/schema_validations/validation/{name}/metrics`:

- `matched`: Number of incoming publishes matching validation topic filters.
- `succeeded`: Number of messages passing validation checks.
- `failed`: Number of messages failing validation checks.

Reset counters to zero with `POST /api/v5/schema_validations/validation/{name}/metrics/reset`.
