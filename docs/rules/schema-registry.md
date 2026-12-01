---
title: "Schema Registry"
description: "Register schemas and serialize or deserialize payloads in SQL rules."
sidebar:
  order: 45
---

# Schema Registry

The schema registry manages serialization schemas for message payloads. It supports Apache Avro, Protocol Buffers, JSON Schema, and Sparkplug B.

Rules use registered schemas to decode binary payloads into JSON objects. Rules also encode JSON objects into binary payloads.

```mermaid
flowchart LR
    Dev["MQTT Device"] -->|"Binary Payload"| Ingress["Broker Ingress"]
    Ingress -->|"Raw Bytes"| Rules["Rule Engine"]
    Reg["Schema Registry"] -->|"Schema Definition"| Rules
    Rules -->|"Decoded JSON"| Rep["Republish Action"]
    Rules -->|"Decoded JSON"| Sink["Data Sink"]
```

## Before you start

- Install the broker from [Install](../getting-started/install.md).
- Learn rule SQL syntax in [Rule SQL](./sql.md).
- Review rule engine options in [Settings Reference](../reference/settings.md).
- Read the overview in [Rules](./index.md).
- Review built-in rule functions in [Rule functions](./functions.md).
- Review built-in actions in [Built-in actions](./actions.md).

## Supported schema types

The registry supports four serialization formats:

- **Avro**: Apache Avro binary encoding and decoding using JSON schema declarations.
- **Protobuf**: Protocol Buffers message schemas and multi-file tar bundles.
- **JSON Schema**: JSON Schema draft specifications for payload validation and serde.
- **Sparkplug B**: Industrial IoT Sparkplug B payloads with metrics decoding.

## REST API endpoints

Manage schemas through the HTTP API.

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/v5/schema_registry` | List all registered schemas. Returns HTTP 200 with a JSON array. |
| `POST` | `/api/v5/schema_registry` | Register a new schema. Returns HTTP 201 Created or HTTP 400 Bad Request. |
| `GET` | `/api/v5/schema_registry/{name}` | Fetch a stored schema record by name. Returns HTTP 200 OK or HTTP 404 Not Found. |
| `PUT` | `/api/v5/schema_registry/{name}` | Update an existing schema record. Returns HTTP 200 OK or HTTP 404 Not Found. |
| `DELETE` | `/api/v5/schema_registry/{name}` | Remove a stored schema by name. Returns HTTP 204 No Content or HTTP 404 Not Found. |
| `POST` | `/api/v5/schema_registry_protobuf/bundle` | Upload a multi-file Protobuf bundle. Returns HTTP 201 Created or HTTP 400 Bad Request. |
| `PUT` | `/api/v5/schema_registry_protobuf/bundle` | Update a stored Protobuf bundle. Returns HTTP 200 OK or HTTP 404 Not Found. |

### Registering standard schemas

Send a JSON payload to `POST /api/v5/schema_registry`:

```json no-test
{
  "name": "sensor_avro",
  "type": "avro",
  "description": "Avro schema for sensor telemetry",
  "schema": {
    "type": "record",
    "name": "SensorReading",
    "fields": [
      {"name": "id", "type": "string"},
      {"name": "temp", "type": "double"}
    ]
  }
}
```

The server returns HTTP 201 Created on success. If a schema with the same name exists, it returns HTTP 400 with code `ALREADY_EXISTS`.

### Protobuf bundle upload

Upload multi-file Protobuf bundles using `multipart/form-data` to `/api/v5/schema_registry_protobuf/bundle`.

The request requires these form fields:

- `name`: Unique schema identifier.
- `root_proto_file`: Relative file path of the root `.proto` file in the archive.
- `bundle`: Gzip-compressed tar archive (`.tar.gz`) containing `.proto` files.

The broker validates every file in the archive:

- File paths must not contain path traversal sequences such as `..`.
- Import paths must resolve within the bundle.
- Root and imported proto files must contain valid syntax.
- Violations return HTTP 400 Bad Request with error code `BAD_FORM_DATA`.

## Built-in SQL codec functions

Use these functions in rule SQL queries:

| Function | Arity | Description | Example call |
|---|---|---|---|
| `schema_decode` | 2-3 | Decode binary payload using schema and optional message type. | `schema_decode('sensor_avro', payload)` |
| `schema_encode` | 2-3 | Encode data using schema and optional message type. | `schema_encode('sensor_proto', data, 'Reading')` |
| `sparkplug_decode` | 1-2 | Decode Sparkplug B binary payload into JSON object. | `sparkplug_decode(payload)` |
| `spb_decode` | 1-2 | Alias of `sparkplug_decode`. | `spb_decode(payload)` |
| `sparkplug_encode` | 1-2 | Encode JSON object into Sparkplug B binary payload. | `sparkplug_encode(data)` |
| `spb_encode` | 1-2 | Alias of `sparkplug_encode`. | `spb_encode(data)` |

## Tested example

This example registers an Avro schema and creates a decoding rule. A subscriber on `test/sensors/decoded` receives decoded fields from binary payloads published to `test/sensors/raw`.

```toml test
[node]
id = "docs-schema-registry"

[listeners.tcp]
bind = "0.0.0.0:1883"

[listeners.api]
bind = "0.0.0.0:18083"

[logging]
level = "warn"

[auth]
allow_anonymous = true
```

```sh test
python3 - <<'PY'
import json, os, socket, struct, urllib.request
mqtt_port = int(os.environ.get("MQTT_PORT", "1883"))
api_port = os.environ.get("API_PORT", "18083")
key = os.environ.get("API_KEY", "docs-example-key-0001")

def call(method, path, body=None):
    req = urllib.request.Request(
        f"http://127.0.0.1:{api_port}{path}",
        data=None if body is None else json.dumps(body).encode(),
        method=method,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as res:
        return res.status, json.load(res) if res.status != 204 else None

status, _ = call("POST", "/api/v5/schema_registry", {
    "name": "sensor_avro",
    "type": "avro",
    "description": "Avro schema for sensor telemetry",
    "schema": {
        "type": "record",
        "name": "SensorReading",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "temp", "type": "double"}
        ]
    }
})
assert status == 201

rule_sql = "SELECT schema_decode('sensor_avro', payload) as decoded FROM \"test/sensors/raw\""
status, rule = call("POST", "/api/v5/rules", {
    "id": "rule_avro_doc",
    "sql": rule_sql,
    "actions": [{
        "function": "republish",
        "args": {
            "topic": "test/sensors/decoded",
            "payload": "${decoded}"
        }
    }]
})
assert status == 201, rule

def packet(kind, body):
    return bytes([kind, len(body)]) + body

def field(data):
    return struct.pack(">H", len(data)) + data

def connect(client_id):
    sock = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
    sock.sendall(packet(0x10, b"\x00\x04MQTT\x04\x02\x00\x3c" + field(client_id)))
    assert sock.recv(4) == b"\x20\x02\x00\x00"
    return sock

topic_in, topic_out = b"test/sensors/raw", b"test/sensors/decoded"
sub = connect(b"docs-sr-sub")
sub.sendall(packet(0x82, b"\x00\x01" + field(topic_out) + b"\x00"))
assert sub.recv(5)[:1] == b"\x90"

pub = connect(b"docs-sr-pub")
avro_payload = b"\x08dev1" + struct.pack("<d", 25.5)
pub.sendall(packet(0x30, field(topic_in) + avro_payload))
sub.settimeout(10)
got = sub.recv(200)
arrived = json.loads(got.split(topic_out)[-1].decode())
assert arrived == {"id": "dev1", "temp": 25.5}, arrived
print("decoded")
PY
```

```output
decoded
```
