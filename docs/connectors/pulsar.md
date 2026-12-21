---
title: "Pulsar connector"
description: "Forward rule results to an Apache Pulsar topic."
sidebar:
  order: 67
---

# Pulsar connector

The Pulsar connector produces rule results as Pulsar messages. The action names the topic and the key. The driver waits for the send receipt.

Use it when a Pulsar consumer reads broker data. You get each event on the topic path you set.

```mermaid
flowchart LR
    Rule["rule engine"] -- "INTO connector id" --> Sink["pulsar sink"]
    Sink -- "produce + receipt" --> Topic["persistent topic"]
    Topic -- "key" --> Part["partition"]
```

## Before you start

- Run a Pulsar broker. Note its `pulsar://host:6650` service URL.
- Create the namespace, or use `public/default`.
- The connector supports `none` and `token` authentication. Provide a plain JWT, a `file:` path, or an `env:` variable for token auth.

## Settings

Set `type` to `pulsar`.

Connector settings:

| Setting | Required | Meaning |
|---|---|---|
| `servers` | yes | Service URL, `pulsar://host:6650`. Alias `service_url`. |
| `tenant` | no | Tenant, default `public`. |
| `namespace` | no | Namespace, default `default`. |
| `authentication` | no | Auth object. The broker defaults to `{"type": "none"}`. The broker accepts `{"type": "none"}` or `{"type": "token", "token": "<jwt-or-secret-ref>"}`. The token holds a plain string, `file:/path`, or `env:VAR`. The broker rejects missing, unreadable, non-UTF-8, or empty tokens. |

Action settings:

| Setting | Required | Meaning |
|---|---|---|
| `pulsar_topic` | yes | Topic template, `${topic}` supported. |
| `message.key` | no | Partition key template. Absent means no key. |
| `message.value` | no | Only `${.}` is supported (the whole message). |
| `strategy` | no | `random` (default), `roundrobin`, or `key_dispatch`. |

Example:

```json
{
  "type": "pulsar",
  "name": "pulsar-out",
  "servers": "pulsar://127.0.0.1:6650"
}
```

```json
{
  "type": "pulsar",
  "name": "pulsar-out-token",
  "servers": "pulsar://127.0.0.1:6650",
  "authentication": {"type": "token", "token": "eyJhbGciOiJIUzI1NiJ9..."}
}
```

```json
{
  "type": "pulsar",
  "name": "pulsar-act",
  "connector": "pulsar-out",
  "parameters": {
    "pulsar_topic": "events",
    "message": {"key": "${client_id}"},
    "strategy": "key_dispatch"
  }
}
```

> [!NOTE]
> The docs run creates this shape. Creation validates only; it opens no socket and sends no message. The send path needs a Pulsar broker.

## Check that it works

Create connectors with `none` and `token` authentication. The broker answers 201 for valid bodies. The broker answers 400 for a missing service URL or an empty token. The check prints `ok`.

```toml test
[node]
id = "docs-connector-pulsar"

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
import json, os, urllib.request
port = os.environ.get("API_PORT", "18083")
key = os.environ["API_KEY"]
urllib.request.urlopen(
    urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v1/rule_engine",
        data=json.dumps({"ssrf": {"allow_cidrs": ["127.0.0.1/32"]}}).encode(),
        method="PUT",
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ),
    timeout=5,
).read()
def post(body):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v1/connectors", data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as res:
            return res.status, json.load(res)
    except urllib.error.HTTPError as err:
        return err.code, json.load(err)
status, created = post({"name": "pulsar-run-ok", "type": "pulsar",
                        "servers": "pulsar://127.0.0.1:6650"})
assert status == 201, (status, created)
assert created.get("type") == "pulsar", created
status, created_tok = post({"name": "pulsar-out-token", "type": "pulsar",
                            "servers": "pulsar://127.0.0.1:6650",
                            "authentication": {"type": "token", "token": "eyJhbGciOiJIUzI1NiJ9..."}})
assert status == 201, (status, created_tok)
assert created_tok.get("type") == "pulsar", created_tok
status, created_none = post({"name": "pulsar-out-none", "type": "pulsar",
                             "servers": "pulsar://127.0.0.1:6650",
                             "authentication": {"type": "none"}})
assert status == 201, (status, created_none)
status, body = post({"name": "pulsar-run-bad", "type": "pulsar"})
assert status == 400 and "servers" in body["message"], body
status, body = post({"name": "pulsar-bad-tok", "type": "pulsar",
                     "servers": "pulsar://127.0.0.1:6650",
                     "authentication": {"type": "token", "token": ""}})
assert status == 400 and body.get("code") == "BAD_REQUEST", body
print("ok")
PY
```

```output
ok
```

## Limits

- The connector supports `none` and `token` authentication, including `file:` and `env:` secret references. The broker refuses basic authentication.
- The transport caches up to 128 per-topic producers and evicts the least recently used entry. Dynamic topic templates stay bounded in memory.
- Producer tuning (`batch_size`, `compression`, timeouts) belongs to `resource_opts`. A present value is refused.
- `message.value` supports only the whole message. A custom value is refused.
- An orderly stop sends the waiting rows once and logs the count of rows that it could not send.

## Next steps

- Feed the action from a rule in [Actions](../rules/actions.md).
- See every kind in [Connectors](./index.md).

## Reference form (v1 API)

The reference form uses the v1 connector API. The v5 form above uses connector and action documents. This section keeps the reference page.

The Pulsar connector writes each rule result as one Pulsar message. It groups rows by destination topic and produces them through the maintained driver.

Use it when streaming telemetry must reach Apache Pulsar with keyed routing. You get one message per result row on a persistent topic.

```mermaid
flowchart LR
    Rule["rule engine"] -- "INTO connector id" --> Sink["pulsar sink"]
    Sink -- "batch rows" --> Prod["driver producer"]
    Prod -- "message" --> Topic["Pulsar topic"]
    Prod -- "retryable" --> Back["backoff retry"]
    Back -- "retry" --> Prod
    Prod -- "terminal" --> Drop["fail closed"]
```

### Before you start

- Run Apache Pulsar standalone. Note the service URL.
- Plan the tenant, the namespace, and the topic name.
- This kind ships in the default build. No feature flag is necessary.

### Settings

Set `kind` to `pulsar`.

| Setting | Required | Meaning |
|---|---|---|
| `service_url` | yes | Service address as `pulsar://host:port`, `http(s)://host:port`, or bare `host:port`. Default port is 6650, or 8080 for `http(s)://`. The broker refuses empty values, unknown schemes, and `/`. The broker also refuses empty hosts, bad ports, and port 0. |
| `tenant` | no | Pulsar tenant. Default is `public`. It must match `[A-Za-z0-9._-]`. |
| `namespace` | no | Pulsar namespace. Default is `default`. It must match `[A-Za-z0-9._-]`. |
| `topic` | yes | Topic name or template with `${topic}`, `${qos}`, `${timestamp}`. An empty value is refused. A resolved name with `/` or a space is refused. The destination is `persistent://{tenant}/{namespace}/{name}`. |
| `auth` | no | Auth object. The broker defaults to `{"type": "none"}`. Token auth (`{"type": "token", "token": "..."}`) accepts a plain JWT, `file:` path, or `env:` variable. The broker rejects missing, unreadable, non-UTF-8, or empty tokens. |
| `partition_key_template` | no | Partition key template with `${topic}`, `${client_id}`, `${qos}`, `${timestamp}`. Default is none. A missing `${client_id}` reads as empty. |
| `properties` | no | Custom property map. Default is empty. Each name must be non-empty. Each value is a template with the same variables as the partition key. Every message also carries `mqtt_topic` and `mqtt_qos`. |
| `batch_size` | no | Messages per produce call. Default is 200. A value of 0 is refused. `null` means no count bound. |
| `batch_bytes` | no | Batch byte limit. Default is 2097152. A value of 0 is refused. `null` means no byte bound. |
| `linger_ms` | no | Linger before a partial batch flushes in ms. Default is 100. `null` means no time bound. |
| `buffer_capacity` | no | Max waiting messages. Default 10000. When full, the connector rejects new messages. |
| `max_retries` | no | Retries on transport faults. Default is 3. A value of 0 means no retry. `null` means no bound. |
| `initial_backoff_ms` | no | First retry delay in ms. Default is 100. A value below 1 reads as 1. |
| `max_backoff_ms` | no | Retry delay ceiling in ms. Default is 2000. A value below 1 reads as 1. |
| `timeout_ms` | no | Network and send deadline in ms. Default is 5000. A value below 1 reads as 1. |

Example:

```json
{
  "id": "pulsar-1",
  "kind": "pulsar",
  "config": {
    "service_url": "pulsar://127.0.0.1:6650",
    "tenant": "public",
    "namespace": "default",
    "topic": "iot-telemetry",
    "auth": {"type": "none"},
    "batch_size": 50,
    "batch_bytes": 65536,
    "linger_ms": 10,
    "max_retries": 2,
    "initial_backoff_ms": 10,
    "max_backoff_ms": 100,
    "timeout_ms": 5000
  }
}
```

> [!NOTE]
> The docs run creates this shape. Creation validates only; it opens no socket. The send path needs a Pulsar server. See the failure record in [Verification failures](../_verification/failures.md).

### Check that it works

Create the connector. The broker answers 201 with the kind.

```toml test
# Reference form run.
[node]
id = "docs-connector-pulsar"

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
import json, os, urllib.request
port = os.environ.get("API_PORT", "18083")
key = os.environ["API_KEY"]
body = json.dumps({"id": "pulsar-1", "kind": "pulsar",
                   "config": {"service_url": "pulsar://127.0.0.1:6650",
                              "tenant": "public",
                              "namespace": "default",
                              "topic": "iot-telemetry",
                              "auth": {"type": "none"},
                              "batch_size": 50, "batch_bytes": 65536,
                              "linger_ms": 10, "max_retries": 2,
                              "initial_backoff_ms": 10,
                              "max_backoff_ms": 100,
                              "timeout_ms": 5000}}).encode()
req = urllib.request.Request(
    f"http://127.0.0.1:{port}/api/v1/direct/connectors", data=body, method="POST",
    headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
with urllib.request.urlopen(req, timeout=5) as res:
    assert res.status == 201
    print(json.load(res)["kind"])
PY
```

```output
pulsar
```

### Limits

- An empty `service_url` or `topic` is refused with 400.
- The broker refuses any scheme outside `pulsar://`, `http://`, and `https://`.
- An empty host, a bad port, or port 0 is refused.
- A `tenant` or `namespace` outside `[A-Za-z0-9._-]` is refused.
- A resolved topic with `/` or a space is refused.
- Token authentication accepts a plain JWT, `file:` path, or `env:` variable. The broker rejects missing, unreadable, non-UTF-8, or empty tokens.
- An `http(s)://` address names the admin entry, not the binary entry. The driver fails it closed and requires `pulsar://`.
- A `batch_size` of 0 is refused. A `batch_bytes` of 0 is refused.
- A `/` in the MQTT topic becomes `.` in the resolved name. A char outside `[A-Za-z0-9._-+]` becomes `-`. `+` stays verbatim.
- Mixed MQTT topics group by destination path in first-seen order.
- Each message carries a monotonic sequence id and an event time from the ingest clock.
- A failed flush restores rows in order and engages backoff. Flushes fail fast during backoff.
- The transport caches up to 128 per-topic producers and evicts the least recently used entry. Dynamic topic templates stay bounded in memory.
- The production path uses `DriverPulsarTransport` through the maintained driver. The hand-written framing path serves offline unit tests only.
- The connector runs behind the rule engine bounded queue. A slow cluster sheds load; it never stalls publishers.
- The tier is enterprise. The kind ships in the default build.

### Next steps

- Feed the connector from a rule in [Actions](../rules/actions.md).
- See every kind in [Connectors](./index.md).

## Known limits in this release

The broker accepts the fields in this list. The broker does not apply them in this release.

- `batch_bytes` (the batch size in bytes)
- `batch_size` (the batch size)
- `initial_backoff_ms` (the first retry wait time)
- `linger_ms` (the batch wait time)
- `max_backoff_ms` (the longest retry wait time)
- `max_retries` (the retry count)

To set batching, use `resource_opts` in the action. The broker applies `resource_opts`.

A later release applies these fields.
