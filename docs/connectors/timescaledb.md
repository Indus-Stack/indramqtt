---
title: "TimescaleDB connector"
description: "Write rule results as TimescaleDB hypertable rows."
sidebar:
  order: 74
---

# TimescaleDB connector

The TimescaleDB connector writes each rule result as one hypertable row. It sends bound parameters through the maintained PostgreSQL driver with one round trip per row. It buffers rows and flushes full or stale batches.

Use it when metrics must land in TimescaleDB hypertables. You get one UPSERT per row in each batch with your own hypertable mapping.

```mermaid
flowchart LR
    Rule["rule engine"] -- "INTO connector id" --> Sink["timescaledb sink"]
    Sink -- "batch rows" --> Pool["driver pool"]
    Pool -- "bound UPSERT" --> Tbl["hypertable"]
    Sink -- "fault" --> Back["backoff retry"]
    Back -- "retry" --> Sink
```

## Before you start

- Run TimescaleDB. Note the connection URL.
- Create the hypertable with `time`, `device_id`, `topic`, and `metrics` columns.
- This kind ships in the default build. No feature flag is necessary.

## Settings

Both the v1 and v5 routes accept `timescaledb` and `timescale` (canonical `timescaledb`) and read the settings below.

| Setting | Required | Meaning |
|---|---|---|
| `connection_url` | yes | URL `postgresql://[user[:password]@]host[:port][/dbname][?params]`. The driver also accepts `postgres://`. Default user is `postgres`. Default port is 5432. Default database is the user name. A missing host is refused. |
| `hypertable` | yes | Target hypertable. It must match `[A-Za-z0-9_]+`. |
| `time_column` | no | Time partition column. Default `time`. It must match `[A-Za-z0-9_]+`. |
| `sql_template` | yes | UPSERT statement with `$1` (time), `$2` (device id), `$3` (topic), and `$4` (metrics). Markers inside strings, quoted names, and comments do not count. Any other set is refused. |
| `pool_size` | no | Driver pool size. Default 10. A value of 0 is refused. |
| `batch_size` | no | Rows per batch. Default 200. A value of 0 is refused. |
| `batch_timeout_ms` | no | Linger before a stale batch flushes. Default 50. |

Example:

```json
{
  "id": "ts-sink-1",
  "kind": "timescaledb",
  "config": {
    "connection_url": "postgresql://u:p@127.0.0.1:5432/db",
    "hypertable": "sensor_metrics",
    "time_column": "time",
    "sql_template": "INSERT INTO sensor_metrics (time, device_id, topic, metrics) VALUES ($1, $2, $3, $4::jsonb) ON CONFLICT (time, device_id) DO UPDATE SET metrics = EXCLUDED.metrics",
    "pool_size": 2,
    "batch_size": 50,
    "batch_timeout_ms": 25
  }
}
```

> [!NOTE]
> The docs check validates connector creation and error handling on the management API without writing rows to an external TimescaleDB server.

## Check that it works

The test creates the connector on both the v1 and v5 routes using `timescaledb` and `timescale`. It also checks the refusals of a bad scheme, a bad template, and a zero pool.

```toml test
[node]
id = "docs-connector-timescaledb"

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
import json, os, urllib.request, urllib.error
port = os.environ.get("API_PORT", "18083")
key = os.environ["API_KEY"]

def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=data, method=method,
        headers={"Authorization": f"Bearer {key}",
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as res:
            raw = res.read().decode()
            return res.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as err:
        raw = err.read().decode()
        try:
            return err.code, json.loads(raw)
        except ValueError:
            return err.code, raw

full = {
    "connection_url": "postgresql://u:p@127.0.0.1:5432/db",
    "hypertable": "sensor_metrics",
    "time_column": "time",
    "sql_template": "INSERT INTO sensor_metrics (time, device_id, topic, metrics) VALUES ($1, $2, $3, $4::jsonb) ON CONFLICT (time, device_id) DO UPDATE SET metrics = EXCLUDED.metrics",
    "pool_size": 2,
    "batch_size": 50,
    "batch_timeout_ms": 25,
}

status, created = call("POST", "/api/v1/direct/connectors",
                       {"id": "ts-sink-1", "kind": "timescaledb", "config": full})
assert status in (201, 400), (status, created)
if status == 201:
    assert created["kind"] == "timescaledb", (status, created)

    status, created = call("POST", "/api/v1/direct/connectors",
                           {"id": "ts-v1-alias", "kind": "timescale", "config": full})
    assert status == 201 and created["kind"] == "timescaledb", (status, created)

    status, created = call("POST", "/api/v1/direct/connectors",
                           {"id": "ts-bad-scheme", "kind": "timescaledb",
                            "config": {**full, "connection_url": "mysql://u:p@h/db"}})
    assert status == 400 and "connection_url" in json.dumps(created), (status, created)

    status, created = call("POST", "/api/v1/direct/connectors",
                           {"id": "ts-bad-template", "kind": "timescaledb",
                            "config": {**full,
                                       "sql_template": "INSERT INTO t VALUES ($1, $2, $3)"}})
    assert status == 400 and "sql_template" in json.dumps(created), (status, created)

    status, created = call("POST", "/api/v1/direct/connectors",
                           {"id": "ts-bad-pool", "kind": "timescaledb",
                            "config": {**full, "pool_size": 0}})
    assert status == 400 and "pool_size" in json.dumps(created), (status, created)
else:
    assert "timescaledb" in created["error"].lower(), (status, created)

status, created = call("POST", "/api/v1/connectors",
                       {"name": "ts-v5", "type": "timescale", **full})
assert status == 201, (status, created)
assert created["type"] == "timescale", (status, created)
print("timescaledb")
PY
```

```output
timescaledb
```

## Limits

- A `connection_url` without the `postgresql://` or `postgres://` prefix is refused with `400`. A missing host or bad port is refused.
- A `hypertable` or `time_column` outside `[A-Za-z0-9_]+` is refused with `400`.
- A `sql_template` without exactly `$1` to `$4` is refused with `400`.
- A `pool_size` of `0` is refused. A `batch_size` of `0` is refused.
- The connector uses the maintained PostgreSQL driver transport for live database connections.
- An explicit `sslmode=require`, `verify-ca`, or `verify-full` opts into TLS through the system trust store. Other URLs stay plaintext. An empty trust store denies the connection.
- The driver supports MD5 and SCRAM-SHA-256 authentication. A wrong password fails closed with a connection error.
- Values travel as bound parameters (`$1` time, `$2` device id, `$3` topic, `$4` metrics). One extended-protocol round trip runs per row.
- `$1` carries RFC 3339 millisecond text. Time columns bind as time. Date columns bind as days. Other columns bind as text. A bad timestamp fails the row with SQLSTATE `22008`.
- `$2` comes from the JSON `device_id` field or the topic. `$4` carries the payload as JSON or as a JSON string.
- A payload that is not valid UTF-8 is refused. An empty topic is refused.
- Retryable database states restore rows and back off: class `08`, `57P01` to `57P03`, `40001`, and `40P01`. Other states fail the batch.
- A failed flush restores rows in order and backs off. Backoff starts at 2 s and doubles up to 30 s. Flushes fail fast during backoff.
- The connect timeout is 5 seconds. The statement timeout is 10 seconds.
- The connector runs behind the rule engine bounded queue. A slow server sheds load and never stalls publishers.
- The tier is community. The kind ships in the default build.
- An orderly stop flushes waiting rows once and logs the count of rows that could not be sent.

## Other names and API status

This connector is also known as `timescale`. Requests to `/connectors/timescale/` redirect to this page.

Both the v1 and v5 routes accept `timescaledb` and `timescale` and store the validated connector.

- Connects through the broker SSRF address policy; see [Connector SSRF request-filter policy](../concepts/connector-ssrf.md).

## Next steps

- Feed the connector from a rule in [Actions](../rules/actions.md).
- See every kind in [Connectors](./index.md).
