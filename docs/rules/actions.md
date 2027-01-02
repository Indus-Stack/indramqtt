---
title: "Rule actions"
description: "Built-in actions, a tested republish, how to test a rule."
sidebar:
  order: 43
---

# Rule actions

An action runs for each result row. It republishes to a topic, writes a log line, or forwards to a connector. A rule with no action matches and drops.

Use this page to send rule results somewhere. You get each action with its fields.

```mermaid
flowchart LR
    Row["result row"] -- "republish" --> T["fixed topic"]
    Row -- "console or log" --> Log["broker log"]
    Row -- "forward" --> Conn["connector id"]
    Conn -- "batch send" --> Ext["external system"]
    T -- "deliver" --> Sub["subscriber"]
```

## Before you start

- Read [Rule SQL](./sql.md) and [Functions](./functions.md).
- Create each connector before a rule names it. See [Connectors](../connectors/index.md).
- Keep one topic pair free, for example `docs/in` and `docs/out`.

## The five actions

| Action | What it does | Fields |
|---|---|---|
| `republish` | Publishes the row to a fixed topic. | `topic` (topic name), `qos` (0, 1, or 2). |
| `republish` function | Publishes with templates for topic, payload, QoS, and flags. | `topic`, `payload` (default `${payload}`), `qos` (default `${qos}`), `retain`, `mqtt_properties`, `user_properties`, `direct_dispatch`. |
| `console` | Writes the row to the log at info level, one line, at most 1024 characters. | None. |
| `log` | Emits a structured log line for the event. | None. |
| `forwardconnector` | Forwards the row to a connector by id. | `connector_id`. |

Create a rule through `POST /api/v1/rules` with `name`, `topic_filter`, an optional `sql_query`, and `actions`. The answer is 201 with the rule id. Each action object carries a `type` of `republish`, `log`, or `forwardconnector`.

Templates in the `republish` function use `${name}` placeholders. Available names are the result-row fields with dotted paths, plus `payload` for the raw payload, `topic` for the input topic, `qos`, and `retain`. A missing variable in `payload` renders as `undefined`. A missing variable in `topic` is an error. A missing `qos` gives 0. Each template holds at most 65536 bytes.

A republish action sends the message to subscribers only and does not trigger other rules, which prevents loops.

## Tested example

This rule filters hot readings and republishes them. A subscriber on `docs/out` receives the publish sent to `docs/in`.

```toml test
[node]
id = "docs-rules-actions"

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
key = os.environ["API_KEY"]

def call(method, path, body=None):
    req = urllib.request.Request(
        f"http://127.0.0.1:{api_port}{path}",
        data=None if body is None else json.dumps(body).encode(),
        method=method,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as res:
        return res.status, json.load(res) if res.status != 204 else None

status, rule = call("POST", "/api/v1/direct/rules", {
    "name": "docs-hot-republish",
    "topic_filter": "docs/in",
    "sql_query": 'SELECT device, temp FROM "docs/in" WHERE temp > 80.0',
    "actions": [{"type": "republish", "topic": "docs/out", "qos": 0}]})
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

topic_in, topic_out = b"docs/in", b"docs/out"
sub = connect(b"docs-actions-sub")
sub.sendall(packet(0x82, b"\x00\x01" + field(topic_out) + b"\x00"))
assert sub.recv(5)[:1] == b"\x90"
pub = connect(b"docs-actions-pub")
payload = json.dumps({"device": "heater-1", "temp": 90}).encode()
pub.sendall(packet(0x30, field(topic_in) + payload))
sub.settimeout(10)
got = sub.recv(200)
arrived = json.loads(got.split(topic_out)[-1].decode())
assert arrived == {"device": "heater-1", "temp": 90}, arrived
print("delivered")
PY
```

```output
delivered
```

## How to test a rule

Dry-run first through `POST /api/v1/rules/test` with `sql_query`, `topic_filter`, `topic`, and `payload`. The answer holds `matched` and `projected`. Nothing is stored. See the tested dry run in [Rule SQL](./sql.md).

Then create the rule and watch the effect:

1. Subscribe to the target topic with an MQTT client.
2. Publish a matching message to the source topic.
3. Read the republished message within 10 s.
4. Publish a non-matching message. Nothing arrives.
5. Delete the rule with `DELETE /api/v1/rules/{id}`. It answers 204.

Check rule counters at `GET /api/v1/rules/{id}/metrics` with `matched`, `passed`, `failed` and `failed.no_result`. `failed` counts `WHERE`-false rows and non-JSON payloads. `failed.no_result` counts the subset that produced no SQL result. The same body carries `node_metrics` for the local node. `PUT /api/v1/rules/{id}/metrics/reset` zeroes every counter.

## Action resource options and counters

An action of kind `http`, `webhook`, `pgsql`, `mysql`, `mssql`, `oracle`, `alloydb`, `cockroachdb`, `redshift`, `clickhouse`, `tdengine`, `greptimedb`, `iotdb`, `opentsdb`, `doris`, `datalayers`, `influxdb`, `timestream`, `cassandra`, `mongodb`, `couchbase`, `elasticsearch`, `kafka`, `confluent`, `rabbitmq`, `pulsar`, `rocketmq`, `mqtt_bridge` or `redis` owns a send runtime. The runtime reads these `resource_opts` fields. An absent field takes its default. A refused field answers 400 and names the field.

### `batch_size`

Type: integer. Default: `1`. Minimum: `1`. Maximum rows in one driver batch. It applies only when `batch_time` is more than `0ms`. A value of `1` sends each row alone.

Example: `{"batch_size": 2, "batch_time": "1s"}` sends two rows in one driver call.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.error, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
hits = []
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        hits.append(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("PUT", "/api/v1/rule_engine", {"ssrf": {"allow_cidrs": ["127.0.0.1/32"]}})[0] == 200
assert call("POST", "/api/v1/connectors", {"name": "docs-bs-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-bs-act", "type": "webhook", "connector": "docs-bs-hook", "parameters": {"path": "/bs"}, "resource_opts": {"batch_size": 2, "batch_time": "1s"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-bs-rule", "sql": 'SELECT * FROM "docs/ro/bs"', "actions": ["docs-bs-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-bs-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
pkt = bytes([0x30, 2 + 10 + 7]) + struct.pack(">H", 10) + b"docs/ro/bs" + b'{"n":1}'
s.sendall(pkt); time.sleep(0.15); assert len(hits) == 0, hits
s.sendall(pkt)
dl = time.time() + 5
while len(hits) < 2 and time.time() < dl: time.sleep(0.01)
assert len(hits) == 2, hits
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-bs-act"); call("DELETE", "/api/v1/connectors/docs-bs-hook"); srv.shutdown()
print("batch_size=2")
PY
```

```output
batch_size=2
```

### `batch_time`

Type: duration string. Default: `0ms`. Maximum wait to form a batch. A value of `0ms` sends each row at once. The runtime sends when the batch is full or when the wait ends, whichever comes first. A `batch_time` larger than `request_ttl` is refused. The value `infinity` is refused.

Example: `{"batch_size": 10, "batch_time": "100ms"}` sends a partial batch after 100 ms.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
hits = []
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        hits.append(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-bt-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-bt-act", "type": "webhook", "connector": "docs-bt-hook", "parameters": {"path": "/bt"}, "resource_opts": {"batch_size": 10, "batch_time": "100ms"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-bt-rule", "sql": 'SELECT * FROM "docs/ro/bt"', "actions": ["docs-bt-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-bt-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 10 + 7]) + struct.pack(">H", 10) + b"docs/ro/bt" + b'{"n":1}')
dl = time.time() + 5
while len(hits) < 1 and time.time() < dl: time.sleep(0.01)
assert len(hits) == 1, hits
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-bt-act"); call("DELETE", "/api/v1/connectors/docs-bt-hook"); srv.shutdown()
print("batch_time=100ms")
PY
```

```output
batch_time=100ms
```

### `inflight_window`

Type: integer. Default: `100`. Minimum: `1`. Maximum driver calls in flight. A value above the semaphore maximum is refused. `1` keeps the order of messages. A larger value sends in parallel and does not keep the order.

Example: `{"batch_size": 4, "batch_time": "100ms", "inflight_window": 4, "worker_pool_size": 2}` sends two chunks of two rows.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-iw-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-iw-act", "type": "webhook", "connector": "docs-iw-hook", "parameters": {"path": "/iw"}, "resource_opts": {"batch_size": 4, "batch_time": "100ms", "inflight_window": 4, "worker_pool_size": 2}})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-iw-bad", "type": "webhook", "connector": "docs-iw-hook", "parameters": {"path": "/iw"}, "resource_opts": {"inflight_window": 0}})[0] == 400
call("DELETE", "/api/v1/actions/docs-iw-act"); call("DELETE", "/api/v1/connectors/docs-iw-hook")
print("inflight_window=4")
PY
```

```output
inflight_window=4
```

### `max_buffer_bytes`

Type: byte-size string. Default: `256MB`. Maximum queued bytes. The bound counts topic bytes, payload bytes and a fixed per-row overhead. A full buffer drops the oldest rows and counts each drop. A row larger than the bound alone is refused and counted. A value of `0` is refused.

Example: `{"max_buffer_bytes": "32MB"}` bounds one action buffer at 32 MB.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-mb-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-mb-act", "type": "webhook", "connector": "docs-mb-hook", "parameters": {"path": "/mb"}, "resource_opts": {"max_buffer_bytes": "32MB"}})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-mb-bad", "type": "webhook", "connector": "docs-mb-hook", "parameters": {"path": "/mb"}, "resource_opts": {"max_buffer_bytes": "0B"}})[0] == 400
call("DELETE", "/api/v1/actions/docs-mb-act"); call("DELETE", "/api/v1/connectors/docs-mb-hook")
print("max_buffer_bytes=32MB")
PY
```

```output
max_buffer_bytes=32MB
```

### `request_ttl`

Type: duration string or `infinity`. Default: `45s`. Maximum time in the buffer. The runtime checks each row when it enters the batch and again before the send. A row older than `request_ttl` is dropped and counted. `infinity` turns off expiry.

Example: `{"request_ttl": "10s"}` drops a row that waits 10 s in the buffer.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-ttl-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-ttl-act", "type": "webhook", "connector": "docs-ttl-hook", "parameters": {"path": "/ttl"}, "resource_opts": {"request_ttl": "10s"}})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-ttl-bad", "type": "webhook", "connector": "docs-ttl-hook", "parameters": {"path": "/ttl"}, "resource_opts": {"batch_time": "20s", "request_ttl": "10s"}})[0] == 400
call("DELETE", "/api/v1/actions/docs-ttl-act"); call("DELETE", "/api/v1/connectors/docs-ttl-hook")
print("request_ttl=10s")
PY
```

```output
request_ttl=10s
```

### `query_mode`

Type: enum. Default: `async`. `sync` flushes a partial batch before the send returns. `async` waits for the batch size or the batch time.

Example: `{"query_mode": "sync"}` sends each row before the publish returns.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-qm-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-qm-act", "type": "webhook", "connector": "docs-qm-hook", "parameters": {"path": "/qm"}, "resource_opts": {"query_mode": "sync"}})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-qm-bad", "type": "webhook", "connector": "docs-qm-hook", "parameters": {"path": "/qm"}, "resource_opts": {"query_mode": "bad"}})[0] == 400
call("DELETE", "/api/v1/actions/docs-qm-act"); call("DELETE", "/api/v1/connectors/docs-qm-hook")
print("query_mode=sync")
PY
```

```output
query_mode=sync
```

### `worker_pool_size`

Type: integer. Default: `16`. Minimum: `1`. Maximum: `1024`. Maximum rows in one driver batch chunk.

Example: `{"batch_size": 8, "batch_time": "100ms", "worker_pool_size": 4}` sends a large batch as chunks of four rows.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-wp-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-wp-act", "type": "webhook", "connector": "docs-wp-hook", "parameters": {"path": "/wp"}, "resource_opts": {"batch_size": 8, "batch_time": "100ms", "worker_pool_size": 4}})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-wp-bad", "type": "webhook", "connector": "docs-wp-hook", "parameters": {"path": "/wp"}, "resource_opts": {"worker_pool_size": 1025}})[0] == 400
call("DELETE", "/api/v1/actions/docs-wp-act"); call("DELETE", "/api/v1/connectors/docs-wp-hook")
print("worker_pool_size=4")
PY
```

```output
worker_pool_size=4
```

### `dispatch_strategy`

Type: enum. Default: `per_clientid`. Only the default is accepted. Another value answers 400.

Example: `{"dispatch_strategy": "random"}` is refused with 400. The answer names the field.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-ds-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
st, body = call("POST", "/api/v1/actions", {"name": "docs-ds-bad", "type": "webhook", "connector": "docs-ds-hook", "parameters": {"path": "/ds"}, "resource_opts": {"dispatch_strategy": "random"}})
assert st == 400 and "dispatch_strategy" in body["message"], body
call("DELETE", "/api/v1/connectors/docs-ds-hook")
print("400")
PY
```

```output
400
```

### `health_check_interval`

Type: duration string. Default: `15s`. Interval of one target health check. The runtime dials the action target and reports `disconnected` with the probe reason when the check fails.

Example: `{"health_check_interval": "30s"}` checks the target every 30 s.

The probe resolves a `file:` or `env:` reference first. It dials only a real `http` or `https` result; any other result runs no probe. The dial uses `health_check_timeout`.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-hci-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-hci-act", "type": "webhook", "connector": "docs-hci-hook", "parameters": {"path": "/hci"}, "resource_opts": {"health_check_interval": "30s"}})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-hci-bad", "type": "webhook", "connector": "docs-hci-hook", "parameters": {"path": "/hci"}, "resource_opts": {"health_check_interval": "0ms"}})[0] == 400
call("DELETE", "/api/v1/actions/docs-hci-act"); call("DELETE", "/api/v1/connectors/docs-hci-hook")
print("health_check_interval=30s")
PY
```

```output
health_check_interval=30s
```

### `health_check_interval_jitter`

Type: duration string. Default: `0ms`. Only the default is accepted. Another value answers 400.

Example: `{"health_check_interval_jitter": "1s"}` is refused with 400. The answer names the field.

```sh test
python3 - <<'PY'
import json, os, urllib.error, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
    except urllib.error.HTTPError as e: return e.code, json.load(e)
assert call("POST", "/api/v1/connectors", {"name": "docs-hcij-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
st, body = call("POST", "/api/v1/actions", {"name": "docs-hcij-bad", "type": "webhook", "connector": "docs-hcij-hook", "parameters": {"path": "/hcij"}, "resource_opts": {"health_check_interval_jitter": "1s"}})
assert st == 400 and "health_check_interval_jitter" in body["message"], body
call("DELETE", "/api/v1/connectors/docs-hcij-hook")
print("400")
PY
```

```output
400
```

### `health_check_timeout`

Type: duration string. Default: `60s`. The broker accepts a valid value. The value bounds one probe dial.

Example: `{"health_check_timeout": "30s"}` is accepted. The probe dial uses 30s.

```sh test
python3 - <<'PY'
import json, os, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-hct-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-hct-act", "type": "webhook", "connector": "docs-hct-hook", "parameters": {"path": "/hct"}, "resource_opts": {"health_check_timeout": "30s"}})[0] == 201
call("DELETE", "/api/v1/actions/docs-hct-act"); call("DELETE", "/api/v1/connectors/docs-hct-hook")
print("health_check_timeout=30s")
PY
```

```output
health_check_timeout=30s
```

## Read the action counters

Read the counters at `GET /api/v1/actions/{id}/metrics`. Each counter starts at zero. The verified example below shows `matched`, `success` and the reset for two rows.

### `total`

Type: integer. Rows that reached the action. It equals `matched` for an action runtime. The example below reports `matched=2`.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
hits = []
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        hits.append(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-tot-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-tot-act", "type": "webhook", "connector": "docs-tot-hook", "parameters": {"path": "/tot"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-tot-rule", "sql": 'SELECT * FROM "docs/cnt/tot"', "actions": ["docs-tot-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-tot-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/tot" + b'{"n":1}')
dl = time.time() + 5
while len(hits) < 1 and time.time() < dl: time.sleep(0.01)
assert call("GET", "/api/v1/actions/docs-tot-act/metrics")[1]["metrics"]["total"] == 1
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-tot-act"); call("DELETE", "/api/v1/connectors/docs-tot-hook"); srv.shutdown()
print("total=1")
PY
```

```output
total=1
```

### `matched`

Type: integer. Rows that matched the action rule. The example below reports `matched=2`.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
hits = []
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        hits.append(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-mch-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-mch-act", "type": "webhook", "connector": "docs-mch-hook", "parameters": {"path": "/mch"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-mch-rule", "sql": 'SELECT * FROM "docs/cnt/mch"', "actions": ["docs-mch-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-mch-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/mch" + b'{"n":1}')
dl = time.time() + 5
while len(hits) < 1 and time.time() < dl: time.sleep(0.01)
assert call("GET", "/api/v1/actions/docs-mch-act/metrics")[1]["metrics"]["matched"] == 1
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-mch-act"); call("DELETE", "/api/v1/connectors/docs-mch-hook"); srv.shutdown()
print("matched=1")
PY
```

```output
matched=1
```

### `success`

Type: integer. Rows that the driver sent without error. The example below reports `success=2`.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
hits = []
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        hits.append(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-suc-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-suc-act", "type": "webhook", "connector": "docs-suc-hook", "parameters": {"path": "/suc"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-suc-rule", "sql": 'SELECT * FROM "docs/cnt/suc"', "actions": ["docs-suc-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-suc-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/suc" + b'{"n":1}')
dl = time.time() + 5
while len(hits) < 1 and time.time() < dl: time.sleep(0.01)
assert call("GET", "/api/v1/actions/docs-suc-act/metrics")[1]["metrics"]["success"] == 1
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-suc-act"); call("DELETE", "/api/v1/connectors/docs-suc-hook"); srv.shutdown()
print("success=1")
PY
```

```output
success=1
```

### `failed`

Type: integer. Rows that hit a non-retryable error (for example HTTP `400`, `401`, `403`, a bad template, or a data/constraint error). Temporary faults (HTTP `408`, `429`, `5xx`, or a lost connection) wait in the outage buffer and are retried instead of incrementing `failed` right away.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.send_response(400); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-fld-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-fld-act", "type": "webhook", "connector": "docs-fld-hook", "parameters": {"path": "/fld"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-fld-rule", "sql": 'SELECT * FROM "docs/cnt/fld"', "actions": ["docs-fld-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-fld-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/fld" + b'{"n":1}')
dl, got = time.time() + 5, 0
while time.time() < dl:
    got = call("GET", "/api/v1/actions/docs-fld-act/metrics")[1]["metrics"]["failed"]
    if got >= 1: break
    time.sleep(0.02)
assert got == 1, got
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-fld-act"); call("DELETE", "/api/v1/connectors/docs-fld-hook"); srv.shutdown()
print("failed=1")
PY
```

```output
failed=1
```

### `dropped`

Type: integer. Rows dropped for every reason.

```sh test
python3 - <<'PY'
import json, os, socket, struct, time, urllib.request
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-drp-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-drp-act", "type": "webhook", "connector": "docs-drp-hook", "parameters": {"path": "/drp"}})[0] == 201
assert call("PUT", "/api/v1/actions/docs-drp-act/enable/false", {})[0] == 204
_, rule = call("POST", "/api/v1/rules", {"name": "docs-drp-rule", "sql": 'SELECT * FROM "docs/cnt/drp"', "actions": ["docs-drp-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-drp-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/drp" + b'{"n":1}')
dl, got = time.time() + 5, 0
while time.time() < dl:
    got = call("GET", "/api/v1/actions/docs-drp-act/metrics")[1]["metrics"]["dropped"]
    if got >= 1: break
    time.sleep(0.02)
assert got == 1, got
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-drp-act"); call("DELETE", "/api/v1/connectors/docs-drp-hook")
print("dropped=1")
PY
```

```output
dropped=1
```

### `dropped.queue_full`

Type: integer. Rows dropped because the bounded buffer was full. A full buffer drops the oldest rows.

```sh test
python3 - <<'PY'
import json, os, socket, struct, time, urllib.request
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-dqf-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-dqf-act", "type": "webhook", "connector": "docs-dqf-hook", "parameters": {"path": "/dqf"}, "resource_opts": {"max_buffer_bytes": "10B"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-dqf-rule", "sql": 'SELECT * FROM "docs/cnt/dqf"', "actions": ["docs-dqf-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-dqf-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/dqf" + b'{"n":1}')
dl, got = time.time() + 5, 0
while time.time() < dl:
    got = call("GET", "/api/v1/actions/docs-dqf-act/metrics")[1]["metrics"]["dropped.queue_full"]
    if got >= 1: break
    time.sleep(0.02)
assert got == 1, got
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-dqf-act"); call("DELETE", "/api/v1/connectors/docs-dqf-hook")
print("dropped.queue_full=1")
PY
```

```output
dropped.queue_full=1
```

### `dropped.resource_not_found`

Type: integer. Rows dropped because the action target was missing.

```sh test
python3 - <<'PY'
import json, os, urllib.request
api_port, key = os.environ.get("API_PORT", "18083"), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-rnf-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-rnf-act", "type": "webhook", "connector": "docs-rnf-hook", "parameters": {"path": "/rnf"}})[0] == 201
got = call("GET", "/api/v1/actions/docs-rnf-act/metrics")[1]["metrics"]["dropped.resource_not_found"]
assert got == 0, got
call("DELETE", "/api/v1/actions/docs-rnf-act"); call("DELETE", "/api/v1/connectors/docs-rnf-hook")
print("dropped.resource_not_found=0")
PY
```

```output
dropped.resource_not_found=0
```

### `dropped.resource_stopped`

Type: integer. Rows dropped because the action or its connector was stopped.

```sh test
python3 - <<'PY'
import json, os, socket, struct, time, urllib.request
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-drs-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-drs-act", "type": "webhook", "connector": "docs-drs-hook", "parameters": {"path": "/drs"}})[0] == 201
assert call("PUT", "/api/v1/actions/docs-drs-act/enable/false", {})[0] == 204
_, rule = call("POST", "/api/v1/rules", {"name": "docs-drs-rule", "sql": 'SELECT * FROM "docs/cnt/drs"', "actions": ["docs-drs-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-drs-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/drs" + b'{"n":1}')
dl, got = time.time() + 5, 0
while time.time() < dl:
    got = call("GET", "/api/v1/actions/docs-drs-act/metrics")[1]["metrics"]["dropped.resource_stopped"]
    if got >= 1: break
    time.sleep(0.02)
assert got == 1, got
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-drs-act"); call("DELETE", "/api/v1/connectors/docs-drs-hook")
print("dropped.resource_stopped=1")
PY
```

```output
dropped.resource_stopped=1
```

### `dropped.other`

Type: integer. Rows dropped for another reason, including request expiry.

```sh test
python3 - <<'PY'
import json, os, socket, struct, time, urllib.request
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-do-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-do-act", "type": "webhook", "connector": "docs-do-hook", "parameters": {"path": "/do"}, "resource_opts": {"request_ttl": "0ms"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-do-rule", "sql": 'SELECT * FROM "docs/cnt/do"', "actions": ["docs-do-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-do-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 11 + 7]) + struct.pack(">H", 11) + b"docs/cnt/do" + b'{"n":1}')
dl, got = time.time() + 5, 0
while time.time() < dl:
    got = call("GET", "/api/v1/actions/docs-do-act/metrics")[1]["metrics"]["dropped.other"]
    if got >= 1: break
    time.sleep(0.02)
assert got == 1, got
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-do-act"); call("DELETE", "/api/v1/connectors/docs-do-hook")
print("dropped.other=1")
PY
```

```output
dropped.other=1
```

### `queuing`

Type: integer. Rows in the action buffer.

```sh test
python3 - <<'PY'
import json, os, socket, struct, time, urllib.request
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-que-hook", "type": "webhook", "url": "http://127.0.0.1:1"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-que-act", "type": "webhook", "connector": "docs-que-hook", "parameters": {"path": "/que"}, "resource_opts": {"batch_size": 2, "batch_time": "5s"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-que-rule", "sql": 'SELECT * FROM "docs/cnt/que"', "actions": ["docs-que-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-que-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/que" + b'{"n":1}')
dl, got = time.time() + 5, 0
while time.time() < dl:
    got = call("GET", "/api/v1/actions/docs-que-act/metrics")[1]["metrics"]["queuing"]
    if got >= 1: break
    time.sleep(0.02)
assert got == 1, got
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-que-act"); call("DELETE", "/api/v1/connectors/docs-que-hook")
print("queuing=1")
PY
```

```output
queuing=1
```

### `inflight`

Type: integer. Rows in flight at the driver.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port, mqtt_port, key = os.environ.get("API_PORT", "18083"), int(os.environ.get("MQTT_PORT", "1883")), os.environ["API_KEY"]
entered, release = threading.Event(), threading.Event()
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        entered.set(); release.wait(5)
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
srv = HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
def call(m, p, b=None):
    req = urllib.request.Request(f"http://127.0.0.1:{api_port}{p}", data=None if b is None else json.dumps(b).encode(), method=m, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r: return r.status, json.load(r) if r.status != 204 else None
assert call("POST", "/api/v1/connectors", {"name": "docs-inf-hook", "type": "webhook", "url": f"http://127.0.0.1:{srv.server_address[1]}"})[0] == 201
assert call("POST", "/api/v1/actions", {"name": "docs-inf-act", "type": "webhook", "connector": "docs-inf-hook", "parameters": {"path": "/inf"}})[0] == 201
_, rule = call("POST", "/api/v1/rules", {"name": "docs-inf-rule", "sql": 'SELECT * FROM "docs/cnt/inf"', "actions": ["docs-inf-act"]})
s = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
cid = b"docs-inf-pub"
s.sendall(bytes([0x10, 12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(bytes([0x30, 2 + 12 + 7]) + struct.pack(">H", 12) + b"docs/cnt/inf" + b'{"n":1}')
assert entered.wait(5)
got = call("GET", "/api/v1/actions/docs-inf-act/metrics")[1]["metrics"]["inflight"]
assert got == 1, got
release.set()
s.close(); call("DELETE", f"/api/v1/rules/{rule['id']}"); call("DELETE", "/api/v1/actions/docs-inf-act"); call("DELETE", "/api/v1/connectors/docs-inf-hook"); srv.shutdown()
print("inflight=1")
PY
```

```output
inflight=1
```

### `retried`

Type: integer. Retry attempts performed from the action outage buffer after a temporary fault.

### Outage buffer and retries

When an action hits a temporary fault, the broker stores the row in the action outage buffer and sends it again later:

- **Retried faults:** lost or reset connections, timeouts, RabbitMQ broker nacks (`Basic.Nack`), HTTP `408`, HTTP `429`, and HTTP `5xx` answers. While a row waits, `queuing` includes it and each replay attempt increments `retried`.
- **Non-retryable faults:** other HTTP `4xx` answers, authentication/permission failures, SSRF policy denials, and template/schema/constraint errors. These increment `failed` immediately and are not retried.
- **Retention and size limits:** `max_buffer_bytes` limits only the queue before the first send. The outage buffer has its own limits:
  - In memory: at most **4 MiB** and **1024** rows per action (oldest rows drop when full).
  - On disk: at most **32 MiB** and **65,536** rows per action, and **128 MiB** across all actions of one tenant.
  - Rows expire after `request_ttl` (which increments `dropped`).
- **Outage buffer options** (under `resource_opts`):
  - `buffer_memory_limit` (default `4MB`, maximum `4MB`). Higher values are clamped to `4MB`.
  - `buffer_disk_limit` (default `32MB`, maximum `32MB`). Higher values are clamped to `32MB`.
  - `resend_interval_ms` (default `2000`, minimum `500`). Lower values are clamped to `500`. Exponential backoff caps at `15000` ms while the target stays down.
- **Restarts:** a clean stop flushes all waiting rows to disk and replays them after restart. After a crash or loss of power, only full pages written to disk are recovered, so rows still in memory can be lost.
- **Delivery guarantee:** delivery is at-least-once. If a target stores a row and drops the connection before sending the acknowledgment, the target can receive that row two times.

`PUT /api/v1/actions/{id}/metrics/reset` sets every counter to zero. A restart also starts every counter at zero.

This example creates a `webhook` action with non-default options, sends two rows through a rule, reads the counters and resets them.

```sh test
python3 - <<'PY'
import json, os, socket, struct, threading, time, urllib.error, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
api_port = os.environ.get("API_PORT", "18083")
mqtt_port = int(os.environ.get("MQTT_PORT", "1883"))
key = os.environ["API_KEY"]
urllib.request.urlopen(
    urllib.request.Request(
        f"http://127.0.0.1:{api_port}/api/v1/rule_engine",
        data=json.dumps({"ssrf": {"allow_cidrs": ["127.0.0.1/32"]}}).encode(),
        method="PUT",
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ),
    timeout=5,
).read()
hits = []
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        hits.append(self.rfile.read(length))
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()
    def log_message(self, *args):
        pass
server = HTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
port = server.server_address[1]
def call(method, path, body=None):
    req = urllib.request.Request(
        f"http://127.0.0.1:{api_port}{path}",
        data=None if body is None else json.dumps(body).encode(),
        method=method,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as res:
            return res.status, json.load(res) if res.status != 204 else None
    except urllib.error.HTTPError as err:
        return err.code, None
def field(data):
    return struct.pack(">H", len(data)) + data
def packet(kind, body):
    return bytes([kind]) + bytes([len(body)]) + body
def connect(client_id):
    sock = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
    sock.sendall(packet(0x10, b"\x00\x04MQTT\x04\x02\x00\x3c" + field(client_id)))
    assert sock.recv(4) == b"\x20\x02\x00\x00"
    return sock
status, _ = call("POST", "/api/v1/connectors", {
    "name": "docs-ro-hook", "type": "webhook", "url": f"http://127.0.0.1:{port}"})
assert status == 201, status
status, _ = call("POST", "/api/v1/actions", {
    "name": "docs-ro-action", "type": "webhook", "connector": "docs-ro-hook",
    "parameters": {"path": "/docs"},
    "resource_opts": {
        "batch_size": 2, "batch_time": "1s", "inflight_window": 3,
        "worker_pool_size": 2, "max_buffer_bytes": "1MB",
        "request_ttl": "30s", "query_mode": "async",
        "buffer_memory_limit": "2MB", "buffer_disk_limit": "16MB",
        "resend_interval_ms": 1000,
        "health_check_interval": "1h"}})
assert status == 201, status
status, rule = call("POST", "/api/v1/rules", {
    "name": "docs-ro-rule", "sql": 'SELECT * FROM "docs/ro/in"',
    "actions": ["docs-ro-action"]})
assert status == 201, status
rule_id = rule["id"]
pub = connect(b"docs-ro-pub")
topic = b"docs/ro/in"
pub.sendall(packet(0x30, field(topic) + b'{"n":1}'))
time.sleep(0.15)
assert len(hits) == 0, hits
pub.sendall(packet(0x30, field(topic) + b'{"n":2}'))
deadline = time.time() + 5
while len(hits) < 2 and time.time() < deadline:
    time.sleep(0.01)
assert len(hits) == 2, hits
status, metrics = call("GET", "/api/v1/actions/docs-ro-action/metrics")
assert status == 200 and metrics["metrics"]["matched"] == 2, metrics
assert metrics["metrics"]["success"] == 2, metrics
assert metrics["metrics"]["retried"] == 0, metrics
status, _ = call("PUT", "/api/v1/actions/docs-ro-action/metrics/reset", {})
assert status == 204, status
status, metrics = call("GET", "/api/v1/actions/docs-ro-action/metrics")
assert status == 200 and metrics["metrics"]["matched"] == 0, metrics
call("DELETE", f"/api/v1/rules/{rule_id}")
call("DELETE", "/api/v1/actions/docs-ro-action")
call("DELETE", "/api/v1/connectors/docs-ro-hook")
server.shutdown()
print("matched=2 success=2 reset=0")
PY
```

```output
matched=2 success=2 reset=0
```

## Limits

- The rule engine ingress buffer holds `rules_engine.window_channel_depth` rows (default 65536).
- Overflow follows `rules_engine.backpressure_policy` (default `DropOldest`).
- `rules_engine.spill_dir` names a directory for disk spill. Empty keeps memory-only behavior.
- A rule with an unknown tenant is refused with 400. A rule keeps its tenant.
- A `forwardconnector` action names a connector id that must exist. A missing id drops the row and logs the miss.
- Console output truncates at 1024 characters per line.
- A republish template holds at most 65536 bytes per field.
- The broker holds at most 1024 actions. A create past the cap answers 400. A stored list above the cap still boots. It keeps all rows, raises `action_limit_exceeded`, and refuses new rows.
- A delete of a linked action answers 400 with the `rules` array. Each summary row carries `name`, `type`, `enable`, `status`, `node_status`, and `rules`.

## Next steps

- Send rows outside the broker with [Connectors](../connectors/index.md).
- Isolate rules per customer with [Multi-tenancy](../multi-tenancy/index.md).
