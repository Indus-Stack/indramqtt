---
title: Listeners
description: The four MQTT listeners and how to select one.
sidebar:
  order: 20
---

# Listeners

The broker serves MQTT on four listeners. Use TCP inside a trusted network. Use TLS or secure WebSocket on an open network. You get one binary with all four.

```mermaid
flowchart LR
    Tcp["listeners.tcp :1883"] -- "plain MQTT" --> Kernel["kernel"]
    Tls["listeners.tls :8883"] -- "MQTT over TLS" --> Kernel
    Ws["listeners.ws :8083/mqtt"] -- "MQTT over WebSocket" --> Kernel
    Wss["listeners.wss :8084/mqtt"] -- "MQTT over secure WebSocket" --> Kernel
    Kernel -- "route" --> Sub["subscriber"]
```

## Before you start

- Install the binaries from [Install](../getting-started/install.md).
- Keep ports 1883, 8083 and 18083 free.
- Pick an API key with 16 characters or more.

## The four listeners

| Listener | Setting | Default | Use it when |
|---|---|---|---|
| TCP | `listeners.tcp` | On, `0.0.0.0:1883` | Clients run inside a trusted network. |
| TLS | `listeners.tls` | Off, `0.0.0.0:8883` | Clients cross an open network. |
| WebSocket | `listeners.ws` | On, `0.0.0.0:8083`, path `/mqtt` | Clients run in a browser. |
| Secure WebSocket | `listeners.wss` | Off, `0.0.0.0:8084`, path `/mqtt` | Browser clients cross an open network. |

> **Warning:** Browsers cannot open raw sockets. A browser client needs WebSocket or secure WebSocket.

## Minimal example

This file enables TCP and WebSocket. These are the defaults.

```toml test
[node]
id = "docs-listeners"

[listeners.tcp]
bind = "0.0.0.0:1883"

[listeners.ws]
bind = "0.0.0.0:8083"
path = "/mqtt"

[listeners.api]
bind = "0.0.0.0:18083"

[logging]
level = "warn"

[auth]
allow_anonymous = true
```

A secure listener needs certificate files. The broker refuses to start without them. See [TLS](../security/tls.md) for the TLS file and [Pre-shared keys](../security/psk.md) for the PSK file.

```toml no-test
# Needs certificate files on disk. The docs test boots without them.
[listeners.tls]
enabled = true
bind = "0.0.0.0:8883"
cert_file = "/etc/indramqtt/server.pem"
key_file = "/etc/indramqtt/server.key"
```

## Check that it works

Validate the directory before you start. The command prints `ok`.

```sh test
"${INDRAMQTT_BIN:-indramqtt}" --config-dir "${DOCS_CFG_DIR:-./docs-start}" --check-config
```

```output
ok
```

Subscribe to `docs/listeners`. Publish `hello-listeners` to it. The subscriber prints the payload.

```sh test
python3 - <<'PY'
import os, socket, struct
mqtt_port = int(os.environ.get("MQTT_PORT", "1883"))

def packet(kind, body):
    return bytes([kind, len(body)]) + body

def field(data):
    return struct.pack(">H", len(data)) + data

def connect(sock, client_id):
    sock.sendall(packet(0x10, b"\x00\x04MQTT\x04\x02\x00\x3c" + field(client_id)))
    assert sock.recv(4) == b"\x20\x02\x00\x00"

topic = b"docs/listeners"
sub = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
connect(sub, b"docs-listeners-sub")
sub.sendall(packet(0x82, b"\x00\x01" + field(topic) + b"\x00"))
assert sub.recv(5)[:1] == b"\x90"
pub = socket.create_connection(("127.0.0.1", mqtt_port), timeout=5)
connect(pub, b"docs-listeners-pub")
pub.sendall(packet(0x30, field(topic) + b"hello-listeners"))
sub.settimeout(5)
print(sub.recv(100).split(topic)[-1].decode())
PY
```

```output
hello-listeners
```

## WebSocket Origin and proxy headers

The `ws` and `wss` listeners validate the HTTP `Origin` header and resolve client IP addresses from trusted proxy headers during the WebSocket handshake.

```mermaid
flowchart LR
    Client["WebSocket client"] --> CheckOrigin{"check_origin_enable?"}
    CheckOrigin -- "true, mismatch or disallowed absence" --> Reject403["HTTP 403 Forbidden"]
    CheckOrigin -- "false or allowed" --> CheckProxy{"Peer in proxy_address_allow?"}
    CheckProxy -- "yes, valid header IP" --> ResolvedIp["Use first untrusted header IP"]
    CheckProxy -- "no, empty, or invalid" --> PeerIp["Keep socket peer IP"]
    ResolvedIp --> Mqtt["MQTT session (${peerhost}, bans, client details)"]
    PeerIp --> Mqtt
```

| Setting | Default | Purpose |
|---|---|---|
| `check_origin_enable` | `false` | Enables HTTP `Origin` header validation on `ws` and `wss` upgrades. |
| `allow_origin_absence` | `true` | Allows upgrade requests that omit the `Origin` header when origin checks are enabled. |
| `check_origins` | `"http://localhost:18083, http://127.0.0.1:18083"` | Comma-separated list of allowed `Origin` values. |
| `proxy_address_header` | `""` | HTTP header name (for example `"x-forwarded-for"`) carrying forwarded client IP addresses. |
| `proxy_address_allow` | `[]` | Trusted proxy IP addresses or CIDR ranges. Empty: no peer is trusted, and the broker ignores the header. Set it to the addresses of your proxies. |

Configure these fields under `[listeners.ws]` or `[listeners.wss]` in `indra.toml`, or update them at runtime with `PUT /api/v1/listeners/{id}` (`ws:default` or `wss:default`).

```toml no-test
# Reason: illustrative snippet showing optional WebSocket origin and proxy settings.
[listeners.ws]
bind = "0.0.0.0:8083"
check_origin_enable = true
allow_origin_absence = false
check_origins = "https://app.example, https://admin.example:8443"
proxy_address_header = "x-forwarded-for"
proxy_address_allow = ["127.0.0.1/32", "10.0.0.0/8"]
```

## Limits

- `listeners.tcp.max_connections` caps concurrent TCP clients. Default is 1000000. One million connections fits a large single-node deployment.
- `listeners.tcp.backlog` caps pending accepts. Default is 1024. 1024 pending accepts absorb connection bursts.
- `session.max_packet_size` caps each packet in bytes. Default is 1048576. 1 MiB matches the server limit.
- An empty client id needs clean start. Without it the broker refuses the CONNECT (3.1.1 code 2, v5 code 0x85).
- A protocol error after CONNECT ends only that connection. A v5 client gets DISCONNECT 0x82 first.
- A secure listener without certificate files refuses startup. It logs the missing setting.
- The `/ws/mqtt` bridge caps buffered incoming WebSocket binary data at 65536 bytes before CONNECT authentication completes. The server closes unauthenticated connections that exceed this limit.
- After CONNECT succeeds, the buffer limit tracks `session.max_packet_size` up to the broker maximum of 268435460 bytes.
- The server validates the HTTP Origin header before WebSocket upgrade on `/ws/mqtt`. When present, the Origin host and port must match the Host header. Mismatched requests receive HTTP 403 Forbidden. The bridge permits absent Origin headers.
- The `/ws/mqtt` bridge supports MQTT 3.1.1 only. Rejected CONNECT packets return CONNACK code 0x04 for bad credentials and 0x05 for unauthorized clients. Subscriptions that exceed quota return SUBACK code 0x80.
- `/ws/mqtt` tracks connection takeover ownership by `conn_id`. When a new socket takes over an existing `clientid`, closing the superseded socket checks `conn_id` ownership and does not delete the replacement connection's routes or session binding.
- `/ws/mqtt` enforces `clientid`, `username`, and `peerhost` bans both at `CONNECT` (returning `CONNACK` `0x05` and activating the `banned_connect_rejected` alarm) and mid-session on `PUBLISH` and `SUBSCRIBE` packets.

## Next steps

- Guard the listeners with [TLS](../security/tls.md) or [Pre-shared keys](../security/psk.md).
- Add users with [Authentication](../security/authentication.md).
- See every setting in the [settings reference](../reference/settings.md).
