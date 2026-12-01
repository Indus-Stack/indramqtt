---
title: "Enhanced authentication"
description: "Authenticate MQTT 5.0 clients at CONNECT using SCRAM-SHA-256, SCRAM-SHA-512, or JWT."
sidebar:
  order: 37
---

# Enhanced authentication

An MQTT 5.0 client authenticates at `CONNECT` with Authentication Method (`0x15`) and Authentication Data (`0x16`) properties. Use this feature when clients must prove identity without sending a plaintext password. You get challenge-response verification for `SCRAM-SHA-256` and `SCRAM-SHA-512`, or single-round token verification for `JWT`.

```mermaid
sequenceDiagram
    participant Client
    participant Kernel as native::drain_inbound + enhanced_auth
    participant Table as PendingAuthTable (10 000 / 30 s)
    participant Store as MemoryAuth or [jwks]
    Client->>Kernel: CONNECT (0x15 method, 0x16 data)
    alt method = SCRAM-SHA-256 or SCRAM-SHA-512
        Kernel->>Store: scram_start_in_tenant
        Store-->>Kernel: server-first-message
        Kernel->>Table: insert pending session
        Kernel-->>Client: AUTH 0x18 (server-first-message)
        Client->>Kernel: AUTH 0x18 (client-final-message)
        Kernel->>Table: take pending session
        Kernel->>Store: scram_finish_in_tenant
        Store-->>Kernel: server-final-message
        Kernel-->>Client: CONNACK 0x00 (v=server_signature)
    else method = JWT
        Kernel->>Store: verify_token_in_tenant
        Store-->>Kernel: verified claims or error
        Kernel-->>Client: CONNACK 0x00 or 0x86
    end
```

## Before you start

- Read [Authentication](./authentication.md) and [Built-in authentication](./authentication-builtin.md).
- For live credential refresh after `CONNACK`, read [Re-authentication](./re-authentication.md).
- Create users through the management API before clients connect with SCRAM.

## Supported mechanisms

| Mechanism | `CONNECT` property `0x15` | Backend | Challenge rounds |
|---|---|---|---|
| SCRAM-SHA-256 | `SCRAM-SHA-256` | `MemoryAuth` (`built_in_database`) | One `AUTH` (`0x18`) round |
| SCRAM-SHA-512 | `SCRAM-SHA-512` | `MemoryAuth` (`built_in_database`) | One `AUTH` (`0x18`) round |
| JWT | `JWT` | `[jwks]` verifier | Zero rounds (verified at `CONNECT`) |

## Protocol rules and reason codes

The kernel enforces MQTT 5.0 enhanced authentication sequencing before `CONNACK`:

- A `CONNECT` with Authentication Data (`0x16`) and no Authentication Method (`0x15`) returns `CONNACK` `0x82` and closes the socket.
- An unknown Authentication Method returns `CONNACK` `0x8C` and closes the socket.
- An unknown user, invalid SCRAM proof, invalid JWT, or missing JWT token returns `CONNACK` `0x86` and closes the socket.
- An `AUTH` packet with any reason code other than `0x18` before `CONNACK` returns `CONNACK` `0x82` and closes the socket.
- A `DISCONNECT` packet before `CONNACK` closes the socket cleanly.
- A `PUBLISH`, `SUBSCRIBE`, `PINGREQ`, or malformed `AUTH` packet before `CONNACK` closes the socket.
- An MQTT 3.1.1 `CONNECT` containing property `0x15` or `0x16` closes the socket.
- `PendingAuthTable` bounds concurrent in-flight handshakes to `10 000` entries with a `30`-second time-to-live; full capacity returns `CONNACK` `0x80`.

## Management API setup

Start a broker that holds MQTT users in the built-in database:

```toml test
[node]
id = "docs-enhanced-auth"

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
enabled = true
allow_anonymous = false
```

Create a SCRAM authenticator and add a user:

```curl
# Illustrative request. The verified flow below runs these calls on a live broker.
curl -sS -X POST 'http://127.0.0.1:18083/api/v5/authentication' \
  -H "Authorization: Bearer $INDRA_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"mechanism":"scram","backend":"built_in_database","algorithm":"sha256"}'

curl -sS -X POST 'http://127.0.0.1:18083/api/v5/authentication/scram:built_in_database/users' \
  -H "Authorization: Bearer $INDRA_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"user1","password":"secretpass"}'
```

The verified flow runs both calls against the started broker. The create call answers `200` with the authenticator id. The user call answers `201` with the user id.

```sh test
python3 - <<'PY'
import json, os, urllib.request

port = os.environ.get("API_PORT", "18083")
key = os.environ.get("API_KEY", "")
base = f"http://127.0.0.1:{port}"

def call(method, path, body):
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode(),
        method=method,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as res:
        return res.status, json.loads(res.read().decode())

status, entry = call(
    "POST", "/api/v5/authentication",
    {"mechanism": "scram", "backend": "built_in_database", "algorithm": "sha256"},
)
print(status)
print(entry["id"])
status, user = call(
    "POST", "/api/v5/authentication/scram:built_in_database/users",
    {"user_id": "user1", "password": "secretpass"},
)
print(status)
print(user["user_id"])
PY
```

```output
200
scram:built_in_database
201
user1
```

`MemoryAuth::add_user` derives and stores both `SCRAM-SHA-256` and `SCRAM-SHA-512` credentials for each created user.
