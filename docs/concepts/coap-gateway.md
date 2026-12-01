---
title: "CoAP gateway"
description: "CoAP PubSub translation, client login, session tokens, and access control."
sidebar:
  order: 25
---

# CoAP gateway

The CoAP gateway translates UDP datagrams into internal MQTT publish and subscribe actions. Use it to connect constrained devices that cannot run a TCP stack or MQTT client. You get one binary that serves CoAP and MQTT with shared access control.

```mermaid
sequenceDiagram
    autonumber
    actor Client as "CoAP client"
    participant Gateway as "CoAP gateway"
    participant Auth as "broker-auth"
    participant Router as "broker-router"

    rect rgb(240, 248, 255)
    note right of Client: Connection Mode Login
    Client->>Gateway: "POST /mqtt/connection?clientid=client1&username=admin&password=public"
    Gateway->>Auth: "verify_credentials(client1, admin, public)"
    alt Valid credentials
        Gateway->>Gateway: "Allocate session token (TTL 3600s)"
        Gateway-->>Client: "2.01 CREATED (payload: session token)"
    else Invalid credentials
        Gateway-->>Client: "4.00 BAD_REQUEST (Login Failed: not_authorized)"
    end
    end

    rect rgb(255, 250, 240)
    note right of Client: Authenticated Publish
    Client->>Gateway: "POST /ps/sensors/temp?clientid=client1&token=<token>"
    Gateway->>Gateway: "Validate session token"
    Gateway->>Router: "Publish message to MQTT subscribers"
    Gateway-->>Client: "2.04 CHANGED"
    end
```

## Before you start

- Install the binaries from [Install](../getting-started/install.md).
- Keep UDP port 5683 free for CoAP traffic.
- Run the gateway on loopback or on a trusted network only (see [Network security](#network-security)).
- Keep ports 1883 and 18083 free for MQTT and API.
- Pick an API key with 16 characters or more.

## Gateway authentication

Configure gateway authentication through the management HTTP API. The CoAP gateway supports password-based authentication with a built-in user database.

| HTTP Method | Route | Description | Status Code |
|---|---|---|---|
| `GET` | `/api/v5/gateways/coap/authentication` | Read active authenticator configuration. | `200` / `404` |
| `POST` | `/api/v5/gateways/coap/authentication` | Enable gateway authentication. | `201` / `400` |
| `PUT` | `/api/v5/gateways/coap/authentication` | Update authenticator configuration. | `200` / `404` |
| `DELETE` | `/api/v5/gateways/coap/authentication` | Disable gateway authentication. | `204` / `404` |

Only one authenticator is active at a time. Sending `POST` when an authenticator exists returns `400 BAD_REQUEST`.

## Connection mode

In connection mode, a CoAP client logs in before publish and observe operations:

1. Send `POST /mqtt/connection` with query parameters `clientid`, `username`, and `password`.
2. On success, the gateway returns `2.01 CREATED` with an assigned session token string.
3. Pass `clientid` and `token` on subsequent `/ps/<topic>` requests as Uri-Query options.
4. Close the session with `DELETE /mqtt/connection?clientid=client1&token=<token>`. The gateway returns `2.02 DELETED`.

The gateway bounds the session table to 10,000 entries with a 3,600-second time to live. When the table is full, incoming logins return `5.03 SERVICE_UNAVAILABLE`. Requests with expired or invalid tokens return `4.01 UNAUTHORIZED`. Requests with missing token parameters return `4.00 BAD_REQUEST`.

## Connectionless mode

In connectionless mode, clients send credentials on each request without logging in.

1. Pass `clientid`, `username`, and `password` as query parameters on `/ps/<topic>`.
2. The gateway verifies credentials for that single request.
3. Credentials do not persist across requests.

With gateway authentication enabled, connectionless credentials permit single requests but cannot register an Observe subscription. Log in and use a session token for Observe. When gateway authentication is disabled, clients publish and observe without credentials.

## Method mapping

The gateway maps CoAP methods on `/ps/<topic>` to MQTT operations.

| CoAP Method | Observe Option | MQTT Action | Access Control | Success Code | Failure Code |
|---|---|---|---|---|---|
| `GET` | Absent | Read retained | Subscribe (`coap-gateway`) | `2.05 CONTENT` | `4.01 UNAUTHORIZED` / `4.04 NOT FOUND` |
| `GET` | `0` (register) | Observe topic | Subscribe (`coap-gateway`) | `2.05 CONTENT` | `4.01 UNAUTHORIZED` |
| `POST` / `PUT` | Any | Publish retained | Publish (`coap-gateway`) | `2.04 CHANGED` | `4.01 UNAUTHORIZED` |
| `DELETE` | Any | Clear retained | Publish (`coap-gateway`) | `2.02 DELETED` | `4.01 UNAUTHORIZED` |

> [!NOTE]
> The gateway bounds observer memory to 65536 total entries across all topics. It caps each topic at 32 observers. When the table reaches capacity, the gateway rejects observer registration. It then serves the request as a standard read without the Observe option.

## Minimal example

This file enables TCP, the API listener, and default settings.

```toml test
[node]
id = "docs-coap-gateway"

[listeners.tcp]
bind = "0.0.0.0:1883"

[listeners.api]
bind = "0.0.0.0:18083"

[logging]
level = "warn"

[auth]
allow_anonymous = true
```

The gateway listener binds a dedicated UDP socket. Add `[gateway]` to your configuration.

```toml no-test
# CoAP gateway requires a dedicated UDP bind address.
[gateway]
coap_bind = "127.0.0.1:5683"
```

## Network security

CoAP uses plain UDP. Login passwords, connectionless credentials and session tokens travel in clear text, and any host that can see the traffic can read them.

- By default the gateway binds only a loopback address. When `coap_bind` names any other address, the kernel refuses to start.
- To serve devices on a trusted network, set `coap_allow_insecure_network = true`. Use it only on a network that no untrusted host can observe, for example a private device network behind a firewall.
- A protected transport (CoAP over DTLS) is planned after the MVP.

```toml no-test
# Only on a trusted network: CoAP traffic is not encrypted.
[gateway]
coap_bind = "0.0.0.0:5683"
coap_allow_insecure_network = true
```

A change of the gateway authentication policy ends every CoAP session and every observation that was made before the change. Logout and token expiry also end the observations of that session.

## Check that it works

Validate the configuration directory before you start. The command prints `ok`.

```sh test
"${INDRAMQTT_BIN:-indramqtt}" --config-dir "${DOCS_CFG_DIR:-./docs-start}" --check-config
```

```output
ok
```

Enable authentication on the CoAP gateway using the management API. The call returns 201.

```sh test
python3 - <<'PY'
import json, os, urllib.request
port = os.environ.get("API_PORT", "18083")
key = os.environ["API_KEY"]

def call(method, path, body=None):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=None if body is None else json.dumps(body).encode(),
        method=method,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as res:
        return res.status

status = call("POST", "/api/v5/gateways/coap/authentication",
              {"mechanism": "password_based", "backend": "built_in_database", "user_id_type": "username"})
assert status == 201
print(status)
PY
```

```output
201
```

## Limits

- `MAX_COAP_SESSIONS` caps connection sessions at 10000 entries.
- `COAP_SESSION_TTL_SECS` limits session token lifetime to 3600 seconds.
- `MAX_COAP_OBSERVERS` caps total observers at 65536 entries.
- `MAX_OBSERVED_TOPICS` caps distinct observed topics at 2048.
- `MAX_OBSERVERS_PER_TOPIC` caps observers on a single topic at 32.
- The CoAP gateway serves the default tenant only. Requests cannot access other tenants.
- Requests with invalid topic syntax return `4.00 BAD REQUEST`.

## Next steps

- Configure authentication with [Authentication](../security/authentication.md).
- Enforce access control rules with [Authorization](../security/authorization.md).
- Inspect listeners with [Listeners](./listeners.md).
- See every setting in the [settings reference](../reference/settings.md).
