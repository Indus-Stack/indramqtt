---
title: "Tenant quotas and administration"
description: "Set per-tenant and per-user bounds, and manage tenant namespaces through the API."
sidebar:
  order: 62
---

# Tenant quotas and administration

Tenant quotas set limits on the connections, sessions, and retained messages that one tenant can hold. Per-user quotas set limits on connections and publish rates for one MQTT user. Tenant administration creates namespaces and scopes users, access rules, and SQL rules to one tenant through the management API.

Use this page to cap tenant resource use and operate tenant namespaces. You get the enforced settings, the stored-only settings, the fixed limits, and the management API calls.

```mermaid
flowchart LR
    Ops["operator"] -- "POST /api/v5/mt/ns/{id}" --> Ns["tenant namespace"]
    Ops -- "users, ACLs, rules (?tenant=id)" --> Scope["tenant scope"]
    Scope -- "enforced per-tenant + per-user bounds" --> Enforced["active quota check"]
    Enforced -- "within bound" --> Allow["accept"]
    Enforced -- "over bound" --> Deny["refuse + count"]
    Cfg["quotas.default_* + burst_multiplier"] -- "validated and stored only" --> Store["config store"]
```

## Before you start

- Read [Multi-tenancy](./index.md) for the tenant model and namespace assignment rules.
- Create the tenant namespace before you add users, access rules, or SQL rules for that tenant.
- Use a global role (`administrator`, `viewer`), a tenant role (`ns:<tenant>::administrator`, `ns:<tenant>::viewer`), or an API key. Tenant roles and tenant-scoped API keys limit access to one namespace.

## Enforced quota settings

The broker enforces per-tenant limits from `[quotas]` and per-user limits from each user record.

### Per-tenant bounds (`[quotas]`)

| Setting | Default | Runtime effect |
|---|---|---|
| `quotas.max_connections_per_tenant` | `0` (unlimited) | Enforced. Refuses new `CONNECT` packets when a tenant reaches the live connection limit. |
| `quotas.max_sessions_per_tenant` | `0` (unlimited) | Enforced. Refuses new `CONNECT` packets when a tenant reaches the active and detached session limit. |
| `quotas.max_retained_per_tenant` | `0` (unlimited) | Enforced. Drops new retained message writes when a tenant reaches the retained topic limit. |

> [!WARNING]
> Each per-tenant bound defaults to `0`, which means unlimited. Set explicit positive values in production so one tenant cannot exhaust broker capacity.

### Per-user bounds (user record)

Set per-user limits when you create or update a user through `/api/v1/auth/users`:

| Field | Default | Runtime effect |
|---|---|---|
| `max_connections` | omitted (unlimited) | Enforced. Limits concurrent live connections for that user. |
| `max_publish_rate` | omitted (unlimited) | Enforced. Limits sustained publish rate in messages per second for that user. |
| `max_publish_burst` | omitted (unlimited) | Enforced. Sets the token-bucket burst allowance for that user. |

## Stored-only quota settings

The configuration schema parses, validates, and stores the three fields below, but the broker does not apply runtime limits from them:

| Setting | Default | Runtime effect |
|---|---|---|
| `quotas.default_max_connections` | `10000` | Stored only. Does not enforce a connection limit. |
| `quotas.default_max_publish_rate` | `50000` | Stored only. Does not enforce a publish rate limit. |
| `quotas.burst_multiplier` | `2.0` | Stored only. Does not modify burst sizing. |

> [!NOTE]
> Set `quotas.max_connections_per_tenant`, `quotas.max_sessions_per_tenant`, and `quotas.max_retained_per_tenant` for tenant limits. Set the per-user `quotas` object on user creation for publish rate limits.

## Fixed bounds

The broker enforces these fixed bounds to protect connect-time evaluation and memory use:

| Bound | Limit | Purpose |
|---|---|---|
| Tenant rules per registry | `32` | Bounds rule evaluation time on `CONNECT`. |
| Rule expression length | `1024` characters | Bounds per-connection template expansion. |
| Rendered tenant id | `128` characters, no control characters | Bounds namespace map key memory. |
| Managed namespaces | `1024` | Bounds management-plane namespace storage. |

## Tenant management API calls

A global administrator manages the namespaces. A namespace operation acts on the whole organization, so a tenant role cannot create, list, or delete namespaces.

| Task | Request | Success status |
|---|---|---|
| Create a namespace | `POST /api/v5/mt/ns/{id}` with `{}` | `204` |
| List namespaces | `GET /api/v5/mt/ns_list` | `200` (JSON id array) |
| List tenant clients | `GET /api/v5/mt/ns/{id}/client_list` | `200` |
| Count tenant clients | `GET /api/v5/mt/ns/{id}/client_count` | `200` |
| Read tenant metrics | `GET /api/v5/mt/ns/{id}/metrics` | `200` |
| Read or update namespace config | `GET` or `PUT /api/v5/mt/ns/{id}/config` | `200` |
| Disconnect all tenant clients | `POST /api/v5/mt/ns/{id}/kick_all_clients` | `204` |
| Delete a namespace | `DELETE /api/v5/mt/ns/{id}` | `204` |
| Create a tenant user | `POST /api/v1/auth/users?tenant={id}` | `201` |
| Create a tenant access rule | `POST /api/v1/auth/acls?tenant={id}` | `201` |
| Create a tenant SQL rule | `POST /api/v1/rules` with `"tenant": "{id}"` | `201` |

When you delete a namespace, the broker disconnects all clients in that namespace first, then removes its users, access rules, SQL rules, and retained messages. The broker denies subsequent requests for that deleted tenant.

### What a tenant role can do

A tenant administrator or tenant viewer reaches only these routes, and only for its own namespace. Every other `/api/v5/mt` route answers `403`, and so do the routes of another namespace.

| Task | Call | Tenant administrator | Tenant viewer |
|---|---|---|---|
| Count clients | `GET /api/v5/mt/ns/{own}/client_count` | yes | yes |
| List clients | `GET /api/v5/mt/ns/{own}/client_list` | yes | yes |
| Read metrics | `GET /api/v5/mt/ns/{own}/metrics` | yes | yes |
| Read config | `GET /api/v5/mt/ns/{own}/config` | yes | yes |
| Kick every client | `POST /api/v5/mt/ns/{own}/kick_all_clients` | yes | no |

A tenant role cannot change the namespace configuration, because it holds the quotas of the tenant. The schema registry and the schema validations are global, because a validation runs on the publishes of every tenant. Only a global role manages them.

> [!NOTE]
> API keys support global access or one tenant namespace through `namespace` or a `ns:<tenant>::` role. With a global role or API key, pass `?tenant={id}` or `"tenant"` to target one namespace.

## Check that it works

Start the broker with an enforced per-tenant connection bound. Create a namespace and a namespaced user with per-user connection and publish-rate bounds.

```toml test
[node]
id = "docs-tenant-quotas"

[listeners.tcp]
bind = "0.0.0.0:1883"

[listeners.api]
bind = "0.0.0.0:18083"

[logging]
level = "warn"

[auth]
enabled = true
allow_anonymous = false

[quotas]
max_connections_per_tenant = 1000
```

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
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as res:
        raw = res.read().decode()
        return res.status, (json.loads(raw) if raw else None)

status, _ = call("POST", "/api/v5/mt/ns/docs-quota-a", {})
assert status == 204, status
status, listed = call("GET", "/api/v5/mt/ns_list")
assert status == 200 and "docs-quota-a" in listed, (status, listed)
status, _ = call("POST", "/api/v1/auth/users?tenant=docs-quota-a",
                 {"username": "quota-01", "password": "Quota-docs-pw-1",
                  "quotas": {"max_connections": 5, "max_publish_rate": 100}})
assert status == 201, status
print("ok")
PY
```

```output
ok
```

## Next steps

- Review tenant assignment rules in [Multi-tenancy](./index.md).
- Inspect all `[quotas]` settings in the [Configuration reference](../reference/configuration.md).
- Monitor per-tenant refusal counters in the [Metrics reference](../reference/metrics.md).
