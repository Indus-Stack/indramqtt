---
title: Management users, MFA and API keys
description: Dashboard users, second factor and scoped keys.
sidebar:
  order: 36
---

# Management users, MFA and API keys

Management users own the dashboard and the management API. API keys own automation. MFA adds a second factor to a user login. Use one management user per operator. Use API keys for scripts. Each operator uses a separate login. Each script uses a scoped key.

```mermaid
flowchart TD
    Ops["operator"] -- "password" --> Login["POST /api/v1/login"]
    Login -- "viewer" --> Read["read only"]
    Login -- "administrator" --> Full["manage all"]
    Script["script"] -- "key + scopes" --> Key["POST /api/v1/api_key"]
    Key -- "scoped" --> Auto["automate"]
    Full -- "enrol" --> Mfa["TOTP second factor"]
```

## Before you start

- Start the broker with an API key of 16 characters or more.
- Change the first-boot `admin` password on first login.
- Give each script only the scopes it needs.

## Roles and keys

| Item | Choices | Use it when |
|---|---|---|
| Global role | `administrator`, `viewer` | Administrators manage all. Viewers read only. |
| Tenant role | `ns:<tenant>::administrator`, `ns:<tenant>::viewer` | Scopes management to one tenant. |
| MFA | TOTP, 6 digits, 30 second step | Each administrator needs a second factor. |
| API key | ten fixed scopes, optional tenant | Scripts call the API without a password. |

The ten scopes are `connections`, `publish`, `data_integration`, `access_control`, `gateways`, `monitoring`, `cluster_operations`, `system`, `audit` and `license`. The catalogue is fixed. Unknown scopes fail.

## Tenant administration and password rotation

Tenant roles isolate operators to a single tenant namespace. Reserved names `global`, `undefined`, `null` and `none` return `BAD_REQUEST`.

- Tenant administrators manage users and API keys in their own tenant only.
- Access to resources outside the caller tenant returns `NOT_FOUND` on read, update and delete.
- Creating resources outside the caller tenant returns `FORBIDDEN`.
- Global administrators rotate any user password with `new_pwd`.
- Tenant administrators rotate tenant user passwords with `new_pwd`.
- Users changing their own password must send `old_pwd` and `new_pwd`.
- Viewers cannot rotate passwords for other users.

## Dashboard user scopes

A dashboard user row carries a `scopes` field. The broker applies the effective scopes on each non-public management request. The role is still a limit. A viewer stays read-only.

| Write value | Stored state | Effect |
|---|---|---|
| omitted on create | the role default | The user gets the current role default. |
| `unset` | no explicit list | The user keeps the current role default. |
| list equal to the role default | no explicit list | The user keeps the current role default. |
| `[]` | empty list | Only the public routes stay reachable. |
| other valid list | the list | Only the named scope groups stay reachable. |

An administrator gets the ten scopes and the four login-only scopes. A viewer gets the ten scopes. The login-only scopes are `user_management`, `mfa_management`, `sso_management` and `api_key_management`. The `user_management`, `sso_management` and `api_key_management` scopes need the administrator role. A non-administrator can hold `mfa_management` for their own MFA.

A user with `[]` keeps only the public routes. The public routes are `/status`, `/error_codes`, `/schemas/:name`, `GET /schemas`, login, logout, `GET /user_scopes`, `GET /api_key_scopes` and `GET /current_user`. The user's own password change and own MFA are public too. Another user's password change needs `user_management`. Another user's MFA needs `mfa_management`. A scope change or a role change applies to a live token on the next request. The scopes survive a restart.

Unmapped or closed paths fail closed and return `403` for viewers, tenant-scoped roles, scoped tokens, and API keys; unscoped global administrators reach the router so unknown or removed routes return `404`. The broker canonicalizes each request path before checking scopes or self-service routes. It removes trailing slashes, empty segments, and dot segments, and rejects malformed paths with `403`. A `publisher` API key carries the `viewer` role for least privilege while keeping access to publish endpoints via its `publish` scope.

## Minimal example

This file serves the management API and plain MQTT.

```toml test
[node]
id = "docs-mgmt"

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

Validate the directory before you start. The command prints `ok`.

```sh test
"${INDRAMQTT_BIN:-indramqtt}" --config-dir "${DOCS_CFG_DIR:-./docs-start}" --check-config
```

```output
ok
```

## Check that it works

Create the operator `ops-01` with the viewer role. The call answers 200.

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

status = call("POST", "/api/v1/users",
              {"username": "ops-01", "password": "Operator-9hn", "role": "viewer"})
assert status == 200
print(status)
PY
```

```output
200
```

Mint a key, list the scopes and enrol MFA through the management API.

```sh no-test
# Needs a running broker with an operator key. The docs test never starts one.
curl -sf -X POST http://127.0.0.1:18083/api/v1/api_key -H "Authorization: Bearer $INDRA_API_KEY" -H "Content-Type: application/json" -d '{"name": "reader-01", "scopes": ["monitoring"]}'
```

```sh no-test
# Needs a running broker with an operator key. The docs test never starts one.
curl -sf -X POST http://127.0.0.1:18083/api/v1/users/ops-01/mfa -H "Authorization: Bearer $INDRA_API_KEY"
```

> **Warning:** The broker shows a minted secret once, at mint time. Store it at once. A lost secret needs a new key.

Dashboard login uses SCRAM challenge and verify. MQTT clients cannot use SCRAM. Use `POST /api/v1/login/challenge` and `POST /api/v1/login/verify`.


## Limits

- Passwords hold at least 8 characters with a letter and a digit. Weak passwords fail.
- The broker holds at most 1024 management users. API key names hold 1 to 256 characters.
- Minted secrets hold 43 characters from 32 random bytes. 32 random bytes give 256 bits of entropy. Operator keys in `INDRA_API_KEYS` need 16 characters or more. The broker shows a minted secret once, at mint time.
- TOTP uses 6 digits and a 30 second step with one step of grace. Five bad codes lock verification for 60 seconds. Sixty seconds span two steps, so tried codes expire before the next attempt.
- Management password login (`POST /api/v1/login`), SCRAM challenge/verify (`POST /api/v1/login/challenge`, `POST /api/v1/login/verify`), and self-service password changes (`old_pwd` checks) are rate-limited to `30` attempts per peer IP and `300` attempts globally per `60`-second window (up to `4096` tracked peer IPs, failing closed when full), with at most `8` concurrent KDF verifications. Excess attempts receive HTTP `429` (`{"code": "TOO_MANY_REQUESTS", "message": "too many login attempts"}`).
- On Windows, the broker validates dedicated state directories and secret files fail-closed: symlinks, junctions, and reparse points are rejected, and owner and ACLs must restrict access to the current user or `SYSTEM` (`S-1-5-18`). If ACL validation fails or cannot run, startup fails closed. Operators can tighten permissions with [`indramqtt repair-state-acl --data-dir <dir>`](#indramqtt-repair-state-acl).

## indramqtt repair-state-acl

Tighten filesystem permissions and Windows ACLs on a dedicated broker state directory and its secret files:

```sh no-test
# Modifies filesystem permissions on a dedicated broker state directory. The docs test never mutates host state.
indramqtt repair-state-acl --data-dir /var/lib/indramqtt
```

- `--data-dir <dir>`: Required path to the dedicated broker data and state directory. The command rejects symlinks, junctions, and reparse points.

> **Warning:** Tightening permissions prevents future unauthorized access, but this command cannot establish whether previously writable state files were already modified.

## Next steps

- Review these calls in the [Audit log](./audit-log.md).
- Grant MQTT topics with [Authorization](./authorization.md).
- See every setting in the [settings reference](../reference/settings.md).
