---
title: "Connector SSRF request-filter policy"
description: "SSRF guard for HTTP and MQTT connector targets: deny_hosts, allow_cidrs, deny_cidrs, fail-closed name resolution, and target-change-guarded updates."
---

# Connector SSRF request-filter policy

The SSRF request-filter guard runs on the management plane before an HTTP or
MQTT connector target is stored or activated. It is consulted by connector
`POST /api/v1/connectors` (create) and `PUT /api/v1/connectors/{id}` (update).
Publish and deliver never touch this module.

## Decision flowchart

```mermaid
flowchart TD
    Start["Connector create/update"] --> Kind{"HTTP (webhook) or MQTT?"}
    Kind -->|No| Allow["Allowed: SSRF not applied to this kind"]
    Kind -->|Yes| Enable{"ssrf.enable?"}
    Enable -->|false| Allow
    Enable -->|true| DenyHost{"host in deny_hosts?"}
    DenyHost -->|yes| Block["Refused 400 BAD_REQUEST"]
    DenyHost -->|no| IPKind{"target is IP literal?"}
    IPKind -->|yes| IPCheck["ip_allowed: allow_cidrs before deny_cidrs"]
    IPKind -->|no| Resolve["Resolve name via lookup_host"]
    Resolve -->|fails / empty| Block
    Resolve -->|addresses| IPCheck
    IPCheck -->|allowed| Allow
    IPCheck -->|denied| Block
```

Policy rules when `ssrf.enable` is true:

- `deny_hosts` is checked first, case-insensitively, ignoring one trailing dot.
  `*.name` matches subdomains of `name` but not `name` itself.
- An IP-literal target is allowed only when it falls inside `allow_cidrs` (if
  non-empty) and not inside `deny_cidrs`; `allow_cidrs` is evaluated before
  `deny_cidrs`, so an allow entry overrides a deny entry.
- A non-IP name is resolved before the CIDR check; the target is denied when
  any resolved address is denied, and denied fail-closed when the name does
  not resolve or the lookup fails.
- When `ssrf.enable` is false, every target is allowed.

## Update guard (`target_changed`)

`PUT /api/v1/connectors/{id}` re-runs the SSRF check only when the target
host changed (`target_changed` compares the extracted host of the new body
against the stored document). An update that only toggles `enable` or changes
other fields on the same target answers as before, even when the stored
target is now denied. A changed target to a denied host is refused.

## `SsrfConf` fields

| Field | Meaning |
|---|---|
| `enable` | Switch the SSRF filter on or off (default `false`). |
| `deny_hosts` | Named hosts to refuse (case-insensitive, `*.name` subdomains). |
| `allow_cidrs` | When non-empty, only addresses in these CIDRs are allowed. |
| `deny_cidrs` | Addresses in these CIDRs are refused unless also in `allow_cidrs`. |

Lists are bounded (`MAX_SSRF_LIST_ENTRIES` entries of at most
`MAX_SSRF_ENTRY_LEN` bytes); oversized writes are rejected.

## HTTP API examples

Enable SSRF and deny a named host:

```http
PUT /api/v1/rule_engine
Content-Type: application/json
Authorization: Bearer <api_key>

{
  "ssrf": {
    "enable": true,
    "deny_hosts": ["blocked.internal"]
  }
}
```

Create an HTTP connector to a denied host is refused:

```http
POST /api/v1/connectors
Content-Type: application/json
Authorization: Bearer <api_key>

{
  "type": "http",
  "name": "conn-denied",
  "url": "http://blocked.internal/x"
}
```

Response:

```json
{
  "code": "BAD_REQUEST",
  "message": "connector \"conn-denied\" target blocked.internal is denied by the SSRF request-filter policy"
}
```

Create an MQTT connector to a denied host is refused:

```http
POST /api/v1/connectors
Content-Type: application/json
Authorization: Bearer <api_key>

{
  "type": "mqtt",
  "name": "conn-mqtt-denied",
  "server": "blocked.internal:1883"
}
```

`allow_cidrs` overrides `deny_cidrs` (`127.0.0.2` allowed even though in
the deny range):

```http
PUT /api/v1/rule_engine
Content-Type: application/json
Authorization: Bearer <api_key>

{
  "ssrf": {
    "enable": true,
    "allow_cidrs": ["127.0.0.2/32"],
    "deny_cidrs": ["127.0.0.0/8"]
  }
}
```

An unchanged-target update skips re-validation even when the stored target is
now denied:

```http
PUT /api/v1/connectors/conn-existing
Content-Type: application/json
Authorization: Bearer <api_key>

{
  "type": "http",
  "name": "conn-existing",
  "url": "http://203.0.113.10/x"
}
```

## Validation helper

`EngineConfigStore::ssrf_allows(&self, host: &str) -> bool` (in
`crates/broker-rules/src/engine_config.rs`) delegates to
`ssrf_guard::is_target_allowed` against the live settings snapshot, so the
engine can evaluate the stored SSRF policy without taking the management
write lock.

## Next steps

- See [Concepts overview](index.md) for related broker features.
