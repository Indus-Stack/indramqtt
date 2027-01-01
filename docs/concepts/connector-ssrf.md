---
title: "Connector SSRF request-filter policy"
description: "SSRF guard for connector targets: deny_hosts, allow_cidrs, deny_cidrs, fail-closed name resolution, and connect-time IP pinning."
---

# Connector SSRF request-filter policy

The SSRF request-filter guard runs in two places:

- On the management plane during `POST /api/v1/connectors` (create) and
  `PUT /api/v1/connectors/{id}` (update) for all network-target connector
  kinds.
- At connect time for HTTP, MQTT bridge, the PostgreSQL family (`pgsql`,
  `postgres`, `alloydb`, `cockroachdb`, `redshift`, `timescaledb`), MySQL
  (`mysql`), Redis (`redis`), RabbitMQ (`rabbitmq`), OpenTSDB, TDengine,
  IoTDB, Doris, Datalayers, Timestream, Elasticsearch, Azure Blob, BigQuery,
  Azure Event Hubs, and OCI Streaming sinks. Those sinks resolve hostnames,
  validate every address against the policy, and pin validated IPs on connect
  while keeping the original hostname for TLS verification.

## Decision flowchart

```mermaid
flowchart TD
    Save["Connector create/update (all network kinds)"] --> Enable{"ssrf.enable?"}
    Connect["Sink connect"] --> Kind{"Connect-time guarded kind? (HTTP, MQTT bridge, PG family, MySQL, Redis, RabbitMQ, OpenTSDB, TDengine, IoTDB, Doris, Datalayers, Timestream, Elasticsearch, Azure Blob, BigQuery, Azure Event Hubs, OCI Streaming)"}
    Kind -->|No| Allow["Allowed"]
    Kind -->|Yes| Enable
    Enable -->|false| Allow
    Enable -->|true| DenyHost{"host in deny_hosts?"}
    DenyHost -->|yes| Block["Refused"]
    DenyHost -->|no| IPKind{"target is IP literal?"}
    IPKind -->|yes| IPCheck["ip_allowed"]
    IPKind -->|no| Resolve["Resolve name via lookup_host"]
    Resolve -->|fails / empty| Block
    Resolve -->|addresses| IPCheck
    IPCheck -->|allowed| Allow
    IPCheck -->|denied| Block
```

Policy rules when `ssrf.enable` is `true`:

- `deny_hosts` is checked first, case-insensitively, ignoring one trailing dot.
  `*.name` matches subdomains of `name` but not `name` itself.
- If `allow_cidrs` is non-empty, only addresses inside `allow_cidrs` are
  permitted. `deny_cidrs` is not consulted when `allow_cidrs` is non-empty.
- If `allow_cidrs` is empty, all addresses except those inside `deny_cidrs` are
  permitted.
- A non-IP name is resolved before the CIDR check. The target is denied if any
  resolved address is denied, or if resolution fails or returns no addresses.
- When `ssrf.enable` is `false`, every target is allowed.

## Update guard (`target_changed`)

`PUT /api/v1/connectors/{id}` re-runs the management-plane SSRF check only when
the target host changed (`target_changed` compares the extracted host of the new
body against the stored document). An update that only toggles `enable` or
changes other fields on the same target answers as before, even when the stored
target is now denied. A changed target to a denied host is refused.

## `SsrfConf` fields

| Field | Meaning |
|---|---|
| `enable` | Switch the SSRF filter on or off (default `true`). |
| `deny_hosts` | Named hosts to refuse (case-insensitive, `*.name` subdomains). |
| `allow_cidrs` | When non-empty, only addresses in these CIDRs are allowed and `deny_cidrs` is ignored. |
| `deny_cidrs` | Used when `allow_cidrs` is empty. Defaults include loopback (`127.0.0.0/8`, `::1/128`), private networks (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), and link-local ranges. |

Lists are bounded (`MAX_SSRF_LIST_ENTRIES` entries of at most
`MAX_SSRF_ENTRY_LEN` bytes); oversized writes are rejected.

## Upgrading deployments with local-network databases

Under the default `deny_cidrs`, saving a connector of any network-target kind
with a private or loopback target is refused on create and update. Self-hosted
brokers that write to HTTP, MQTT bridge, PostgreSQL-family (`pgsql`, `postgres`,
`alloydb`, `cockroachdb`, `redshift`, `timescaledb`), MySQL, Redis, RabbitMQ,
OpenTSDB, TDengine, IoTDB, Doris, Datalayers, Timestream, Elasticsearch, Azure
Blob, BigQuery, Azure Event Hubs, or OCI Streaming endpoints on a private or
loopback network will also have delivery refused after upgrade under the default
`deny_cidrs`. Choose one option:

- Remove the needed network from `deny_cidrs` (leaving `allow_cidrs` empty) to
  keep public targets such as webhooks allowed.
- Put every permitted target range (both local and public) into `allow_cidrs`.
  Putting only a local network into `allow_cidrs` refuses all public targets.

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

Restrict outbound targets strictly to `127.0.0.2/32` (all other addresses,
including public hosts, are refused because `allow_cidrs` is non-empty):

```http
PUT /api/v1/rule_engine
Content-Type: application/json
Authorization: Bearer <api_key>

{
  "ssrf": {
    "enable": true,
    "allow_cidrs": ["127.0.0.2/32"]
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
