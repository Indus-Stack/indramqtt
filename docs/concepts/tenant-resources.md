---
title: "Tenant-scoped rules, actions, and connectors"
description: "Isolate rules, actions, connectors, and kv_store state per tenant namespace."
---

# Tenant-scoped rules, actions, and connectors

Tenant-scoped resources isolate rule-engine pipelines per tenant namespace. Use tenant scoping when multiple customers share one broker and must not read or trigger each other's rules, actions, connectors, or `kv_store` state.

You get namespace-isolated management APIs, tenant-filtered MQTT rule evaluation, bounded per-tenant `kv_store` maps, and full persistence across restarts.

## Architecture

```mermaid
flowchart LR
    Client["MQTT Client (tenant A)"] -->|"publish sensors/1"| Engine["RuleEngine::dispatch_ingress_message"]
    Engine -->|"rule.tenant == A or default"| Eval["Rule Evaluator"]
    Eval -->|"kv_store_put/get/del"| KV["tenant_kv (10 000 cap per tenant)"]
    Eval -->|"republish"| Sink["BrokerSink (tenant A only)"]
    Eval -->|"ForwardConnector"| Action["ActionStore + ConnectorStore (tenant A)"]
```

## Namespace representation

The internal `"default"` tenant represents global resources. In `/api/v1` JSON responses, global resources return `"namespace": null`, and tenant resources return `"namespace": "<tenant>"`.

| Query or auth context | Global resources (`default`) | Tenant A resources | Tenant B resources |
|---|---|---|---|
| Global admin, no query | Included | Included | Included |
| Global admin, `?only_global=true` | Included | Excluded | Excluded |
| Global admin, `?ns=tenant-alpha` | Excluded | Included | Excluded |
| Tenant A admin API key | Excluded (`404` on ID read) | Included | Excluded (`404` on ID read) |

## Rule evaluation and `kv_store`

- A tenant rule evaluates only messages published by clients in that tenant.
- A global rule (`namespace: null`) evaluates messages published across all tenants.
- When `limit_selects_in_namespace` is `true`, a tenant rule selecting another tenant topic does not match other tenant traffic.
- A `republish` action in a tenant rule publishes only inside that tenant namespace.
- Each tenant has its own `kv_store` map, including in window rules and `GROUP BY` expressions. `kv_store_put`, `kv_store_get`, and `kv_store_del` enforce bounds of `10 000` entries per tenant map, `64 KiB` per value, `16 MiB` per tenant, and `128 MiB` globally (see [Rule state functions](../rules/functions-state.md#kv_store_put)).

> [!NOTE]
> When a tenant `kv_store` map reaches its entry or byte budget (`10 000` entries, `64 KiB` per value, `16 MiB` per tenant, or `128 MiB` global), new writes fail closed, return `null`, increment the overflow counter, and write a warning log.

## Storage and MCP isolation

- **Disk log connectors**: All managed `disk_log` connectors (including global administrator connectors) store files under `<data_dir>/connectors/<encoded-tenant>/<encoded-connector-id>/`. See [Disk log connector](../connectors/disk_log.md#storage-layout-and-upgrade-migration).
- **MCP `subscribe_collect`**: Temporary MCP message collection isolates traffic by the API key tenant identity (`default` for operator and global keys) and denies `publisher`-only keys. See [MCP tenant scoping](../mcp.md#tenants).

## Lifecycle and persistence

- `DELETE /api/v1/mt/ns/{tenant}` purges rules, actions, connectors, `tenant_kv` entries, stored sessions, subscriptions, queued messages, delayed messages, delayed wills, and per-tenant counters. A recreated tenant starts empty.
- `POST /api/v1/mt/bulk_export_ns_configs` exports each tenant's connectors, actions, and rules.
- `POST /api/v1/mt/bulk_import_ns_configs` imports connectors, actions, and rules in dependency order.

## Next steps

- See [Concepts overview](index.md) for related broker isolation features.
