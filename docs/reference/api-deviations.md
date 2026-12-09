---
title: "API deviations"
description: "Documented API deviations from reference 6.3.0."
sidebar:
  order: 95
---

# API deviations

This page documents deliberate deviations in the management API from reference 6.3.0.
Operators use aliases for common connector kinds.
The broker accepts the aliases and maps them to canonical types.

```mermaid
flowchart LR
    Client["API client"] -->|"POST /api/v5/connectors"| API["management API"]
    API -->|"alias mongo"| Mongo["stored as mongodb"]
    API -->|"alias es"| ES["stored as elasticsearch"]
```

## Connector aliases

The broker accepts short alias names on `POST /api/v5/connectors` and returns HTTP 201 Created.
The stored connector record keeps the canonical type name.

| Request type | Canonical stored type | Status | Reason |
| --- | --- | --- | --- |
| `mongo` | `mongodb` | 201 Created | Ergonomic short alias for MongoDB connectors. |
| `es` | `elasticsearch` | 201 Created | Ergonomic short alias for Elasticsearch connectors. |

See the [Reference index](./index.md) for other API documentation.

## Pending connector kinds

A connector kind that is not yet available in this release stays in the `pending` state until implementation is complete.
Create and update answer `400 ALREADY_EXISTS` and carry `connector type <kind> is not available in this broker`.
Nothing is stored. Pending kinds are omitted from `action_types` and connector listings.

| Kind | State | Refusal |
| --- | --- | --- |
| `rocketmq` | pending | `connector type rocketmq is not available in this broker` |
