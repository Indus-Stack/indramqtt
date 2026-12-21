---
title: "Snowflake Aggregated connector"
description: "Connector and action name that this build refuses."
sidebar:
  order: 108
---

# Snowflake Aggregated connector

The Snowflake Aggregated kind is refused in this build. The connector and action routes answer 400. Nothing is stored and no rows leave the broker through it.

Use `snowflake` for Snowflake delivery through Snowpipe Streaming REST API v2.

```mermaid
flowchart LR
    Request["connector or action create"] --> Map["KC-00 capability map"]
    Map -- "snowflake_aggregated: refused" --> Refuse["400 refusal"]
    Refuse -- "store nothing" --> Ext["no external system"]
    Request -- "snowflake type" --> Stream["snowflake sink"]
    Stream -- "v2 streaming rows" --> Cloud["Snowflake"]
```

## Before you start

- Read the action list with `GET /api/v1/action_types`. This name stays absent from that list.
- Use `snowflake` for Snowflake streaming delivery.
- No feature flag enables a send path for this name in MVP.

## Settings

This name takes no settings. The broker refuses the create and stores nothing.