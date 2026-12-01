---
title: "RocketMQ connector"
description: "Forward rule results to an Apache RocketMQ topic."
sidebar:
  order: 68
---

# RocketMQ connector

The connector is not available in this release, because no test has proved it against a real RocketMQ broker.

> [!WARNING]
> The RocketMQ connector kind is pending (ticket RM-01). It is not ready in the MVP.
> Create and update answer `400 ALREADY_EXISTS` with
> `connector type rocketmq is not available in this broker`. Nothing is stored.
> The kind is listed in the capability table but not in `action_types` or connector listings.

```mermaid
flowchart LR
    API["POST /api/v5/connectors"] --> Refusal["400 ALREADY_EXISTS"]
    Refusal --> Text["connector type rocketmq is not available in this broker"]
```
