---
title: "IndraMQTT Cloud"
description: "Managed MQTT service overview, architecture, and Developer (Free) plan limits."
---

# IndraMQTT Cloud

IndraMQTT Cloud is the managed service for IndraMQTT. It runs the broker and manages connections, TLS, and upgrades for your team.

```mermaid
flowchart LR
    Client["Client"] --> Cloud["IndraMQTT Cloud"]
    Cloud --> Broker["Broker"]
    Broker --> Connectors["Connectors"]
```

## Architecture

Clients connect to IndraMQTT Cloud over MQTT with TLS. The managed control plane routes traffic to your broker and forwards events to your connectors.

You use the same MQTT topics, rules, and connectors as the self-hosted broker.

## Developer (Free) plan

The Developer (Free) plan lets you test IndraMQTT Cloud with no card required.

| Limit | Value |
| --- | --- |
| Price | $0/month |
| Max connections | 100 |
| Throughput | 100 messages/second |
| Deployments | 1 Mode A deployment |

Paid plans: coming soon.

## Next steps

- Follow [Getting started](../getting-started/index.md) to install and test your first MQTT publish.
- Read [Concepts](../concepts/index.md) to learn how listeners, routing, and rules work.
- Check the [Reference](../reference/index.md) for API, CLI, and configuration details.
