---
title: "IndraMQTT Cloud"
description: "Managed MQTT service overview, architecture, and dynamic plan limits."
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

## Plans and limits

Plans, pricing, and active resource limits are dynamic and managed in Clerk.

See the IndraMQTT landing page for available plans and current pricing.

Open **Account**, then **Billing** in the Console to view your active plan and limits.

Check the **Plans & subscription** panel and the **Plan limit** line on the usage chart.

## Next steps

- Follow [Workspaces and agents](getting-started/workspaces-and-agents.md) to spin up a temporary workspace without an account.
- Open [Live view and claim flow](getting-started/live-view-and-claim.md) to watch traffic and claim a workspace.
- Copy strict-TLS code from [Connect a device (starters)](getting-started/connect-a-device-starters.md).
- Configure [Device alerts](broker/device-alerts.md) for offline and online transitions.
- Move existing users and ACLs with [Import from Mosquitto](access/mosquitto-import.md).
- Follow [Getting started](../getting-started/index.md) to install and test your first MQTT publish.
- Read [Concepts](../concepts/index.md) to learn how listeners, routing, and rules work.
- Check the [Reference](../reference/index.md) for API, CLI, and configuration details.
