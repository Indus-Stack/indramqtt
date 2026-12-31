---
title: "Device alerts"
description: "Send transition-only notifications to Discord, signed webhooks, or email when devices go offline or online."
---

# Device alerts

Device alerts watch client connection states on your deployment every minute and notify you only when a state changes.

```mermaid
flowchart LR
  Poll["Poll client state (1 min)"] --> Eval["Evaluate threshold and offline_minutes"]
  Eval --> Dedup["Check transition and hysteresis"]
  Dedup --> Deliver["Deliver to Discord, webhook, or email"]
```

## Supported destinations

- **Discord webhook** — HTTPS `discord.com/api/webhooks/...` URLs with mentions disabled.
- **Signed webhook** — HTTPS endpoint (no private or loopback IPs). Every request carries `X-IndraMQTT-Timestamp` and `X-IndraMQTT-Signature: sha256=<hex>` computed over `<timestamp>.<body>`.
- **Email (optional)** — Available when enabled on the deployment; recipients are verified as current organization members before sending.

Webhook URLs and signing secrets are encrypted at rest and masked in the Console (only the last 4 characters appear).

## Supported alert types

- **Device offline (`device_offline`)** — Fires after a matching client ID (or prefix pattern with `*`) stays offline for the configured `offline_minutes` duration (2 to 1,440 minutes), and again when it comes back online.
- **Connection limit (`connection_limit`)** — Fires at 80% and 100% of your deployment's connection limit, with hysteresis before re-arming.

## Create an alert rule

1. Open your deployment in the Console.
2. Select **Alerts** (or click **Add an alert** on the **Clients** page).
3. Add a destination and click **Test** (limited to 5 tests per hour per destination).
4. Choose an alert type (`device_offline` with client ID or prefix `*` and `offline_minutes`, or `connection_limit`).

## How alert noise is prevented

- Transitions only: offline alerts fire only after the configured `offline_minutes` threshold and clear when the device reconnects.
- Connection-limit alerts fire once at 80% and once at 100%, then wait for usage to drop before re-arming.
- Broker poll errors are skipped so temporary outages do not trigger false alerts.
- Batches larger than 10 simultaneous disconnects are grouped into one summary alert.
