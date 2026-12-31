---
title: "Device alerts"
description: "Send transition-only notifications to Discord, signed webhooks, or email when devices go offline or online."
---

# Device alerts

Device alerts watch client connection states on your deployment every minute and notify you only when a state changes.

## Supported destinations

- **Discord webhook** — HTTPS `discord.com/api/webhooks/...` URLs with mentions disabled.
- **Signed webhook** — HTTPS endpoint (no private or loopback IPs). Every request carries `X-IndraMQTT-Timestamp` and `X-IndraMQTT-Signature: sha256=<hex>` computed over `<timestamp>.<body>`.
- **Email (optional)** — Available when enabled on the deployment; recipients are verified as current organization members before sending.

Webhook URLs and signing secrets are encrypted at rest and masked in the Console (only the last 4 characters appear).

## Create an alert rule

1. Open your deployment in the Console.
2. Select **Alerts** (or click **Add an alert** on the **Clients** page).
3. Add a destination and click **Test** (limited to 5 tests per hour per destination).
4. Create a rule for a specific client ID or prefix (`*`).

## How alert noise is prevented

- Transitions only: notifications fire on `online` → `offline` or `offline` → `online`.
- Broker poll errors are skipped so temporary outages do not trigger false alerts.
- Batches larger than 10 simultaneous disconnects are grouped into one summary alert.
