---
title: "Workspaces and agents"
description: "Create a temporary MQTT workspace for scripts and AI agents without an account."
---

# Workspaces and agents

A temporary workspace gives a device, script, or AI agent an isolated MQTT namespace for 24 hours. You do not need an account to start a test.

![Temporary workspaces, live view, claim flow, and device alerts architecture](../assets/diagrams/growth-workspaces-and-alerts.svg)

## What you get

- An isolated namespace (`ws-...`) with separate `agent` and `live` logins.
- Strict daily caps for clients, messages, message rate, and data transfer.
- A live view link (`/w#token=...`) to read and publish messages in the browser. Keep this link secret.
- A claim link (`/claim#token=...`) to move the workspace into your organization later.

## Create a workspace with HTTP

Send a `POST` request to `/v1/workspaces`.

```bash no-test
# Calls the hosted IndraMQTT Cloud API to create a temporary workspace.
curl -sS -X POST https://console.indramqtt.com/v1/workspaces \
  -H "Content-Type: application/json" \
  -d '{"label":"sensor-bench"}'
```

The response includes:

- `id` and `namespace`
- `workspace_key` (`wk_...`) for workspace endpoints
- `mqtt` (`host`, `port`, `tls`, `username`, `password`)
- `websocket` (`url`)
- `mcp` (`url`)
- `live_url` and `claim_url`
- `limits` (`clients`, `messages_per_day`, `bytes_per_day`, `messages_per_second`)
- `expires_at` (UTC timestamp)

Example response:

```json
{
  "id": "ws_01abc...",
  "namespace": "ws-01abc",
  "expires_at": "2027-01-01T00:00:00Z",
  "mqtt": {
    "host": "mqtt.indramqtt.com",
    "port": 8883,
    "tls": true,
    "username": "ws-01abc/agent",
    "password": "<generated>"
  },
  "websocket": { "url": "wss://mqtt.indramqtt.com:443/mqtt" },
  "workspace_key": "wk_...",
  "mcp": { "url": "https://console.indramqtt.com/v1/mcp" },
  "live_url": "https://console.indramqtt.com/w#token=...",
  "claim_url": "https://console.indramqtt.com/claim#token=...",
  "limits": {
    "clients": 10,
    "messages_per_day": 10000,
    "bytes_per_day": 524288000,
    "messages_per_second": 5
  }
}
```

Store `workspace_key` safely. The service keeps only a hash of the key.

## Use the MCP endpoint

AI agents can connect to `POST /v1/mcp` on the same host. The endpoint provides five tools:

| Tool | Authentication | Purpose |
|---|---|---|
| `create_workspace` | None | Create a temporary workspace and return the claim link and expiry time. |
| `workspace_status` | `wk_...` | Read current status, usage, and expiry time. |
| `publish_message` | `wk_...` | Publish one MQTT message (up to 64 KiB). |
| `wait_for_messages` | `wk_...` | Subscribe and wait 1 to 20 seconds for up to 100 messages. |
| `get_connection_code` | `wk_...` | Generate strict-TLS starter code for common devices and languages. |

## Rotate keys or delete early

Use your `Authorization: Bearer wk_...` header with:

- `GET /v1/workspaces/me` to inspect usage and expiry.
- `POST /v1/workspaces/me/rotate` to replace the `agent` MQTT password.
- `DELETE /v1/workspaces/me` to delete the workspace immediately.
