---
title: "Live view and claim flow"
description: "Watch temporary workspace traffic in your browser and claim it into an organization."
---

# Live view and claim flow

Every temporary workspace includes a live link and a two-step claim link.

> **Security:** Anyone with the live link can **read and publish** messages in that workspace. Keep the link secret and share it only with people you trust.

```mermaid
flowchart LR
  Live["/w#token=..."] --> Session["POST /v1/live/session"]
  Session --> WSS["Connect wss:// (read and publish)"]
  Claim["/claim#token=..."] --> Invite["Invite email and extend expiry"]
  Invite --> Admin["Admin confirms claim"]
  Admin --> Deploy["Permanent deployment"]
```

## Watch traffic in Live view (`/w`)

1. Open the `live_url` returned when you created the workspace (`/w#token=...`).
2. The page exchanges the fragment token with `POST /v1/live/session` for a session login.
3. The browser connects directly to the broker over MQTT WebSockets with TLS (`wss://`).

The live link uses 1 of the 10 client slots in the workspace. It sends no analytics and keeps the token out of HTTP `Referer` headers.

Use **Pause** and **Clear** to inspect incoming messages. You can also send a test message from the publish form.

## Claim a workspace (`/claim`)

Claiming converts a temporary workspace into a permanent deployment in your organization.

### Step 1: Request an invitation

Open the `claim_url` (`/claim#token=...`) and enter your email address. The service:

1. Checks that the workspace is active or paused.
2. Sends an invitation email if you do not have an account yet.
3. Extends the workspace expiry time once (up to 72 hours total) so you can finish sign-up.

### Step 2: Move into your organization

1. Sign in as an organization administrator.
2. Confirm the claim action.
3. The service atomically moves the workspace into your deployments, deletes the temporary `live` login, revokes the `wk_...` key, and applies your organization plan limits.

If the workspace was paused because it hit a daily test limit, claiming unpauses it under your plan limits.
