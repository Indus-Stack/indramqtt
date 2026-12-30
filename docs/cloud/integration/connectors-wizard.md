---
title: "Connectors wizard"
description: "Create, test, and manage reusable connectors with schema-driven forms, inline TLS, live health status, and outage buffering."
---

# Connectors wizard

Use this guide to create, test, and manage external **Connectors** in the broker console.

## How Connectors, Actions, and Rules work together

The integration pipeline separates connectivity, delivery, and routing into three decoupled layers:

- **Connector:** Stores reusable network addresses, credentials, pool limits, and TLS certificates for one external system.
- **Action (Sink):** Binds to a connector and defines payload formatting, batching, retries, and outage buffering.
- **Rule:** Runs SQL queries on incoming MQTT topics and forwards matched messages to one or more actions.

Multiple actions can share one connector pool without duplicating credentials or TLS certificates.

![Data integration pipeline from MQTT Device through Broker, Rule SQL, Action with Outage Buffer, and Connector to External Target](../assets/diagrams/connector-data-flow.svg)

_Overview: Rules match MQTT traffic, Actions buffer and format payloads, and Connectors manage pooled connections to external targets._

## Create a connector

The wizard renders each form dynamically from the broker schema API (`/api/v1/schemas/connectors`).

1. In the left navigation sidebar, click **Integration**, then click **Connectors**.
2. Click **New connector** to reset the form.
3. Select a backend from the **Connector type** catalog.
4. Wait for the form to load the required fields for that backend.
5. Enter a unique identifier in **Connector ID**, or leave it empty to auto-generate one.
6. Enter a clear display title in **Connector name**.
7. Enter an optional summary in **Description**.
8. Fill in the schema-driven connection fields for your selected backend.
9. Keep **Enable connector** checked to start the connection pool immediately after saving.
10. Click **Test connection** to verify reachability before saving.
11. Click **Create connector** to save the connector on the broker.

## Configure inline PEM TLS

You can paste PEM certificates directly into the console without uploading files to the broker host.

1. Expand **SSL / TLS settings** in the connector form.
2. Check **Enable TLS** to encrypt traffic to the external target.
3. Select `verify_peer` in **Peer verification** to validate the server certificate against a trusted CA.
4. Select `verify_none` only when testing self-signed certificates in non-production environments.
5. Paste the PEM-encoded CA bundle text into **CA certificate**.
6. For mutual TLS, paste the PEM-encoded client certificate into **Client certificate**.
7. Paste the matching PEM-encoded private key text into **Client private key**.
8. Enter the expected TLS hostname in **SNI hostname** when the target requires SNI.

The broker validates the PEM syntax during **Test connection** and on save.

## Test connection before saving

Click **Test connection** to run a live reachability probe through `/api/v1/connectors_probe`.

The broker checks the target address, opens a network socket, and runs the TLS handshake.

After the probe finishes, the banner displays one of these results:

- **Success** (HTTP `200`): Displays `Connectivity probe succeeded.` and confirms the target is reachable.
- **Validation or network error** (HTTP `400`): Rejects unreachable hosts, bad credentials, TLS errors, or blocked private addresses.

Fix any reported error and run **Test connection** again before you click **Create connector**.

## Monitor live status and reconnect

The **Registered connectors** table shows the live connection state for every saved connector.

| Status | Meaning | Next step |
| --- | --- | --- |
| `connected` | The connection pool is healthy and passes periodic health probes. | No action needed. |
| `connecting` | The broker is opening the pool or retrying after a disconnect. | Wait a few seconds and click **Refresh**. |
| `disconnected` | The target is unreachable or rejected the latest health probe. | Check the target service, then click **Reconnect**. |

Use the row controls in **Registered connectors** to manage active pools:

- **Reconnect:** Resets the connection pool and triggers an immediate health probe.
- **Disable / Enable:** Pauses or resumes the connector without deleting its configuration.
- **Edit:** Click a connector name to open its dynamic form and click **Update connector** after edits.

## Outage buffering and automatic recovery

When a connector becomes `disconnected`, attached actions protect in-flight messages with a three-tier FIFO outage buffer.

1. **Tier 1 (Memory queue):** Buffers incoming records in RAM for fast recovery during short network blips.
2. **Tier 2 (Disk spill):** Writes overflow records to local durable storage when the memory tier reaches its limit.
3. **Tier 3 (Overflow drop):** Drops the oldest records first when both memory and disk reach their limits.

During a clean broker stop, the broker writes in-memory outage records to disk for replay after restart.

A hard crash (for example, `SIGKILL` or power loss) can lose records that are still in the memory tier and not yet written to disk.

When the connector returns to `connected`, the broker automatically drains buffered records in FIFO order.

Live traffic resumes after the queued backlog finishes draining.

Open [Actions and transformations](./actions-and-transformations.md) to inspect **Action metrics** cards for buffered, delivered, and dropped counts.

## Pagination and delete dependency checks

Large deployments paginate the **Registered connectors** table using `page` and `limit` query parameters.

1. Use **Previous** and **Next** below the table to move across pages.
2. Click **Refresh** to reload the current page and live status from `/api/v1/connectors`.
3. Click **Delete** on a row to remove a connector permanently.

Before deleting a connector, the broker checks for dependent actions and sources.

If any action or source still references the connector ID, deletion fails with HTTP `409`.

Delete or reassign those dependent actions first, then delete the connector.

## Next steps

After your connector shows `connected`, complete the pipeline:

1. Create a sink action in [Actions and transformations](./actions-and-transformations.md) and bind it to your connector.
2. Attach the action to a SQL query in [SQL rules and live tester](./sql-rules-and-live-tester.md).

## Broker API reference

The console uses these v1 endpoints to drive the connector and action workflow:

| Endpoint | Purpose |
| --- | --- |
| `GET /api/v1/schemas/connectors` | Returns dynamic field schemas for all connector types. |
| `GET /api/v1/connectors` | Lists paginated connectors with live health status. |
| `POST /api/v1/connectors` | Creates a new connector. |
| `POST /api/v1/connectors_probe` | Runs a pre-save connectivity and TLS probe. |
| `GET /api/v1/schemas/actions` | Returns dynamic field schemas for all action types. |
| `GET /api/v1/action_types` | Lists supported action drivers. |
| `POST /api/v1/actions` | Creates an action linked to a connector. |
| `POST /api/v1/actions_probe` | Probes an action configuration before saving. |
