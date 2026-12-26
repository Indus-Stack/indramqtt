---
title: "Overview and clients"
description: "Monitor broker health, connected clients, and telemetry settings."
---

# Overview and clients

Use this guide to monitor broker health, inspect cluster nodes, and manage connected MQTT clients.

An MQTT client is a device or application that connects to the broker to exchange messages.

A session tracks a client connection, its topic subscriptions, and any queued messages waiting for delivery.

Keepalive is the maximum number of seconds a client can stay silent before the broker checks it.

```mermaid
flowchart LR
    A["Broker Overview"] --> B["Live KPIs and telemetry"]
    A --> C["Cluster and nodes"]
    A --> D["Prometheus and OTLP config"]
    E["Broker Clients"] --> F["Apply v2 filters"]
    F --> G["Inspect client session"]
    G --> H["Update keepalive"]
```

## Steps

1. Click **Broker** in the left navigation sidebar.
2. Click **Overview**.
3. Review the four **Live broker KPIs** cards and the two five-minute telemetry charts.
4. Click **Cluster & nodes** to view cluster nodes.
5. Click a node row to run rebalance actions.
6. Click **License & system** to inspect license details or look up a broker error code.
7. Click **Prometheus**.
8. Choose a scrape endpoint from **Scrape endpoint** to view raw metrics.
9. Click **Edit Prometheus / Telemetry** to open the telemetry configuration drawer.
10. Expand **Advanced parameters**.
11. Update **Enable Prometheus**, **Scrape interval**, or **OTLP endpoint**.
12. Click **Save settings**.
13. Click **Broker** in the left navigation sidebar.
14. Click **Clients**.
15. Expand **Advanced parameters**.
16. Enter your filter values.
17. Click **Apply v2 filters** to query clients.
18. Click **sensor-01** in the table to open the **Client** inspection drawer.
19. On the **Session** tab, enter `120` in **Keepalive (s)**.
20. Click **Update keepalive**.
21. Click the **Subscriptions** tab to subscribe or unsubscribe topics for the selected client.
22. Click the **Queues** tab.
23. Set **Queue parameters**.
24. Click **Load message queue** or **Load inflight messages**.
25. Select the client checkboxes.
26. Click **Disconnect selected**.
27. Click **Confirm disconnect** inside **Confirm bulk kick**.

![Broker Overview page highlighting the Telemetry tab and live KPI cards](../assets/screenshots/s06a/overview-and-clients-step-01.png)

_Step 1: Open Overview from the Broker section in the left navigation sidebar._

![Edit Prometheus and Telemetry drawer open with Advanced parameters visible](../assets/screenshots/s06a/overview-and-clients-step-02.png)

_Step 2: Configure Prometheus, OpenTelemetry, and telemetry reporting inside the drawer._

![Broker Clients page showing expanded Advanced parameters for v2 filtering](../assets/screenshots/s06a/overview-and-clients-step-03.png)

_Step 3: Expand Advanced parameters on Clients to filter by connection state, client ID, or tenant._

## Check the result

After saving telemetry settings, the **Edit Prometheus / Telemetry** drawer closes and the updated values apply immediately.

After updating keepalive in the **Client** drawer, a green banner confirms `Updated keepalive to 120s.`

Selecting checkboxes in the **Clients** table enables **Disconnect selected** so you can disconnect multiple clients at once.

![Client drawer Session tab showing the updated keepalive confirmation banner](../assets/screenshots/s06a/overview-and-clients-step-04.png)

_Step 4: Verify the keepalive update banner inside the Client inspection drawer._

## Every option on this screen

### Main settings

- **Option label and key:** **Time window** (`since`).
- **What it does:** Filters the session count query to sessions active since the requested timestamp.
- **Default and allowed values:** Default is unset. Accepts an ISO-8601 timestamp or Unix epoch seconds.
- **Example and error behavior:** Example: `2026-12-01T00:00:00Z`. Invalid timestamps return a `400` validation error banner.

- **Option label and key:** **Selected node** (`node`).
- **What it does:** Targets a specific cluster node for node metrics, rebalance, or client evacuation actions.
- **Default and allowed values:** Default is none selected. Populated by clicking any row in the **Cluster & nodes** table.
- **Example and error behavior:** Example: `indra@node1`. Unknown node names show `Rebalance failed.`

- **Option label and key:** **Error code lookup** (`code`).
- **What it does:** Searches the broker error dictionary for one specific numeric or named error code.
- **Default and allowed values:** Default is empty (lists all error codes). Accepts any non-empty error code string.
- **Example and error behavior:** Example: `135`. An unknown code returns an empty table row.

- **Option label and key:** **Scrape endpoint** (`promPath`).
- **What it does:** Selects which Prometheus text exposition endpoint to display on the **Prometheus** tab.
- **Default and allowed values:** Default is `/api/v1/prometheus/node`. Allowed values cover node, auth, data integration, transformation, namespaced stats, schema validation, stats, and topic metrics.
- **Example and error behavior:** Example: `/api/v1/prometheus/node`. Only listed dropdown endpoints can be selected.

- **Option label and key:** **Keepalive (s)** (`interval`).
- **What it does:** Sets the heartbeat timeout in seconds for the selected client session.
- **Default and allowed values:** Default is the client current keepalive (`60`). Allowed integers are `0` through `65535`.
- **Example and error behavior:** Example: `120`. Values outside `0`..`65535` show `Invalid keepalive (0..65535).`

- **Option label and key:** **Subscribe topic** (`topic`).
- **What it does:** Specifies an MQTT topic filter to add or remove for the selected client.
- **Default and allowed values:** Default is empty. Accepts any valid MQTT topic filter, including `+` and `#` wildcards.
- **Example and error behavior:** Example: `sensors/+/temp`. Submitting an empty topic does not send a request.

- **Option label and key:** **Bulk topics** (`bulk`).
- **What it does:** Lists multiple comma-separated topic filters for **Bulk subscribe** or **Bulk unsubscribe**.
- **Default and allowed values:** Default is empty. Accepts comma-separated MQTT topic filter strings.
- **Example and error behavior:** Example: `topic/a, topic/b`. Empty input ignores the bulk action.

- **Option label and key:** **QoS** (`qos`).
- **What it does:** Sets Quality of Service delivery guarantee (`0` at most once, `1` at least once, `2` exactly once).
- **Default and allowed values:** Default is `0`. Allowed values are `0`, `1`, and `2`.
- **Example and error behavior:** Example: `1`. Only listed integer values can be chosen.

- **Option label and key:** **No local** (`nl`).
- **What it does:** Prevents the broker from sending messages back to the same client that published them.
- **Default and allowed values:** Default is `0` (disabled). Allowed values are `0` (off) and `1` (on).
- **Example and error behavior:** Example: `1`. Only `0` or `1` can be selected.

- **Option label and key:** **Retain as published** (`rap`).
- **What it does:** Keeps the original retain flag when forwarding messages to this subscription.
- **Default and allowed values:** Default is `0` (clear retain flag). Allowed values are `0` and `1`.
- **Example and error behavior:** Example: `1`. Only `0` or `1` can be selected.

- **Option label and key:** **Retain handling** (`rh`).
- **What it does:** Controls whether retained messages are sent when the subscription is created.
- **Default and allowed values:** Default is `0` (always send). Allowed values are `0`, `1` (new subscription only), and `2` (never send).
- **Example and error behavior:** Example: `0`. Only `0`, `1`, or `2` can be selected.

### Advanced parameters

- **Option label and key:** **Enable Prometheus** (`prometheus.enable`).
- **What it does:** Turns the broker Prometheus metrics endpoint on or off.
- **Default and allowed values:** Default is `false`. Allowed values are `true` or `false`.
- **Example and error behavior:** Example: `true`. Invalid payloads show a save error banner.

- **Option label and key:** **Scrape interval** (`prometheus.interval`).
- **What it does:** Sets how often the broker pushes metrics when a push gateway is configured.
- **Default and allowed values:** Default is empty. Accepts a duration string such as `15s` or `1m`.
- **Example and error behavior:** Example: `15s`. Invalid duration syntax is rejected on save.

- **Option label and key:** **Push gateway URL** (`prometheus.push_gateway_server`).
- **What it does:** Sets the HTTP URL of an external Prometheus Pushgateway server.
- **Default and allowed values:** Default is empty. Accepts a valid `http://` or `https://` URL.
- **Example and error behavior:** Example: `http://pushgateway.example.com:9091`. Malformed URLs fail validation on save.

- **Option label and key:** **Enable OpenTelemetry** (`opentelemetry.enable`).
- **What it does:** Turns OpenTelemetry metric and trace export on or off.
- **Default and allowed values:** Default is `false`. Allowed values are `true` or `false`.
- **Example and error behavior:** Example: `true`. Invalid configuration returns an alert banner.

- **Option label and key:** **OTLP endpoint** (`opentelemetry.endpoint`).
- **What it does:** Sets the destination collector URL for OpenTelemetry data.
- **Default and allowed values:** Default is empty. Accepts an HTTP or gRPC collector URL.
- **Example and error behavior:** Example: `http://otel-collector.example.com:4317`. Invalid URLs fail validation on save.

- **Option label and key:** **Enable telemetry reporting** (`telemetry_status.enable`).
- **What it does:** Controls whether anonymous broker telemetry status reporting is active.
- **Default and allowed values:** Default is `false`. Allowed values are `true` or `false`.
- **Example and error behavior:** Example: `false`. Save errors appear in the drawer alert banner.

- **Option label and key:** **Connection state** (`conn_state`).
- **What it does:** Filters the **Clients** table by current connection state.
- **Default and allowed values:** Default is unset. Allowed values are `connected`, `idle`, and `disconnected`.
- **Example and error behavior:** Example: `connected`. Only listed enum values can be selected.

- **Option label and key:** **Exact client ID** (`clientid`).
- **What it does:** Filters the **Clients** table to match one exact MQTT client identifier.
- **Default and allowed values:** Default is empty. Accepts any non-empty client ID string.
- **Example and error behavior:** Example: `sensor-01`. Non-matching IDs display `No clients found.`

- **Option label and key:** **Tenant namespace** (`tenant`).
- **What it does:** Filters clients or subscriptions to one tenant namespace.
- **Default and allowed values:** Default is empty. Accepts an existing namespace name.
- **Example and error behavior:** Example: `acme-prod`. Mode A deployments restrict this to your own namespace.

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects the page number for paginated client or queue queries.
- **Default and allowed values:** Default is `1`. Allowed integers are `>= 1`.
- **Example and error behavior:** Example: `1`. Values below `1` fail schema validation.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of rows returned per page.
- **Default and allowed values:** Default is `25`. Allowed integers are `1` through `1000`.
- **Example and error behavior:** Example: `25`. Values outside `1`..`1000` fail schema validation.

- **Option label and key:** **Cursor position** (`position`).
- **What it does:** Sets the starting cursor offset when loading a client message queue or inflight list.
- **Default and allowed values:** Default is empty. Accepts a cursor string returned by the queue API.
- **Example and error behavior:** Example: `0`. Invalid cursor strings return an empty list or error banner.

- **Option label and key:** **Payload** (`payload`).
- **What it does:** Chooses how queued message payloads are decoded in the **Queues** tab.
- **Default and allowed values:** Default is unset. Allowed values are `plain`, `base64`, and `none`.
- **Example and error behavior:** Example: `plain`. Only listed enum values can be selected.

- **Option label and key:** **Max payload bytes** (`max_payload_bytes`).
- **What it does:** Truncates displayed queue payloads after the specified byte count.
- **Default and allowed values:** Default is unset. Accepts a positive integer byte limit.
- **Example and error behavior:** Example: `1024`. Negative numbers fail schema validation.
