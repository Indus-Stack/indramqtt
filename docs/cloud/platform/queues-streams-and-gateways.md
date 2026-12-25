---
title: "Queues, streams, and gateways"
description: "Manage message queues, streams, and protocol gateways."
---

# Queues, streams, and gateways

Use this guide to manage MQTT message queues, replayable streams, global queue or stream settings, and protocol gateways.

A **queue** buffers messages for competing consumers, while a **stream** retains messages on a topic for time-based replay.

A **protocol gateway** adapts non-MQTT protocols such as STOMP, CoAP, or LwM2M into the broker messaging fabric.

```mermaid
flowchart LR
    A["Platform Messaging"] --> B["Queues (competing consumers)"]
    A --> C["Streams (time-based replay)"]
    A --> D["Protocol gateways"]
    B --> E["Global queue settings"]
    C --> F["Global stream settings"]
    D --> G["STOMP, CoAP, and LwM2M"]
```

## Steps

1. In the left navigation sidebar, click **Platform**, then click **Queues & streams**.
2. Click **Create queue** to open the **Create queue** drawer.
3. Enter `s08a_orders_q` in **Queue name**.
4. Enter `orders/#` in **Topic filter**.
5. Enter `1000` in **Max messages**.
6. Enter `1048576` in **Max bytes**.
7. Enter `3600` in **Retention seconds**.
8. Click **Submit queue** to send the queue definition to the broker.
9. Click **Cancel** to close the drawer if the broker returns an alert banner.
10. Click **Advanced parameters** under **Global queue settings** to inspect default queue limits.
11. Click the **Streams** tab to view configured streams and stream settings.
12. Click **Advanced parameters** under **Global stream settings** to inspect default stream limits.
13. In the left navigation sidebar, click **Platform**, then click **Gateways**.
14. Click **Refresh** to load the **Protocol gateways** table.

![Queues and streams page showing Platform Queues and streams in the left navigation sidebar](../assets/screenshots/s08a/queues-streams-and-gateways-step-01.png)

_Step 1: Open Queues & streams from the Platform section in the left navigation sidebar._

![Create queue drawer with Parameters fields filled](../assets/screenshots/s08a/queues-streams-and-gateways-step-02.png)

_Step 2: Fill the queue parameters inside the Create queue drawer._

![Validation alert banner and expanded Global queue settings Advanced parameters](../assets/screenshots/s08a/queues-streams-and-gateways-step-03.png)

_Step 3: Review the HTTP 400 validation alert and expanded Global queue settings._

![Streams tab showing Global stream settings with Advanced parameters expanded](../assets/screenshots/s08a/queues-streams-and-gateways-step-04.png)

_Step 4: Switch to the Streams tab and expand Global stream settings._

## Check the result

After clicking **Gateways**, the **Protocol gateways** table lists each configured gateway, its status, and active connections.

If you create a queue on a broker without queue storage enabled, an alert shows `Validation refused write (HTTP 400): message queues are not available in this broker`.

On shared Mode A deployments, restricted operations return `Mode A tenant isolation restricts this operation (HTTP 403): <message>`.

Users without write permissions see `Insufficient permissions for this operation (HTTP 403): <message>`.

![Protocol gateways page showing Platform Gateways in the left navigation sidebar](../assets/screenshots/s08a/queues-streams-and-gateways-step-05.png)

_Step 5: Confirm the Protocol gateways table loads under Platform Gateways._

## Every option on this screen

### Main settings

- **Option label and key:** **Refresh** (`refresh`).
- **What it does:** Reloads the active **Queues**, **Streams**, or **Protocol gateways** table from the broker.
- **Default and allowed values:** Button; always enabled on all three views.
- **Example and error behavior:** Example: click **Refresh** after editing gateway settings. HTTP `403` displays the Mode A or permission alert.

- **Option label and key:** **Create queue** (`create_queue`).
- **What it does:** Opens the **Create queue** drawer to define a new message queue.
- **Default and allowed values:** Button; visible on the **Queues** tab and initializes **Queue name** to empty.
- **Example and error behavior:** Example: click **Create queue** to add `s08a_orders_q`. Validation errors appear in the alert banner after submit.

- **Option label and key:** **Create stream** (`create_stream`).
- **What it does:** Opens the **Create stream** drawer to define a new replayable message stream.
- **Default and allowed values:** Button; visible on the **Streams** tab and initializes **Stream name** to empty.
- **Example and error behavior:** Example: click **Create stream** to add `telemetry_stream`. Validation errors appear in the alert banner after submit.

- **Option label and key:** **Filter queues** (`filter_queues`).
- **What it does:** Filters the **Queues** table rows by matching text in the browser.
- **Default and allowed values:** Empty text input; matches any substring in visible columns.
- **Example and error behavior:** Example: `orders`. Zero matching rows display `No queues configured.`.

- **Option label and key:** **Filter streams** (`filter_streams`).
- **What it does:** Filters the **Streams** table rows by matching text in the browser.
- **Default and allowed values:** Empty text input; matches any substring in visible columns.
- **Example and error behavior:** Example: `telemetry`. Zero matching rows display `No streams configured.`.

- **Option label and key:** **Filter gateways** (`filter_gateways`).
- **What it does:** Filters the **Protocol gateways** table by gateway name or status in the browser.
- **Default and allowed values:** Empty text input; matches any substring in visible columns.
- **Example and error behavior:** Example: `stomp`. Zero matching rows display `No protocol gateways configured.`.

- **Option label and key:** **Save queue settings** (`save_queue_settings`).
- **What it does:** Persists **Global queue settings** to `PUT /api/v1/queues/config`.
- **Default and allowed values:** Button; sends the current global queue configuration object.
- **Example and error behavior:** Example: click **Save queue settings** after toggling **Enable queues**. Invalid values return HTTP `400`.

- **Option label and key:** **Save stream settings** (`save_stream_settings`).
- **What it does:** Persists **Global stream settings** to `PUT /api/v1/streams/config`.
- **Default and allowed values:** Button; sends the current global stream configuration object.
- **Example and error behavior:** Example: click **Save stream settings** after toggling **Enable streams**. Invalid values return HTTP `400`.

- **Option label and key:** **Save gateway settings** (`save_gateway_settings`).
- **What it does:** Persists **Gateway settings** inside the gateway drawer to `PUT /api/v1/gateways/{name}`.
- **Default and allowed values:** Button; enabled when a gateway drawer is open.
- **Example and error behavior:** Example: click **Save gateway settings** after editing **Idle timeout**. Invalid values return HTTP `400`.

- **Option label and key:** **Create authentication** (`create_authentication`).
- **What it does:** Creates a new authentication backend for the selected protocol gateway.
- **Default and allowed values:** Button; shown when the gateway has no existing authentication configuration.
- **Example and error behavior:** Example: click **Create authentication** with `password_based`. Missing required fields return HTTP `400`.

- **Option label and key:** **Update authentication** (`update_authentication`).
- **What it does:** Updates the existing authentication configuration on the selected protocol gateway.
- **Default and allowed values:** Button; shown when gateway authentication already exists.
- **Example and error behavior:** Example: click **Update authentication** after changing **Backend**. Invalid configurations return HTTP `400`.

- **Option label and key:** **Delete authentication** (`delete_authentication`).
- **What it does:** Removes the authentication configuration from the selected protocol gateway.
- **Default and allowed values:** Button; shown when gateway authentication already exists.
- **Example and error behavior:** Example: click **Delete authentication** to clear gateway auth. Mode A returns HTTP `403`.

### Advanced parameters

- **Option label and key:** **Queue or stream name** (`name`).
- **What it does:** Sets the unique identifier for a queue or stream resource.
- **Default and allowed values:** Required text string; locked when editing an existing queue or stream.
- **Example and error behavior:** Example: `s08a_orders_q`. Empty or duplicate names fail broker validation with HTTP `400`.

- **Option label and key:** **Topic filter** (`topic_filter`).
- **What it does:** Defines the MQTT topic pattern routed into the queue or stream, supporting `+` and `#` wildcards.
- **Default and allowed values:** Optional text string; blank by default.
- **Example and error behavior:** Example: `orders/#`. Invalid MQTT topic filters fail broker validation with HTTP `400`.

- **Option label and key:** **Max messages** (`max_messages`).
- **What it does:** Limits the total number of messages retained in a queue or stream.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `1000`. Negative values fail schema validation with HTTP `400`.

- **Option label and key:** **Max bytes** (`max_bytes`).
- **What it does:** Limits the total byte size retained in a queue or stream.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `1048576`. Negative values fail schema validation with HTTP `400`.

- **Option label and key:** **Retention seconds** (`retention_seconds`).
- **What it does:** Sets how many seconds messages stay stored before automatic expiration.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `3600`. Negative values fail schema validation with HTTP `400`.

- **Option label and key:** **Submit queue** (`submit_queue`).
- **What it does:** Creates a new queue or saves changes to an existing queue.
- **Default and allowed values:** Drawer footer button; labeled **Submit queue** on create and **Save queue** on edit.
- **Example and error behavior:** Example: click **Submit queue**. When queues are disabled, HTTP `400` shows `message queues are not available in this broker`.

- **Option label and key:** **Submit stream** (`submit_stream`).
- **What it does:** Creates a new stream or saves changes to an existing stream.
- **Default and allowed values:** Drawer footer button; labeled **Submit stream** on create and **Save stream** on edit.
- **Example and error behavior:** Example: click **Submit stream**. Validation errors appear in the alert banner with HTTP `400`.

- **Option label and key:** **Enable** (`enable`).
- **What it does:** Turns queues, streams, a protocol gateway, or gateway authentication on or off.
- **Default and allowed values:** Boolean checkbox; `false` when unchecked and `true` when checked.
- **Example and error behavior:** Example: check **Enable** to activate global queues. Mode A restrictions return HTTP `403`.

- **Option label and key:** **Default max messages** (`default_max_messages`).
- **What it does:** Sets the default message count limit applied to newly created queues or streams.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `10000`. Negative integers fail broker validation with HTTP `400`.

- **Option label and key:** **Default max bytes** (`default_max_bytes`).
- **What it does:** Sets the default byte limit applied to newly created queues or streams.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `10485760`. Negative integers fail broker validation with HTTP `400`.

- **Option label and key:** **Default retention seconds** (`default_retention_seconds`).
- **What it does:** Sets the default retention duration in seconds for newly created queues or streams.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `86400`. Negative integers fail broker validation with HTTP `400`.

- **Option label and key:** **Enable statistics** (`enable_stats`).
- **What it does:** Enables per-gateway connection and traffic metrics collection.
- **Default and allowed values:** Boolean checkbox; unchecked by default.
- **Example and error behavior:** Example: check **Enable statistics**. Invalid gateway payloads return HTTP `400`.

- **Option label and key:** **Idle timeout** (`idle_timeout`).
- **What it does:** Sets how long an inactive gateway client connection remains open before disconnect.
- **Default and allowed values:** Duration string; blank by default.
- **Example and error behavior:** Example: `30s`. Unrecognized duration strings fail validation with HTTP `400`.

- **Option label and key:** **Mountpoint** (`mountpoint`).
- **What it does:** Prepends a topic prefix to every topic published or subscribed through the gateway.
- **Default and allowed values:** Optional topic prefix string; blank by default.
- **Example and error behavior:** Example: `stomp/`. Invalid topic characters fail validation with HTTP `400`.

- **Option label and key:** **Max connections** (`max_connections`).
- **What it does:** Caps the number of concurrent client connections allowed on the gateway.
- **Default and allowed values:** Integer with minimum `0`; blank by default.
- **Example and error behavior:** Example: `5000`. Negative integers fail validation with HTTP `400`.

- **Option label and key:** **Mechanism** (`mechanism`).
- **What it does:** Selects the authentication method used when gateway clients connect.
- **Default and allowed values:** Dropdown with `password_based`, `jwt`, and `scram`.
- **Example and error behavior:** Example: `password_based`. Unsupported mechanisms fail validation with HTTP `400`.

- **Option label and key:** **Backend** (`backend`).
- **What it does:** Names the data store or service that verifies gateway client credentials.
- **Default and allowed values:** Text string; blank by default.
- **Example and error behavior:** Example: `built_in_database`. Unknown backends fail validation with HTTP `400`.

- **Option label and key:** **User ID type** (`user_id_type`).
- **What it does:** Chooses which connection attribute acts as the user identifier during gateway authentication.
- **Default and allowed values:** Text string; blank by default.
- **Example and error behavior:** Example: `username`. Invalid identifier types fail validation with HTTP `400`.
