---
title: "Retained and delayed messages"
description: "Manage retained payloads and delayed publish schedules."
---

# Retained and delayed messages

Use this guide to inspect, filter, delete, and configure retained messages and delayed publish schedules in the console.

A retained message is the latest message saved for a topic so new subscribers receive it immediately when they connect.

A delayed message is a published message held by the broker for a fixed number of seconds before delivery.

![Retained and delayed message delivery flow diagram](../assets/svg/retained-delayed-flow.svg)

## Steps

1. In the left navigation sidebar, click **Broker**, then click **Retained**.
2. Type `sensors/+` in **Retained topic filter** and click **Filter** to narrow the retained messages table.
3. Click **Inspect** on a retained row to view its payload, or click **Delete** to remove that entry.
4. Click **Clear all retained** to remove every stored retained message on the broker.
5. Click **Advanced parameters** under **Retained messages** to expand the retainer configuration form.
6. Update **Enable retainer**, **Max payload size**, or **Message clear limit**, then click **Save retainer settings**.
7. In the left navigation sidebar, click **Broker**, then click **Delayed** (or click the **Delayed publish** tab).
8. Click **Inspect** or **Delete** on any delayed message row.
9. Type a topic in **Delayed topic to delete** and click **Delete by topic**.
10. Click **Advanced parameters**, adjust **Enable delayed publish** or **Max delayed messages**, and click **Save delayed settings**.

![Retained page highlighting Broker Retained in the left navigation sidebar](../assets/screenshots/s06b/retained-and-delayed-messages-step-01.png)

_Step 1: Open Retained from the Broker section in the left navigation sidebar._

![Retained page showing topic filter applied to the retained messages list](../assets/screenshots/s06b/retained-and-delayed-messages-step-02.png)

_Step 2: Filter retained messages by topic pattern._

![Retained page with Advanced parameters expanded for retainer configuration](../assets/screenshots/s06b/retained-and-delayed-messages-step-03.png)

_Step 3: Expand Advanced parameters to adjust retainer storage and rate limits._

## Check the result

Filtered rows matching your topic pattern appear in the **Retained messages** table, and **Inspect** opens the JSON message detail panel below.

After saving retainer or delayed settings, a green status box displays `Saved retainer settings.` or `Saved delayed publish settings.`.

![Delayed publish tab showing Advanced parameters and saved settings confirmation](../assets/screenshots/s06b/retained-and-delayed-messages-step-04.png)

_Step 4: Save delayed publish settings and verify the green status confirmation._

## Every option on this screen

### Main settings

- **Option label and key:** **Retained topic filter** (`topic`).
- **What it does:** Filters stored retained messages by MQTT topic or wildcard pattern, and names the topic when inspecting or deleting.
- **Default and allowed values:** Default is empty. Accepts any valid MQTT topic string or wildcard filter such as `+` or `#`.
- **Example and error behavior:** Example: `sensors/+`. An empty filter lists all retained messages up to the page limit.

- **Option label and key:** **Delayed topic to delete** (`topic`).
- **What it does:** Identifies the target MQTT topic whose pending delayed messages you want to delete in one action.
- **Default and allowed values:** Default is empty. Required non-empty MQTT topic string when clicking **Delete by topic**.
- **Example and error behavior:** Example: `alerts/delayed`. Clicking **Delete by topic** with an empty input performs no request.

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects which page of retained or delayed messages the console requests from the broker API.
- **Default and allowed values:** Default is `1`. Integer greater than or equal to `1`.
- **Example and error behavior:** Example: `1`. Values below `1` are rejected with a `400` validation error.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of retained or delayed message rows fetched per page.
- **Default and allowed values:** Default is `50` in the console. Positive integer between `1` and `1000`.
- **Example and error behavior:** Example: `50`. Out-of-range values return a `400` bad request error.

- **Option label and key:** **Node** (`node`).
- **What it does:** Identifies the cluster node holding a specific delayed message when you click **Inspect** or **Delete**.
- **Default and allowed values:** Populated automatically from each row in the delayed messages table. Non-empty node name string.
- **Example and error behavior:** Example: `indra@127.0.0.1`. Missing node names return a `404` not found error.

- **Option label and key:** **Message ID** (`msgid`).
- **What it does:** Uniquely identifies a single delayed message on a node for inspection or deletion.
- **Default and allowed values:** Populated automatically from each row in the delayed messages table. Non-empty message identifier string.
- **Example and error behavior:** Example: `00061234abcd`. An unknown message ID returns a `404` not found error.

### Advanced parameters

- **Option label and key:** **Enable retainer** (`enable`).
- **What it does:** Turns the broker retained-message storage feature on or off for newly published retained messages.
- **Default and allowed values:** Default is `true`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Invalid non-boolean values return a `400` validation error.

- **Option label and key:** **Allow never expire** (`allow_never_expire`).
- **What it does:** Permits retained messages without an explicit expiry interval to remain stored indefinitely.
- **Default and allowed values:** Default is `true`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Setting `false` enforces the default expiry interval on all retained messages.

- **Option label and key:** **Max payload size** (`max_payload_size`).
- **What it does:** Sets the largest payload size the broker accepts for a retained message.
- **Default and allowed values:** Default is `1MB`. Byte-size string such as `256KB` or `1MB`.
- **Example and error behavior:** Example: `1MB`. Unparseable size strings return a `400` validation error.

- **Option label and key:** **Message clear interval** (`msg_clear_interval`).
- **What it does:** Sets how often the broker scans for and removes expired retained messages.
- **Default and allowed values:** Default is `0s` (disabled). Duration string such as `60s` or `5m`.
- **Example and error behavior:** Example: `60s`. Invalid duration strings return a `400` validation error.

- **Option label and key:** **Message clear limit** (`msg_clear_limit`).
- **What it does:** Caps how many expired retained messages the broker deletes during each cleanup scan.
- **Default and allowed values:** Default is `50000`. Non-negative integer.
- **Example and error behavior:** Example: `50000`. Negative integers return a `400` validation error.

- **Option label and key:** **Message expiry interval** (`msg_expiry_interval`).
- **What it does:** Sets the default lifetime for retained messages when the publisher does not specify an expiry interval.
- **Default and allowed values:** Default is `0s` (never expires when allowed). Duration string such as `1h` or `24h`.
- **Example and error behavior:** Example: `1h`. Invalid duration strings return a `400` validation error.

- **Option label and key:** **Expiry interval override** (`msg_expiry_interval_override`).
- **What it does:** Overrides the publisher-supplied expiry interval for incoming retained messages when enabled.
- **Default and allowed values:** Default is `disabled`. Accepts `disabled` or a duration string such as `30m`.
- **Example and error behavior:** Example: `disabled`. Invalid override strings return a `400` validation error.

- **Option label and key:** **Delivery rate** (`delivery_rate`).
- **What it does:** Limits how fast the broker dispatches stored retained messages to newly subscribed clients.
- **Default and allowed values:** Default is `1000/s`. Rate string in `<count>/<unit>` format such as `1000/s`.
- **Example and error behavior:** Example: `1000/s`. Malformed rate strings return a `400` validation error.

- **Option label and key:** **Max publish rate** (`max_publish_rate`).
- **What it does:** Caps how many retained messages per second clients can store in the retainer.
- **Default and allowed values:** Default is `1000/s`. Rate string in `<count>/<unit>` format such as `500/s`.
- **Example and error behavior:** Example: `1000/s`. Malformed rate strings return a `400` validation error.

- **Option label and key:** **Stop publish clear message** (`stop_publish_clear_msg`).
- **What it does:** Stops treating an empty-payload retained publish as a command to clear the topic's retained message.
- **Default and allowed values:** Default is `false`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `false`. Invalid non-boolean values return a `400` validation error.

- **Option label and key:** **Backend** (`backend`).
- **What it does:** Configures the retainer storage engine, storage medium (`ram` or `disc`), and maximum retained message count.
- **Default and allowed values:** Default is `{"type":"built_in_database","storage_type":"ram","max_retained_messages":0}`. JSON object.
- **Example and error behavior:** Example: `{"type":"built_in_database","storage_type":"ram","max_retained_messages":10000}`. Invalid backend fields return a `400` error.

- **Option label and key:** **Flow control** (`flow_control`).
- **What it does:** Controls batch read size, batch delivery size, and batch limiter rate when sending retained messages.
- **Default and allowed values:** Default is `{"batch_read_number":0,"batch_deliver_number":0,"batch_deliver_limiter":"1000/s"}`. JSON object.
- **Example and error behavior:** Example: `{"batch_read_number":100,"batch_deliver_number":100,"batch_deliver_limiter":"1000/s"}`. Invalid values return a `400` error.

- **Option label and key:** **Enable delayed publish** (`enable`).
- **What it does:** Enables or disables delayed message scheduling on the **Delayed publish** tab.
- **Default and allowed values:** Default is `true`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Invalid non-boolean values return a `400` validation error.

- **Option label and key:** **Max delayed messages** (`max_delayed_messages`).
- **What it does:** Sets the maximum number of delayed messages the broker holds in the schedule queue at once.
- **Default and allowed values:** Default is `10000`. Non-negative integer (`>= 0`).
- **Example and error behavior:** Example: `10000`. Negative integers are rejected by the form (`minimum: 0`) and API (`400`).
