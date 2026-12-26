---
title: "MQTT WebSocket client"
description: "Publish and subscribe directly from the browser WebSocket client."
---

# MQTT WebSocket client

:::note[BYOC only]
The browser MQTT WebSocket client is available on dedicated BYOC deployments only. It is not available on the shared Free tier.
:::

Use this guide to connect to a dedicated BYOC broker over WebSocket, subscribe to a topic, and publish test messages.

An **MQTT client** opens a live messaging session from your browser using a single-use ticket and the `mqtt` WebSocket subprotocol.

**Quality of Service (QoS)** sets the delivery guarantee for a message, where `0` delivers at most once and `1` delivers at least once.

**Retained messages** stay stored on the broker for future subscribers, but online browser WebSocket connections publish non-retained frames only.

![Browser MQTT WebSocket flow from single-use ticket minting to topic pub/sub](../assets/svg/mqtt-websocket-pubsub.svg)

_Overview: The console mints a single-use ticket, opens a WebSocket using the mqtt subprotocol, and exchanges QoS 0 or QoS 1 frames._

## Steps

1. In the left navigation sidebar, click **Platform**, then click **MQTT client**.
2. Enter `s08b-ws-doc` in **Client ID**.
3. Enter your broker username in **Username**.
4. Enter your broker password in **Password**.
5. Keep `3.1.1` selected in **Protocol version**.
6. Keep `60` in **Keepalive (seconds)**.
7. Keep **Clean start** checked.
8. Click **Connect** to open the WebSocket session.
9. Enter `e2e/smoke` in **Topic filter**.
10. Select `1` in **Subscribe QoS**.
11. Click **Subscribe** to register the topic filter.
12. Enter `e2e/smoke` in **Topic**.
13. Select `1` in **Publish QoS**.
14. Keep `JSON` selected in **Payload format**.
15. Enter `{"status":"ok","source":"console"}` in **Payload**.
16. Click **Publish** to send the non-retained message.

![MQTT client page showing Platform MQTT client in the left navigation sidebar](../assets/screenshots/s08b/mqtt-websocket-client-step-01.png)

_Step 1: Open MQTT client from the Platform section in the left navigation sidebar._

![Connected MQTT client with an active e2e/smoke QoS 1 subscription](../assets/screenshots/s08b/mqtt-websocket-client-step-02.png)

_Step 2: Connect over WebSocket and subscribe to e2e/smoke at QoS 1._

## Check the result

After clicking **Publish**, **Message stream** logs an outgoing `SEND` frame and a matching incoming `RECV` frame for `e2e/smoke` at `QoS 1`.

Each frame row displays the UTC timestamp, direction badge, topic name, QoS level, and formatted payload body.

Browser `/ws/mqtt` works only on dedicated BYOC deployments because shared Mode A deployments enforce strict tenant isolation.

On Mode A deployments, **Connect** stays disabled and an alert states: `Browser /ws/mqtt requires a dedicated BYOC deployment. Shared Mode A deployments disable direct WebSocket MQTT connections.`

Online `/ws/mqtt` supports MQTT `3.1.1` and `5.0` at `QoS 0` and `QoS 1` with non-retained messages only.

If a broker access control rule denies a connection, an alert reports `Broker refused connection (CONNACK 0x87): client is not authorized.`

If an access control rule denies a subscription, an alert reports `Subscription denied (SUBACK 0x80): check broker ACL rules for topic "<filter>".` or `0x87`.

![Message stream showing both SEND and RECV frames for e2e/smoke at QoS 1](../assets/screenshots/s08b/mqtt-websocket-client-step-03.png)

_Step 3: Confirm the RECV frame for e2e/smoke at QoS 1 appears in Message stream._

## Every option on this screen

### Main settings

- **Option label and key:** **Client ID** (`client_id`).
- **What it does:** Sets the unique MQTT client identifier sent inside the CONNECT packet to the broker.
- **Default and allowed values:** Pre-filled with `indra-console-client`; non-empty string locked while connecting or connected.
- **Example and error behavior:** Example: `s08b-ws-doc`. Blank input falls back to `indra-console-client`; duplicate IDs replace the older session.

- **Option label and key:** **Username** (`username`).
- **What it does:** Supplies the optional MQTT authentication username checked by the broker during connection setup.
- **Default and allowed values:** Blank by default; optional text string locked while connecting or connected.
- **Example and error behavior:** Example: `smoke_user`. Wrong credentials return `Broker rejected credentials (CONNACK 0x04): bad username or password.` or `0x86`.

- **Option label and key:** **Password** (`password`).
- **What it does:** Supplies the masked MQTT authentication password paired with **Username** in the CONNECT packet.
- **Default and allowed values:** Blank by default; optional masked password string locked while connecting or connected.
- **Example and error behavior:** Example: `SmokePass2026!`. Wrong credentials return `Broker rejected credentials (CONNACK 0x04): bad username or password.` or `0x86`.

- **Option label and key:** **Protocol version** (`protocol_version`).
- **What it does:** Chooses the MQTT wire protocol level negotiated with the broker over the WebSocket subprotocol.
- **Default and allowed values:** Dropdown with `3.1.1` (default) and `5.0`; locked while connecting or connected.
- **Example and error behavior:** Example: `3.1.1`. Unsupported broker protocol handshakes fail with a connection error banner.

- **Option label and key:** **Keepalive (seconds)** (`keepalive_secs`).
- **What it does:** Sets the maximum idle interval in seconds between control packets before the client sends PINGREQ.
- **Default and allowed values:** Whole integer defaulting to `60`; allowed range is `1` to `65535` seconds.
- **Example and error behavior:** Example: `60`. Invalid numbers show `Keepalive must be a whole number from 1 to 65535 seconds.`

- **Option label and key:** **Clean start** (`clean_start`).
- **What it does:** Requests a fresh broker session on connect, discarding prior queued subscriptions and unacknowledged state.
- **Default and allowed values:** Checkbox; checked (`true`) by default, and locked while connecting or connected.
- **Example and error behavior:** Example: checked (`true`). Unchecked (`false`) resumes an existing session when supported by the broker.

- **Option label and key:** **Connect** (`connect`).
- **What it does:** Mints a single-use WebSocket ticket and opens the MQTT session; changes to **Disconnect** when connected.
- **Default and allowed values:** Primary button; disabled on Mode A deployments or while a connection attempt is in flight.
- **Example and error behavior:** Example: click **Connect**. Missing BYOC mode returns HTTP `403` and displays the Mode A alert.

- **Option label and key:** **Topic filter** (`topic_filter`).
- **What it does:** Specifies the MQTT topic pattern to subscribe to, supporting single-level (`+`) and multi-level (`#`) wildcards.
- **Default and allowed values:** Pre-filled with `sensors/#`; non-empty UTF-8 topic filter up to `32` active filters.
- **Example and error behavior:** Example: `e2e/smoke`. Submitting an empty filter shows `Enter a topic filter before subscribing.`

- **Option label and key:** **Subscribe QoS** (`subscribe_qos`).
- **What it does:** Sets the maximum Quality of Service level requested for messages matching **Topic filter**.
- **Default and allowed values:** Dropdown with `0` (default) and `1` (online WebSocket scope excludes QoS `2`).
- **Example and error behavior:** Example: `1`. Broker ACL denial returns `Subscription denied (SUBACK 0x80): check broker ACL rules for topic "<filter>".`

- **Option label and key:** **Subscribe** (`subscribe`).
- **What it does:** Sends a SUBSCRIBE packet for **Topic filter** and lists granted filters with an **Unsubscribe** button.
- **Default and allowed values:** Primary button; enabled only when the status pill reads **Connected**.
- **Example and error behavior:** Example: click **Subscribe**. Exceeding `32` filters shows `Subscription limit reached (32 active filters). Remove a filter first.`

- **Option label and key:** **Topic** (`publish_topic`).
- **What it does:** Sets the exact destination MQTT topic name for the outgoing message without wildcards.
- **Default and allowed values:** Pre-filled with `sensors/room-1/temperature`; required non-empty MQTT topic string.
- **Example and error behavior:** Example: `e2e/smoke`. Publishing with a blank topic displays `Enter a publish topic.`

- **Option label and key:** **Publish QoS** (`publish_qos`).
- **What it does:** Sets the Quality of Service level for the outgoing PUBLISH packet as non-retained.
- **Default and allowed values:** Dropdown with `0` (default) and `1`; retained publishing is disabled on `/ws/mqtt`.
- **Example and error behavior:** Example: `1`. Unauthorized publish topics are rejected by broker ACL enforcement.

- **Option label and key:** **Payload format** (`payload_format`).
- **What it does:** Switches the editor mode and enables client-side JSON syntax validation before publishing.
- **Default and allowed values:** Dropdown with `JSON` (default) and `Plain text`.
- **Example and error behavior:** Example: `JSON`. Selecting `JSON` blocks malformed bodies before sending a PUBLISH packet.

- **Option label and key:** **Payload** (`payload`).
- **What it does:** Holds the message body sent to **Topic** when you click **Publish**.
- **Default and allowed values:** Multi-line code editor pre-filled with `{"celsius": 22.4}`.
- **Example and error behavior:** Example: `{"status":"ok","source":"console"}`. Malformed JSON shows `Invalid JSON payload: <message>`.

- **Option label and key:** **Publish** (`publish`).
- **What it does:** Validates the topic and payload, sends a non-retained PUBLISH packet, and appends a `SEND` frame.
- **Default and allowed values:** Primary button; enabled only when the status pill reads **Connected**.
- **Example and error behavior:** Example: click **Publish**. Clicking while disconnected shows `Connect to the broker before publishing.`

- **Option label and key:** **Search filter** (`search_filter`).
- **What it does:** Filters visible rows in **Message stream** by case-insensitive substring match against topic or payload text.
- **Default and allowed values:** Blank text input; placeholder reads `Filter topic or payload`.
- **Example and error behavior:** Example: `e2e/smoke`. Non-matching text shows `No MQTT frames recorded yet.`

- **Option label and key:** **Clear log** (`clear_log`).
- **What it does:** Removes all recorded `SEND` and `RECV` frames from the in-browser **Message stream** buffer (`500` max).
- **Default and allowed values:** Secondary button; clears only the local UI list without disconnecting.
- **Example and error behavior:** Example: click **Clear log**. Resets the counter to `(0/500)` immediately with no error.

### Advanced parameters

None on this screen.
