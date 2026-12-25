---
title: "Auto-subscribe and topic rewrite"
description: "Configure automatic subscriptions and topic rewrite rules."
---

# Auto-subscribe and topic rewrite

Use this guide to automatically subscribe connecting clients to topics and rewrite publish or subscribe topics with regular expressions.

Auto-subscribe attaches predefined topic subscriptions to every client as soon as it connects, without waiting for a `SUBSCRIBE` packet.

Topic rewrite translates an incoming or outgoing topic name into a new destination topic using a regular expression pattern.

```mermaid
flowchart LR
    A["Client CONNECT"] --> B["Auto-subscribe rules"]
    B --> C["Attach QoS, rh, rap, nl filters"]
    D["PUBLISH or SUBSCRIBE"] --> E["Topic rewrite regex"]
    E --> F["Destination topic"]
```

## Steps

1. In the left navigation sidebar, click **Broker**, then click **Auto-subscribe**.
2. Type `devices/${clientid}/cmd` in **Topic filter** inside the **Add auto-subscribe rule** form.
3. Choose **QoS**, **Retain handling (rh)**, **Retain as published (rap)**, and **No local (nl)** values.
4. Click **Add auto-subscribe rule** to save the rule and add it to the list below.
5. Click **Remove** next to an existing auto-subscribe rule to delete it immediately.
6. In the left navigation sidebar, click **Broker**, then click **Topic rewrite** (or click the **Topic rewrite** tab).
7. Select an **Action** (`publish`, `subscribe`, or `all`) inside the **Add rewrite rule** form.
8. Type `sensors/#` in **Source topic filter**, `^sensors/(.+)$` in **Regex pattern (re)**, and `telemetry/$1` in **Destination topic**.
9. Click **Add rewrite rule** to save the rewrite rule, or click **Remove** next to any rule to delete it.

![Auto-subscribe page highlighting Broker Auto-subscribe in the left navigation sidebar](../assets/screenshots/s06b/auto-subscribe-and-topic-rewrite-step-01.png)

_Step 1: Open Auto-subscribe from the Broker section in the left navigation sidebar._

![Auto-subscribe rule saved and displayed in the active rules list](../assets/screenshots/s06b/auto-subscribe-and-topic-rewrite-step-02.png)

_Step 2: Save an auto-subscribe rule and verify it appears in the rule list._

![Topic rewrite form filled with source topic, regex pattern, and destination topic](../assets/screenshots/s06b/auto-subscribe-and-topic-rewrite-step-03.png)

_Step 3: Fill the Topic rewrite rule form before saving._

## Check the result

After clicking **Add auto-subscribe rule**, a green status box displays `Saved auto-subscribe rules.` and the new rule appears below.

After clicking **Add rewrite rule**, a green status box displays `Saved topic rewrite rules.` and the formatted `[action] source / re -> dest` entry appears.

![Saved topic rewrite rule with green confirmation banner](../assets/screenshots/s06b/auto-subscribe-and-topic-rewrite-step-04.png)

_Step 4: Confirm the saved topic rewrite rule and status banner._

## Every option on this screen

### Main settings

- **Option label and key:** **Topic filter** (`topic`).
- **What it does:** Sets the MQTT topic filter subscribed automatically on connect; supports `${clientid}` and `${username}` placeholders.
- **Default and allowed values:** Default is empty. Required non-empty valid MQTT topic filter string.
- **Example and error behavior:** Example: `devices/${clientid}/cmd`. Clicking **Add auto-subscribe rule** with an empty topic does nothing.

- **Option label and key:** **QoS** (`qos`).
- **What it does:** Sets the MQTT Quality of Service delivery guarantee (`0` at most once, `1` at least once, `2` exactly once).
- **Default and allowed values:** Default is `0`. Allowed values are `0`, `1`, or `2`.
- **Example and error behavior:** Example: `1`. Values outside `0`, `1`, or `2` are rejected with a `400` error.

- **Option label and key:** **Retain handling (rh)** (`rh`).
- **What it does:** Controls whether retained messages are sent on subscribe (`0` always, `1` only if new, `2` never).
- **Default and allowed values:** Default is `0`. Allowed values are `0`, `1`, or `2`.
- **Example and error behavior:** Example: `0`. Values outside `0`, `1`, or `2` return a `400` validation error.

- **Option label and key:** **Retain as published (rap)** (`rap`).
- **What it does:** Keeps the original retain flag on messages forwarded to the auto-subscribed client when set to `1`.
- **Default and allowed values:** Default is `0`. Allowed values are `0` or `1`.
- **Example and error behavior:** Example: `0`. Values other than `0` or `1` return a `400` validation error.

- **Option label and key:** **No local (nl)** (`nl`).
- **What it does:** Prevents the broker from forwarding a client's own published messages back to itself when set to `1`.
- **Default and allowed values:** Default is `0`. Allowed values are `0` or `1`.
- **Example and error behavior:** Example: `1`. Values other than `0` or `1` return a `400` validation error.

- **Option label and key:** **Action** (`action`).
- **What it does:** Chooses whether the rewrite rule applies to `publish` packets, `subscribe` packets, or `all` packets.
- **Default and allowed values:** Default is `all`. Allowed values are `publish`, `subscribe`, or `all`.
- **Example and error behavior:** Example: `all`. Any other string is rejected with a `400` validation error.

- **Option label and key:** **Source topic filter** (`source_topic`).
- **What it does:** Specifies the MQTT topic filter that incoming publish or subscribe topics must match before applying the regex.
- **Default and allowed values:** Default is empty. Required non-empty MQTT topic filter string.
- **Example and error behavior:** Example: `sensors/#`. Empty values prevent adding the rewrite rule.

- **Option label and key:** **Regex pattern (re)** (`re`).
- **What it does:** Extracts capture groups from the original topic string so the destination template can reference them.
- **Default and allowed values:** Default is empty. Required valid regular expression string.
- **Example and error behavior:** Example: `^sensors/(.+)$`. An invalid regex shows an `Invalid regex:` alert and disables **Add rewrite rule**.

- **Option label and key:** **Destination topic** (`dest_topic`).
- **What it does:** Defines the rewritten topic template using `$1`, `$2`, or literal segments from the regex capture groups.
- **Default and allowed values:** Default is empty. Required non-empty MQTT topic template string.
- **Example and error behavior:** Example: `telemetry/$1`. Empty destination strings prevent adding the rewrite rule.

### Advanced parameters

None on this screen.
