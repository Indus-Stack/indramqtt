---
title: "Alarms, banned, and slow subscriptions"
description: "Inspect active alarms, banned clients, and slow subscriptions."
---

# Alarms, banned, and slow subscriptions

Use this guide to inspect broker alarms, ban misbehaving clients, and monitor slow MQTT subscriptions.

An alarm alerts operators when a broker resource or subsystem crosses a health threshold.

A slow subscription records high latency between message publish and client delivery, measured in milliseconds (`timespan`).

```mermaid
flowchart LR
    A["Broker Health"] --> B["Alarms"]
    A --> C["Banned clients"]
    A --> D["Slow subscriptions"]
    B --> E["Filter status or deactivate"]
    C --> F["Ban by clientid, username, IP, or CIDR"]
    D --> G["Track publish-to-delivery latency"]
```

## Steps

1. In the left navigation sidebar, click **Broker**, then click **Alarms**.
2. Choose **All alarms**, **Active only**, or **Historical only** in **Alarm status**.
3. Click **Refresh** to reload alarms, **Force deactivate all** to clear active alarms, or **Clear deactivated** to purge history.
4. In the left navigation sidebar, click **Broker**, then click **Banned**.
5. Select `clientid`, `username`, `peerhost`, or `peerhost_net` in **Ban as** under **Create ban**.
6. Type the client ID, username, IP address, or CIDR range in **Target (who)**.
7. Click **Advanced parameters** under **Create ban** to enter an optional **Reason**, **Tenant**, or **Banned until (RFC3339)**.
8. Click **Ban client** to block matching connections immediately.
9. Click **Remove** on a row to unban one entry, or click **Clear all bans** to remove all bans.

> **Note:** The broker saves bans to disk in the data directory and reloads active bans automatically when the broker restarts. Expired bans are removed on reload.
10. In the left navigation sidebar, click **Broker**, then click **Slow subscriptions**.
11. Review slow delivery records in the table, or click **Clear records** to reset the list.
12. Adjust fields under **Slow subscription settings**, then click **Save settings**.

![Alarms page highlighting Broker Alarms in the left navigation sidebar](../assets/screenshots/s06d/alarms-banned-and-slow-subscriptions-step-01.png)

_Step 1: Open Alarms from the Broker section in the left navigation sidebar._

![Banned clients page with Target filled in the Create ban form](../assets/screenshots/s06d/alarms-banned-and-slow-subscriptions-step-02.png)

_Step 2: Open Banned clients and enter a target identifier to block._

![Create ban form with Advanced parameters expanded and Reason filled](../assets/screenshots/s06d/alarms-banned-and-slow-subscriptions-step-03.png)

_Step 3: Expand Advanced parameters to attach a ban reason, tenant, or expiry timestamp._

## Check the result

After clicking **Ban client**, a green banner displays `Banned <as> "<who>".` and the new ban appears in the table.

After clicking **Save settings** on **Slow subscriptions**, a green banner displays `Saved slow subscription settings.`.

![Slow subscriptions page showing Saved slow subscription settings confirmation banner](../assets/screenshots/s06d/alarms-banned-and-slow-subscriptions-step-04.png)

_Step 4: Confirm slow subscription settings are saved._

## Every option on this screen

### Main settings

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects which page of banned clients or slow subscription records to load.
- **Default and allowed values:** Default is `1`. Integer `>= 1`.
- **Example and error behavior:** Example: `1`. Values below `1` are clamped to `1` before querying.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of banned clients or slow subscription records returned per page.
- **Default and allowed values:** Default is `100`. Integer between `1` and `1000`.
- **Example and error behavior:** Example: `100`. Values outside `1..1000` are clamped by the console.

- **Option label and key:** **Client ID** (`clientid`).
- **What it does:** Filters the banned clients list for an exact MQTT client identifier match.
- **Default and allowed values:** Default is empty. Optional string.
- **Example and error behavior:** Example: `device-01`. Empty values skip the client ID filter.

- **Option label and key:** **Username** (`username`).
- **What it does:** Filters the banned clients list for an exact MQTT username match.
- **Default and allowed values:** Default is empty. Optional string.
- **Example and error behavior:** Example: `sensor_user`. Empty values skip the username filter.

- **Option label and key:** **Peer host** (`peerhost`).
- **What it does:** Filters the banned clients list for an exact client IP address match.
- **Default and allowed values:** Default is empty. Optional IPv4 or IPv6 address string.
- **Example and error behavior:** Example: `192.0.2.10`. Invalid IP filters return an empty list or `400` error.

- **Option label and key:** **Like client ID** (`like_clientid`).
- **What it does:** Filters banned clients using a substring match against the client ID.
- **Default and allowed values:** Default is empty (inside **More ban filters**). Optional string.
- **Example and error behavior:** Example: `device-`. Empty values skip the substring filter.

- **Option label and key:** **Like username** (`like_username`).
- **What it does:** Filters banned clients using a substring match against the username.
- **Default and allowed values:** Default is empty (inside **More ban filters**). Optional string.
- **Example and error behavior:** Example: `sensor_`. Empty values skip the substring filter.

- **Option label and key:** **Like peer host** (`like_peerhost`).
- **What it does:** Filters banned clients using a substring match against the IP address.
- **Default and allowed values:** Default is empty (inside **More ban filters**). Optional string.
- **Example and error behavior:** Example: `192.0.2.`. Empty values skip the substring filter.

- **Option label and key:** **Like peer host CIDR** (`like_peerhost_net`).
- **What it does:** Filters banned clients whose IP address falls inside a CIDR subnet mask.
- **Default and allowed values:** Default is empty (inside **More ban filters**). Optional CIDR string.
- **Example and error behavior:** Example: `192.0.2.0/24`. Malformed CIDR notation returns a `400` error.

- **Option label and key:** **Tenant** (`tenant`).
- **What it does:** Scopes the banned clients filter or new ban entry to one tenant namespace.
- **Default and allowed values:** Defaults to the active deployment namespace when set. Optional namespace string.
- **Example and error behavior:** Example: `tenant-a`. Unauthorized tenant names return a `403` error.

- **Option label and key:** **Ban as** (`as`).
- **What it does:** Chooses which client attribute the ban rule matches against incoming connections.
- **Default and allowed values:** Default is `clientid`. Allowed values are `clientid`, `username`, `peerhost`, or `peerhost_net`.
- **Example and error behavior:** Example: `peerhost_net` (CIDR subnet ban). Any other value returns a `400` error.

- **Option label and key:** **Target (who)** (`who`).
- **What it does:** Specifies the exact client ID, username, IP address, or CIDR subnet to ban.
- **Default and allowed values:** Default is empty. Required non-empty string matching the selected **Ban as** type.
- **Example and error behavior:** Example: `doc-banned-client`. Clicking **Ban client** while empty shows `Enter a target value for 'who'.`.

- **Option label and key:** **Enable slow subscriptions** (`enable`).
- **What it does:** Turns slow subscription latency tracking on or off across the broker.
- **Default and allowed values:** Default is `true`. Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Non-boolean values return a `400` validation error.

- **Option label and key:** **Expire interval** (`expire_interval`).
- **What it does:** Sets how long slow subscription records remain stored before automatic expiration.
- **Default and allowed values:** Default is `300s`. Duration string such as `300s` or `10m`.
- **Example and error behavior:** Example: `300s`. Invalid duration strings return a `400` validation error.

- **Option label and key:** **Stats type** (`stats_type`).
- **What it does:** Selects which latency segment is measured (`whole` end-to-end, `internal` broker, or `response` socket).
- **Default and allowed values:** Default is `whole`. Allowed values are `whole`, `internal`, or `response`.
- **Example and error behavior:** Example: `whole`. Unsupported values return a `400` validation error.

- **Option label and key:** **Threshold** (`threshold`).
- **What it does:** Sets the minimum delivery latency required before a subscription appears in the slow table.
- **Default and allowed values:** Default is `500ms`. Duration string such as `500ms` or `1s`.
- **Example and error behavior:** Example: `500ms`. Invalid duration strings return a `400` validation error.

- **Option label and key:** **Top K count** (`top_k_num`).
- **What it does:** Limits how many slowest subscription entries the broker retains in memory.
- **Default and allowed values:** Default is `10`. Integer `>= 1`.
- **Example and error behavior:** Example: `10`. Values below `1` fail validation with a `400` error.

### Advanced parameters

- **Option label and key:** **Banned at (RFC3339)** (`at`).
- **What it does:** Records the RFC3339 start timestamp when the ban takes effect.
- **Default and allowed values:** Default is empty (broker uses current time). Optional RFC3339 timestamp string.
- **Example and error behavior:** Example: `2026-12-21T00:00:00Z`. Invalid timestamps return a `400` validation error.

- **Option label and key:** **Banned by** (`by`).
- **What it does:** Records the operator or system name that created the ban entry.
- **Default and allowed values:** Default is empty. Optional string.
- **Example and error behavior:** Example: `ops-admin`. Non-string values return a `400` validation error.

- **Option label and key:** **Reason** (`reason`).
- **What it does:** Documents why the client or subnet was banned for future operator audits.
- **Default and allowed values:** Default is empty. Optional string.
- **Example and error behavior:** Example: `Excessive reconnect rate`. Non-string values return a `400` validation error.

- **Option label and key:** **Tenant** (`tenant`).
- **What it does:** Restricts the ban rule to a specific tenant namespace instead of the global broker.
- **Default and allowed values:** Default is empty. Optional namespace string.
- **Example and error behavior:** Example: `tenant-a`. Unauthorized tenant names return a `403` error.

- **Option label and key:** **Banned until (RFC3339)** (`until`).
- **What it does:** Sets the RFC3339 expiration timestamp when the ban automatically lifts.
- **Default and allowed values:** Default is empty (permanent until removed). Optional RFC3339 timestamp string.
- **Example and error behavior:** Example: `2026-12-22T00:00:00Z`. Invalid timestamps return a `400` validation error.
