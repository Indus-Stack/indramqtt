---
title: "Subscriptions, topics, and tenants"
description: "Inspect topic metrics, active subscriptions, and tenant namespaces."
---

# Subscriptions, topics, and tenants

Use this guide to inspect MQTT subscriptions, publish messages to topics, track topic metrics, and manage tenant namespaces and certificates.

A topic is a slash-separated address string such as `sensors/room1/temp` that routes MQTT messages from publishers to subscribers.

A subscription links an MQTT client to a topic filter so the broker delivers matching messages.

A tenant namespace isolates clients, topic metrics, rate limits, and TLS certificates inside a shared broker cluster.

![Tenant namespace and certificate isolation diagram showing reserved name checks, per-namespace limits, and certificate scopes](../assets/svg/tenant-namespace-isolation.svg)

## Steps

1. In the left navigation sidebar, click **Broker**, then click **Subscriptions**.
2. Expand **Advanced filters** to filter subscriptions by **Page**, **Limit**, **QoS**, or **Tenant**.
3. Click the **Topics & publish** tab to list active topics and click any topic row to inspect its details.
4. Enter a filter in **Metric topic** and click **Add metric** to track message counts for that topic.
5. Click **Publish message** to open the **Publish message** drawer.
6. Type `sensors/room1/temp` in **Topic**, enter a **Payload**, choose **QoS**, and click **Send publish**.
7. In the left navigation sidebar, click **Broker**, then click **Tenants**.
8. Type `tenant-a` in **New namespace** and click **Create namespace**.
9. Click **tenant-a** in the namespace list and expand **Advanced parameters**.
10. Enter values for **Max sessions**, **Message rate limit**, and **Bytes rate limit**, then click **Save namespace config**.
11. Click the **Certificates** tab, select **Certificate scope**, type `edge-tls` in **Certificate name**, and expand **Advanced parameters**.
12. Fill **Description**, **CA certificate**, **Certificate**, and **Private key**, then click **Save certificate**.

![Subscriptions page highlighting Broker Subscriptions in the left navigation sidebar](../assets/screenshots/s06a/subscriptions-topics-and-tenants-step-01.png)

_Step 1: Open Subscriptions from the Broker section in the left navigation sidebar._

![Publish message drawer on Topics showing HTTP 202 accepted feedback](../assets/screenshots/s06a/subscriptions-topics-and-tenants-step-02.png)

_Step 2: Publish a message from Topics and confirm the 202 accepted notice when no subscribers match._

![Tenants page showing created tenant-a namespace and expanded Advanced parameters](../assets/screenshots/s06a/subscriptions-topics-and-tenants-step-03.png)

_Step 3: Create a tenant namespace and configure its session and rate limits._

## Check the result

When you publish to a topic with zero matching subscribers, a green status box displays `Accepted (202): no_matching_subscribers`.

After creating a valid namespace, `tenant-a` appears in the **Tenants** list with **Kick clients** and **Delete** buttons.

After saving a certificate bundle, `edge-tls` appears under the matching **Namespace certificates** or **Global certificates** list.

![Certificates tab inside Tenants showing saved edge-tls certificate and expanded Advanced parameters](../assets/screenshots/s06a/subscriptions-topics-and-tenants-step-04.png)

_Step 4: Verify the saved certificate bundle under the Certificates tab._

## Every option on this screen

### Main settings

- **Option label and key:** **Topic** (`topic`).
- **What it does:** Sets the destination MQTT topic name for publishing a message or inspecting topic details.
- **Default and allowed values:** Default is empty. Required non-empty MQTT topic string without wildcards when publishing.
- **Example and error behavior:** Example: `sensors/room1/temp`. Publishing without a topic returns a `400` validation error.

- **Option label and key:** **Payload** (`payload`).
- **What it does:** Sets the message body sent to subscribers on the target topic.
- **Default and allowed values:** Default is empty. Accepts plain text or base64-encoded bytes matching **Encoding**.
- **Example and error behavior:** Example: `{"temp":22.5}`. Invalid base64 text when `base64` is selected returns a `400` error.

- **Option label and key:** **Encoding** (`payload_encoding`).
- **What it does:** Tells the broker whether the **Payload** text is plain UTF-8 or base64-encoded binary data.
- **Default and allowed values:** Default is `plain`. Allowed values are `plain` and `base64`.
- **Example and error behavior:** Example: `plain`. Only listed enum values can be selected.

- **Option label and key:** **QoS** (`qos`).
- **What it does:** Sets delivery guarantee for subscriptions or published messages (`0` at most once, `1` at least once, `2` exactly once).
- **Default and allowed values:** Default is `0`. Allowed values are `0`, `1`, and `2`.
- **Example and error behavior:** Example: `1`. Only listed integer values can be selected.

- **Option label and key:** **Retain** (`retain`).
- **What it does:** Stores the published message on the broker so future subscribers receive it immediately upon subscribing.
- **Default and allowed values:** Default is `false`. Allowed values are `true` or `false`.
- **Example and error behavior:** Example: `true`. Toggle checkbox controls this boolean flag.

- **Option label and key:** **Bulk publish** (`bulk`).
- **What it does:** Sends the publish request to the bulk publish endpoint instead of the single-message endpoint.
- **Default and allowed values:** Default is `false`. Allowed values are `true` or `false`.
- **Example and error behavior:** Example: `false`. Invalid bulk items return a `400` response.

- **Option label and key:** **Metric topic** (`metricTopic`).
- **What it does:** Specifies a topic filter to register for per-topic message rate and drop counters.
- **Default and allowed values:** Default is empty. Accepts any valid MQTT topic filter.
- **Example and error behavior:** Example: `sensor/+/temp`. Empty or invalid topic filters are rejected by the broker.

- **Option label and key:** **Metric or certificate name** (`name`).
- **What it does:** Identifies a topic metric entry or a TLS certificate bundle for inspect, save, reset, or delete actions.
- **Default and allowed values:** Default is empty. Accepts a non-empty identifier string.
- **Example and error behavior:** Example: `edge-tls`. Saving with an empty certificate name is ignored.

- **Option label and key:** **Metric namespace** (`ns`).
- **What it does:** Scopes topic metric inspect, reset, and delete calls, or names the namespace in `/mt/ns/{ns}` endpoints.
- **Default and allowed values:** Default is your active namespace. Rejects reserved names `global`, `undefined`, `null`, `none`, and `default` on create.
- **Example and error behavior:** Example: `tenant-a`. Reserved names show `Invalid namespace "...": reserved names global, undefined, null, none, and default are rejected.`

- **Option label and key:** **List mode** (`listKind`).
- **What it does:** Chooses whether **Tenants** lists all namespaces or managed namespaces, with or without full details.
- **Default and allowed values:** Default is `ns_list`. Allowed values are `ns_list`, `ns_list_details`, `managed_ns_list`, and `managed_ns_list_details`.
- **Example and error behavior:** Example: `ns_list`. Mode A tenant tokens receive a `403` notice and show only their active namespace.

- **Option label and key:** **First cursor** (`first_ns`).
- **What it does:** Requests the page of namespaces starting before this cursor name in `/mt/*` list queries.
- **Default and allowed values:** Default is unset. Accepts a valid namespace string cursor.
- **Example and error behavior:** Example: `acme-prod`. Unknown cursors return an empty list.

- **Option label and key:** **Last cursor** (`last_ns`).
- **What it does:** Requests the next page of namespaces after this cursor name in `/mt/*` list queries.
- **Default and allowed values:** Default is unset. Accepts a valid namespace string cursor.
- **Example and error behavior:** Example: `tenant-a`. Unknown cursors return an empty list.

- **Option label and key:** **Bulk delete list** (`ns_list`).
- **What it does:** Lists non-default namespaces targeted by the **Bulk delete** button.
- **Default and allowed values:** Default is all currently listed namespaces except `default`. Mode A deployments restrict this action with `403`.
- **Example and error behavior:** Example: `["tenant-a"]`. Restricted callers see `Bulk tenant operation restricted by Mode A scope.`

- **Option label and key:** **Certificate scope** (`certScope`).
- **What it does:** Chooses whether a certificate bundle belongs to your active namespace (`ns`) or the whole cluster (`global`).
- **Default and allowed values:** Default is `ns` in Mode A and `global` in BYOC. Allowed values are `ns` and `global`.
- **Example and error behavior:** Example: `ns`. Selecting `global` in Mode A shows `Tenant scope forbids modifying global certificates.`

- **Option label and key:** **Active certificate namespace** (`namespace`).
- **What it does:** Identifies the target namespace path segment when listing, inspecting, saving, or deleting namespace-scoped certificates.
- **Default and allowed values:** Default is your active deployment namespace (`default` when unset). Must be a non-empty namespace name.
- **Example and error behavior:** Example: `acme-prod`. Cross-tenant access returns `403` and displays a tenant-scope notice.

### Advanced parameters

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects the page number for paginated subscription and topic tables.
- **Default and allowed values:** Default is `1`. Allowed integers are `>= 1`.
- **Example and error behavior:** Example: `1`. Values below `1` fail schema validation.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of subscriptions, topics, or namespaces returned per page.
- **Default and allowed values:** Default is `25` (`50` on namespace lists). Allowed integers are `>= 1`.
- **Example and error behavior:** Example: `25`. Non-integer values fail schema validation.

- **Option label and key:** **Tenant** (`tenant`).
- **What it does:** Filters the **Subscriptions** table to a single tenant namespace.
- **Default and allowed values:** Default is empty. Accepts an existing namespace name.
- **Example and error behavior:** Example: `acme-prod`. Mode A deployments restrict this filter to your active namespace.

- **Option label and key:** **Max sessions** (`max_sessions`).
- **What it does:** Caps the total concurrent MQTT client sessions allowed inside the selected namespace.
- **Default and allowed values:** Default is unset (`100` on new namespaces). Allowed integers are `>= 0`.
- **Example and error behavior:** Example: `500`. Negative numbers fail schema validation.

- **Option label and key:** **Message rate limit** (`limiter_msg_rate`).
- **What it does:** Limits how many messages per second clients in this namespace can publish.
- **Default and allowed values:** Default is unset. Accepts any number `>= 0`.
- **Example and error behavior:** Example: `2000`. Negative values fail schema validation.

- **Option label and key:** **Bytes rate limit** (`limiter_bytes_rate`).
- **What it does:** Limits how many payload bytes per second clients in this namespace can transmit.
- **Default and allowed values:** Default is unset. Accepts any number `>= 0`.
- **Example and error behavior:** Example: `524288`. Negative values fail schema validation.

- **Option label and key:** **Description** (`description`).
- **What it does:** Stores a human-readable note explaining what the TLS certificate bundle is used for.
- **Default and allowed values:** Default is empty. Accepts any text string.
- **Example and error behavior:** Example: `Edge gateway mTLS bundle`. No client-side length restriction applies.

- **Option label and key:** **CA certificate** (`cacert`).
- **What it does:** Stores the PEM-encoded Certificate Authority chain used to verify peer certificates.
- **Default and allowed values:** Default is empty. Accepts a PEM certificate block.
- **Example and error behavior:** Example: `-----BEGIN CERTIFICATE-----...`. Malformed PEM data is rejected by the broker.

- **Option label and key:** **Certificate** (`cert`).
- **What it does:** Stores the PEM-encoded public server or client leaf certificate.
- **Default and allowed values:** Default is empty. Accepts a PEM certificate block.
- **Example and error behavior:** Example: `-----BEGIN CERTIFICATE-----...`. Malformed PEM data is rejected by the broker.

- **Option label and key:** **Private key** (`key`).
- **What it does:** Stores the PEM-encoded private key matching the leaf certificate.
- **Default and allowed values:** Default is empty. Accepts a PEM private key block.
- **Example and error behavior:** Example: `-----BEGIN PRIVATE KEY-----...`. Mismatched keys are rejected by the broker.
