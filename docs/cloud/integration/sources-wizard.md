---
title: "Data sources wizard"
description: "Configure inbound data sources using the guided wizard."
---

# Data sources wizard

Use this guide to create, test, enable, and monitor **Data sources** in the broker console.

A **Data source** binds to an existing **Connector ID** and pulls external events into **MQTT** rules.

```mermaid
flowchart LR
    A["Select Ready source type"] --> B["Bind Connector ID"]
    B --> C["Configure Advanced parameters and TLS"]
    C --> D["Test connection (SSRF probe)"]
    D --> E["Create source"]
    E --> F["Monitor and reset source metrics"]
```

## Steps

1. In the left navigation sidebar, click **Integration**, then click **Sources**.
2. Click **New source** to clear the form and metrics panel.
3. Select a `Ready` backend from the **Source type** dropdown.
4. Enter a unique display title in **Source name**.
5. Enter the ID of an existing connector in **Connector ID**.
6. Keep **Enable source** checked to start ingesting events immediately after saving.
7. Click **Advanced parameters** to expand timeout, retry, pool, and **SSL / TLS settings**.
8. Enter the target address in **Endpoint URL or host** inside **Advanced parameters**.
9. Click **Test connection** to run the **SSRF** probe before saving.
10. Click **Create source** to save the source on the broker.
11. Click the saved source name in **Registered sources** to load **Source metrics**.
12. Click **Reset metrics** to clear the live counters back to zero.

![Data sources wizard page showing Registered sources and Create source form](../assets/screenshots/s07c/sources-wizard-step-01.png)

_Step 1: Open Sources from the Integration section in the left navigation sidebar._

![Create source form filled with Source type, Source name, and Connector ID](../assets/screenshots/s07c/sources-wizard-step-02.png)

_Step 2: Select a Ready source type and bind it to an existing Connector ID._

![Expanded Advanced parameters showing pool, retry, and SSL / TLS settings](../assets/screenshots/s07c/sources-wizard-step-03.png)

_Step 3: Expand Advanced parameters to review pool, retry, and TLS options._

![Saved source selected in Registered sources showing Source metrics and Reset metrics](../assets/screenshots/s07c/sources-wizard-step-04.png)

_Step 4: Select the saved source to inspect Source metrics and Reset metrics._

## Check the result

After you click **Test connection**, the banner displays one of these outcomes:

- **Success** (HTTP `200`): Displays `Source connectivity probe succeeded.`.
- **SSRF block** (HTTP `400`): Rejects loopback, link-local metadata CIDRs (`169.254.0.0/16`, `fe80::/10`), and 3xx redirects.
- **Tenant restriction** (HTTP `403`): Displays `Mode A tenant scope: /sources_probe returned HTTP 403; source CRUD remains available.`.

After you click **Create source**, the new row appears in **Registered sources** with status **Enabled** or **Disabled**.

Clicking the saved source name loads **Source metrics** with live JSON counters and the **Reset metrics** button.

On Mode A tenants, restricted endpoints display these verbatim status notices:

- `/sources` (HTTP `403`): `Mode A tenant scope: /sources returned HTTP 403; using bundled OpenAPI source types.`
- `/source_types` (HTTP `403`): `Mode A tenant scope: /source_types returned HTTP 403; using bundled OpenAPI Ready source types.`
- `/sources_probe` (HTTP `403`): `Mode A tenant scope: /sources_probe returned HTTP 403; source CRUD remains available.`
- Node-scoped actions (HTTP `403`): `Mode A tenant scope: node-scoped source operation returned HTTP 403.`

## Every option on this screen

### Main settings

- **Tenant filter** (`tenant`)
  - **What it does:** Filters **Registered sources**, **Sources summary**, and all source operations to one tenant namespace.
  - **Default and allowed values:** Empty string `""` (all accessible namespaces); any valid tenant namespace string.
  - **Example and error behavior:** `acme-prod`. An invalid namespace returns an HTTP `400` or `403` error alert.

- **Refresh** (`refresh`)
  - **What it does:** Reloads **Registered sources** from the broker.
  - **Default and allowed values:** Action button; triggers a live list fetch (`page=1`, `limit=25`).
  - **Example and error behavior:** Click **Refresh** to update status. Mode A restriction displays a HTTP `403` status notice.

- **New source** (`new_source`)
  - **What it does:** Clears the current row selection, clears **Source metrics**, and resets the form.
  - **Default and allowed values:** Action button; resets `type` to `"http"` and `enable` to `true`.
  - **Example and error behavior:** Click **New source** before creating another source. No network error occurs.

- **Source type** (`type`)
  - **What it does:** Selects the external ingestion driver from live `/api/v1/source_types` intersected with `Ready` OpenAPI types (`!EXCLUDED_KINDS.has(x)`).
  - **Default and allowed values:** `"http"`; 40 `Ready` types including `http`, `kafka`, `pulsar`, `rabbitmq`, `s3`, `azure_blob`, `tablestore`, `pgsql`, `mysql`, `redis`, and `webhook`.
  - **Example and error behavior:** `http` or `kafka`. If `/source_types` returns HTTP `403`, the screen falls back to bundled `Ready` types.

- **Source name** (`name`)
  - **What it does:** Sets the required human-readable display name shown in **Registered sources**.
  - **Default and allowed values:** Empty string `""`; required non-empty string.
  - **Example and error behavior:** `Webhook Ingest Source`. Leaving this empty disables **Create source** and **Update source**.

- **Connector ID** (`connector`)
  - **What it does:** Links this source to an existing **Connector** that holds the external connection pool.
  - **Default and allowed values:** Empty string `""`; required existing connector ID string.
  - **Example and error behavior:** `http-orders-connector`. Leaving this empty disables save; a missing connector ID returns HTTP `400` or `404`.

- **Enable source** (`enable`)
  - **What it does:** Controls whether the broker starts ingesting from this source immediately after saving.
  - **Default and allowed values:** Checked (`true`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Unchecking saves the source in **Disabled** state.

- **Test connection** (`test_connection`)
  - **What it does:** Probes the source configuration through the broker **SSRF** guard before saving.
  - **Default and allowed values:** Action button; sends the current form payload to the probe endpoint.
  - **Example and error behavior:** Click **Test connection**. Loopback or link-local metadata targets return HTTP `400`; Mode A returns HTTP `403`.

- **Create source / Update source** (`save_source`)
  - **What it does:** Saves a new data source or updates the selected source on the broker.
  - **Default and allowed values:** Action button; disabled when **Source name** or **Connector ID** is empty.
  - **Example and error behavior:** Click **Create source**. Missing connector references or invalid parameters return an HTTP `400` alert.

- **Enable / Disable** (`toggle_enable`)
  - **What it does:** Turns a saved source on or off from its row in **Registered sources**.
  - **Default and allowed values:** Row action button labeled **Disable** when active or **Enable** when inactive.
  - **Example and error behavior:** Click **Disable**. Displays an error alert if the toggle request fails.

- **Restart** (`restart`)
  - **What it does:** Restarts the source worker across all cluster nodes.
  - **Default and allowed values:** Row action button; triggers cluster-wide restart.
  - **Example and error behavior:** Click **Restart**. Displays `Cluster restart triggered for <id>.` or an error alert.

- **Delete** (`delete`)
  - **What it does:** Permanently removes the data source from the broker.
  - **Default and allowed values:** Row action button; deletes the selected row immediately.
  - **Example and error behavior:** Click **Delete**. Returns an HTTP `409` alert if an active rule still references the source.

- **Node lifecycle target** (`node`)
  - **What it does:** Names the specific cluster node for **Node start** and **Node stop** when a row is selected.
  - **Default and allowed values:** `"node1@cluster.local"`; valid Erlang node name string.
  - **Example and error behavior:** `node2@cluster.local`. Unknown nodes return an error alert; Mode A returns HTTP `403`.

- **Node start / Node stop** (`node_start`, `node_stop`)
  - **What it does:** Starts or stops the selected source on the single node named in **Node lifecycle target**.
  - **Default and allowed values:** Action buttons visible when a source row is selected.
  - **Example and error behavior:** Click **Node start**. Displays `Node <node> start triggered for source <id>.` or Mode A HTTP `403`.

- **Reset metrics** (`reset_metrics`)
  - **What it does:** Resets the live **Source metrics** counters (`received`, `dropped`) to zero and reloads them.
  - **Default and allowed values:** Action button inside the **Source metrics** panel when a row is selected.
  - **Example and error behavior:** Click **Reset metrics**. Displays `Reset metrics for source <id>.` or an error alert.

### Advanced parameters

- **Endpoint URL or host** (`endpoint`)
  - **What it does:** Sets the HTTP URL or hostname polled or subscribed by the source.
  - **Default and allowed values:** Empty; string validated against **SSRF** rules.
  - **Example and error behavior:** `https://api.example.com/events`. Loopback or `169.254.0.0/16` addresses are rejected.

- **Bootstrap servers** (`servers`)
  - **What it does:** Lists comma-separated broker addresses for streaming sources such as `kafka` or `pulsar`.
  - **Default and allowed values:** Empty; string of `host:port` pairs.
  - **Example and error behavior:** `kafka-1.example.com:9092,kafka-2.example.com:9092`. Unreachable hosts fail **Test connection**.

- **Bucket or container** (`bucket`)
  - **What it does:** Names the object storage bucket (`s3`) or blob container (`azure_blob`) to read from.
  - **Default and allowed values:** Empty; storage bucket name string.
  - **Example and error behavior:** `mqtt-ingest-bucket`. Missing or inaccessible buckets fail **Test connection**.

- **Request timeout (ms)** (`request_timeout_ms`)
  - **What it does:** Sets how long the source waits for a single external response in milliseconds.
  - **Default and allowed values:** `5000`; integer from `100` to `300000`.
  - **Example and error behavior:** `10000`. Values outside `100..300000` fail schema validation.

- **Max retries** (`max_retries`)
  - **What it does:** Sets how many times the source retries a failed fetch before reporting an error.
  - **Default and allowed values:** `3`; integer from `0` to `20`.
  - **Example and error behavior:** `5`. Values outside `0..20` fail schema validation.

- **Retry interval (ms)** (`retry_interval_ms`)
  - **What it does:** Sets the wait time in milliseconds between consecutive retry attempts.
  - **Default and allowed values:** `1000`; integer from `50` to `60000`.
  - **Example and error behavior:** `2000`. Values outside `50..60000` fail schema validation.

- **Pool type** (`pool_type`)
  - **What it does:** Chooses how requests distribute across pooled worker connections.
  - **Default and allowed values:** `"random"`; allowed values are `random` and `hash`.
  - **Example and error behavior:** `hash`. `hash` preserves key affinity; `random` distributes evenly.

- **Health check interval (ms)** (`health_check_interval_ms`)
  - **What it does:** Sets how often in milliseconds the broker checks whether the external source is alive.
  - **Default and allowed values:** `15000`; integer from `500` to `300000`.
  - **Example and error behavior:** `30000`. Values outside `500..300000` fail schema validation.

- **Enable TLS** (`ssl.enable`)
  - **What it does:** Enables encrypted Transport Layer Security (**TLS**) for the source connection.
  - **Default and allowed values:** Unchecked (`false`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Enabling **TLS** without a trusted CA fails verification when `verify_peer` is set.

- **Peer verification** (`ssl.verify`)
  - **What it does:** Controls whether the source verifies the external server certificate against a trusted Certificate Authority (**CA**).
  - **Default and allowed values:** Unset; allowed values are `verify_peer` and `verify_none`.
  - **Example and error behavior:** `verify_peer`. Self-signed certificates fail with a TLS handshake error unless `cacertfile` is provided.

- **CA certificate path** (`ssl.cacertfile`)
  - **What it does:** Sets the broker file path to the PEM Certificate Authority bundle used to verify the server.
  - **Default and allowed values:** Empty; server file path string.
  - **Example and error behavior:** `/etc/indramqtt/certs/ca.pem`. Missing file paths fail on **Test connection** or **Create source**.

- **Client certificate path** (`ssl.certfile`)
  - **What it does:** Sets the broker file path to the client PEM certificate for mutual **TLS** (**mTLS**).
  - **Default and allowed values:** Empty; server file path string.
  - **Example and error behavior:** `/etc/indramqtt/certs/client.pem`. Invalid certificate files fail the TLS handshake.

- **Client private key path** (`ssl.keyfile`)
  - **What it does:** Sets the broker file path to the private key matching **Client certificate path**.
  - **Default and allowed values:** Empty; server file path string.
  - **Example and error behavior:** `/etc/indramqtt/certs/client.key`. Mismatched keys fail TLS initialization.

- **SNI hostname** (`ssl.server_name_indication`)
  - **What it does:** Sets the Server Name Indication (**SNI**) hostname sent during the **TLS** handshake.
  - **Default and allowed values:** Empty; DNS hostname string.
  - **Example and error behavior:** `api.example.com`. An SNI mismatch against the server certificate fails `verify_peer`.
