---
title: "Connectors wizard"
description: "Configure outbound connectors using the guided wizard."
---

# Connectors wizard

Use this guide to create, test, and manage external **Connectors** in the broker console.

A **Connector** stores a reusable connection pool to an external database, queue, or web endpoint.

![External systems connected through the Source and Connector pool to the MQTT Broker](../assets/svg/connectors-and-sources.svg)

_Overview: Connectors manage shared external connections, while Sources bind to a Connector ID to ingest data._

## Steps

1. In the left navigation sidebar, click **Integration**, then click **Connectors**.
2. Click **New connector** to clear the form for a new connection.
3. Select a `Ready` backend from the **Connector type** dropdown.
4. Enter a unique identifier in **Connector ID** if you want a custom ID.
5. Enter a readable title in **Connector name**.
6. Enter a short summary in **Description**.
7. Keep **Enable connector** checked to activate the connector immediately after saving.
8. For a `tablestore` connector, select a value in **Tablestore storage model**.
9. For a `pulsar` connector, select an option in **Pulsar authentication**.
10. For a `pulsar` connector using `token`, enter the secret in **Pulsar token**.
11. For a `rabbitmq` connector, enter the connection count in **RabbitMQ pool size**.
12. For a `rabbitmq` connector, enter JSON headers in **RabbitMQ properties template**.
13. For an `s3` connector, enter the record count in **NDJSON batch size**.
14. For an `s3` connector, enter the flush interval in **NDJSON batch interval (ms)**.
15. For an `azure_blob` connector, enter the record count in **NDJSON batch size**.
16. For an `azure_blob` connector, enter the flush interval in **NDJSON batch interval (ms)**.
17. Click **Advanced parameters** to expand the connection pool and **SSL / TLS settings** fields.
18. Enter the target address in **Endpoint URL or host** inside **Advanced parameters**.
19. Click **Test connection** to run the **SSRF** probe before saving.
20. Click **Create connector** to save the connector on the broker.

![Connectors wizard page showing Registered connectors and Create connector form](../assets/screenshots/s07c/connectors-wizard-step-01.png)

_Step 1: Open Connectors from the Integration section in the left navigation sidebar._

![Create connector form filled with Connector type, Connector ID, Connector name, and Description](../assets/screenshots/s07c/connectors-wizard-step-02.png)

_Step 2: Choose a Ready connector type and fill in the guided fields._

![Expanded Advanced parameters showing pool, retry, and SSL / TLS settings](../assets/screenshots/s07c/connectors-wizard-step-03.png)

_Step 3: Expand Advanced parameters to configure timeouts, pool type, and TLS certificates._

![Saved connector row in Registered connectors with Connectivity probe succeeded banner](../assets/screenshots/s07c/connectors-wizard-step-04.png)

_Step 4: Verify the saved connector in Registered connectors and the Connectivity probe succeeded. banner._

## Check the result

After you click **Test connection**, the banner displays one of these outcomes:

- **Success** (HTTP `200`): Displays `Connectivity probe succeeded.`.
- **SSRF block** (HTTP `400`): Rejects loopback, link-local metadata CIDRs (`169.254.0.0/16`, `fe80::/10`), and 3xx redirects.
- **Tenant restriction** (HTTP `403`): Displays `Mode A tenant scope: /connectors_probe returned HTTP 403; connector CRUD remains available.`.

After you click **Create connector**, the new row appears in **Registered connectors** with status **Enabled** or **Disabled**.

Click a row name in **Registered connectors** to edit it and reveal **Node lifecycle target**, **Node start**, and **Node stop**.

On Mode A tenants, node-scoped actions display `Mode A tenant scope: node-scoped connector operation returned HTTP 403.`.

## Every option on this screen

### Main settings

- **Tenant filter** (`tenant`)
  - **What it does:** Filters the **Registered connectors** list and all connector operations to one tenant namespace.
  - **Default and allowed values:** Empty string `""` (all accessible namespaces); any valid tenant namespace string.
  - **Example and error behavior:** `acme-prod`. An invalid namespace returns an HTTP `400` or `403` error alert.

- **Refresh** (`refresh`)
  - **What it does:** Reloads **Registered connectors** from the broker.
  - **Default and allowed values:** Action button; triggers a live list fetch (`page=1`, `limit=25`).
  - **Example and error behavior:** Click **Refresh** after external updates. Displays a red error banner if the broker is unreachable.

- **New connector** (`new_connector`)
  - **What it does:** Clears the current row selection and resets the form to default values.
  - **Default and allowed values:** Action button; resets `type` to `"http"`, `enable` to `true`, and clears notices.
  - **Example and error behavior:** Click **New connector** before creating a second connector. No network error occurs.

- **Connector type** (`type`)
  - **What it does:** Selects the external system driver from the `Ready` connector list in the OpenAPI schema.
  - **Default and allowed values:** `"http"`; 41 `Ready` types including `http`, `kafka`, `pulsar`, `rabbitmq`, `s3`, `azure_blob`, `tablestore`, `pgsql`, `mysql`, `redis`, and `webhook`.
  - **Example and error behavior:** `http` or `pulsar`. Unsupported experimental types are excluded from the dropdown.

- **Connector ID** (`id`)
  - **What it does:** Sets the unique identifier for the connector. Locked when editing an existing connector.
  - **Default and allowed values:** Empty string `""` (auto-generated if omitted); non-empty identifier string.
  - **Example and error behavior:** `http-orders-sink`. Duplicate IDs return an HTTP `409` conflict alert.

- **Connector name** (`name`)
  - **What it does:** Sets the required human-readable display name shown in **Registered connectors**.
  - **Default and allowed values:** Empty string `""`; required non-empty string.
  - **Example and error behavior:** `Orders HTTP Sink`. Leaving this empty disables **Create connector** and **Update connector**.

- **Description** (`description`)
  - **What it does:** Stores an optional plain-text note explaining what the connector reaches.
  - **Default and allowed values:** Empty string `""`; optional string.
  - **Example and error behavior:** `Forwards order events to billing API`. Invalid UTF-8 or oversized text returns HTTP `400`.

- **Enable connector** (`enable`)
  - **What it does:** Controls whether the broker starts the connection pool immediately after saving.
  - **Default and allowed values:** Checked (`true`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Unchecking saves the connector in **Disabled** state.

- **Tablestore storage model** (`storage_model_type`)
  - **What it does:** Chooses the Alibaba Cloud Tablestore data layout when **Connector type** is `tablestore`.
  - **Default and allowed values:** `"timeseries"`; allowed values are `timeseries` and `wide_column`.
  - **Example and error behavior:** `timeseries`. Only sent when **Connector type** is `tablestore`.

- **Pulsar authentication** (`authentication.type`)
  - **What it does:** Chooses the authentication mode when **Connector type** is `pulsar`.
  - **Default and allowed values:** `"none"`; allowed values are `none` and `token`.
  - **Example and error behavior:** `token`. Selecting `token` reveals the **Pulsar token** password input.

- **Pulsar token** (`authentication.token`)
  - **What it does:** Supplies the bearer secret for Apache Pulsar when **Pulsar authentication** is `token`.
  - **Default and allowed values:** Empty string `""`; masked password string.
  - **Example and error behavior:** `eyJhbGciOi...`. An invalid or expired token fails **Test connection** with an authentication error.

- **RabbitMQ pool size** (`pool_size`)
  - **What it does:** Sets the number of pooled AMQP connections when **Connector type** is `rabbitmq`.
  - **Default and allowed values:** `8`; integer from `1` to `64`.
  - **Example and error behavior:** `16`. Values outside `1..64` are clamped automatically in the input.

- **RabbitMQ properties template** (`parameters.properties_template`)
  - **What it does:** Defines a template string for AMQP message properties when **Connector type** is `rabbitmq`.
  - **Default and allowed values:** Empty string `""`; template string.
  - **Example and error behavior:** `{"content_type":"application/json"}`. Malformed templates return a validation error on save.

- **NDJSON batch size** (`parameters.batch_size`)
  - **What it does:** Sets how many newline-delimited JSON records group into one object upload for `s3` or `azure_blob`.
  - **Default and allowed values:** `100`; integer `>= 1` (automatically sets `format` to `"ndjson"`).
  - **Example and error behavior:** `500`. Values below `1` are clamped to `1`.

- **NDJSON batch interval (ms)** (`parameters.batch_interval_ms`)
  - **What it does:** Sets the maximum wait in milliseconds before flushing a partial NDJSON batch for `s3` or `azure_blob`.
  - **Default and allowed values:** `1000`; integer `>= 50` (automatically sets `format` to `"ndjson"`).
  - **Example and error behavior:** `2000`. Values below `50` are clamped to `50`.

- **Test connection** (`test_connection`)
  - **What it does:** Probes the external target through the broker **SSRF** guard before saving.
  - **Default and allowed values:** Action button; sends the current form payload to the probe endpoint.
  - **Example and error behavior:** Click **Test connection**. Loopback or link-local metadata targets return HTTP `400`; Mode A returns HTTP `403`.

- **Create connector / Update connector** (`save_connector`)
  - **What it does:** Saves a new connector or updates the selected connector on the broker.
  - **Default and allowed values:** Action button; disabled when **Connector name** is empty or a save is running.
  - **Example and error behavior:** Click **Create connector**. Missing required backend parameters return an HTTP `400` error alert.

- **Enable / Disable** (`toggle_enable`)
  - **What it does:** Turns a saved connector on or off from its row in **Registered connectors**.
  - **Default and allowed values:** Row action button labeled **Disable** when active or **Enable** when inactive.
  - **Example and error behavior:** Click **Disable**. Displays an error alert if the toggle request fails.

- **Restart** (`restart`)
  - **What it does:** Restarts the connector pool across all cluster nodes.
  - **Default and allowed values:** Row action button; triggers cluster-wide restart.
  - **Example and error behavior:** Click **Restart**. Displays `Cluster restart triggered for <id>.` or an error alert.

- **Delete** (`delete`)
  - **What it does:** Permanently removes the connector from the broker.
  - **Default and allowed values:** Row action button; deletes the selected row immediately.
  - **Example and error behavior:** Click **Delete**. Returns an HTTP `409` alert if an active action or source still references it.

- **Node lifecycle target** (`node`)
  - **What it does:** Names the specific cluster node for **Node start** and **Node stop** when a row is selected.
  - **Default and allowed values:** `"node1@cluster.local"`; valid Erlang node name string.
  - **Example and error behavior:** `node2@cluster.local`. Unknown nodes return an error alert; Mode A returns HTTP `403`.

- **Node start / Node stop** (`node_start`, `node_stop`)
  - **What it does:** Starts or stops the selected connector on the single node named in **Node lifecycle target**.
  - **Default and allowed values:** Action buttons visible when a connector row is selected.
  - **Example and error behavior:** Click **Node start**. Displays `Node <node> start triggered for <id>.` or Mode A HTTP `403` notice.

### Advanced parameters

- **Endpoint URL or host** (`endpoint`)
  - **What it does:** Sets the HTTP URL or hostname of the external service.
  - **Default and allowed values:** Empty; string validated against **SSRF** rules.
  - **Example and error behavior:** `https://api.example.com/ingest`. Loopback or `169.254.0.0/16` addresses are rejected.

- **Topic filter** (`topic`)
  - **What it does:** Sets the **MQTT** topic filter subscribed or bridged by the integration.
  - **Default and allowed values:** Empty; valid **MQTT** topic filter string supporting `+` and `#`.
  - **Example and error behavior:** `sensors/+/telemetry`. Missing required topic filters return HTTP `400` on save.

- **Bootstrap servers** (`servers`)
  - **What it does:** Lists comma-separated broker addresses for streaming connectors such as `kafka` or `pulsar`.
  - **Default and allowed values:** Empty; string of `host:port` pairs.
  - **Example and error behavior:** `kafka-1.example.com:9092,kafka-2.example.com:9092`. Unreachable hosts fail **Test connection**.

- **Bucket or container** (`bucket`)
  - **What it does:** Names the object storage bucket (`s3`) or blob container (`azure_blob`).
  - **Default and allowed values:** Empty; storage bucket name string.
  - **Example and error behavior:** `mqtt-telemetry-archive`. Missing or inaccessible buckets fail **Test connection**.

- **Request timeout (ms)** (`request_timeout_ms`)
  - **What it does:** Sets how long the connector waits for a single external response in milliseconds.
  - **Default and allowed values:** `5000`; integer from `100` to `300000`.
  - **Example and error behavior:** `10000`. Values outside `100..300000` fail schema validation.

- **Max retries** (`max_retries`)
  - **What it does:** Sets how many times the connector retries a failed request before dropping or queuing it.
  - **Default and allowed values:** `3`; integer from `0` to `20`.
  - **Example and error behavior:** `5`. Values outside `0..20` fail schema validation.

- **Retry interval (ms)** (`retry_interval_ms`)
  - **What it does:** Sets the wait time in milliseconds between consecutive retry attempts.
  - **Default and allowed values:** `1000`; integer from `50` to `60000`.
  - **Example and error behavior:** `2000`. Values outside `50..60000` fail schema validation.

- **Pool type** (`pool_type`)
  - **What it does:** Chooses how requests distribute across pooled worker connections.
  - **Default and allowed values:** `"random"`; allowed values are `random` and `hash`.
  - **Example and error behavior:** `hash`. `hash` keeps ordered delivery per key; `random` balances load evenly.

- **Health check interval (ms)** (`health_check_interval_ms`)
  - **What it does:** Sets how often in milliseconds the broker checks whether the external endpoint is alive.
  - **Default and allowed values:** `15000`; integer from `500` to `300000`.
  - **Example and error behavior:** `30000`. Values outside `500..300000` fail schema validation.

- **Enable TLS** (`ssl.enable`)
  - **What it does:** Enables encrypted Transport Layer Security (**TLS**) for the connector connection.
  - **Default and allowed values:** Unchecked (`false`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Enabling **TLS** without a trusted CA fails verification when `verify_peer` is set.

- **Peer verification** (`ssl.verify`)
  - **What it does:** Controls whether the connector verifies the external server certificate against a trusted Certificate Authority (**CA**).
  - **Default and allowed values:** Unset; allowed values are `verify_peer` and `verify_none`.
  - **Example and error behavior:** `verify_peer`. Self-signed certificates fail with a TLS handshake error unless `cacertfile` is provided.

- **CA certificate path** (`ssl.cacertfile`)
  - **What it does:** Sets the broker file path to the PEM Certificate Authority bundle used to verify the server.
  - **Default and allowed values:** Empty; server file path string.
  - **Example and error behavior:** `/etc/indramqtt/certs/ca.pem`. Missing file paths fail on **Test connection** or **Create connector**.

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
