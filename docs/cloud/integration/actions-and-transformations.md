---
title: "Actions and transformations"
description: "Create rule actions and payload transformations."
---

# Actions and transformations

Use this guide to configure **Actions** and **Message transformations** in the broker console.

An **Action** sends matched rule output to an external destination using a reusable **Connector**.

A **Message transformation** decodes, reshapes, and re-encodes MQTT payloads before rules or subscribers receive them.

![End-to-end MQTT data integration flow](../assets/svg/data-integration-flow.svg)

_Overview: Message transformations normalize incoming payloads, and Actions forward rule outputs through Connectors._

## Steps

1. In the left navigation sidebar, click **Integration**, then click **Actions**.
2. Click **New action** to clear the form for a new sink action.
3. Select a driver from the **Action type** dropdown.
4. Enter a unique title in **Action name**.
5. Select an existing connector from the **Connector** dropdown.
6. Keep **Enable action** checked to activate the action after saving.
7. Edit the **Payload template** expression for outgoing message bodies.
8. Click **Advanced parameters** to expand batching, retry, and timeout controls.
9. Click **Test connection** to run the **SSRF** probe before saving.
10. Click **Create action** to save the action on the broker.
11. Click the saved row name in **Registered actions** to view **Action metrics** and **Node lifecycle target**.
12. In the left navigation sidebar, click **Integration**, then click **Transformations**.
13. Click **New transformation** to reset the transformation editor.
14. Enter a unique identifier in **Transformation name**.
15. Enter comma-separated MQTT topic filters in **Topics (comma-separated)**.
16. Enter a short summary in **Description**.
17. Select an input codec in **Payload decoder**.
18. Select an output codec in **Payload encoder**.
19. Keep **Enable transformation** checked to run it on matching messages.
20. Click **Advanced parameters** to expand **On failure action**, **Failure logging**, and **Operations JSON array**.
21. Enter a sample topic in **Dry-run topic**.
22. Enter JSON text in **Dry-run payload**.
23. Click **Run dry-run** to preview **Dry-run output** before saving.
24. Click **Create transformation** to save the transformation on the broker.

![Actions wizard page showing Registered actions and Create action form](../assets/screenshots/s07d/actions-and-transformations-step-01.png)

_Step 1: Open Actions from the Integration section in the left navigation sidebar._

![Create action form filled with Action type, Action name, Connector, and Payload template](../assets/screenshots/s07d/actions-and-transformations-step-02.png)

_Step 2: Choose an Action type, enter an Action name, link a Connector, and edit the Payload template._

![Expanded Advanced parameters showing Payload format, batching, worker pool, retries, and timeout](../assets/screenshots/s07d/actions-and-transformations-step-03.png)

_Step 3: Expand Advanced parameters to tune batching, worker pool size, retries, and request timeouts._

![Saved action row in Registered actions with Action metrics and Action connectivity probe succeeded banner](../assets/screenshots/s07d/actions-and-transformations-step-04.png)

_Step 4: Verify the saved action in Registered actions, inspect Action metrics, and confirm the probe banner._

![Message transformations page showing Transformations table and Create transformation form](../assets/screenshots/s07d/actions-and-transformations-step-05.png)

_Step 5: Open Transformations from the Integration section in the left navigation sidebar._

![Create transformation form filled with Transformation name, Topics, Description, and codecs](../assets/screenshots/s07d/actions-and-transformations-step-06.png)

_Step 6: Fill in Transformation name, Topics, Description, Payload decoder, and Payload encoder._

![Expanded Advanced parameters on Message transformations showing On failure action and Failure logging](../assets/screenshots/s07d/actions-and-transformations-step-07.png)

_Step 7: Expand Advanced parameters to configure failure handling, schema names, and JSON operations._

![Saved transformation row with Transformation metrics and Dry-run output](../assets/screenshots/s07d/actions-and-transformations-step-08.png)

_Step 8: Verify the saved transformation, inspect Transformation metrics, and review Dry-run output._

## Check the result

After you click **Test connection** on **Actions**, the status banner shows one of these outcomes:

- **Success** (HTTP `204` or `200`): Displays `Action connectivity probe succeeded.`.
- **SSRF block** (HTTP `400`): Blocks loopback, link-local metadata CIDRs (`169.254.0.0/16`, `fe80::/10`), and 3xx HTTP redirects.
- **Tenant restriction** (HTTP `403`): Displays `Mode A tenant scope: /actions_probe returned HTTP 403; action CRUD remains available.`.

After you click **Create action**, the new row appears in **Registered actions** with status **Enabled** or **Disabled**.

Click the row name to display **Node lifecycle target** (**Node start**, **Node stop**). The panel also shows **Action metrics** (`total`, `matched`, `success`, `failed`, `dropped`, `dropped.queue_full`, `dropped.resource_not_found`, `dropped.resource_stopped`, `dropped.other`, `queuing`, `inflight`).

On Mode A tenants, restricted endpoints display exact scope notices:

- `Mode A tenant scope: /actions returned HTTP 403; using bundled OpenAPI Ready action types.`
- `Mode A tenant scope: /action_types returned HTTP 403; using bundled OpenAPI Ready action types.`
- `Mode A tenant scope: /actions/:id/metrics returned HTTP 403.`
- `Mode A tenant scope: /actions/:id/enable returned HTTP 403.`
- `Mode A tenant scope: /actions/:id/metrics/reset returned HTTP 403.`
- `Mode A tenant scope: node-scoped action operation returned HTTP 403.`
- `Mode A tenant scope: action lifecycle operation returned HTTP 403.`

After you click **Run dry-run** on **Message transformations**, **Dry-run output** displays JSON with `topic`, `payload`, `output`, `dropped`, `shed`, and `reason`.

After you click **Create transformation**, the new row appears in **Transformations** with **Enable**/**Disable**, **Up**/**Down** reorder, and **Delete** buttons.

Click the transformation name to view **Transformation metrics** (`matched`, `succeeded`, `failed`) and **Reset metrics**.

On Mode A tenants, transformation endpoints display exact scope notices:

- `Mode A tenant scope: /message_transformations returned HTTP 403.`
- `Mode A tenant scope: saving message transformation returned HTTP 403.`
- `Mode A tenant scope: reading transformation returned HTTP 403.`
- `Mode A tenant scope: transformation metrics returned HTTP 403.`
- `Mode A tenant scope: toggling transformation returned HTTP 403.`
- `Mode A tenant scope: deleting transformation returned HTTP 403.`
- `Mode A tenant scope: reordering transformations returned HTTP 403.`
- `Mode A tenant scope: /message_transformations/dryrun returned HTTP 403.`
- `Mode A tenant scope: resetting transformation metrics returned HTTP 403.`

## Every option on this screen

### Main settings

#### Actions wizard

- **Tenant filter** (`tenant`)
  - **What it does:** Filters **Registered actions**, connectors, and summary data to one tenant namespace.
  - **Default and allowed values:** Empty string `""` (all accessible namespaces); any valid tenant namespace string.
  - **Example and error behavior:** `acme-prod`. An invalid namespace returns an HTTP `400` or `403` error alert.

- **Refresh** (`refresh`)
  - **What it does:** Reloads **Registered actions** from the broker.
  - **Default and allowed values:** Action button; fetches page `1` with limit `25`.
  - **Example and error behavior:** Click **Refresh** after external updates. Shows a red error banner if the broker is unreachable.

- **New action** (`new_action`)
  - **What it does:** Clears the current row selection and resets the action form to defaults.
  - **Default and allowed values:** Action button; resets `type` to `"http"`, `enable` to `true`, and restores the default template.
  - **Example and error behavior:** Click **New action** before adding a second action. No network call occurs.

- **Action type** (`type`)
  - **What it does:** Selects the external sink driver from the `Ready` action list in the OpenAPI schema.
  - **Default and allowed values:** `"http"`; 41 `Ready` types including `http`, `kafka`, `pulsar`, `rabbitmq`, `s3`, `azure_blob`, `pgsql`, `mysql`, `redis`, `console`, and `webhook`.
  - **Example and error behavior:** `console`. Experimental kinds in `EXCLUDED_KINDS` are omitted from the dropdown.

- **Action name** (`name`)
  - **What it does:** Sets the required unique display name shown in **Registered actions**.
  - **Default and allowed values:** Empty string `""`; required non-empty string.
  - **Example and error behavior:** `orders-console-sink`. Leaving this empty disables **Create action** and **Update action**.

- **Connector** (`connector`)
  - **What it does:** Links the action to an existing connector ID from the dropdown or the **Connector ID** text box.
  - **Default and allowed values:** Empty string `""`; required non-empty connector ID string.
  - **Example and error behavior:** `e2e-conn-1`. Leaving this empty disables **Create action**, and a mismatched connector type returns HTTP `400`.

- **Enable action** (`enable`)
  - **What it does:** Controls whether the action processes matched messages immediately after saving.
  - **Default and allowed values:** Checked (`true`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Unchecking saves the action in **Disabled** state.

- **Payload template** (`parameters.payload_template`)
  - **What it does:** Formats the outgoing message body using placeholder variables such as `${topic}` and `${payload}`.
  - **Default and allowed values:** `{"topic": "${topic}", "payload": ${payload}}`; optional template string.
  - **Example and error behavior:** `{"topic": "${topic}"}`. Invalid template syntax returns an HTTP `400` validation error.

- **Test connection** (`actions_probe`)
  - **What it does:** Runs the **SSRF** probe against the draft action and linked connector before saving.
  - **Default and allowed values:** Action button; sends the current payload to `/api/v1/actions_probe`.
  - **Example and error behavior:** Click **Test connection** before saving. Blocked loopback or metadata targets return HTTP `400`.

- **Create action** / **Update action** (`save_action`)
  - **What it does:** Creates a new action or updates the selected action on the broker.
  - **Default and allowed values:** Action button; disabled when **Action name** or **Connector** is empty.
  - **Example and error behavior:** Click **Create action**. Duplicate action names return an HTTP `409` or `400` error alert.

- **Enable** / **Disable** (`actions.{id}.enable.{enable}`)
  - **What it does:** Toggles an existing row between **Enabled** and **Disabled** without opening the editor.
  - **Default and allowed values:** Row action button; flips `enable` between `true` and `false`.
  - **Example and error behavior:** Click **Disable** on a running row. Mode A tenants receive the HTTP `403` notice.

- **Restart** (`actions.{id}.restart`)
  - **What it does:** Restarts the selected action across all cluster nodes.
  - **Default and allowed values:** Row action button; sends `operation = "restart"`.
  - **Example and error behavior:** Click **Restart**. Displays `Cluster restart triggered for action <id>.` or an HTTP `403` notice.

- **Delete** (`actions.{id}.delete`)
  - **What it does:** Permanently removes the action row from the broker.
  - **Default and allowed values:** Row action button; deletes by action ID.
  - **Example and error behavior:** Click **Delete** to remove a test action. Missing IDs return HTTP `404`.

- **Node lifecycle target** (`node`)
  - **What it does:** Targets a specific broker node for **Node start** or **Node stop** when an action row is selected.
  - **Default and allowed values:** `"node1@cluster.local"`; non-empty cluster node name string.
  - **Example and error behavior:** `indra-node-1@indra-connectors`. Unknown node names return HTTP `404` or `400`.

- **Node start** / **Node stop** (`nodes.{node}.actions.{id}.{operation}`)
  - **What it does:** Starts or stops the selected action on the single node named in **Node lifecycle target**.
  - **Default and allowed values:** Action buttons; `operation` is `"start"` or `"stop"`.
  - **Example and error behavior:** Click **Node start**. Displays `Node <node> start triggered for action <id>.` on success.

- **Reset metrics** (`actions.{id}.metrics.reset`)
  - **What it does:** Resets all live counters in **Action metrics** to zero.
  - **Default and allowed values:** Action button; visible when an action row is selected.
  - **Example and error behavior:** Click **Reset metrics**. Displays `Reset metrics for action <id>.` on success.

#### Message transformations

- **Refresh** (`refresh_transformations`)
  - **What it does:** Reloads the **Transformations** table from the broker.
  - **Default and allowed values:** Action button; fetches `/api/v1/message_transformations`.
  - **Example and error behavior:** Click **Refresh**. Displays a red error alert if the broker request fails.

- **New transformation** (`new_transformation`)
  - **What it does:** Clears the selected transformation and resets the form to defaults.
  - **Default and allowed values:** Action button; sets `topics` to `"sensors/#"`, codecs to `"json"`, and `enable` to `true`.
  - **Example and error behavior:** Click **New transformation** before creating a new rule. No network call occurs.

- **Transformation name** (`name`)
  - **What it does:** Sets the unique identifier for the transformation rule.
  - **Default and allowed values:** Empty string `""`; required non-empty string.
  - **Example and error behavior:** `normalize-sensors`. Leaving this empty disables **Create transformation** and **Replace transformations**.

- **Topics (comma-separated)** (`topics`)
  - **What it does:** Lists the MQTT topic filters whose incoming messages trigger this transformation.
  - **Default and allowed values:** `"sensors/#"`; comma-separated MQTT topic filter strings.
  - **Example and error behavior:** `sensors/#, devices/+/telemetry`. Invalid topic filters return HTTP `400` on save.

- **Description** (`description`)
  - **What it does:** Stores an optional plain-text note describing what the transformation changes.
  - **Default and allowed values:** Empty string `""`; optional string.
  - **Example and error behavior:** `Normalizes sensor JSON payloads`. Invalid UTF-8 returns HTTP `400`.

- **Payload decoder** (`payload_decoder.type`)
  - **What it does:** Selects the format used to parse incoming message payloads before transformation.
  - **Default and allowed values:** `"json"`; allowed values are `none`, `json`, `avro`, and `protobuf`.
  - **Example and error behavior:** `json`. Selecting `avro` or `protobuf` requires a matching **Decoder schema name** in **Advanced parameters**.

- **Payload encoder** (`payload_encoder.type`)
  - **What it does:** Selects the output format used to serialize the transformed payload.
  - **Default and allowed values:** `"json"`; allowed values are `none`, `json`, `avro`, and `protobuf`.
  - **Example and error behavior:** `json`. Missing an **Encoder schema name** when using `avro` or `protobuf` fails validation.

- **Enable transformation** (`enable`)
  - **What it does:** Controls whether the broker runs this transformation on matching published messages.
  - **Default and allowed values:** Checked (`true`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Unchecking saves the transformation in **Disabled** state.

- **Dry-run topic** (`dryrun.topic`)
  - **What it does:** Sets the simulated MQTT topic sent to the dry-run endpoint.
  - **Default and allowed values:** `"sensors/room1"`; non-empty MQTT topic string.
  - **Example and error behavior:** `sensors/room1`. Empty topics may fail topic matching during **Run dry-run**.

- **Dry-run payload** (`dryrun.payload`)
  - **What it does:** Sets the sample message payload tested by **Run dry-run**.
  - **Default and allowed values:** `'{"temp": 22.5}'`; string or JSON text.
  - **Example and error behavior:** `{"temp": 22.5}`. Malformed JSON when `Payload decoder` is `json` reports `dropped: true` or an error.

- **Run dry-run** (`dryrun`)
  - **What it does:** Executes the draft transformation against **Dry-run topic** and **Dry-run payload** without saving.
  - **Default and allowed values:** Action button; posts to `/api/v1/message_transformations/dryrun`.
  - **Example and error behavior:** Click **Run dry-run**. Displays **Dry-run output** JSON or a Mode A `403` notice.

- **Create transformation** / **Replace transformations** (`save_transformation`)
  - **What it does:** Creates a new transformation or replaces the ordered transformation list when editing an existing row.
  - **Default and allowed values:** Action button; disabled when **Transformation name** is empty.
  - **Example and error behavior:** Click **Create transformation**. Duplicate names return an HTTP `409` or `400` error alert.

- **Up** / **Down** (`order`)
  - **What it does:** Moves a transformation earlier or later in the evaluation pipeline.
  - **Default and allowed values:** Row action buttons; **Up** is disabled on row `0`, and **Down** is disabled on the last row.
  - **Example and error behavior:** Click **Up** to prioritize a rule. Displays `Updated transformation order.` on success.

- **Enable** / **Disable** (`transformation.{name}.enable`)
  - **What it does:** Activates or pauses a saved transformation row without editing it.
  - **Default and allowed values:** Row action button; toggles `enable` between `true` and `false`.
  - **Example and error behavior:** Click **Disable**. Mode A tenants receive the HTTP `403` notice.

- **Delete** (`transformation.{name}.delete`)
  - **What it does:** Permanently deletes the transformation rule from the broker.
  - **Default and allowed values:** Row action button; deletes by transformation name.
  - **Example and error behavior:** Click **Delete** to remove a test rule. Missing names return HTTP `404`.

- **Reset metrics** (`transformation.{name}.metrics.reset`)
  - **What it does:** Clears **Transformation metrics** counters (`matched`, `succeeded`, `failed`) for the selected rule.
  - **Default and allowed values:** Action button; visible when a transformation row is selected.
  - **Example and error behavior:** Click **Reset metrics**. Displays `Reset metrics for transformation <name>.` on success.

### Advanced parameters

#### Actions wizard (`ACTION_ADVANCED_SCHEMA`)

- **Payload format** (`format`)
  - **What it does:** Selects how batched or streamed records are formatted by the action driver.
  - **Default and allowed values:** `"ndjson"`; allowed values are `ndjson`, `raw`, and `csv`.
  - **Example and error behavior:** `ndjson`. Unsupported format strings are rejected by schema validation.

- **Batch size** (`batch_size`)
  - **What it does:** Sets the maximum number of messages grouped into one outbound batch.
  - **Default and allowed values:** `100`; integer from `1` to `100000`.
  - **Example and error behavior:** `250`. Values below `1` or above `100000` fail range validation.

- **Batch time window** (`batch_time`)
  - **What it does:** Sets how long the action waits before flushing a partial batch.
  - **Default and allowed values:** `"100ms"`; duration string such as `"100ms"` or `"1s"`.
  - **Example and error behavior:** `200ms`. Invalid duration strings return an HTTP `400` validation error.

- **Worker pool size** (`worker_pool_size`)
  - **What it does:** Sets how many concurrent workers process outbound requests for this action.
  - **Default and allowed values:** `4`; integer from `1` to `128`.
  - **Example and error behavior:** `8`. Values outside `1` to `128` fail validation.

- **Max retries** (`max_retries`)
  - **What it does:** Sets how many times the action retries a failed delivery before dropping it.
  - **Default and allowed values:** `3`; integer from `0` to `20`.
  - **Example and error behavior:** `5`. Values outside `0` to `20` fail validation.

- **Retry interval (ms)** (`retry_interval_ms`)
  - **What it does:** Sets the delay in milliseconds between delivery retry attempts.
  - **Default and allowed values:** `1000`; integer from `50` to `60000`.
  - **Example and error behavior:** `2000`. Values below `50` or above `60000` fail validation.

- **Request timeout (ms)** (`request_timeout_ms`)
  - **What it does:** Sets the maximum wait time in milliseconds for an external sink response.
  - **Default and allowed values:** `5000`; integer from `100` to `300000`.
  - **Example and error behavior:** `10000`. Values outside `100` to `300000` fail validation.

#### Message transformations (`TRANSFORM_ADVANCED_SCHEMA`)

- **On failure action** (`failure_action`)
  - **What it does:** Chooses what the broker does when decoding, encoding, or an operation fails.
  - **Default and allowed values:** `"drop"`; allowed values are `drop`, `ignore`, and `disconnect`.
  - **Example and error behavior:** `drop`. Selecting `disconnect` closes the publishing client connection on failure.

- **Failure logging** -> **Log level** (`log_failure.level`)
  - **What it does:** Sets the severity level written to broker logs when a transformation fails.
  - **Default and allowed values:** `"warning"`; allowed values are `warning`, `error`, and `debug`.
  - **Example and error behavior:** `error`. Unsupported log levels are rejected by schema validation.

- **Decoder schema name** (`decoder_schema`)
  - **What it does:** Names the Schema Registry entry used by `avro` or `protobuf` payload decoders.
  - **Default and allowed values:** Empty string `""`; optional registered schema name string.
  - **Example and error behavior:** `sensor-avro-v1`. Referencing an unknown schema fails at save or runtime.

- **Encoder schema name** (`encoder_schema`)
  - **What it does:** Names the Schema Registry entry used by `avro` or `protobuf` payload encoders.
  - **Default and allowed values:** Empty string `""`; optional registered schema name string.
  - **Example and error behavior:** `sensor-pb-v1`. Referencing an unknown schema fails at save or runtime.

- **Operations JSON array** (`operations_json`)
  - **What it does:** Defines a JSON array of field-level assignment or mapping operations applied after decoding.
  - **Default and allowed values:** Empty string `""` (parsed as `[]`); valid JSON array string.
  - **Example and error behavior:** `[{"key":"payload.unit","value":"celsius"}]`. Invalid JSON falls back to `[]` in the builder.
