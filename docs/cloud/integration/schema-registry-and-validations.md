---
title: "Schema registry and validations"
description: "Register message schemas and enable payload validation."
---

# Schema registry and validations

Use this guide to register payload schemas and enforce **Schema validations** in the broker console.

The **Schema registry** stores **Avro**, **JSON Schema**, and **Protobuf** definitions that transformations and validation rules reference by name.

**Schema validations** inspect incoming MQTT messages on matching topics and drop, ignore, or disconnect invalid payloads.

![End-to-end MQTT data integration flow](../assets/svg/data-integration-flow.svg)

_Overview: Schema validations check published MQTT payloads against registered Avro, JSON, or Protobuf schemas._

## Steps

1. In the left navigation sidebar, click **Integration**, then click **Schemas**.
2. Click **New schema** to clear the registry form.
3. Enter a unique identifier in **Schema name**.
4. Select **json** in **Schema type**.
5. Enter a short summary in **Description**.
6. Enter the schema text in **Schema definition**.
7. Click **Create schema** to save the schema in **Registered schemas**.
8. Enter a bundle identifier in **Bundle name** under **Protobuf bundle upload**.
9. Enter the entry file name in **Root proto file**.
10. Paste the encoded archive in **Bundle payload (base64 or archive text)**.
11. Click **Upload bundle (POST)** to upload a new Protobuf bundle.
12. Click the **Schema validations** tab at the top of the screen.
13. Click **New validation** to reset the validation form.
14. Enter a unique identifier in **Validation name**.
15. Enter comma-separated topic filters in **Topics (comma-separated)**.
16. Select **json** in **Check type**.
17. Enter the registered schema name in **Check schema name**.
18. Keep **Enable validation** checked to enforce the rule on publish.
19. Click **Advanced parameters** to expand **Validation strategy**, **On failure action**, and **Failure logging**.
20. Click **Create validation** to save the rule on the broker.
21. Click **Inspect** on the saved row to view **Validation metrics**.

![Schemas page showing Schema registry tab and New registry schema form](../assets/screenshots/s07d/schema-registry-and-validations-step-01.png)

_Step 1: Open Schemas from the Integration section in the left navigation sidebar._

![New registry schema form filled with Schema name, Schema type, Description, and Schema definition](../assets/screenshots/s07d/schema-registry-and-validations-step-02.png)

_Step 2: Enter Schema name, Schema type, Description, and Schema definition._

![Registered schemas table showing the newly saved schema row](../assets/screenshots/s07d/schema-registry-and-validations-step-03.png)

_Step 3: Confirm the new entry appears in Registered schemas with Edit and Delete actions._

![Schema validations tab with New schema validation form filled](../assets/screenshots/s07d/schema-registry-and-validations-step-04.png)

_Step 4: Switch to Schema validations and fill in Validation name, Topics, Check type, and Check schema name._

![Expanded Advanced parameters on Schema validations showing Validation strategy and On failure action](../assets/screenshots/s07d/schema-registry-and-validations-step-05.png)

_Step 5: Expand Advanced parameters to configure Validation strategy, On failure action, and Failure logging._

![Saved validation row in Schema validations with Validation metrics panel](../assets/screenshots/s07d/schema-registry-and-validations-step-06.png)

_Step 6: Verify the saved rule in Schema validations and click Inspect to view Validation metrics._

## Check the result

After you click **Create schema**, the new row appears in **Registered schemas** with **Edit** and **Delete** buttons.

After you click **Upload bundle (POST)** or **Replace bundle (PUT)**, the notice displays `Uploaded Protobuf bundle.` or `Replaced Protobuf bundle.`.

Under **Built-in schemas (read-only)**, click any **Inspect \<name\>** button to view the read-only JSON schema definition.

After you click **Create validation**, the new row appears in **Schema validations** with **Enabled** or **Disabled** status.

Click **Up** or **Down** to reorder rules, **Enable** or **Disable** to toggle enforcement, and **Inspect** to display **Validation metrics** (`matched`, `succeeded`, `failed`).

On Mode A tenants, restricted schema endpoints display exact scope notices:

- `Mode A tenant scope: /schema_registry returned HTTP 403.`
- `Mode A tenant scope: /schemas returned HTTP 403.`
- `Mode A tenant scope: /schema_validations returned HTTP 403.`
- `Mode A tenant scope: saving schema registry entry returned HTTP 403.`
- `Mode A tenant scope: reading schema registry entry returned HTTP 403.`
- `Mode A tenant scope: deleting schema registry entry returned HTTP 403.`
- `Mode A tenant scope: Protobuf bundle upload returned HTTP 403.`
- `Mode A tenant scope: reading built-in schema returned HTTP 403.`
- `Mode A tenant scope: saving schema validation returned HTTP 403.`
- `Mode A tenant scope: reading schema validation returned HTTP 403.`
- `Mode A tenant scope: validation metrics returned HTTP 403.`
- `Mode A tenant scope: toggling schema validation returned HTTP 403.`
- `Mode A tenant scope: deleting schema validation returned HTTP 403.`
- `Mode A tenant scope: reordering schema validations returned HTTP 403.`
- `Mode A tenant scope: resetting validation metrics returned HTTP 403.`

## Every option on this screen

### Main settings

#### Schema registry tab

- **Schema registry** / **Schema validations** (`tab`)
  - **What it does:** Switches between managing schema definitions and configuring topic validation rules.
  - **Default and allowed values:** `"Schema registry"`; tabs are `Schema registry` and `Schema validations`.
  - **Example and error behavior:** Click **Schema validations**. Switching tabs preserves loaded data without a network call.

- **New schema** (`new_schema`)
  - **What it does:** Clears the current schema selection and resets the registry form to defaults.
  - **Default and allowed values:** Action button; resets `type` to `"json"` and unlocks **Schema name**.
  - **Example and error behavior:** Click **New schema** before creating a second schema. No network error occurs.

- **Schema name** (`name`)
  - **What it does:** Sets the unique identifier used to reference this schema in validations and transformations.
  - **Default and allowed values:** Empty string `""`; required non-empty string, locked when editing an existing schema.
  - **Example and error behavior:** `sensor-v1`. Leaving this empty disables **Create schema**, and duplicate names return HTTP `409`.

- **Schema type** (`type`)
  - **What it does:** Selects the schema serialization format stored in the registry.
  - **Default and allowed values:** `"json"`; allowed values are `avro`, `json`, and `protobuf`.
  - **Example and error behavior:** `json`. Mismatched **Schema definition** syntax returns HTTP `400`.

- **Description** (`description`)
  - **What it does:** Stores an optional plain-text note explaining what payloads use this schema.
  - **Default and allowed values:** Empty string `""`; optional string.
  - **Example and error behavior:** `Telemetry schema for room sensors`. Invalid UTF-8 returns HTTP `400`.

- **Schema definition** (`source`)
  - **What it does:** Holds the raw **Avro** JSON, **JSON Schema**, or **Protobuf** `.proto` source text.
  - **Default and allowed values:** `{"type": "object", "properties": { "temp": { "type": "number" } }}`; valid schema string.
  - **Example and error behavior:** `{"type": "object", "properties": { "temp": { "type": "number" } }}`. Invalid schema syntax returns HTTP `400`.

- **Create schema** / **Update schema** (`save_schema`)
  - **What it does:** Saves a new schema or updates the selected schema in **Registered schemas**.
  - **Default and allowed values:** Action button; disabled when **Schema name** is empty.
  - **Example and error behavior:** Click **Create schema**. Invalid definitions display a red error banner.

- **Edit** / **Delete** (`schema_registry.{name}`)
  - **What it does:** Loads a saved schema into the editor or deletes it from the registry.
  - **Default and allowed values:** Row action buttons; operates on the row's `name`.
  - **Example and error behavior:** Click **Edit** to update `source`. Deleting a missing schema returns HTTP `404`.

- **Bundle name** (`bundle.name`)
  - **What it does:** Sets the identifier for a multi-file **Protobuf** archive uploaded to the registry.
  - **Default and allowed values:** Empty string `""`; required non-empty string for bundle upload.
  - **Example and error behavior:** `telemetry-bundle`. Leaving this empty disables **Upload bundle (POST)** and **Replace bundle (PUT)**.

- **Root proto file** (`root_proto_file`)
  - **What it does:** Names the entry `.proto` file inside the uploaded **Protobuf** archive.
  - **Default and allowed values:** `"root.proto"`; non-empty `.proto` filename string.
  - **Example and error behavior:** `telemetry.proto`. Missing root files inside the archive return HTTP `400`.

- **Bundle payload (base64 or archive text)** (`bundle`)
  - **What it does:** Provides the base64-encoded ZIP/tar archive or raw bundle text for multi-file **Protobuf** schemas.
  - **Default and allowed values:** Empty string `""`; required non-empty string.
  - **Example and error behavior:** `UEsDBAo...`. Corrupt archive payloads return HTTP `400`.

- **Upload bundle (POST)** / **Replace bundle (PUT)** (`schema_registry_protobuf.bundle`)
  - **What it does:** Creates or replaces a multi-file **Protobuf** bundle on the broker.
  - **Default and allowed values:** Action buttons; disabled when **Bundle name** or **Bundle payload** is empty.
  - **Example and error behavior:** Click **Upload bundle (POST)**. Displays `Uploaded Protobuf bundle.` on success.

- **Inspect \<name\>** (`schemas.{name}`)
  - **What it does:** Fetches and displays a read-only built-in broker schema definition.
  - **Default and allowed values:** Action button per reported built-in schema name.
  - **Example and error behavior:** Click **Inspect actions**. Displays `No built-in schemas reported.` if the list returns empty.

#### Schema validations tab

- **New validation** (`new_validation`)
  - **What it does:** Clears the selected validation row and resets the form to defaults.
  - **Default and allowed values:** Action button; unlocks **Validation name** and resets `topics` to `"sensors/#"`.
  - **Example and error behavior:** Click **New validation** before adding another rule. No network call occurs.

- **Validation name** (`name`)
  - **What it does:** Sets the unique identifier for the validation rule.
  - **Default and allowed values:** Empty string `""`; required non-empty string, locked when editing an existing row.
  - **Example and error behavior:** `validate-sensors`. Leaving this empty disables **Create validation**.

- **Topics (comma-separated)** (`topics`)
  - **What it does:** Lists the MQTT topic filters whose published messages are checked by this rule.
  - **Default and allowed values:** `"sensors/#"`; comma-separated MQTT topic filter strings.
  - **Example and error behavior:** `sensors/#, telemetry/+`. Invalid topic filters return HTTP `400`.

- **Check type** (`checks[].type`)
  - **What it does:** Selects the schema format expected for payloads matching this validation rule.
  - **Default and allowed values:** `"json"`; allowed values are `avro`, `json`, and `protobuf`.
  - **Example and error behavior:** `protobuf`. Selecting `protobuf` reveals the **Protobuf message type** field.

- **Check schema name** (`checks[].schema`)
  - **What it does:** Names the registered schema in **Schema registry** used to validate payloads.
  - **Default and allowed values:** Empty string `""`; registered schema name string.
  - **Example and error behavior:** `sensor-v1`. Referencing an unregistered schema returns HTTP `400` or fails validation.

- **Protobuf message type** (`checks[].message_type`)
  - **What it does:** Names the specific **Protobuf** message definition inside the schema when **Check type** is `protobuf`.
  - **Default and allowed values:** Empty string `""`; optional message type name shown only for `protobuf`.
  - **Example and error behavior:** `Telemetry`. Unknown message types fail payload decoding at runtime.

- **Enable validation** (`enable`)
  - **What it does:** Controls whether the broker enforces this validation rule on matching published messages.
  - **Default and allowed values:** Checked (`true`); boolean `true` or `false`.
  - **Example and error behavior:** Checked (`true`). Unchecking saves the rule in **Disabled** state.

- **Create validation** / **Save validations** (`save_validation`)
  - **What it does:** Creates a new validation rule or saves the updated ordered list of rules.
  - **Default and allowed values:** Action button; disabled when **Validation name** is empty.
  - **Example and error behavior:** Click **Create validation**. Duplicate rule names return HTTP `409` or `400`.

- **Up** / **Down** (`order`)
  - **What it does:** Reorders validation rules to control evaluation priority.
  - **Default and allowed values:** Row buttons; **Up** is disabled on row `0`, and **Down** is disabled on the last row.
  - **Example and error behavior:** Click **Up**. Displays `Updated schema validation order.` on success.

- **Inspect** (`validation.{name}`)
  - **What it does:** Loads the validation rule into the editor and fetches its **Validation metrics**.
  - **Default and allowed values:** Row action button; queries `/api/v1/schema_validations/validation/{name}`.
  - **Example and error behavior:** Click **Inspect**. Displays `matched`, `succeeded`, and `failed` counters.

- **Enable** / **Disable** (`validation.{name}.enable`)
  - **What it does:** Toggles an existing validation rule between **Enabled** and **Disabled**.
  - **Default and allowed values:** Row action button; flips `enable` between `true` and `false`.
  - **Example and error behavior:** Click **Disable**. Mode A tenants receive the HTTP `403` notice.

- **Delete** (`validation.{name}.delete`)
  - **What it does:** Permanently removes the validation rule from the broker.
  - **Default and allowed values:** Row action button; deletes by validation name.
  - **Example and error behavior:** Click **Delete** to remove a test rule. Missing names return HTTP `404`.

- **Reset metrics** (`validation.{name}.metrics.reset`)
  - **What it does:** Resets **Validation metrics** (`matched`, `succeeded`, `failed`) to zero for the inspected rule.
  - **Default and allowed values:** Action button; visible in the **Validation metrics** card after clicking **Inspect**.
  - **Example and error behavior:** Click **Reset metrics**. Refreshes the metrics panel with zeroed counters.

### Advanced parameters

- **Validation strategy** (`strategy`)
  - **What it does:** Chooses whether a message must pass all configured checks or at least one check.
  - **Default and allowed values:** `"all_pass"`; allowed values are `all_pass` and `any_pass`.
  - **Example and error behavior:** `all_pass`. Invalid strategy values are rejected by schema validation.

- **On failure action** (`failure_action`)
  - **What it does:** Sets how the broker handles a message that fails schema validation.
  - **Default and allowed values:** `"drop"`; allowed values are `drop`, `ignore`, and `disconnect`.
  - **Example and error behavior:** `drop`. Selecting `disconnect` closes the publishing client's MQTT connection on failure.

- **Failure logging** -> **Log level** (`log_failure.level`)
  - **What it does:** Sets the log severity recorded when a payload fails validation.
  - **Default and allowed values:** `"warning"`; allowed values are `warning`, `error`, and `debug`.
  - **Example and error behavior:** `warning`. Unsupported log levels are rejected by schema validation.

- **Checks JSON override** (`checks_json`)
  - **What it does:** Overrides the single-check form fields with a raw JSON array of multiple validation checks.
  - **Default and allowed values:** Empty string `""`; optional JSON array string.
  - **Example and error behavior:** `[{"type":"json","schema":"sensor-v1"}]`. Invalid JSON falls back to the single-check form fields.
