---
title: "Visual flow designer"
description: "Build message routing pipelines in the visual flow designer."
---

# Visual flow designer

Use this guide to build, edit, preview, and apply MQTT data pipelines on a visual canvas.

A data flow connects an incoming **Source** topic to an **SQL** **Rule** and an outgoing **Action** sink.

![End-to-end MQTT data integration flow](../assets/svg/data-integration-flow.svg)

_Overview: Data moves from an MQTT device through a Source node, an SQL Rule node, and an Action sink._

## Steps

1. In the left navigation sidebar, click **Integration**, then click **Flow designer**.
2. Click **Add source** in the top toolbar to place a **Source 1** node.
3. Click **Add rule** in the top toolbar to place a **Rule 1** node.
4. Click **Add action** in the top toolbar to place an **Action 1** node.
5. Connect the right handle of **Source 1** to the left handle of **Rule 1**.
6. Connect the right handle of **Rule 1** to the left handle of **Action 1**.
7. Click the **Source 1** card to open its node settings drawer.
8. Enter a node name in **Label**.
9. Select a state in **Status**.
10. Select a source protocol in **Source kind**.
11. Enter a subscription pattern in **Topic filter**.
12. Click **Done** to save your node edits on the canvas.
13. Click **Preview changes** to inspect the three-phase **Flow sync plan**.
14. Click **Confirm apply** in the drawer to apply the flow.

![Flow designer page showing Integration Flow designer in the left navigation sidebar](../assets/screenshots/s07a/visual-flow-designer-step-01.png)

_Step 1: Open Flow designer from the Integration section in the left navigation sidebar._

![Flow designer canvas with connected nodes and the Source 1 settings drawer open](../assets/screenshots/s07a/visual-flow-designer-step-02.png)

_Step 2: Connect Source, Rule, and Action nodes, then edit node fields in the settings drawer._

![Flow sync plan drawer showing three-phase broker operations before applying](../assets/screenshots/s07a/visual-flow-designer-step-03.png)

_Step 3: Click Preview changes to review the three-phase Flow sync plan._

## Check the result

After clicking **Confirm apply** or **Apply flow**, the **Flow sync plan** drawer updates each operation line with `— succeeded`.

If an operation fails, its line shows `— failed` and remaining operations show `— skipped`.

In tenant-scoped Mode A, a status banner notes that sources return HTTP `403` and only rules and actions appear.

![Flow sync plan drawer showing succeeded broker operations after applying the flow](../assets/screenshots/s07a/visual-flow-designer-step-04.png)

_Step 4: Confirm each operation shows succeeded in the Flow sync plan drawer._

## Every option on this screen

### Main settings

- **Option label and key:** **Add source** (`add_source`).
- **What it does:** Adds a new Source node card to the canvas for incoming MQTT, bridge, or webhook data.
- **Default and allowed values:** Creates `source-N` with label `Source N`, `mqtt` kind, `sensors/+/telemetry` topic filter, and `Connected` status.
- **Example and error behavior:** Example: click **Add source** once to place **Source 1**. No validation error occurs on add.

- **Option label and key:** **Add rule** (`add_rule`).
- **What it does:** Adds a new Rule node card to filter and transform incoming messages with SQL.
- **Default and allowed values:** Creates `rule-N` with label `Rule N`, `Active` status, and default SQL `SELECT payload FROM "sensors/+/telemetry"`.
- **Example and error behavior:** Example: click **Add rule** once to place **Rule 1**. No validation error occurs on add.

- **Option label and key:** **Add action** (`add_action`).
- **What it does:** Adds a new Action node card to send matched messages to a topic or external sink.
- **Default and allowed values:** Creates `action-N` with label `Action N`, `republish` kind, `alerts/processed` target, and `Active` status.
- **Example and error behavior:** Example: click **Add action** once to place **Action 1**. No validation error occurs on add.

- **Option label and key:** **Preview changes** (`preview_changes`).
- **What it does:** Opens **Flow sync plan** to show pending Phase 1, Phase 2, and Phase 3 API operations.
- **Default and allowed values:** Always enabled; shows `No pending changes.` when the canvas matches the broker state.
- **Example and error behavior:** Example: click **Preview changes** after adding nodes. Graph cycles or missing SQL `FROM` clauses display an alert.

- **Option label and key:** **Apply flow** (`apply_flow`).
- **What it does:** Validates the graph and runs the three-phase sync plan against the broker integration endpoints.
- **Default and allowed values:** Enabled whenever no apply request is in flight (`applying` is false).
- **Example and error behavior:** Example: click **Apply flow** to create or update nodes. Validation or HTTP errors appear in the alert banner.

- **Option label and key:** **Connect edge** (`edges`).
- **What it does:** Links a source or rule output handle to a rule or action input handle.
- **Default and allowed values:** Animated edge connecting `source` handle on the right to `target` handle on the left.
- **Example and error behavior:** Example: connect `source-1` to `rule-1`. Creating a loop triggers `Cycle detected in flow graph involving "<id>".`.

- **Option label and key:** **Label** (`label`).
- **What it does:** Sets the display name shown on the node card and sent as the rule or resource name.
- **Default and allowed values:** Text string; defaults to `Source N`, `Rule N`, or `Action N`.
- **Example and error behavior:** Example: `Plant MQTT Feed`. Clearing the label falls back to the node ID during sync.

- **Option label and key:** **Status** (`status`).
- **What it does:** Sets the node state badge and controls whether the synced resource is enabled on the broker.
- **Default and allowed values:** Dropdown with `Active`, `Connected`, `Paused`, `Disabled`, `Degraded`, and `Error`. Setting `Disabled` sets `enable` to `false`.
- **Example and error behavior:** Example: `Connected`. Selecting `Disabled` disables the rule, source, or action when applied.

- **Option label and key:** **Source kind** (`sourceKind`).
- **What it does:** Selects the ingestion protocol for a Source node.
- **Default and allowed values:** Dropdown with `mqtt` (default), `bridge`, and `webhook`.
- **Example and error behavior:** Example: `mqtt`. Unsupported values are rejected when syncing to `/api/v1/sources`.

- **Option label and key:** **Topic filter** (`topicFilter`).
- **What it does:** Specifies the MQTT topic pattern that the Source node listens to, supporting `+` and `#` wildcards.
- **Default and allowed values:** Text string; defaults to `sensors/+/telemetry`.
- **Example and error behavior:** Example: `factory/+/temperature`. Empty or mismatched filters cause rules to receive no matching messages.

- **Option label and key:** **SQL** (`sql`).
- **What it does:** Defines the SQL query that selects fields and filters messages from a topic or source.
- **Default and allowed values:** Multi-line text; defaults to `SELECT payload FROM "sensors/+/telemetry"`.
- **Example and error behavior:** Example: `SELECT payload.temp FROM "sensors/+/telemetry"`. Missing `FROM` triggers `Rule "<label>" (<id>) is missing a valid SQL FROM clause.`.

- **Option label and key:** **Action kind** (`actionKind`).
- **What it does:** Selects how the Action node delivers processed messages.
- **Default and allowed values:** Dropdown with `republish` (default), `sink`, and `console`.
- **Example and error behavior:** Example: `republish`. Invalid action types fail broker validation when syncing to `/api/v1/actions`.

- **Option label and key:** **Target** (`target`).
- **What it does:** Sets the destination MQTT topic or connector target name for the Action node.
- **Default and allowed values:** Text string; defaults to `alerts/processed`.
- **Example and error behavior:** Example: `alerts/high-temp`. An invalid topic target fails broker action validation on apply.

- **Option label and key:** **Delete node** (`delete_node`).
- **What it does:** Removes the selected node and its connected edges from the canvas.
- **Default and allowed values:** Danger button shown in the node settings drawer footer.
- **Example and error behavior:** Example: click **Delete node** to drop a node. Applying afterwards sends `DELETE` in Phase 2 or Phase 3.

- **Option label and key:** **Done** (`done`).
- **What it does:** Closes the node settings drawer while keeping all edits on the canvas.
- **Default and allowed values:** Primary button in the node settings drawer footer.
- **Example and error behavior:** Example: click **Done** after editing **Label**. No error occurs because edits stay local until **Apply flow**.

- **Option label and key:** **Close** (`close`).
- **What it does:** Dismisses the **Flow sync plan** drawer without applying pending changes.
- **Default and allowed values:** Secondary button in the **Flow sync plan** drawer footer.
- **Example and error behavior:** Example: click **Close** after reviewing the diff list. No broker requests are sent.

- **Option label and key:** **Confirm apply** (`confirm_apply`).
- **What it does:** Executes the previewed three-phase operations in **Flow sync plan** against the broker API.
- **Default and allowed values:** Primary button; disabled when applying, when a validation error exists, or when zero operations are pending.
- **Example and error behavior:** Example: click **Confirm apply** with pending operations. Any HTTP failure halts later operations as `skipped`.

### Advanced parameters

None on this screen.
