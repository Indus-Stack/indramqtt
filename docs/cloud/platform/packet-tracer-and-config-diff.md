---
title: "Packet tracer and config diff"
description: "Trace MQTT packets and compare broker configuration revisions."
---

# Packet tracer and config diff

Use this guide to capture live MQTT packet logs and manage runtime configuration sections on a dedicated BYOC deployment.

A **packet trace** records matching MQTT control packets and payloads for a specific client ID, topic filter, or IP address.

A **configuration snapshot** saves a versioned copy of broker settings so operators can inspect changes and roll back safely.

```mermaid
flowchart LR
    A["Tracer and config"] --> B["Packet trace (client, topic, or IP)"]
    B --> C["View live trace log"]
    A --> D["Config diff and history"]
    D --> E["Inspect section snapshot"]
    E --> F["Apply live hot reload"]
```

## Steps

1. In the left navigation sidebar, click **Platform**, then click **Tracer & config**.
2. Click **New trace** to open the **Create packet trace** drawer.
3. Enter `s08c_trace_1` in **Trace name**.
4. Select `topic` in **Trace by**.
5. Enter `sensors/#` in **Target (topic)**.
6. Click **Advanced parameters** to expand optional trace log settings.
7. Click **Create trace** to start the packet trace on the broker.
8. Click **View log** on the `s08c_trace_1` row to open **Trace log**.
9. Click the **Config diff & history** tab to open **Configuration and diff**.
10. Click the **Alarm** section tab to inspect `/api/v1/configs/alarm`.
11. Click **Apply reload** to test live hot reload on the broker.

![Tracer and config page showing Platform Tracer and config in the left navigation sidebar](../assets/screenshots/s08c/packet-tracer-and-config-diff-step-01.png)

_Step 1: Open Tracer & config from the Platform section in the left navigation sidebar._

![Create packet trace drawer with Trace name, Trace by, Target, and expanded Advanced parameters](../assets/screenshots/s08c/packet-tracer-and-config-diff-step-02.png)

_Step 2: Fill the trace filter fields and expand Advanced parameters inside Create packet trace._

![Running s08c_trace_1 row and Trace log output panel](../assets/screenshots/s08c/packet-tracer-and-config-diff-step-03.png)

_Step 3: Click View log on the running trace row to inspect Trace log output._

## Check the result

After clicking **Create trace**, the traces table lists `s08c_trace_1` with status `running` and **Global tracing** shows `Enabled`.

After clicking **View log**, the **Trace log** panel displays log metadata and read-only output capped at `65536` characters.

Packet tracing and runtime configuration updates require a dedicated BYOC deployment.

On shared Mode A deployments, the page shows an HTTP `403` notice because tenant isolation blocks cluster-wide tracing and config writes.

Not verified: see failure record. Clicking **Apply reload** returns `HTTP 415` when the request omits a JSON body, and **Preview diff** returns `HTTP 422`.

Not verified: see failure record. The **History & rollback** table renders empty when the broker returns `versions` instead of `data`.

![Config diff and history tab showing Alarm parameters and the live HTTP 415 reload notice](../assets/screenshots/s08c/packet-tracer-and-config-diff-step-04.png)

_Step 4: Switch to Config diff & history, select Alarm, and review section parameters and live notices._

## Every option on this screen

### Main settings

- **Option label and key:** **Enable global tracing** / **Disable global tracing** (`enable`).
- **What it does:** Toggles global packet tracing on or off across the dedicated BYOC broker node.
- **Default and allowed values:** Button; defaults to `Disabled` (`false`), switching between `true` and `false`.
- **Example and error behavior:** Example: click **Enable global tracing**. Mode A deployments display the HTTP `403` BYOC-only notice.

- **Option label and key:** **New trace** (`new_trace`).
- **What it does:** Opens the **Create packet trace** drawer to configure a new filtered packet trace.
- **Default and allowed values:** Primary button; disabled while another trace request is in flight.
- **Example and error behavior:** Example: click **New trace** to create `s08c_trace_1`. Empty required fields block submission.

- **Option label and key:** **Clear all** (`clear_all`).
- **What it does:** Deletes every configured packet trace from the broker and clears the active log preview.
- **Default and allowed values:** Danger button; disabled when no traces exist or a request is running.
- **Example and error behavior:** Example: click **Clear all** after finishing diagnostics. API errors appear in the top alert banner.

- **Option label and key:** **Filter traces** (`filter_traces`).
- **What it does:** Filters the packet traces table in the browser by matching text across visible columns.
- **Default and allowed values:** Empty text input; accepts any substring.
- **Example and error behavior:** Example: `sensors`. Zero matching rows display `No packet traces configured.`.

- **Option label and key:** **Trace name** (`name`).
- **What it does:** Assigns a unique identifier to the packet trace rule.
- **Default and allowed values:** Empty text input; required non-empty string.
- **Example and error behavior:** Example: `s08c_trace_1`. Blank input shows `Trace name and target value are required.`.

- **Option label and key:** **Trace by** (`type`).
- **What it does:** Chooses which MQTT connection or message attribute the trace matches.
- **Default and allowed values:** Dropdown defaulting to `clientid`; allowed values are `clientid`, `topic`, and `ip_address`.
- **Example and error behavior:** Example: `topic`. Changing the selection updates the target label and placeholder.

- **Option label and key:** **Target (clientid)** (`clientid`).
- **What it does:** Matches packets sent or received by one specific MQTT client identifier.
- **Default and allowed values:** Empty text input; required non-empty string when **Trace by** is `clientid`.
- **Example and error behavior:** Example: `client-1`. Blank input shows `Trace name and target value are required.`.

- **Option label and key:** **Target (topic)** (`topic`).
- **What it does:** Matches MQTT publish packets whose topic matches the filter, including `+` and `#` wildcards.
- **Default and allowed values:** Empty text input; required non-empty topic filter when **Trace by** is `topic`.
- **Example and error behavior:** Example: `sensors/#`. Blank input shows `Trace name and target value are required.`.

- **Option label and key:** **Target (ip_address)** (`ip_address`).
- **What it does:** Matches MQTT packets originating from one client IPv4 or IPv6 address.
- **Default and allowed values:** Empty text input; required non-empty IP address string when **Trace by** is `ip_address`.
- **Example and error behavior:** Example: `192.0.2.10`. Blank input shows `Trace name and target value are required.`.

- **Option label and key:** **Create trace** (`create_trace`).
- **What it does:** Submits the trace definition and optional advanced parameters to start capturing packets.
- **Default and allowed values:** Primary drawer button; disabled while a trace request is in flight.
- **Example and error behavior:** Example: click **Create trace**. Missing name or target shows `Trace name and target value are required.`.

- **Option label and key:** **Stop** (`stop_trace`).
- **What it does:** Halts an active packet trace while keeping its captured log file on the broker.
- **Default and allowed values:** Row action button; disabled when the trace status is already `stopped`.
- **Example and error behavior:** Example: click **Stop** on `s08c_trace_1`. API failures appear in the alert banner.

- **Option label and key:** **View log** (`view_log`).
- **What it does:** Fetches trace metadata and log lines and renders them inside **Trace log**.
- **Default and allowed values:** Row action button; enabled when no request is in flight.
- **Example and error behavior:** Example: click **View log** on `s08c_trace_1`. Unavailable logs show an error banner.

- **Option label and key:** **Download** (`download_trace`).
- **What it does:** Downloads the raw trace log text and previews up to `65536` characters in **Trace log**.
- **Default and allowed values:** Row action button; enabled when no request is in flight.
- **Example and error behavior:** Example: click **Download**. Larger logs show `Preview capped at 65536 characters.`.

- **Option label and key:** **Delete** (`delete_trace`).
- **What it does:** Removes the selected packet trace rule and clears its preview if open.
- **Default and allowed values:** Danger row button; enabled when no request is in flight.
- **Example and error behavior:** Example: click **Delete** on `s08c_trace_1`. API failures appear in the alert banner.

- **Option label and key:** **All configs** (`configs`).
- **What it does:** Loads the full combined broker configuration document from `/api/v1/configs`.
- **Default and allowed values:** Section tab button; disables **Reset defaults** when selected.
- **Example and error behavior:** Example: click **All configs**. Read errors show the HTTP status banner.

- **Option label and key:** **Global zone** (`global_zone`).
- **What it does:** Loads global MQTT protocol limits and garbage-collection settings from `/api/v1/configs/global_zone`.
- **Default and allowed values:** Section tab button; always selectable on **Config diff & history**.
- **Example and error behavior:** Example: click **Global zone**. Read errors show the HTTP status banner.

- **Option label and key:** **Broker** (`broker`).
- **What it does:** Loads core broker routing and session settings from `/api/v1/configs/broker`.
- **Default and allowed values:** Section tab button; selected by default when opening **Config diff & history**.
- **Example and error behavior:** Example: click **Broker**. Unsupported writes return an HTTP `400` error banner.

- **Option label and key:** **Log** (`log`).
- **What it does:** Loads broker logging level and handler settings from `/api/v1/configs/log`.
- **Default and allowed values:** Section tab button; always selectable on **Config diff & history**.
- **Example and error behavior:** Example: click **Log**. Read errors show the HTTP status banner.

- **Option label and key:** **Sysmon** (`sysmon`).
- **What it does:** Loads system monitor thresholds from `/api/v1/configs/sysmon`.
- **Default and allowed values:** Section tab button; always selectable on **Config diff & history**.
- **Example and error behavior:** Example: click **Sysmon**. Read errors show the HTTP status banner.

- **Option label and key:** **Sys topics** (`sys_topics`).
- **What it does:** Loads `$SYS` metric publishing settings from `/api/v1/configs/sys_topics`.
- **Default and allowed values:** Section tab button; always selectable on **Config diff & history**.
- **Example and error behavior:** Example: click **Sys topics**. Read errors show the HTTP status banner.

- **Option label and key:** **Alarm** (`alarm`).
- **What it does:** Loads broker alarm threshold settings such as `size_limit` from `/api/v1/configs/alarm`.
- **Default and allowed values:** Section tab button; always selectable on **Config diff & history**.
- **Example and error behavior:** Example: click **Alarm**. Unsupported section writes return `HTTP 400`.

- **Option label and key:** **Dashboard** (`dashboard`).
- **What it does:** Loads broker dashboard configuration settings from `/api/v1/configs/dashboard`.
- **Default and allowed values:** Section tab button; always selectable on **Config diff & history**.
- **Example and error behavior:** Example: click **Dashboard**. Read errors show the HTTP status banner.

- **Option label and key:** **Preview diff** (`preview_diff`). Not verified: see failure record.
- **What it does:** Compares baseline and edited section values and displays removals and additions side by side.
- **Default and allowed values:** Header button; enabled when no request is in flight.
- **Example and error behavior:** Example: click **Preview diff**. Live API returns `HTTP 422` because `snapshot` is missing.

- **Option label and key:** **Apply reload** (`apply_reload`). Not verified: see failure record.
- **What it does:** Sends a hot-reload request so saved broker configuration changes take effect without restart.
- **Default and allowed values:** Primary header button; enabled when no request is in flight.
- **Example and error behavior:** Example: click **Apply reload**. Live API returns `HTTP 415` or `HTTP 400` when body is empty.

- **Option label and key:** **Reset defaults** (`reset_defaults`).
- **What it does:** Resets the active `rootname` configuration section back to broker default values.
- **Default and allowed values:** Danger button; disabled when **All configs** is selected or loading.
- **Example and error behavior:** Example: click **Reset defaults** on **Alarm**. Errors show the HTTP status banner.

- **Option label and key:** **Save section** (`save_section`).
- **What it does:** Writes edited **SchemaForm** parameter values to the selected configuration section endpoint.
- **Default and allowed values:** Primary button; disabled while loading or saving.
- **Example and error behavior:** Example: click **Save section**. Unsupported fields return `HTTP 400` in the alert banner.

- **Option label and key:** **Restore actor** (`actor`).
- **What it does:** Records an optional operator identifier when restoring a configuration history snapshot.
- **Default and allowed values:** Empty text input with placeholder `operator@example.com`; optional string.
- **Example and error behavior:** Example: `operator@example.com`. Blank input omits `actor` from the restore request.

- **Option label and key:** **Filter history** (`filter_history`).
- **What it does:** Filters **History & rollback** rows in the browser by matching text across snapshot columns.
- **Default and allowed values:** Empty text input; matches any substring.
- **Example and error behavior:** Example: `alarm`. Zero rows show `No configuration snapshots recorded.`.

- **Option label and key:** **Inspect** (`inspect_snapshot`). Not verified: see failure record.
- **What it does:** Fetches the full JSON payload for one historical snapshot `id` and displays it below the table.
- **Default and allowed values:** Row action button; enabled when history rows are populated.
- **Example and error behavior:** Example: click **Inspect** on snapshot `155`. History table renders empty when API returns `versions`.

- **Option label and key:** **Restore** (`restore_snapshot`). Not verified: see failure record.
- **What it does:** Restores broker configuration to the selected snapshot `id` and reloads the active section.
- **Default and allowed values:** Primary row button; enabled when history rows are populated.
- **Example and error behavior:** Example: click **Restore** on snapshot `155`. History table renders empty when API returns `versions`.

### Advanced parameters

- **Option label and key:** **Start at** (`start_at`).
- **What it does:** Sets the optional start timestamp in Unix epoch seconds for packet trace capture.
- **Default and allowed values:** Empty integer input; optional Unix epoch seconds.
- **Example and error behavior:** Example: `1797900000`. Non-integer input is rejected by schema validation.

- **Option label and key:** **End at** (`end_at`).
- **What it does:** Sets the optional stop timestamp in Unix epoch seconds for packet trace capture.
- **Default and allowed values:** Empty integer input; optional Unix epoch seconds.
- **Example and error behavior:** Example: `1797903600`. Values earlier than **Start at** are rejected by the broker.

- **Option label and key:** **Formatter** (`formatter`).
- **What it does:** Selects the output format used for captured packet trace log lines.
- **Default and allowed values:** Dropdown defaulting to `text`; allowed values are `text` and `json`.
- **Example and error behavior:** Example: `json`. Unselected fields omit `formatter` and use `text`.

- **Option label and key:** **Encode mode** (`encode_mode`).
- **What it does:** Sets the encoding format applied to raw packet bytes in trace logs.
- **Default and allowed values:** Optional dropdown; allowed values are `text`, `hex`, and `base64`.
- **Example and error behavior:** Example: `hex`. Invalid options cannot be selected from the dropdown.

- **Option label and key:** **Payload encode** (`payload_encode`).
- **What it does:** Controls whether MQTT publish payloads appear as text, hex, or hidden in trace logs.
- **Default and allowed values:** Optional dropdown; allowed values are `text`, `hex`, and `hidden`.
- **Example and error behavior:** Example: `hidden`. Selecting `hidden` masks sensitive message payloads in trace output.

- **Option label and key:** **Level** (`level`).
- **What it does:** Sets the minimum log severity recorded by the packet tracer.
- **Default and allowed values:** Optional dropdown; allowed values are `debug`, `info`, `warn`, and `error`.
- **Example and error behavior:** Example: `info`. Leaving it unselected uses the broker default level.

- **Option label and key:** **Max size** (`max_size`).
- **What it does:** Caps the maximum trace log file size before capture stops or rotates.
- **Default and allowed values:** Empty integer input; minimum allowed value is `1`.
- **Example and error behavior:** Example: `1048576`. Values below `1` fail validation.

- **Option label and key:** **Size limit** (`size_limit`).
- **What it does:** Sets the active section numeric parameter inside **Config diff & history** `SchemaForm` panels.
- **Default and allowed values:** Number input; defaults to `1000` on **Alarm**.
- **Example and error behavior:** Example: `1000`. Unsupported section writes show an HTTP `400` error banner.
