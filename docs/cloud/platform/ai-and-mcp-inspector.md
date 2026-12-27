---
title: "AI and MCP inspector"
description: "Inspect MCP tools and AI integration endpoints in the console."
---

# AI and MCP inspector

Use this guide to manage AI providers, configure completion profiles, query models, and run MCP tools from your browser.

An **AI provider** stores credentials for a language model service, and a **completion profile** pairs a provider with model settings.

The **MCP inspector** sends Model Context Protocol requests so an operator can list and run broker tools interactively.

![Platform services flow for AI providers, MCP inspector, queues, streams, and gateways](../assets/svg/ai-mcp-and-gateways-flow.svg)

_Overview: Platform services connect the browser console to AI providers, MCP tools, queues, streams, and protocol gateways._

## Steps

1. In the left navigation sidebar, click **Platform**, then click **AI & MCP**.
2. Click **Create provider** to open the **Create provider** drawer.
3. Enter `s08a_openai` in **Provider name**.
4. Keep `openai` selected in **Provider type**.
5. Enter your provider secret in **API key**.
6. Enter `https://api.openai.com/v1` in **Endpoint**.
7. Enter `https://api.openai.com/v1` in **Base URL**.
8. Click **Submit provider** to send the configuration to the broker.
9. Click **Cancel** to close the drawer if the broker returns an alert banner.
10. Click **Advanced parameters** under **Query AI models** to inspect query fields.
11. Click the **MCP inspector** tab to load available broker tools.
12. Enter `broker_status` in **Search MCP tools**.
13. Click **Select broker_status** in the tool table.
14. Keep `{}` in **Tool arguments (JSON)**.
15. Click **Run tool** to execute the selected tool.

![AI and MCP page showing Platform AI and MCP in the left navigation sidebar](../assets/screenshots/s08a/ai-and-mcp-inspector-step-01.png)

_Step 1: Open AI & MCP from the Platform section in the left navigation sidebar._

![Create provider drawer with Advanced parameters expanded and provider fields filled](../assets/screenshots/s08a/ai-and-mcp-inspector-step-02.png)

_Step 2: Fill the provider fields inside the Create provider drawer._

![Validation alert banner showing HTTP 400 when AI providers are disabled on the broker](../assets/screenshots/s08a/ai-and-mcp-inspector-step-03.png)

_Step 3: Review the validation alert and expanded Query AI models parameters._

![MCP inspector tab showing the live list of broker tools](../assets/screenshots/s08a/ai-and-mcp-inspector-step-04.png)

_Step 4: Switch to the MCP inspector tab to list live broker tools._

## Check the result

After clicking **Run tool**, the JSON result block displays the live response from the broker.

If you create a provider on a broker without AI provider support, an alert shows `Validation refused write (HTTP 400): ai providers are not available in this broker`.

On shared Mode A deployments, AI routes return `Dedicated deployment required on Mode A (HTTP 403): <message>`.

On Mode A deployments, MCP listing returns `Mode A tenant isolation restricts MCP (HTTP 403): <message>`.

Running `subscribe_collect` on Mode A returns `Mode A dedicated-deployment restriction for subscribe_collect (HTTP 403): <message>`.

Users with the `org:member` role see `Admin role (org:admin) required to run MCP tools.`, and **Run tool** stays disabled.

![MCP inspector showing live JSON output from running the broker_status tool](../assets/screenshots/s08a/ai-and-mcp-inspector-step-05.png)

_Step 5: Confirm the live JSON output block appears below Tool arguments (JSON)._

## Every option on this screen

### Main settings

- **Option label and key:** **Refresh** (`refresh`).
- **What it does:** Reloads the **AI providers** table and the **Completion profiles** table from the broker.
- **Default and allowed values:** Button; always enabled on the **AI providers & completion profiles** tab.
- **Example and error behavior:** Example: click **Refresh** after adding a provider. HTTP `403` displays the Mode A or permission alert.

- **Option label and key:** **Create provider** (`create_provider`).
- **What it does:** Opens the **Create provider** drawer to register a new AI provider on the broker.
- **Default and allowed values:** Button; initializes **Provider type** to `openai`.
- **Example and error behavior:** Example: click **Create provider** to add `s08a_openai`. Validation errors appear in the alert banner after submit.

- **Option label and key:** **Create completion profile** (`create_completion_profile`).
- **What it does:** Opens the **Create completion profile** drawer to bind a provider, model, and prompt settings.
- **Default and allowed values:** Button; opens an empty profile form.
- **Example and error behavior:** Example: click **Create completion profile** to create `support_summary`. Validation errors appear in the alert banner after submit.

- **Option label and key:** **Filter providers** (`filter_providers`).
- **What it does:** Filters the **AI providers** table by matching text in the browser.
- **Default and allowed values:** Empty text input; matches any substring in visible columns.
- **Example and error behavior:** Example: `openai`. No error occurs when zero rows match; the table shows `No AI providers configured.`.

- **Option label and key:** **Filter completion profiles** (`filter_profiles`).
- **What it does:** Filters the **Completion profiles** table by matching text in the browser.
- **Default and allowed values:** Empty text input; matches any substring in visible columns.
- **Example and error behavior:** Example: `gpt-4o`. No error occurs when zero rows match; the table shows `No completion profiles configured.`.

- **Option label and key:** **Query models** (`query_models`).
- **What it does:** Sends the parameters in **Query AI models** to list models supported by a provider.
- **Default and allowed values:** Button; sends the current **Advanced parameters** object to `POST /api/v1/ai/models`.
- **Example and error behavior:** Example: click **Query models** with `openai` selected. Missing credentials return `Validation refused write (HTTP 400): <message>`.

- **Option label and key:** **Refresh tools** (`refresh_tools`).
- **What it does:** Sends an MCP `tools/list` JSON-RPC request to reload available broker tools.
- **Default and allowed values:** Button; visible on the **MCP inspector** tab.
- **Example and error behavior:** Example: click **Refresh tools** after connecting a deployment. Mode A returns `Mode A tenant isolation restricts MCP (HTTP 403): <message>`.

- **Option label and key:** **Search MCP tools** (`mcp_search`).
- **What it does:** Filters the MCP tools table by tool name or description in the browser.
- **Default and allowed values:** Empty text input; matches any substring.
- **Example and error behavior:** Example: `broker_status`. Zero matches display `No MCP tools returned.`.

- **Option label and key:** **Select** (`mcp_tool`).
- **What it does:** Selects an MCP tool row and opens the **Tool arguments (JSON)** editor for that tool.
- **Default and allowed values:** Row button labeled **Select `<tool_name>`**; resets arguments to `{}`.
- **Example and error behavior:** Example: click **Select broker_status**. Choosing another tool clears the previous tool result.

- **Option label and key:** **Tool arguments (JSON)** (`mcp_arguments`).
- **What it does:** Holds the JSON object passed as `arguments` in the MCP `tools/call` request.
- **Default and allowed values:** JSON text editor; defaults to `{}` and requires a JSON object.
- **Example and error behavior:** Example: `{}`. Non-JSON text shows `Invalid JSON arguments: <syntax error>`, and arrays show `Invalid JSON arguments: expected a JSON object.`.

- **Option label and key:** **Run tool** (`run_tool`).
- **What it does:** Executes the selected MCP tool with the JSON arguments and prints the response.
- **Default and allowed values:** Button; enabled for `org:admin` users when a tool is selected and idle.
- **Example and error behavior:** Example: click **Run tool** for `broker_status`. A JSON-RPC error shows `JSON-RPC error (<code>): <message>`.

### Advanced parameters

- **Option label and key:** **Provider name** (`name`).
- **What it does:** Sets the unique identifier for an AI provider or a completion profile.
- **Default and allowed values:** Required text string; must be non-empty when creating a resource.
- **Example and error behavior:** Example: `s08a_openai`. Duplicate or invalid names return `Validation refused write (HTTP 400): <message>`.

- **Option label and key:** **Provider type** (`type`).
- **What it does:** Selects the AI vendor protocol used by the provider or model query.
- **Default and allowed values:** Dropdown with `openai` (default), `anthropic`, `gemini`, and `ollama`.
- **Example and error behavior:** Example: `openai`. Unsupported provider types fail broker validation with HTTP `400`.

- **Option label and key:** **API key** (`api_key`).
- **What it does:** Stores the authentication secret sent to the external AI provider.
- **Default and allowed values:** Optional text string; blank by default.
- **Example and error behavior:** Example: `sk-example-placeholder`. Invalid credentials fail upstream model queries with HTTP `400`.

- **Option label and key:** **Endpoint** (`endpoint`).
- **What it does:** Sets the API endpoint URL for provider requests or model discovery.
- **Default and allowed values:** Optional text string; blank by default.
- **Example and error behavior:** Example: `https://api.openai.com/v1`. Unreachable URLs return an error when querying models.

- **Option label and key:** **Base URL** (`base_url`).
- **What it does:** Overrides the base HTTP URL for compatible OpenAI or local model servers.
- **Default and allowed values:** Optional text string; blank by default.
- **Example and error behavior:** Example: `https://api.openai.com/v1`. Malformed URLs trigger HTTP `400` on save.

- **Option label and key:** **Submit provider** (`submit_provider`).
- **What it does:** Saves a new provider or updates an existing provider on the broker.
- **Default and allowed values:** Drawer footer button; labeled **Submit provider** on create and **Save provider** on edit.
- **Example and error behavior:** Example: click **Submit provider**. On a broker without AI providers enabled, HTTP `400` displays `ai providers are not available in this broker`.

- **Option label and key:** **Provider name (profile)** (`provider_name`).
- **What it does:** Links a completion profile to an existing configured AI provider.
- **Default and allowed values:** Text string matching a provider name; blank by default.
- **Example and error behavior:** Example: `s08a_openai`. Referencing a missing provider fails with HTTP `400`.

- **Option label and key:** **Model** (`model`).
- **What it does:** Names the specific language model invoked by the completion profile.
- **Default and allowed values:** Text string; blank by default.
- **Example and error behavior:** Example: `gpt-4o-mini`. Empty or unknown models fail broker validation with HTTP `400`.

- **Option label and key:** **System prompt** (`system_prompt`).
- **What it does:** Sets the default instruction text prepended to every completion request using this profile.
- **Default and allowed values:** Optional text string; blank by default.
- **Example and error behavior:** Example: `Summarize MQTT sensor alerts in one sentence.`. No client error occurs for plain text.

- **Option label and key:** **Max tokens** (`max_tokens`).
- **What it does:** Limits the maximum number of output tokens generated per completion.
- **Default and allowed values:** Integer with minimum `1`; blank by default.
- **Example and error behavior:** Example: `512`. Values below `1` fail broker schema validation with HTTP `400`.

- **Option label and key:** **Temperature** (`temperature`).
- **What it does:** Controls response randomness, where lower values produce more deterministic output.
- **Default and allowed values:** Number from `0` to `2`; blank by default.
- **Example and error behavior:** Example: `0.2`. Values outside `0` to `2` fail validation with HTTP `400`.

- **Option label and key:** **Submit profile** (`submit_profile`).
- **What it does:** Saves a new completion profile or updates an existing profile on the broker.
- **Default and allowed values:** Drawer footer button; labeled **Submit profile** on create and **Save profile** on edit.
- **Example and error behavior:** Example: click **Submit profile**. Validation errors appear in the alert banner with HTTP `400`.
