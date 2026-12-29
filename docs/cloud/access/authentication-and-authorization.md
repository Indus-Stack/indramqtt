---
title: "Authentication and authorization"
description: "Configure MQTT client authentication and ACL authorization."
---

# Authentication and authorization

Use this guide to order authentication providers, manage built-in users, and configure fail-closed authorization rules in the console.

Authentication verifies client identity during MQTT `CONNECT` using a prioritized chain of authenticators.

Authorization checks each `PUBLISH` and `SUBSCRIBE` packet against ordered sources and defaults to `no_match: deny`.

![MQTT authentication chain and authorization pipeline diagram](../assets/svg/authn-authz-pipeline.svg)

## Steps

1. Click **Access** in the left navigation sidebar.
2. Click **Authentication**.
3. Click **Add authenticator** on the **AuthN chain** tab to open the authenticator drawer.
4. Choose **Mechanism** (`password_based`, `jwt`, `scram`, or `cinfo`).
5. Choose **Backend** (`built_in_database`, `http`, `postgresql`, `mysql`, or `redis`).
6. Toggle **Enable** on.
7. Click **Save authenticator** to append the provider to the chain.
8. Click **Move up**, **Move down**, **Status**, **Reset metrics**, **Edit**, or **Delete** on any authenticator row.
9. Click **Advanced parameters** under **AuthN chain**.
10. Set **No match action** and **Deny action**.
11. Click **Save AuthN settings**.
12. Click **Reset node cache** to clear cached authentication decisions across cluster nodes.
13. Click the **Built-in users** tab.
14. Type an **Authenticator ID**.
15. Click **Load users**.
16. Fill **User ID**, **Password**, and **Superuser**.
17. Click **Create built-in user** or **Update built-in user**.
18. Paste a JSON array into **Import users JSON**.
19. Click **Import users** to bulk-load accounts.
20. Click the **Tenant MQTT users** tab.
21. Enter **Tenant namespace**, **MQTT username**, and **MQTT password**.
22. Click **Create tenant user**.
23. Click **Access** in the left navigation sidebar.
24. Click **Authorization**.
25. Click **Add source**.
26. Pick **Source type** and **Max rules**.
27. Click **Save source**.
28. Click **Up**, **Down**, **Status**, **Reset metrics**, **Edit**, or **Delete** on any source row.
29. Click **Clear AuthZ cache** or **Reset node cache** on **AuthZ sources** to flush cached decisions.
30. Click **Advanced parameters** under **AuthZ sources**.
31. Select `deny` for **No match action**.
32. Click **Save AuthZ settings**.
33. Under **Node cache config**, toggle **Enable node cache**.
34. Set **Max entries** and **TTL**.
35. Click **Save node cache**.
36. Click **Built-in rules**.
37. Choose **Rule scope**.
38. Fill the rule fields.
39. Click **Add rule** or **Update rule**.
40. Click **Clear built-in rules**, or click **Inspect** or **Delete rule** on any rule row.
41. Click **Tenant ACLs**.
42. Enter **Tenant namespace**.
43. Fill the ACL form.
44. Click **Create tenant ACL**.
45. Click **Refresh ACLs** to reload tenant rules, or click **Delete ACL** on any ACL row.

![Authentication page highlighting Access Authentication in the left navigation sidebar](../assets/screenshots/s06c/authentication-and-authorization-step-01.png)

_Step 1: Open Authentication from the Access section in the left navigation sidebar._

![Create authenticator drawer open with Mechanism, Backend, and Enable fields](../assets/screenshots/s06c/authentication-and-authorization-step-02.png)

_Step 2: Open the Create authenticator drawer to configure a new authentication provider._

![AuthN chain screen with Advanced parameters expanded for No match action and Deny action](../assets/screenshots/s06c/authentication-and-authorization-step-03.png)

_Step 3: Expand Advanced parameters on the AuthN chain tab to configure fallback actions._

## Check the result

After saving AuthN or AuthZ settings, a green status box displays `Saved AuthN settings.` or `Saved AuthZ settings.`.

When **No match action** is `deny`, a red warning box reminds operators that `no_match: deny` blocks pub/sub until allow rules exist.

![Authorization page showing AuthZ sources and green Saved AuthZ settings confirmation](../assets/screenshots/s06c/authentication-and-authorization-step-04.png)

_Step 4: Save AuthZ settings and verify the green confirmation banner._

## Every option on this screen

### Main settings

- **Option label and key:** **Authenticator ID** (`id`).
- **What it does:** Uniquely identifies an authentication chain entry when inspecting, reordering, deleting, or loading built-in users.
- **Default and allowed values:** Default is empty for new authenticators. Non-empty string such as `password_based:built_in_database`.
- **Example and error behavior:** Example: `password_based:built_in_database`. An unknown ID returns a `404` not found error.

- **Option label and key:** **Tenant namespace** (`tenant`).
- **What it does:** Scopes tenant MQTT users and tenant ACLs to a specific isolated namespace.
- **Default and allowed values:** Default comes from the active deployment namespace or empty. Non-empty valid namespace string.
- **Example and error behavior:** Example: `acme-prod`. Reserved names such as `default` or `global` return a `403` error.

- **Option label and key:** **MQTT username** (`username`).
- **What it does:** Sets the username used by a tenant MQTT device when connecting to the broker.
- **Default and allowed values:** Default is empty. Required non-empty string when creating a tenant MQTT user.
- **Example and error behavior:** Example: `sensor-01`. Empty or duplicate usernames return a `400` or `409` error.

- **Option label and key:** **MQTT password** (`password`).
- **What it does:** Sets the secret password or credential for a built-in or tenant MQTT user.
- **Default and allowed values:** Default is empty. Required non-empty password string on user creation.
- **Example and error behavior:** Example: `StrongSensorPass2026!`. Submitting an empty password returns a `400` validation error.

- **Option label and key:** **Quotas** (`quotas`).
- **What it does:** Attaches per-user message rate or connection limits when creating a tenant MQTT user via API.
- **Default and allowed values:** Default is omitted. Optional JSON object with numeric quota limits.
- **Example and error behavior:** Example: `{"max_connections":100}`. Negative quota values return a `400` validation error.

- **Option label and key:** **Position** (`position`).
- **What it does:** Moves an authenticator or authorization source to a specific index in the evaluation order.
- **Default and allowed values:** Managed via **Move up** and **Move down** buttons. Non-negative integer or `front` / `rear`.
- **Example and error behavior:** Example: `0`. An out-of-range position returns a `400` validation error.

- **Option label and key:** **Client ID** (`clientid`).
- **What it does:** Identifies a specific MQTT client when managing per-client built-in authorization rules.
- **Default and allowed values:** Default is empty. Non-empty MQTT client identifier string.
- **Example and error behavior:** Example: `gateway-west-1`. Missing client rules return a `404` not found error.

- **Option label and key:** **Rule index** (`index`).
- **What it does:** Identifies a single rule by zero-based position when deleting a per-source authorization rule.
- **Default and allowed values:** Populated automatically from each row in the rules table. Non-negative integer.
- **Example and error behavior:** Example: `0`. An invalid or missing index returns a `404` not found error.

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects which page of built-in users or built-in authorization rules the console fetches.
- **Default and allowed values:** Default is `1`. Positive integer greater than or equal to `1`.
- **Example and error behavior:** Example: `1`. Values below `1` return a `400` validation error.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of user or rule rows returned per page.
- **Default and allowed values:** Default is `50` in the console. Positive integer between `1` and `1000`.
- **Example and error behavior:** Example: `50`. Out-of-range values return a `400` bad request error.

### Advanced parameters

- **Option label and key:** **Mechanism** (`mechanism`).
- **What it does:** Selects the MQTT authentication protocol method used to verify connecting clients.
- **Default and allowed values:** Default is `password_based`. Allowed values: `password_based`, `jwt`, `scram`, or `cinfo`.
- **Example and error behavior:** Example: `password_based`. Unsupported mechanisms return a `400` validation error.

- **Option label and key:** **Backend** (`backend`).
- **What it does:** Selects where the authenticator reads client credentials or verifies tokens.
- **Default and allowed values:** Default is `built_in_database`. Allowed values: `built_in_database`, `http`, `postgresql`, `mysql`, or `redis`.
- **Example and error behavior:** Example: `built_in_database`. Invalid backend combinations return a `400` validation error.

- **Option label and key:** **Enable** (`enable`).
- **What it does:** Turns an authenticator, authorization source, or node cache on or off without deleting its configuration.
- **Default and allowed values:** Default is `true`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Non-boolean values return a `400` validation error.

- **Option label and key:** **Password hash** (`password_hash_algorithm`).
- **What it does:** Configures the cryptographic hashing algorithm and salt settings for stored passwords.
- **Default and allowed values:** Default is empty object (broker defaults to `sha256` or `bcrypt`). JSON object with `name`.
- **Example and error behavior:** Example: `{"name":"bcrypt","salt_rounds":10}`. Unsupported algorithm names return a `400` error.

- **Option label and key:** **Precondition** (`precondition`).
- **What it does:** Defines an expression that decides whether this authenticator runs for a connecting client.
- **Default and allowed values:** Default is empty. Optional broker expression string.
- **Example and error behavior:** Example: `listener = 'tcp:default'`. Malformed expressions return a `400` validation error.

- **Option label and key:** **No match action** (`no_match`).
- **What it does:** Sets whether the broker allows or denies access when no AuthN or AuthZ rule matches.
- **Default and allowed values:** Default is `deny` for AuthZ. Allowed values: `allow` or `deny`.
- **Example and error behavior:** Example: `deny`. Any value other than `allow` or `deny` returns a `400` error.

- **Option label and key:** **Deny action** (`deny_action`).
- **What it does:** Chooses whether the broker ignores a denied packet or disconnects the client immediately.
- **Default and allowed values:** Default is `ignore`. Allowed values: `ignore` or `disconnect`.
- **Example and error behavior:** Example: `disconnect`. Invalid values return a `400` validation error.

- **Option label and key:** **User ID** (`user_id`).
- **What it does:** Names the built-in authenticator user account when creating, updating, inspecting, or deleting a user.
- **Default and allowed values:** Default is empty. Required non-empty string.
- **Example and error behavior:** Example: `device-alpha`. Missing or duplicate user IDs return `404` or `409`.

- **Option label and key:** **Superuser** (`is_superuser`).
- **What it does:** Grants a built-in user full bypass of authorization checks when set to `true`.
- **Default and allowed values:** Default is `false`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `false`. Non-boolean values return a `400` validation error.

- **Option label and key:** **Source type** (`type`).
- **What it does:** Selects the storage backend for an authorization source in the **AuthZ sources** table.
- **Default and allowed values:** Default is `built_in_database`. Allowed: `built_in_database`, `file`, `http`, `postgresql`, `mysql`, or `redis`.
- **Example and error behavior:** Example: `built_in_database`. Unknown source types return a `400` validation error.

- **Option label and key:** **Max rules** (`max_rules`).
- **What it does:** Caps the maximum number of authorization rules evaluated from a single source.
- **Default and allowed values:** Default is `100`. Positive integer greater than or equal to `1`.
- **Example and error behavior:** Example: `100`. Non-integer or negative values return a `400` validation error.

- **Option label and key:** **Max entries** (`max_size`).
- **What it does:** Sets the maximum number of cached authorization decisions stored in memory per cluster node.
- **Default and allowed values:** Default is `32`. Positive integer greater than or equal to `1`.
- **Example and error behavior:** Example: `1000`. Values below `1` return a `400` validation error.

- **Option label and key:** **TTL** (`ttl`).
- **What it does:** Sets how long cached authorization decisions remain valid before expiring.
- **Default and allowed values:** Default is `1m`. Duration string such as `30s`, `1m`, or `5m`.
- **Example and error behavior:** Example: `1m`. Unparseable duration strings return a `400` validation error.

- **Option label and key:** **Client ID or Username** (`target`).
- **What it does:** Specifies the client ID or username targeted by a built-in authorization rule.
- **Default and allowed values:** Default is empty. Non-empty string when creating client or user rules.
- **Example and error behavior:** Example: `sensor-01`. Empty target on client/user scope returns a `400` error.

- **Option label and key:** **Action** (`action`).
- **What it does:** Selects which MQTT operation (`publish`, `subscribe`, or `all`) an authorization rule or ACL governs.
- **Default and allowed values:** Default is empty. Allowed values: `publish`, `subscribe`, or `all`.
- **Example and error behavior:** Example: `publish`. Unsupported action names return a `400` validation error.

- **Option label and key:** **Permission** (`permission`).
- **What it does:** Sets whether a matching built-in authorization rule permits or blocks the MQTT action.
- **Default and allowed values:** Default is empty. Allowed values: `allow` or `deny`.
- **Example and error behavior:** Example: `allow`. Values other than `allow` or `deny` return a `400` error.

- **Option label and key:** **Topic** (`topic`).
- **What it does:** Defines the MQTT topic filter matched by a built-in authorization rule.
- **Default and allowed values:** Default is empty. Required valid MQTT topic filter supporting `+` and `#` wildcards.
- **Example and error behavior:** Example: `sensors/+/telemetry`. Empty topics return a `400` validation error.

- **Option label and key:** **Allow** (`allow`).
- **What it does:** Determines whether a tenant ACL grants (`true`) or denies (`false`) matching publish or subscribe requests.
- **Default and allowed values:** Default is `true`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Non-boolean values return a `400` validation error.

- **Option label and key:** **Client pattern** (`client_pattern`).
- **What it does:** Matches connecting client IDs for a tenant ACL using wildcard or prefix patterns.
- **Default and allowed values:** Default is empty. Non-empty pattern string such as `*` or `sensor-*`.
- **Example and error behavior:** Example: `sensor-*`. Empty patterns return a `400` validation error.

- **Option label and key:** **Topic pattern** (`topic_pattern`).
- **What it does:** Matches MQTT topics for a tenant ACL using wildcard filters and optional placeholders.
- **Default and allowed values:** Default is empty. Required valid MQTT topic pattern string. Supports `+` and `#` wildcards plus `%u` (local username with any `<tenant>/` prefix removed), `%c` (client ID), and `%%` (literal `%`). Unknown `%x` sequences stay literal. If `%u` or `%c` is empty or contains `+`, `#`, `/`, or a null byte, an **allow** rule is skipped. In that case, a **deny** rule treats the placeholder as `+` so a later `allow #` cannot bypass it.
- **Example and error behavior:** Example: `devices/%u/%c/telemetry`. Empty topic patterns return a `400` validation error.

- **Option label and key:** **Import users JSON** (`import_users_json`).
- **What it does:** Accepts a JSON array of built-in user objects for bulk import via **Import users**.
- **Default and allowed values:** Default is `[]`. Valid JSON array of objects with `user_id` and `password`.
- **Example and error behavior:** Example: `[{"user_id":"dev-1","password":"Secret123!"}]`. Invalid JSON throws a parse or `400` error.

- **Option label and key:** **Rule scope** (`rule_scope`).
- **What it does:** Switches the **Built-in rules** table between global, client-specific, user-specific, or per-source authorization rules.
- **Default and allowed values:** Default is `Built-in rules` (`rules`). Allowed: `rules`, `all`, `clients`, `users`, or `source`.
- **Example and error behavior:** Example: `Built-in clients`. Missing **Source type** on `source` scope returns a `404` error.

- **Option label and key:** **Enable node cache** (`enable`).
- **What it does:** Turns the per-node authorization decision cache on or off under **Node cache config**.
- **Default and allowed values:** Default is `false`. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Non-boolean values return a `400` validation error.
