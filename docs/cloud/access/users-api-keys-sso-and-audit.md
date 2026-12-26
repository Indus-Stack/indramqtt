---
title: "Users, API keys, SSO, and audit"
description: "Manage console users, API keys, SSO, and security audit events."
---

# Users, API keys, SSO, and audit

Use this guide to manage console admin users, rotate passwords, create scoped API keys, configure Single Sign-On (SSO), and inspect audit logs.

Multi-factor authentication (MFA) adds a time-based verification code on top of a user password.

An API key provides a bearer credential with explicit permission scopes for automated tools.

```mermaid
flowchart LR
    A["Access Console"] --> B["Users and MFA"]
    A --> C["Scoped API keys"]
    A --> D["SSO (OIDC / SAML / LDAP)"]
    B --> E["Session and password policy"]
    C --> F["One-time bearer secret"]
    D --> G["Callback URLs and MFA setup"]
    E --> H["Audit log"]
    F --> H
    G --> H
```

## Steps

1. Click **Access** in the left navigation sidebar.
2. Click **Users**.
3. Click **Sign in** to switch accounts, or click **Sign out** to end the current session.
4. Click **Create user** on the **Admin users** tab to open the user drawer.
5. Fill **Username**, **Password**, **Role**, and **Description**.
6. Click **Save user**.
7. Click **Edit**, **Password**, or **Delete** on any user row to update or remove accounts.
8. Click **Change password** next to **Signed in as:** to open the password modal.
9. Enter **Username** if omitted, **Current password**, and **New password (min 12 chars)**.
10. Click **Update password**.
11. Click **Enable MFA** or **Disable MFA** on a user row to manage multi-factor enrollment.
12. Click **Access** in the left navigation sidebar.
13. Click **API keys**.
14. Click **Refresh keys** to reload keys, or click **Edit** or **Delete** on any key row.
15. Click **Create API key**.
16. Fill **Key name**, **Role**, **Description**, **Enabled**, **Expires at (ISO-8601)**, and **Scopes**.
17. Click **Save API key**.
18. Click **Copy secret** inside the **One-time API secret** banner.
19. Click **Dismiss secret** to hide the secret banner.
20. Click **Access** in the left navigation sidebar.
21. Click **SSO**.
22. Click **Configure OIDC / SAML / LDAP** or **Configure** on a row.
23. Fill the backend fields.
24. Click **Save backend**.
25. Click **Refresh SSO** to reload providers, or click **Delete** on a provider row.
26. Click **Copy** next to any endpoint under **Protocol callback URLs** to copy its callback path.
27. Click **MFA setup** or **MFA setup info** under **SSO MFA setup** to initialize enrollment.
28. Click **Advanced parameters** under **SSO MFA setup**.
29. Fill **Username** and **Verification code**.
30. Click **Verify MFA**.
31. Click **Access** in the left navigation sidebar.
32. Click **Audit**.
33. Enter optional **Action**, **Actor**, or **Result** filters.
34. Adjust **Page** and **Limit**.
35. Click **Apply filters**.

![Users page highlighting Access Users in the left navigation sidebar](../assets/screenshots/s06c/users-api-keys-sso-and-audit-step-01.png)

_Step 1: Open Users from the Access section in the left navigation sidebar._

![Create API key drawer open with Key name, Role, Enabled, and Scopes fields](../assets/screenshots/s06c/users-api-keys-sso-and-audit-step-02.png)

_Step 2: Open the Create API key drawer on the API keys screen._

![SSO screen with Advanced parameters expanded under SSO MFA setup](../assets/screenshots/s06c/users-api-keys-sso-and-audit-step-03.png)

_Step 3: Expand Advanced parameters on the SSO screen to verify an MFA code._

## Check the result

After creating an API key, the **One-time API secret** region displays the generated token once until you click **Dismiss secret**.

On **Audit**, clicking **Apply filters** updates the audit table with matching actor, action, and result records.

![Audit log screen showing filter controls and audit table entries](../assets/screenshots/s06c/users-api-keys-sso-and-audit-step-04.png)

_Step 4: Apply filters on the Audit screen to inspect recent administrative events._

## Every option on this screen

### Main settings

- **Option label and key:** **Page** (`page`).
- **What it does:** Selects which page of admin users, API keys, or audit entries the console loads.
- **Default and allowed values:** Default is `1`. Positive integer greater than or equal to `1`.
- **Example and error behavior:** Example: `1`. Values below `1` clamp to `1` in the input or return `400`.

- **Option label and key:** **Limit** (`limit`).
- **What it does:** Sets the maximum number of rows fetched per page on **Users**, **API keys**, or **Audit**.
- **Default and allowed values:** Default is `20` on Users/API keys and `25` on Audit. Integer between `1` and `200`.
- **Example and error behavior:** Example: `25`. Out-of-range values return a `400` bad request error.

- **Option label and key:** **Current password** (`old_pwd`).
- **What it does:** Verifies the existing password before allowing a user password rotation.
- **Default and allowed values:** Default is empty. Required non-empty password string.
- **Example and error behavior:** Example: `CurrentPass2026!`. Leaving it empty displays `Current password is required.`.

- **Option label and key:** **New password (min 12 chars)** (`new_pwd`).
- **What it does:** Sets the replacement password for the selected console user account.
- **Default and allowed values:** Default is empty. String with at least `12` characters.
- **Example and error behavior:** Example: `NewStrongPass2026!`. Shorter strings display `New password must be at least 12 characters.`.

- **Option label and key:** **Action** (`action`).
- **What it does:** Filters **Audit** records by the administrative operation name.
- **Default and allowed values:** Default is empty. Optional action name string such as `login` or `create_api_key`.
- **Example and error behavior:** Example: `login`. Unmatched action strings return an empty audit table.

- **Option label and key:** **Actor** (`actor`).
- **What it does:** Filters **Audit** records by the username or key name that performed the action.
- **Default and allowed values:** Default is empty. Optional actor identifier string.
- **Example and error behavior:** Example: `admin`. Unmatched actor strings return zero rows.

- **Option label and key:** **Result** (`result`).
- **What it does:** Filters **Audit** records by outcome such as `success` or `failure`.
- **Default and allowed values:** Default is empty. Optional result string.
- **Example and error behavior:** Example: `success`. Unmatched result strings return zero rows.

### Advanced parameters

- **Option label and key:** **Username** (`username`).
- **What it does:** Identifies the console user account for login, creation, password change, or MFA verification.
- **Default and allowed values:** Default is empty. Required non-empty username string.
- **Example and error behavior:** Example: `ops-viewer`. Empty usernames display `Username is required.`.

- **Option label and key:** **Password** (`password`).
- **What it does:** Sets the initial password when creating an admin user or signing in.
- **Default and allowed values:** Default is empty. Required non-empty password string (`12+` characters recommended).
- **Example and error behavior:** Example: `OpsViewerPass2026!`. Weak or empty passwords return a `400` validation error.

- **Option label and key:** **Role** (`role`).
- **What it does:** Assigns the permission level (`administrator` or `viewer`) to a console user or API key.
- **Default and allowed values:** Default is `administrator` or unset. Allowed values: `administrator` or `viewer`.
- **Example and error behavior:** Example: `viewer`. Any other role string returns a `400` validation error.

- **Option label and key:** **Description** (`description`).
- **What it does:** Stores a human-readable note explaining the purpose of an admin user account.
- **Default and allowed values:** Default is empty. Optional free-text string.
- **Example and error behavior:** Example: `Read-only operations account`. Values exceeding server limits return `400`.

- **Option label and key:** **Key name** (`name`).
- **What it does:** Names the API key for identification in lists and audit logs.
- **Default and allowed values:** Default is empty. Required unique non-empty string.
- **Example and error behavior:** Example: `ci-metrics-reader`. Duplicate key names return a `409` conflict error.

- **Option label and key:** **Description** (`desc`).
- **What it does:** Documents what automation or service uses the API key.
- **Default and allowed values:** Default is empty. Optional free-text string.
- **Example and error behavior:** Example: `Nightly metrics export key`. Oversized descriptions return `400`.

- **Option label and key:** **Enabled** (`enable`).
- **What it does:** Activates or suspends an API key or SSO backend without deleting its record.
- **Default and allowed values:** Default is `true` for new API keys. Boolean `true` or `false`.
- **Example and error behavior:** Example: `true`. Non-boolean values return a `400` validation error.

- **Option label and key:** **Expires at (ISO-8601)** (`expired_at`).
- **What it does:** Sets an optional expiration timestamp after which the API key is rejected.
- **Default and allowed values:** Default is empty (no expiry). Valid ISO-8601 UTC timestamp string.
- **Example and error behavior:** Example: `2027-01-01T00:00:00Z`. Invalid date formats return a `400` validation error.

- **Option label and key:** **Scopes** (`scopes`).
- **What it does:** Restricts an API key to a specific list of permitted API scope strings.
- **Default and allowed values:** Default is empty array. Array of valid scope names from `/api/v1/api_key_scopes`.
- **Example and error behavior:** Example: `["broker:read"]`. Unknown scope strings return a `400` validation error.

- **Option label and key:** **Backend** (`backend`).
- **What it does:** Selects which SSO identity protocol (`oidc`, `saml`, or `ldap`) is configured.
- **Default and allowed values:** Default is `oidc`. Allowed values: `oidc`, `saml`, or `ldap`.
- **Example and error behavior:** Example: `oidc`. Unsupported backend names return a `404` or `400` error.

- **Option label and key:** **Issuer / Entity ID** (`issuer`).
- **What it does:** Identifies the external OIDC issuer URL or SAML identity provider entity ID.
- **Default and allowed values:** Default is empty. Required URL or URI string for OIDC/SAML.
- **Example and error behavior:** Example: `https://idp.example.com`. Invalid URLs return a `400` validation error.

- **Option label and key:** **Client ID** (`client_id`).
- **What it does:** Provides the OAuth/OIDC application client identifier issued by your identity provider.
- **Default and allowed values:** Default is empty. Non-empty string for OIDC backends.
- **Example and error behavior:** Example: `indramqtt-console`. Missing client IDs fail OIDC login with `400`.

- **Option label and key:** **Client secret** (`client_secret`).
- **What it does:** Stores the confidential OAuth/OIDC client secret used during token exchange.
- **Default and allowed values:** Default is empty. Masked password string.
- **Example and error behavior:** Example: `oidc-secret-value`. Incorrect secrets fail token exchange with `401`.

- **Option label and key:** **Metadata / Discovery URL** (`metadata_url`).
- **What it does:** Points to the OIDC discovery document or SAML XML metadata URL.
- **Default and allowed values:** Default is empty. Valid `https://` URL string.
- **Example and error behavior:** Example: `https://idp.example.com/.well-known/openid-configuration`. Unreachable URLs return `400`.

- **Option label and key:** **LDAP server** (`server`).
- **What it does:** Specifies the host and port of the directory server for LDAP SSO.
- **Default and allowed values:** Default is empty. Hostname or `ldap://` / `ldaps://` URI.
- **Example and error behavior:** Example: `ldaps://ldap.example.com:636`. Unreachable hosts return a `502` or `400` error.

- **Option label and key:** **LDAP base DN** (`base_dn`).
- **What it does:** Sets the starting distinguished name in the LDAP tree for user searches.
- **Default and allowed values:** Default is empty. Valid LDAP DN string.
- **Example and error behavior:** Example: `ou=users,dc=example,dc=com`. Invalid DN syntax returns `400`.

- **Option label and key:** **Verification code** (`code`).
- **What it does:** Submits the one-time 6-digit authenticator code during **Verify MFA**.
- **Default and allowed values:** Default is empty. Required 6-digit numeric string.
- **Example and error behavior:** Example: `123456`. Invalid or expired codes return a `401` unauthorized error.
