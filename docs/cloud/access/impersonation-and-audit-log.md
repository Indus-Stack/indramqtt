---
title: "Impersonation and audit log"
description: "Use audited impersonation sessions and review access logs."
---

# Impersonation and audit log

Use this guide to start a time-boxed organization impersonation session, stop it safely, and inspect audit log diffs.

Impersonation lets a super-admin view an organization console for 15 minutes without changing user passwords.

Every impersonation start, plan change, and quota override writes an immutable record to the audit log.

![Super-admin impersonation and atomic audit diagram showing Cloudflare Access verification, hashed 15-minute KV session, atomic audit log, and vermilion banner](../assets/svg/super-admin-impersonation-audit.svg)

_Cloudflare Access verifies the super-admin, issues a 15-minute hashed KV token, logs the action atomically, and shows the vermilion banner._

## Steps

1. In the left navigation sidebar, click **Admin**, then click **Organizations**.
2. Click **Impersonate** on the target organization row to open the drawer.
3. Type `Investigate broker connection limit for Acme IoT` in the **Audit reason** box.
4. Click **Start impersonation** to activate the 15-minute session.
5. Verify the vermilion **Impersonation active** banner and countdown timer at the top of the screen.
6. Click **Stop impersonating** in the banner when your investigation finishes.
7. In the left navigation sidebar, click **Admin**, then click **Audit log**.
8. Type an organization ID in **Organization ID** or an action in **Action type**, then click **Apply filters**.
9. Click **View diff** on an audit row to inspect **Before JSON** and **After JSON**.

![Impersonate organization drawer with Audit reason filled and Start impersonation highlighted](../assets/screenshots/s05/impersonation-and-audit-log-step-01.png)

_Step 1: Enter an audit reason and click Start impersonation._

![Vermilion Impersonation active banner with countdown timer and Stop impersonating button](../assets/screenshots/s05/impersonation-and-audit-log-step-02.png)

_Step 2: Confirm the vermilion Impersonation active banner and click Stop impersonating when done._

## Check the result

After you click **Stop impersonating**, the vermilion banner disappears immediately and the session token is revoked.

On the **Audit log** page, the **Audit diff** drawer displays read-only **Before JSON** and **After JSON** panels for the selected event.

![Audit diff drawer showing Before JSON and After JSON for an audit log entry](../assets/screenshots/s05/impersonation-and-audit-log-step-03.png)

_Step 3: Inspect Before JSON and After JSON inside the Audit diff drawer._

## Every option on this screen

### Main settings

- **Option label and key:** **Audit reason** (`reason`).
- **What it does:** Records why you started a 15-minute impersonation session for the target organization.
- **Default and allowed values:** Default is empty. Required text with at least `5` non-space characters.
- **Example and error behavior:** Example: `Investigate broker connection limit for Acme IoT`. Fewer than 5 characters shows `Audit reason must be at least 5 characters.`

- **Option label and key:** **Organization ID** (`target_org_id`).
- **What it does:** Filters the **Audit log** table to show only events targeting a specific organization ID.
- **Default and allowed values:** Default is empty (all organizations). Accepts an exact organization ID string.
- **Example and error behavior:** Example: `org_alpha`. Unknown IDs return an empty table showing `No audit entries found.`

- **Option label and key:** **Action type** (`action`).
- **What it does:** Filters the **Audit log** table to show only events matching a specific audit action name.
- **Default and allowed values:** Default is empty (all actions). Accepts an exact action string such as `org.plan_override` or `org.impersonate_start`.
- **Example and error behavior:** Example: `org.plan_override`. Unmatched action strings return an empty table showing `No audit entries found.`

### Advanced parameters

None on this screen.
