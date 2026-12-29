---
title: "Manage organizations and quotas"
description: "Administer customer organizations and enforce resource quotas."
---

# Manage organizations and quotas

Use this guide to search customer organizations, change a plan tier, and set custom quota overrides.

A plan tier sets the default connection, message rate, and deployment limits for an organization.

A quota override replaces a plan limit with a custom whole number for one organization.

Every plan or quota change requires a written audit reason for compliance tracking.

```mermaid
flowchart LR
    A["Admin > Organizations"] --> B["Search organization"]
    B --> C["Edit plan and quotas"]
    C --> D["Set plan tier and overrides"]
    D --> E["Enter audit reason"]
    E --> F["Save changes"]
    F --> G["org.plan_override audit entry"]
```

## Steps

1. In the left navigation sidebar, click **Admin**, then click **Organizations**.
2. Type an organization name in the **Search organizations** box to filter the table.
3. Click **Edit plan & quotas** on the target organization row.
4. Select **growth** in the **Plan tier** dropdown.
5. Type `2500` in the **Max connections override** field.
6. Type `15000` in the **Max message rate override** field.
7. Type `10` in the **Max deployments override** field.
8. Type `Approved capacity increase for Q1 rollout` in the **Audit reason** box.
9. Click **Save changes** to update the organization and record the audit entry.

![Organizations page highlighting Admin Organizations in the left navigation sidebar](../assets/screenshots/s05/manage-organizations-and-quotas-step-01.png)

_Step 1: Open Organizations from the Admin section in the left navigation sidebar._

![Edit plan and quotas drawer filled with growth plan, quota overrides, and audit reason](../assets/screenshots/s05/manage-organizations-and-quotas-step-02.png)

_Step 2: Set the new plan tier, quota overrides, and audit reason, then click Save changes._

## Check the result

The **Edit plan & quotas** drawer closes automatically after the update succeeds.

The **Organizations** table updates the target row to show the new **growth** plan tier.

An immutable `org.plan_override` entry is written to the **Audit log** with before and after values.

![Organizations table showing the updated plan tier on the target organization row](../assets/screenshots/s05/manage-organizations-and-quotas-step-03.png)

_Step 3: Verify the updated plan tier in the Organizations table._

## Every option on this screen

### Main settings

- **Option label and key:** **Search organizations** (`search`).
- **What it does:** Filters the **Organizations** table by organization name or identifier as you type.
- **Default and allowed values:** Default is empty. Accepts any text string for client-side filtering.
- **Example and error behavior:** Example: `Acme IoT`. Non-matching text shows `No organizations found.`

- **Option label and key:** **Plan tier** (`plan_id`).
- **What it does:** Sets the billing and default resource tier assigned to the organization.
- **Default and allowed values:** Default is the organization current plan. Allowed values are `developer`, `growth`, `scale`, and `enterprise`.
- **Example and error behavior:** Example: `growth`. The dropdown only accepts listed plan values.

- **Option label and key:** **Max connections override** (`max_connections`).
- **What it does:** Overrides the maximum simultaneous MQTT client connections allowed for this organization.
- **Default and allowed values:** Default is empty (uses plan limit). When set, must be a positive whole number (`>= 1`).
- **Example and error behavior:** Example: `2500`. Zero, negative, or decimal input shows `Quota overrides must be positive whole numbers.`

- **Option label and key:** **Max message rate override** (`max_msg_rate`).
- **What it does:** Overrides the maximum MQTT messages per second allowed across the organization.
- **Default and allowed values:** Default is empty (uses plan limit). When set, must be a positive whole number (`>= 1`).
- **Example and error behavior:** Example: `15000`. Zero, negative, or decimal input shows `Quota overrides must be positive whole numbers.`

- **Option label and key:** **Max deployments override** (`max_deployments`).
- **What it does:** Overrides the maximum number of broker deployments the organization can create.
- **Default and allowed values:** Default is empty (uses plan limit). When set, must be a positive whole number (`>= 1`).
- **Example and error behavior:** Example: `10`. Zero, negative, or decimal input shows `Quota overrides must be positive whole numbers.`

- **Option label and key:** **Max rules** (`max_rules`).
- **What it does:** Limits how many rules one tenant can store on the broker.
- **Default and allowed values:** Default is empty (uses global limit `1024`). Set `0` to block new rules.
- **Example and error behavior:** Example: `50`. Requests above the limit fail with `400`.

- **Option label and key:** **Audit reason** (`reason`).
- **What it does:** Records why you changed the organization plan or quota overrides in the audit trail.
- **Default and allowed values:** Default is empty. Required text with at least `5` non-space characters.
- **Example and error behavior:** Example: `Approved capacity increase for Q1 rollout`. Fewer than 5 characters shows `Audit reason must be at least 5 characters.`

### Advanced parameters

None on this screen.
