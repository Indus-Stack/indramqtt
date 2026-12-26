---
title: "Usage and billing"
description: "Developer (Free) plan limits, usage charts, and upcoming paid plans."
---

# Usage and billing

Use this guide to review Developer (Free) plan limits and monitor metered broker usage.

Paid plans: coming soon.

## Developer (Free) plan limits

Every new organization starts on the Developer (Free) plan with no card required.

| Limit | Value |
| --- | --- |
| Price | $0/month |
| Max connections | 100 |
| Throughput | 100 messages/second |
| Deployments | 1 Mode A deployment |

Paid plans: coming soon. Contact sales if your organization needs custom limits today.

Usage metering counts peak simultaneous MQTT connections, message volume, and total bytes transferred across your deployments.

![Metering rollup and billing flow showing broker metrics, 5-minute cron delta rollup, and usage charts](../assets/svg/metering-and-billing-flow.svg)

## Steps

1. In the left navigation sidebar, click **Account**, then click **Billing**.
2. Click **7 days** in the **Usage & quotas** header to inspect weekly telemetry.
3. Click **30 days** in the **Usage & quotas** header to inspect monthly telemetry.
4. Read the **Peak connections** chart and check the **Plan limit** line against current usage.
5. Read the **Messages in/out** and **Data transfer** charts for recent traffic volume.
6. Review your active **Developer (Free)** limits on the **Plans & subscription** panel.

![Billing page highlighting Account and Billing in the left navigation sidebar](../assets/screenshots/s09/usage-and-billing-step-01.png)

_Step 1: Open Billing from the Account section in the left navigation sidebar._

![Usage and quotas charts showing 30 days selected and plan limit telemetry](../assets/screenshots/s09/usage-and-billing-step-02.png)

_Step 2: Review the 30 days usage charts and quota banner._

## Check the result

The **Usage & quotas** section displays the **30 days** window with **Peak connections**, **Messages in/out**, and **Data transfer** charts.

When peak connections exceed `85%` of your plan limit, a red **Quota warning** banner appears above the charts.

![Billing page showing Free plan details and invoice history](../assets/screenshots/s09/usage-and-billing-step-03.png)

_Step 3: Verify your active Free plan summary and billing records._

## Every option on this screen

### Main settings

- **Option label and key:** **Time range** (`time_range`).
- **What it does:** Switches the usage telemetry charts between a 7-day and 30-day rolling hourly window.
- **Default and allowed values:** Default is `30 days`. Allowed values are `7 days` and `30 days`.
- **Example and error behavior:** Example: `30 days`. A failed telemetry fetch shows `Failed to load usage telemetry.`

- **Option label and key:** **Plan tier** (`plan_tier`).
- **What it does:** Displays your active plan and Free plan limits.
- **Default and allowed values:** Default is `developer` (Developer Free). Paid plans: coming soon.
- **Example and error behavior:** Example: `developer`. Paid tier cards are not active for self-serve checkout.

- **Option label and key:** **Contact sales** (`contact_sales`).
- **What it does:** Opens an email draft to the sales team for custom limits.
- **Default and allowed values:** Visible on the **Enterprise (Custom)** card for all organization roles.
- **Example and error behavior:** Example: Click **Contact sales**. Opens your default mail client addressed to the sales contact.

### Advanced parameters

None on this screen.
