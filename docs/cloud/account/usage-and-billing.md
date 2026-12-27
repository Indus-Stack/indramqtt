---
title: "Usage and billing"
description: "Dynamic plan limits, usage charts, and billing details."
---

# Usage and billing

Use this guide to review your active plan limits and monitor metered broker usage.

## Plans and limits

Plans, pricing, and active resource limits are dynamic and managed in Clerk.

See the IndraMQTT landing page for current plans and pricing.

Open **Billing** in the Console to view your active plan limits.

Check the **Plans & subscription** panel and the **Plan limit** line on the **Peak connections** chart.

Contact sales if your organization needs custom limits.

Usage metering counts peak simultaneous MQTT connections, message volume, and total bytes transferred across your deployments.

![Metering rollup and billing flow showing broker metrics, 5-minute cron delta rollup, and usage charts](../assets/svg/metering-and-billing-flow.svg)

## Steps

1. In the left navigation sidebar, click **Account**, then click **Billing**.
2. Click **7 days** in the **Usage & quotas** header to inspect weekly telemetry.
3. Click **30 days** in the **Usage & quotas** header to inspect monthly telemetry.
4. Read the **Peak connections** chart and check the **Plan limit** line against current usage.
5. Read the **Messages in/out** and **Data transfer** charts for recent traffic volume.
6. Review your active plan limits on the **Plans & subscription** panel.

![Billing page highlighting Account and Billing in the left navigation sidebar](../assets/screenshots/s09/usage-and-billing-step-01.png)

_Step 1: Open Billing from the Account section in the left navigation sidebar._

![Usage and quotas charts showing 30 days selected and plan limit telemetry](../assets/screenshots/s09/usage-and-billing-step-02.png)

_Step 2: Review the 30 days usage charts and quota banner._

## Check the result

The **Usage & quotas** section displays the **30 days** window with **Peak connections**, **Messages in/out**, and **Data transfer** charts.

When peak connections exceed `85%` of your plan limit, a red **Quota warning** banner appears above the charts.

The `85%` value is a warning threshold, not a plan limit.

![Billing page showing active plan details and invoice history](../assets/screenshots/s09/usage-and-billing-step-03.png)

_Step 3: Verify your active plan summary and billing records._

## Every option on this screen

### Main settings

- **Option label and key:** **Time range** (`time_range`).
- **What it does:** Switches the usage telemetry charts between a 7-day and 30-day rolling hourly window.
- **Default and allowed values:** Default is `30 days`. Allowed values are `7 days` and `30 days`.
- **Example and error behavior:** Example: `30 days`. A failed telemetry fetch shows `Failed to load usage telemetry.`

- **Option label and key:** **Plan tier** (`plan_tier`).
- **What it does:** Displays your active plan and limits managed in Clerk.
- **Default and allowed values:** Dynamic values from your active Clerk plan. See the IndraMQTT landing page for available plans.
- **Example and error behavior:** Example: Active plan identifier from Clerk. Plan options and limits update dynamically when your subscription changes.

- **Option label and key:** **Contact sales** (`contact_sales`).
- **What it does:** Opens an email draft to the sales team for custom limits.
- **Default and allowed values:** Visible on the **Enterprise (Custom)** card for all organization roles.
- **Example and error behavior:** Example: Click **Contact sales**. Opens your default mail client addressed to the sales contact.

### Advanced parameters

None on this screen.
