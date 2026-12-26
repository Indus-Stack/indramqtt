---
title: "Deploy a BYOC cluster"
description: "Provision an experimental BYOC MQTT cluster in your cloud account."
sidebar:
  badge:
    text: "Experimental"
    variant: "caution"
---

# Deploy a BYOC cluster

:::caution[Experimental]
BYOC support is **Experimental**. APIs, templates, and console screens may change before general availability.
:::

Use this guide to provision a Bring Your Own Cloud (BYOC) MQTT cluster inside your AWS, GCP, or Azure account.

An outbound pull agent runs inside your private cloud network and opens only outgoing HTTPS connections to the control plane.

Your cloud firewall needs zero inbound ports because the agent pulls deployment commands and streams logs outward.

`ExternalId` is a unique shared secret that prevents third parties from assuming your AWS IAM role without permission.

Workload Identity lets a Google Cloud service account authenticate to your cluster without storing static JSON keys.

Managed Identity lets an Azure resource prove its identity to Azure services without managing passwords or API keys.

![BYOC outbound pull-agent architecture showing Customer VPC with zero inbound ports, outbound HTTPS indra-byoc-agent, control plane /byoc-api/v1/* endpoints, and live SSE deploy logs](../assets/svg/byoc-outbound-pull-agent.svg)

## Steps

1. In the left navigation sidebar, click **Account**, then click **BYOC clusters**.
2. Click **Deploy BYOC cluster** to open the guided setup drawer.
3. Click **AWS**, **GCP**, or **Azure** under **Cloud provider**.
4. Select a deployment location from the **Region** dropdown list.
5. Type a unique cluster identifier in the **Cluster name** field.
6. Click **Small**, **Medium**, or **Large** under **Cluster size**.
7. Click **Continue to launch** to create the cluster record and one-time bootstrap credentials.
8. Click **Copy External ID** to save the **External ID** value for your cloud template.
9. Click **Copy token** to save the one-time **Bootstrap token** value.
10. Click **Dismiss token** to clear the one-time **Bootstrap token** from browser memory.
11. Click **Launch in AWS CloudFormation**, **Open GCP Workload Identity guide**, or **Open Azure Cloud Shell Bicep guide**.
12. Click **Pause auto-scroll** in **Deploy logs** when you want to read earlier lines.
13. Click **Copy logs** in **Deploy logs** to copy the visible log output.

![BYOC clusters page highlighting BYOC clusters in the left navigation sidebar](../assets/screenshots/s12a/deploy-byoc-cluster-step-01.png)

_Step 1: Open BYOC clusters from the Account section in the left navigation sidebar._

![Deploy BYOC cluster wizard showing Cloud provider, Region, Cluster name, and Cluster size filled](../assets/screenshots/s12a/deploy-byoc-cluster-step-02.png)

_Step 2: Choose your cloud provider, region, cluster name, and cluster size tier._

![Launch outbound BYOC agent panel showing External ID, Bootstrap token, Dismiss token, and Launch in AWS CloudFormation](../assets/screenshots/s12a/deploy-byoc-cluster-step-03.png)

_Step 3: Copy your External ID and one-time Bootstrap token, then launch the cloud template._

## Check the result

After you click **Continue to launch**, the **Bootstrap & deploy logs** section appears below the wizard form.

The **Launch outbound BYOC agent** card displays the **Zero inbound firewall ports required** badge alongside your **External ID** and **Bootstrap token**.

After you click **Dismiss token**, the token box displays `Bootstrap token dismissed from memory.`

The **Deploy logs** panel streams live deployment output and updates the status badge from **Queued** to **Running** and **Succeeded**.

![Deploy logs panel showing Succeeded status badge, streamed deployment output, Pause auto-scroll, and Copy logs](../assets/screenshots/s12a/deploy-byoc-cluster-step-04.png)

_Step 4: Verify live Deploy logs streaming and the Succeeded status badge._

## Every option on this screen

### Main settings

- **Option label and key:** **Cloud provider** (`cloud_provider`).
- **What it does:** Selects the cloud platform where the BYOC agent provisions your broker cluster.
- **Default and allowed values:** Default is `aws`. Allowed values are `aws` (**AWS**), `gcp` (**GCP**), and `azure` (**Azure**).
- **Example and error behavior:** Example: `aws`. Switching providers resets **Region** to the first supported region for that provider.

- **Option label and key:** **Region** (`region`).
- **What it does:** Sets the cloud geographic region where your BYOC cluster resources are created.
- **Default and allowed values:** Default is `us-east-1` on AWS. Allowed values include `us-east-1`, `eu-central-1`, `ap-south-1`, `us-central1`, `europe-west3`, `asia-south1`, `eastus`, `westeurope`, and `centralindia`.
- **Example and error behavior:** Example: `us-east-1`. Only regions listed for the chosen **Cloud provider** can be selected.

- **Option label and key:** **Cluster name** (`name`).
- **What it does:** Assigns a DNS-safe name used to identify your BYOC cluster across the console.
- **Default and allowed values:** Default is empty. Requires `3` to `48` lowercase letters, digits, or hyphens, starting and ending with a letter or digit.
- **Example and error behavior:** Example: `prod-eu-broker-1`. Invalid input shows `Use 3–48 lowercase letters, digits, or hyphens; start and end with a letter or digit.`

- **Option label and key:** **Cluster size** (`size_tier`).
- **What it does:** Picks the compute, memory, connection capacity, and estimated monthly cloud cost tier.
- **Default and allowed values:** Default is `small`. Allowed values are `small` (`2` vCPU, `4` GB RAM), `medium` (`4` vCPU, `8` GB RAM), and `large` (`8` vCPU, `16` GB RAM).
- **Example and error behavior:** Example: `medium`. Selecting a tier updates the active card border and estimated monthly cost immediately.

- **Option label and key:** **External ID** (`external_id`).
- **What it does:** Displays the unique cross-account identifier that protects your AWS IAM role trust policy from unauthorized assumption.
- **Default and allowed values:** Read-only string generated by the server when the cluster is created. Includes a **Copy External ID** button.
- **Example and error behavior:** Example: `ext-acme-9f4c2a`. If clipboard access is blocked, select and copy the monospace text manually.

- **Option label and key:** **Bootstrap token** (`bootstrap_token`).
- **What it does:** Provides the one-time enrollment credential that lets `indra-byoc-agent` authenticate its first outbound HTTPS registration call.
- **Default and allowed values:** Shown once after creation and never stored in plaintext. Includes a **Copy token** button.
- **Example and error behavior:** Example: `byoc_tok_example_81a9f0`. Closing the drawer or clicking **Dismiss token** clears it permanently from memory.

- **Option label and key:** **Dismiss token** (`dismiss_token`).
- **What it does:** Erases the one-time **Bootstrap token** from browser state immediately after you copy it.
- **Default and allowed values:** Button visible only while a bootstrap token is present in memory.
- **Example and error behavior:** Example: Click **Dismiss token**. The token box immediately displays `Bootstrap token dismissed from memory.`

- **Option label and key:** **Cloud launch button** (`launch_cloud_template`).
- **What it does:** Opens the provider-specific deployment template for AWS CloudFormation, GCP Workload Identity, or Azure Cloud Shell Managed Identity.
- **Default and allowed values:** Displays **Launch in AWS CloudFormation**, **Open GCP Workload Identity guide**, or **Open Azure Cloud Shell Bicep guide** based on **Cloud provider**.
- **Example and error behavior:** Example: Click **Launch in AWS CloudFormation**. Opens the verified HTTPS launch URL in a new browser tab.

- **Option label and key:** **Pause auto-scroll** (`pause_auto_scroll`).
- **What it does:** Freezes automatic scrolling in **Deploy logs** so you can inspect earlier log lines without jumping.
- **Default and allowed values:** Default is unpaused (`aria-pressed="false"`). Click again when labeled **Resume auto-scroll** to re-enable auto-scroll.
- **Example and error behavior:** Example: Click **Pause auto-scroll**. The button label toggles between **Pause auto-scroll** and **Resume auto-scroll**.

- **Option label and key:** **Copy logs** (`copy_logs`).
- **What it does:** Copies all currently visible log lines from **Deploy logs** to your clipboard.
- **Default and allowed values:** Button enabled whenever the **Deploy logs** panel is visible.
- **Example and error behavior:** Example: Click **Copy logs**. The button label updates to **Copied** after writing to the clipboard.

### Advanced parameters

None on this screen.