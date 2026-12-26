---
title: "Deploy a Mode A broker"
description: "Create a managed Mode A MQTT broker deployment in eu-west."
---

# Deploy a Mode A broker

Use this guide to create a managed Mode A MQTT broker deployment in one click.

An MQTT broker is a server that receives messages from devices and delivers them to subscribers.

A Mode A deployment isolates your organization inside a dedicated namespace on managed infrastructure.

A namespace is a unique lowercase topic prefix that separates your devices from other organizations.

![One-click Mode A provisioning diagram showing namespace, scoped key, MQTT user, and allow ACL creation](../assets/svg/mode-a-provisioning.svg)

_One submit creates a tenant namespace, a scoped broker key, an MQTT user, and an allow ACL rule._

## Steps

1. In the left navigation sidebar, click **Workspace**, then click **Deployments**.
2. Click **New deployment** to open the creation drawer.
3. Type `Factory East` in the **Deployment name** field.
4. Keep **Mode A (managed)** selected in the **Deployment mode** dropdown.
5. Keep **eu-west** selected in the **Region** dropdown.
6. Type `acme-prod` in the **Tenant namespace** field.
7. Click **Create deployment** to provision the Mode A broker.
8. Click **Copy password** in the **One-time MQTT credentials** panel.

![Deployments page highlighting Workspace Deployments in the left navigation sidebar](../assets/screenshots/s04/deploy-mode-a-broker-step-01.png)

_Step 1: Open Deployments from the left navigation sidebar._

![New deployment drawer filled with Factory East, Mode A, eu-west, and acme-prod](../assets/screenshots/s04/deploy-mode-a-broker-step-02.png)

_Step 2: Fill the deployment fields and click Create deployment._

## Check the result

The deployments table displays the new **Factory East** row with mode **Mode A**, namespace **acme-prod**, and status **ready**.

The **One-time MQTT credentials** panel appears above the table with your **Host**, **Port**, **Namespace**, **Username**, **MQTT username**, and **Password**.

Connect MQTT clients with the **MQTT username** in `<namespace>/<username>` format.

After you click **Copy password**, the button label changes to **Copied**.

The password is cleared when you click **Close** and is never saved in browser storage.

![Deployments screen showing the One-time MQTT credentials panel and Copy password button](../assets/screenshots/s04/deploy-mode-a-broker-step-03.png)

_Step 3: Copy the one-time MQTT password before you close the credentials panel._

## Every option on this screen

### Main settings

- **Option label and key:** **Deployment name** (`name`).
- **What it does:** Sets the human-readable label shown for this deployment in the deployments table.
- **Default and allowed values:** Default is empty. Required string between `3` and `48` characters after trimming spaces.
- **Example and error behavior:** Example: `Factory East`. Empty input shows `Deployment name is required.` Out-of-range length shows `Deployment name must be between 3 and 48 characters.`

- **Option label and key:** **Deployment mode** (`mode`).
- **What it does:** Chooses between a managed multi-tenant namespace and a self-hosted bring-your-own-cloud cluster.
- **Default and allowed values:** Default is `mode_a` (**Mode A (managed)**). Allowed values are `mode_a` and `byoc` (**BYOC (self-hosted)**).
- **Example and error behavior:** Example: `mode_a`. The dropdown only accepts listed mode values.

- **Option label and key:** **Region** (`region`).
- **What it does:** Selects the single served geographic region for the shared Mode A deployment.
- **Default and allowed values:** Default is `eu-west`. Only `eu-west` is currently served for shared Mode A deployments.
- **Example and error behavior:** Example: `eu-west`. Unprovisioned regions are not selectable.

- **Option label and key:** **Tenant namespace** (`namespace`).
- **What it does:** Defines the unique prefix for your isolated Mode A topics, scoped key, and allow ACL rule.
- **Default and allowed values:** Default is empty (optional for `mode_a`). Leave blank to auto-generate a DNS-safe name. When set, use `3` to `48` lowercase letters, digits, or hyphens. Start and end with a letter or digit. Reserved names (`global`, `undefined`, `null`, `none`, `default`) are rejected.
- **Example and error behavior:** Example: `acme-prod`. Reserved names show `This namespace is reserved and cannot be used.` Invalid format shows `Namespace must be 3 to 48 lowercase letters, digits, or hyphens.` Duplicate Mode A namespaces return `A Mode A deployment with this namespace already exists`.

- **Option label and key:** **Copy password** (`copy_password`).
- **What it does:** Copies the one-time MQTT user password from the credentials panel to your clipboard.
- **Default and allowed values:** Action button inside **One-time MQTT credentials**. Button shows **Copied** only when clipboard write succeeds.
- **Example and error behavior:** Click **Copy password**. If the browser blocks clipboard access, the label stays **Copy password**.

### Advanced parameters

None on this screen.
