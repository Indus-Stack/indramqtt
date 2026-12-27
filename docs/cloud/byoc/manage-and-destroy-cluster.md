---
title: "Manage and destroy a BYOC cluster"
description: "Operate and decommission an experimental BYOC MQTT cluster."
sidebar:
  badge:
    text: "Experimental"
    variant: "caution"
---

# Manage and destroy a BYOC cluster

:::caution[Experimental]
BYOC support is **Experimental**. APIs, templates, and console screens may change before general availability.
:::

Use this guide to scale, upgrade, pause, inspect, or destroy a Bring Your Own Cloud (BYOC) cluster.

A **kill-switch** (`paused`) stops your outbound BYOC agent from running queued commands until an organization admin resumes it.

Members with the `org:member` role see **Organization admin role required** and cannot change Day-2 controls.

![BYOC Day-2 command queue and agent kill-switch lifecycle showing Console Actions, Control Plane Queue, Heartbeat Gate with paused: true halting execution, and Agent Command logs](../assets/svg/byoc-day2-killswitch-lifecycle.svg)

## Steps

1. In the left navigation sidebar, click **Account**, then click **BYOC clusters**.
2. Click **Manage** on the cluster row to open the Day-2 drawer.
3. Select a tier from the **Size tier** dropdown list.
4. Click **Scale cluster** to queue the compute resize command.
5. Select a release from the **Target broker version** dropdown list.
6. Click **Upgrade broker** to queue the rolling broker upgrade.
7. Click **Pause agent** to halt command execution on the cluster agent.
8. Click **Resume agent** to re-enable command execution when ready.
9. Click the **Command logs** tab to watch live execution output.
10. Click **Lifecycle controls** to return to the cluster action cards.
11. Type the exact cluster name in **Confirm cluster name**.
12. Click **Destroy cluster** to queue permanent teardown of the cluster.

![BYOC clusters list highlighting the Manage button on a cluster row](../assets/screenshots/s12b/manage-and-destroy-cluster-step-01.png)

_Step 1: Open the BYOC clusters list and click Manage on the target cluster._

![Lifecycle controls drawer showing Scale cluster, Upgrade broker, Paused badge, and Resume agent](../assets/screenshots/s12b/manage-and-destroy-cluster-step-02.png)

_Step 2: Scale, upgrade, or pause the agent; the Paused badge and Resume agent button appear immediately._

## Check the result

After you click **Pause agent**, the drawer header displays the red **Paused** badge and the button changes to **Resume agent**.

After you click **Scale cluster** or **Upgrade broker**, the **Command logs** tab streams live output for the latest command.

Typing the exact cluster name enables the **Destroy cluster** button so you can delete the cluster safely.

![Destroy cluster guard showing Confirm cluster name filled and Destroy cluster enabled](../assets/screenshots/s12b/manage-and-destroy-cluster-step-03.png)

_Step 3: Enter the exact cluster name in Confirm cluster name to enable Destroy cluster._

## Every option on this screen

### Main settings

- **Option label and key:** **Cluster size** (`size_tier`).
- **What it does:** Queues a scale command to resize CPU, memory, and connection capacity for your BYOC cluster.
- **Default and allowed values:** Pre-filled with the cluster's current tier. Allowed values are `small`, `medium`, and `large`.
- **Example and error behavior:** Example: `large`. Disabled with **Organization admin role required** for `org:member` users.

- **Option label and key:** **Target broker version** (`target_version`).
- **What it does:** Queues a rolling upgrade command to move your BYOC broker nodes to a newer release.
- **Default and allowed values:** Pre-filled with the active broker version. Allowed values are `0.1.0`, `0.2.0`, `1.0.0`, and `1.1.0`.
- **Example and error behavior:** Example: `1.1.0`. Disabled with **Organization admin role required** for `org:member` users.

- **Option label and key:** **Pause/Resume agent** (`paused`).
- **What it does:** Toggles the agent kill-switch so the heartbeat gate halts or resumes queued Day-2 command execution.
- **Default and allowed values:** Default is `false` (**Pause agent**). Clicking **Pause agent** sets `paused` to `true` and displays **Resume agent**.
- **Example and error behavior:** Example: Click **Pause agent**. Disabled with **Organization admin role required** for `org:member` users.

- **Option label and key:** **Command logs** (`command_logs`).
- **What it does:** Opens the live Server-Sent Events (SSE) log stream for the cluster's latest Day-2 command.
- **Default and allowed values:** Tab available to both `org:admin` and `org:member` roles. Shows `No command logs available for this cluster yet.` when empty.
- **Example and error behavior:** Example: Click **Command logs**. Displays live stdout lines and the final command status badge.

- **Option label and key:** **Confirm cluster name** (`confirm_cluster_name`).
- **What it does:** Protects against accidental deletion by requiring you to type the exact cluster name before **Destroy cluster** unlocks.
- **Default and allowed values:** Default is empty. Must match `<cluster.name>` character for character.
- **Example and error behavior:** Example: `prod-eu-broker-1`. Wrong text shows `"Cluster name does not match <cluster.name>."` and keeps **Destroy cluster** disabled.

### Advanced parameters

None on this screen.
