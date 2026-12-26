---
title: "Cloud R2 backups"
description: "Create, verify, and restore encrypted Cloud R2 backups."
---

# Cloud R2 backups

:::note[BYOC only]
Cloud R2 backups are available on dedicated BYOC deployments only. They are not available on the shared Free tier.
:::

Use this guide to export dedicated BYOC broker state to tenant-scoped R2 storage, download or delete archives, and restore broker data.

A **cloud backup** streams a gzipped `.tar.gz` archive of broker configuration, users, and retained messages into isolated R2 storage.

**Broker files** lists local backup archives staged directly on the broker node under `/api/v1/data/files`.

![BYOC backup export flow with streamed 50 MiB guard, tenant R2 bucket, and two-step restore](../assets/svg/r2-backup-restore-flow.svg)

_Overview: The broker exports a .tar.gz archive through a 50 MiB stream guard into tenant R2 storage and requires explicit confirmation before restore._

## Steps

1. In the left navigation sidebar, click **Platform**, then click **Backups**.
2. Click **Create backup** to open the **Create backup** drawer.
3. Click **Advanced parameters** to expand export options.
4. Enter `s08c-doc-backup.tar.gz` in **Filename**.
5. Click **Start export** to stream the backup archive into R2 storage.
6. Click **Restore** on the created row in **Cloud R2 backups**.
7. Check **Confirm overwrite of current broker data** to unlock **Run restore**.
8. Click **Advanced parameters** to expand restore options.
9. Check **Dry run** to validate the restore without overwriting live data.
10. Click **Run restore** to import the archive into the broker.

![Backups page showing Platform Backups in the left navigation sidebar](../assets/screenshots/s08c/cloud-backups-step-01.png)

_Step 1: Open Backups from the Platform section in the left navigation sidebar._

![Create backup drawer with expanded Advanced parameters and Filename filled](../assets/screenshots/s08c/cloud-backups-step-02.png)

_Step 2: Expand Advanced parameters inside Create backup and enter an archive filename._

![Restore drawer with Confirm overwrite checked and Dry run enabled](../assets/screenshots/s08c/cloud-backups-step-03.png)

_Step 3: Confirm overwrite, expand Advanced parameters, and enable Dry run before restoring._

## Check the result

After clicking **Start export**, the **Cloud R2 backups** table lists the new `.tar.gz` archive with its byte size and UTC timestamp.

After clicking **Run restore**, a confirmation banner states: `Restored broker data from <filename>.`

Full-broker backups are available only to `org:admin` users on dedicated BYOC deployments.

On shared Mode A deployments, mutation buttons stay disabled and an alert states: `Full-broker backups require a dedicated BYOC deployment. Shared Mode A tenants cannot export or restore broker-wide state.`

Exported archives are capped at `50 MiB` (`52428800` bytes); larger exports return `HTTP 413`.

Unstaged fallback uploads during restore are capped at `1.5 MiB`; larger archives must already exist in **Broker files**.

![Backups page showing the green Restored broker data confirmation banner](../assets/screenshots/s08c/cloud-backups-step-04.png)

_Step 4: Confirm the green Restored broker data banner appears above Cloud R2 backups._

## Every option on this screen

### Main settings

- **Option label and key:** **Refresh** (`refresh`).
- **What it does:** Reloads the **Cloud R2 backups** list from tenant-scoped R2 storage.
- **Default and allowed values:** Button; disabled on Mode A deployments or while loading.
- **Example and error behavior:** Example: click **Refresh**. HTTP `403` displays the BYOC-only access error banner.

- **Option label and key:** **Create backup** (`create_backup`).
- **What it does:** Opens the **Create backup** drawer to stream a new broker export into R2.
- **Default and allowed values:** Primary button; disabled on Mode A deployments or for `org:member` users.
- **Example and error behavior:** Example: click **Create backup**. Read-only members see the `org:admin` requirement notice.

- **Option label and key:** **Filter backups** (`filter_backups`).
- **What it does:** Filters **Cloud R2 backups** rows in the browser by filename, size, or timestamp.
- **Default and allowed values:** Empty text input; matches any substring.
- **Example and error behavior:** Example: `backup-`. Zero matching rows show `No cloud backups found.`.

- **Option label and key:** **Download** (`download_backup`).
- **What it does:** Streams the selected `.tar.gz` archive from tenant R2 storage to your browser.
- **Default and allowed values:** Cloud R2 row button; disabled on Mode A deployments or while busy.
- **Example and error behavior:** Example: click **Download**. Missing objects return `HTTP 404`.

- **Option label and key:** **Restore** (`restore_backup`).
- **What it does:** Opens the **Restore** drawer for the selected R2 archive with confirmation unchecked.
- **Default and allowed values:** Cloud R2 row button; disabled on Mode A deployments or for `org:member` users.
- **Example and error behavior:** Example: click **Restore** on a backup row. **Run restore** stays disabled until confirmed.

- **Option label and key:** **Delete** (`delete_backup`).
- **What it does:** Permanently removes the selected backup archive from tenant R2 storage.
- **Default and allowed values:** Danger Cloud R2 row button; disabled on Mode A or for `org:member` users.
- **Example and error behavior:** Example: click **Delete**. Missing objects return `HTTP 404`.

- **Option label and key:** **Upload archive** (`upload_broker_file`).
- **What it does:** Base64-encodes a local archive file and stages it directly on the broker under `/api/v1/data/files`.
- **Default and allowed values:** File input; disabled on Mode A deployments or for `org:member` users.
- **Example and error behavior:** Example: select a `.tar.gz` file. Files exceeding broker limits return `HTTP 413`.

- **Option label and key:** **Filter broker files** (`filter_broker_files`).
- **What it does:** Filters the current **Broker files** page in the browser by filename, size, or timestamp.
- **Default and allowed values:** Empty text input; matches any substring on the current `10`-row page.
- **Example and error behavior:** Example: `backup-`. Zero matching rows show `No broker files found.`.

- **Option label and key:** **Download** (`download_broker_file`).
- **What it does:** Downloads a staged archive file directly from the broker node.
- **Default and allowed values:** Broker files row button; disabled while an action is in flight.
- **Example and error behavior:** Example: click **Download** on a broker file row. Missing files return `HTTP 404`.

- **Option label and key:** **Delete** (`delete_broker_file`).
- **What it does:** Deletes a staged archive file from the broker node.
- **Default and allowed values:** Danger Broker files row button; disabled on Mode A or for `org:member` users.
- **Example and error behavior:** Example: click **Delete**. Read-only members cannot delete staged broker files.

- **Option label and key:** **Previous** (`previous_page`).
- **What it does:** Moves to the previous page of **Broker files** (`10` items per page).
- **Default and allowed values:** Pagination button; disabled on page `1`.
- **Example and error behavior:** Example: click **Previous** on page `2`. Stays disabled when already on page `1`.

- **Option label and key:** **Next** (`next_page`).
- **What it does:** Advances to the next page of **Broker files** (`10` items per page).
- **Default and allowed values:** Pagination button; disabled on the final page.
- **Example and error behavior:** Example: click **Next** when more than `10` broker files exist. Stays disabled on the last page.

- **Option label and key:** **Start export** (`start_export`).
- **What it does:** Triggers broker export and streams the resulting archive through the `50 MiB` guard into R2.
- **Default and allowed values:** Primary drawer button; disabled on Mode A, for `org:member`, or while busy.
- **Example and error behavior:** Example: click **Start export**. Archives over `50 MiB` fail with `HTTP 413`.

- **Option label and key:** **Confirm overwrite of current broker data** (`confirm_restore`).
- **What it does:** Explicitly confirms that restoring an archive may overwrite live broker configuration, users, and retained messages.
- **Default and allowed values:** Checkbox; unchecked (`false`) by default and required (`true`) to enable **Run restore**.
- **Example and error behavior:** Example: checked (`true`). Unchecked requests are blocked in UI and return `HTTP 400` from BFF.

- **Option label and key:** **Run restore** (`run_restore`).
- **What it does:** Imports the selected R2 backup archive into the BYOC broker node.
- **Default and allowed values:** Danger drawer button; disabled until **Confirm overwrite of current broker data** is checked.
- **Example and error behavior:** Example: click **Run restore**. Unstaged archives over `1.5 MiB` return `HTTP 413`.

- **Option label and key:** **Cancel** (`cancel`).
- **What it does:** Closes the **Create backup** or **Restore** drawer without running any export or import.
- **Default and allowed values:** Secondary drawer button; always enabled while a drawer is open.
- **Example and error behavior:** Example: click **Cancel**. Discards unsaved drawer inputs and leaves broker state unchanged.

### Advanced parameters

- **Option label and key:** **Filename** (`filename`).
- **What it does:** Sets an optional custom archive filename for the exported backup.
- **Default and allowed values:** Empty string by default; defaults to a broker-generated timestamped `.tar.gz` filename.
- **Example and error behavior:** Example: `s08c-doc-backup.tar.gz`. Brokers that auto-name exports return `backup-<timestamp>-<seq>.tar.gz`.

- **Option label and key:** **Include configs** (`include_configs`).
- **What it does:** Includes broker configuration sections in the exported backup archive.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Unchecking omits configuration files from the export.

- **Option label and key:** **Include retained messages** (`include_retained`).
- **What it does:** Includes stored MQTT retained messages in the exported backup archive.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Unchecking exports configuration and users without retained payloads.

- **Option label and key:** **Include users and ACLs** (`include_users`).
- **What it does:** Includes built-in authentication users and access control rules in the exported backup archive.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Unchecking omits user credentials and ACL rules.

- **Option label and key:** **Gzip compress** (`compress`).
- **What it does:** Compresses the exported tar archive using gzip before streaming to R2.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Keeping compression enabled reduces transfer size under the `50 MiB` cap.

- **Option label and key:** **Overwrite configs** (`overwrite_configs`).
- **What it does:** Replaces current broker configuration sections with values from the backup archive during restore.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Unchecking preserves existing configuration values on the broker.

- **Option label and key:** **Overwrite users and ACLs** (`overwrite_users`).
- **What it does:** Replaces current built-in users and ACL rules with entries from the backup archive during restore.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Unchecking preserves existing users and ACL rules.

- **Option label and key:** **Restore retained messages** (`restore_retained`).
- **What it does:** Restores retained MQTT messages stored inside the backup archive back onto the broker.
- **Default and allowed values:** Boolean checkbox; defaults to `true`.
- **Example and error behavior:** Example: checked (`true`). Unchecking skips restoring retained topic payloads.

- **Option label and key:** **Dry run** (`dry_run`).
- **What it does:** Validates the backup archive and import plan without modifying live broker state.
- **Default and allowed values:** Boolean checkbox; defaults to `false`.
- **Example and error behavior:** Example: checked (`true`). Corrupt or unreadable archives return an HTTP `400` or `502` error banner.
