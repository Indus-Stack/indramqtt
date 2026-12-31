---
title: "Import from Mosquitto"
description: "Parse Mosquitto password and ACL files in your browser and import users and access rules safely."
---

# Import from Mosquitto

The **Import from Mosquitto** tool helps you move users and ACL rules from an existing Mosquitto broker into an IndraMQTT Cloud deployment.

## How it works

```mermaid
flowchart LR
  Select["Select files (<= 1 MiB)"] --> Parse["Parse locally in browser"]
  Parse --> Preview["Preview users and ACL rules"]
  Preview --> Confirm["Confirm idempotent import"]
```

1. Open your deployment in the Console and navigate to **Import**.
2. Select your `mosquitto.conf`, password file, and ACL file (up to 1 MiB total).
3. Your browser parses the files locally. Your old password file never leaves your browser.
4. Review the preview:
   - New random passwords are generated for each imported user (available as a one-time CSV download).
   - `topic` and `pattern` rules are converted to IndraMQTT ACL rules, including `%u` and `%c` placeholders.
   - Unsupported items such as bridges, plugins, and listeners are listed under **Not moved**.
5. Confirm the import.

## Validation rules

The server validates every imported item independently:

- Maximum 500 users per import.
- Safe `%u` and `%c` placeholders only; unknown `%` sequences are rejected.
- Imports are idempotent by username so you can re-run safely if interrupted.
