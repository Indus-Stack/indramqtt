---
title: "Sign in and switch organizations"
description: "Sign in to IndraMQTT Cloud and switch between organizations."
---

# Sign in and switch organizations

Use this guide to switch your active organization, sign out, and sign back in to the IndraMQTT Console.

An organization is a separate workspace that groups your team deployments and access settings.

You only need a web browser to complete this task.

```mermaid
flowchart LR
    A["Sign in screen"] --> B["Console workspace"]
    B --> C["Organization switcher"]
    C --> D["Active organization"]
    D --> E["Sign out"]
    E --> A
```

## Steps

1. In the top header bar, click the **Organization** switcher.
2. Select **Beta Labs** to switch your active organization.
3. Click **Sign out** in the top header bar to leave the workspace.
4. Click **Sign in** on the sign-in screen to open the console again.

![Top header bar highlighting the Organization switcher](../assets/screenshots/s04/sign-in-and-organizations-step-01.png)

*Step 1: Open the Organization switcher in the top header bar.*

![Top header bar highlighting the Sign out button after switching to Beta Labs](../assets/screenshots/s04/sign-in-and-organizations-step-02.png)

*Step 2: Click Sign out after you select Beta Labs.*

## Check the result

After you click **Sign in**, the console loads the **Deployments** page inside the workspace.

The top header bar displays the **Organization** switcher and **Sign out** button again.

![Sign-in screen highlighting the Sign in button](../assets/screenshots/s04/sign-in-and-organizations-step-03.png)

*Step 3: Click Sign in on the sign-in screen to return to the console workspace.*

## Every option on this screen

### Main settings

- **Option label and key:** **Organization** (`organization`).
- **What it does:** Selects the active organization workspace for the console header.
- **Default and allowed values:** Default is **Acme IoT**. Allowed values are **Acme IoT** and **Beta Labs**.
- **Example and error behavior:** Select **Beta Labs**. The select menu only accepts the listed organization options.

- **Option label and key:** **Sign out** (`sign_out`).
- **What it does:** Ends your current browser session and opens the sign-in screen.
- **Default and allowed values:** Action button. Always available when signed in to the local workspace.
- **Example and error behavior:** Click **Sign out**. The browser navigates to the **Sign in** screen. No form validation error applies.

- **Option label and key:** **Sign in** (`sign_in`).
- **What it does:** Starts a new local console session and opens the default **Deployments** screen.
- **Default and allowed values:** Action button. Shown on the signed-out **Sign in** screen.
- **Example and error behavior:** Click **Sign in**. The browser opens the **Deployments** screen. No form validation error applies.

### Advanced parameters

None on this screen.
