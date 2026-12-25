---
title: "Support tickets"
description: "Create, track, and attach diagnostics to support tickets."
---

# Support tickets

Use this guide to filter support tickets, open a new ticket, post replies, upload safe attachments, and download files.

A support ticket tracks one help request between your organization and the support team.

An attachment adds a diagnostic file, such as a broker log or screenshot, to your ticket thread.

![Safe support ticket attachment upload validation and nosniff download flow](../assets/svg/support-ticket-attachments-flow.svg)

## Steps

1. In the left navigation sidebar, click **Account**, then click **Support tickets**.
2. Click **Open** in **Status filter** to list open tickets.
3. Click **New ticket** to open the creation drawer.
4. Type a short summary in **Subject**.
5. Select `High` from the **Priority** dropdown.
6. Type the problem details in **Description**.
7. Click **Create ticket** to submit the request.
8. Click the ticket row in the table to open the thread drawer.
9. Click **Attach file** and select a PNG, JPEG, PDF, JSON, or TXT file.
10. Type your update in **Reply message**.
11. Click **Send reply** to post your message to the thread.
12. Click **Download attachment** on an attachment badge to save the file.

![Support tickets page highlighting Account, Support tickets, and Open in Status filter](../assets/screenshots/s10/support-tickets-step-01.png)

_Step 1: Open Support tickets from Account and filter the list by Open status._

![New ticket drawer with Subject, Priority, Description filled and Create ticket highlighted](../assets/screenshots/s10/support-tickets-step-02.png)

_Step 2: Complete Subject, Priority, and Description in the New ticket drawer._

## Check the result

The ticket detail drawer displays your posted message in the thread list and shows each uploaded file as an attachment badge.

The server accepts only `PNG`, `JPEG`, `PDF`, `JSON`, and `TXT` files up to `10 MiB`, with a maximum of `10` attachments per ticket.

If a file fails validation, an alert banner explains the `409` attachment limit, `413` size limit, or `415` unsupported file type error.

Downloads include a `nosniff` header so the browser saves the file safely instead of running embedded scripts.

![Ticket detail drawer showing the posted reply, attachment badge, and Download attachment button](../assets/screenshots/s10/support-tickets-step-03.png)

_Step 3: Confirm the posted reply, attachment badge, and Download attachment button inside the ticket drawer._

## Every option on this screen

### Main settings

- **Option label and key:** **Status filter** (`status`).
- **What it does:** Filters the ticket table by workflow state so you can focus on active or finished requests.
- **Default and allowed values:** Default is `All`. Allowed values are `All`, `Open`, `Pending`, `Resolved`, and `Closed`.
- **Example and error behavior:** Example: Click **Open**. A failed fetch displays `Failed to load tickets.`

- **Option label and key:** **Subject** (`subject`).
- **What it does:** Sets the short title shown in the ticket table and the detail drawer header.
- **Default and allowed values:** Default is empty. Text up to `160` characters. Required.
- **Example and error behavior:** Example: `Broker TLS handshake timeout`. Submitting an empty value shows `Subject is required.`

- **Option label and key:** **Priority** (`priority`).
- **What it does:** Marks how urgently your organization needs help with the issue.
- **Default and allowed values:** Default is `Normal`. Allowed values are `Low`, `Normal`, `High`, and `Urgent`.
- **Example and error behavior:** Example: `High`. A failed submission shows `Failed to create ticket.`

- **Option label and key:** **Description** (`ticket_body`).
- **What it does:** Captures the initial problem details, symptoms, and affected broker deployment in the opening message.
- **Default and allowed values:** Default is empty. Text up to `4000` characters. Required.
- **Example and error behavior:** Example: `Clients see TLS EOF on port 8883.` Submitting an empty value shows `Description is required.`

- **Option label and key:** **Reply message** (`reply_body`).
- **What it does:** Adds a new follow-up message to the selected ticket thread.
- **Default and allowed values:** Default is empty. Non-empty text is required to enable **Send reply**.
- **Example and error behavior:** Example: `Uploaded the broker trace JSON.` A failed post shows `Failed to send reply.`

- **Option label and key:** **Attach file** (`file`).
- **What it does:** Uploads a diagnostic file to tenant object storage after extension, MIME, size, and magic-byte validation.
- **Default and allowed values:** Default is no file selected. Allowed formats are `PNG`, `JPEG`, `PDF`, `JSON`, and `TXT` up to `10 MiB`, max `10` files.
- **Example and error behavior:** Example: `trace.json`. Exceeding `10` files shows `409` (`Maximum 10 attachments reached for this ticket.`), oversized files show `413` (`File exceeds the 10 MiB size limit.`), and blocked types such as SVG show `415` (`Unsupported file type. Allowed: PNG, JPEG, PDF, JSON, TXT.`).

- **Option label and key:** **Download attachment** (`download_attachment`).
- **What it does:** Fetches the verified file from tenant storage with `nosniff` protection and saves it to your computer.
- **Default and allowed values:** Rendered on every attachment badge. Disabled while a request is in progress.
- **Example and error behavior:** Example: Click **Download attachment** next to `trace.json`. A failed download shows `Failed to download attachment.`

### Advanced parameters

None on this screen.
