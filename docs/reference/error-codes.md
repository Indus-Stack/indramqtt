---
title: "Error codes"
description: "Canonical HTTP management API error codes and MQTT v5 reason codes validated by IndraMQTT."
---

# Error codes

Use this reference to diagnose HTTP management API error responses and MQTT v5 reason codes returned or validated by the broker.

```mermaid
flowchart TD
    Err["Broker Error"] --> Kind{"Protocol"}
    Kind -- "HTTP API" --> Http["ApiError JSON {code, message}"]
    Kind -- "MQTT v5" --> Mqtt["Reason Code (u8)"]
    Http --> HFix["400/401/403/404/409: Fix request or auth"]
    Http --> HRetry["429/500: Back off and retry"]
    Mqtt --> MAuth["DISCONNECT / AUTH: Check credentials or session"]
    Mqtt --> MQos["PUBACK / PUBREC / PUBREL / PUBCOMP / Alias: Check QoS or topic"]
```

## HTTP API error codes

:::note[Canonical contract]
The `ApiError` enum in `crates/broker-api/src/errors.rs` is the canonical shared contract (24 variants returning `{ "code": "...", "message": "..." }`). Some existing handlers still emit legacy hand-rolled literals until they are migrated in a later wave.
:::

| Variant | HTTP status | JSON `code` | Fix |
|---|---|---|---|
| `NotFound` | `404` | `NOT_FOUND` | Check the resource ID in the URL path (rules, connectors, schemas). |
| `BadRequest` | `400` | `BAD_REQUEST` | Fix the malformed request body, query string, or topic filter. |
| `ClientIdNotFound` | `404` | `CLIENTID_NOT_FOUND` | Confirm the MQTT client ID exists on the broker. |
| `BadUsernameOrPwd` | `401` | `BAD_USERNAME_OR_PWD` | Supply a valid dashboard or API username and password. |
| `NamePwdError` | `401` | `NAME_PWD_ERROR` | Legacy login failure; verify the username and password. |
| `TooManyRequests` | `429` | `TOO_MANY_REQUESTS` | Rate limit reached on login or SCRAM challenge; wait and retry. |
| `AlreadyExists` | `400` | `ALREADY_EXISTS` | Use a unique name or update the existing user, rule, or connector. |
| `NotAuthorized` | `403` | `NOT_AUTHORIZED` | Use a token or API key with the required scope or role. |
| `Forbidden` | `403` | `FORBIDDEN` | Operation is forbidden under the current licence or node role. |
| `BadListenerId` | `404` | `BAD_LISTENER_ID` | Check the listener ID in the route path. |
| `BadNode` | `404` | `BAD_NODE` | Check the node name in the route path. |
| `TestFailed` | `400` | `TEST_FAILED` | Rule SQL dry-run (`POST /rules/test`) did not match; adjust the SQL or sample payload. |
| `ConnectionFailed` | `400` | `CONNECTION_FAILED` | Check target host, port, credentials, and network reachability for the connector or action. |
| `Unauthorized` | `401` | `UNAUTHORIZED` | Provide a valid, unexpired bearer token or API key. |
| `UserNotFound` | `404` | `USER_NOT_FOUND` | Confirm the dashboard username exists under `/users`. |
| `ErrorPwdNotMatch` | `400` | `ERROR_PWD_NOT_MATCH` | Verify the current password before changing it. |
| `NotAllowed` | `400` | `NOT_ALLOWED` | Operation is disallowed (for example, deleting the last administrator). |
| `ValidationFailed` | `400` | `VALIDATION_FAILED` | Fix invalid snapshot content before importing a backup. |
| `InternalError` | `500` | `INTERNAL_ERROR` | Backup apply or persist failed; inspect broker logs and retry. |
| `StoreNotReady` | `400` | `STORE_NOT_READY` | Wait until the required store finishes initializing, then retry. |
| `InvalidParameter` | `400` | `INVALID_PARAMETER` | Fix the malformed query or paging parameter. |
| `BadRpc` | `400` | `BAD_RPC` | Check the monitor query parameters or target node availability. |
| `BadFormData` | `400` | `BAD_FORM_DATA` | Fix the multipart form data fields and re-upload. |
| `Conflict` | `409` | `CONFLICT` | Reload the current server state (for example, stale quota version) and retry. |

## MQTT v5 reason codes

`crates/broker-protocol/src/` does not define a reason-code enum. It defines the `REASON_TOPIC_ALIAS_INVALID` constant in `crates/broker-protocol/src/v5.rs` and validates exact numeric `u8` match literals in `crates/broker-protocol/src/wire.rs` (`valid_ack_reason`, `valid_disconnect_reason`, and `decode_auth`).

### Topic alias (`crates/broker-protocol/src/v5.rs`)

| Hex | Decimal | Constant / MQTT 5.0 name | Fix |
|---|---|---|---|
| `0x94` | `148` | `REASON_TOPIC_ALIAS_INVALID` (Topic Alias invalid) | Use an alias between `1` and the negotiated `Topic Alias Maximum`. Never send alias `0`. |

### `PUBACK` and `PUBREC` (`crates/broker-protocol/src/wire.rs`, `valid_ack_reason`)

| Hex | Decimal | MQTT 5.0 name | Meaning |
|---|---|---|---|
| `0x00` | `0` | Success | Message accepted. |
| `0x10` | `16` | No matching subscribers | Message accepted, but no subscribers matched. |
| `0x80` | `128` | Unspecified error | Delivery failed without a specific reason. |
| `0x83` | `131` | Implementation specific error | Broker implementation rejected the publish. |
| `0x87` | `135` | Not authorized | Check ACL rules for publish permission on the topic. |
| `0x90` | `144` | Topic Name invalid | Fix the topic name syntax. |
| `0x91` | `145` | Packet Identifier in use | Use a unique packet identifier for in-flight QoS 1/2 publishes. |
| `0x97` | `151` | Quota exceeded | Reduce publish rate or increase the configured quota. |
| `0x99` | `153` | Payload format invalid | Match the payload bytes to the declared Payload Format Indicator. |

### `PUBREL` and `PUBCOMP` (`crates/broker-protocol/src/wire.rs`, `valid_ack_reason`)

| Hex | Decimal | MQTT 5.0 name | Meaning |
|---|---|---|---|
| `0x00` | `0` | Success | QoS 2 step accepted. |
| `0x92` | `146` | Packet Identifier not found | Packet ID is unknown or already completed. |

### `DISCONNECT` (`crates/broker-protocol/src/wire.rs`, `valid_disconnect_reason`)

| Hex | Decimal | MQTT 5.0 name |
|---|---|---|
| `0x00` | `0` | Normal disconnection |
| `0x04` | `4` | Disconnect with Will Message |
| `0x80` | `128` | Unspecified error |
| `0x81` | `129` | Malformed Packet |
| `0x82` | `130` | Protocol Error |
| `0x83` | `131` | Implementation specific error |
| `0x87` | `135` | Not authorized |
| `0x89` | `137` | Server busy |
| `0x8B` | `139` | Server shutting down |
| `0x8D` | `141` | Keep Alive timeout |
| `0x8E` | `142` | Session taken over |
| `0x8F` | `143` | Topic Filter invalid |
| `0x90` | `144` | Topic Name invalid |
| `0x93` | `147` | Receive Maximum exceeded |
| `0x94` | `148` | Topic Alias invalid |
| `0x95` | `149` | Packet too large |
| `0x96` | `150` | Message rate too high |
| `0x97` | `151` | Quota exceeded |
| `0x98` | `152` | Administrative action |
| `0x99` | `153` | Payload format invalid |
| `0x9A` | `154` | Retain not supported |
| `0x9B` | `155` | QoS not supported |
| `0x9C` | `156` | Use another server |
| `0x9D` | `157` | Server moved |
| `0x9E` | `158` | Shared Subscriptions not supported |
| `0x9F` | `159` | Connection rate exceeded |
| `0xA0` | `160` | Maximum connect time |
| `0xA1` | `161` | Subscription Identifiers not supported |
| `0xA2` | `162` | Wildcard Subscriptions not supported |

### `AUTH` (`crates/broker-protocol/src/wire.rs`, `decode_auth`)

| Hex | Decimal | MQTT 5.0 name | Meaning |
|---|---|---|---|
| `0x00` | `0` | Success | Enhanced authentication succeeded. |
| `0x18` | `24` | Continue authentication | Send the next authentication step. |
| `0x19` | `25` | Re-authenticate | Start enhanced re-authentication on the active connection. |

## Next steps

- Review management API endpoints in [API reference](./api/index.md).
- Connect a Cloud MQTT client in [Connect a client](../cloud/getting-started/connect-a-client.md).
- Check troubleshooting steps in [Troubleshooting](../operations/troubleshooting.md).
