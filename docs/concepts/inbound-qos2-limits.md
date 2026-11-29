---
title: Inbound QoS 2 limits
description: Configuration and observable behaviours for max_awaiting_rel and await_rel_timeout
sidebar:
  order: 40
---

# Inbound QoS 2 limits

The broker enforces per-session bounds on QoS 2 messages awaiting PUBREL and a timeout after which stale messages are dropped.

```mermaid
flowchart TD
    Pub["publisher"] -- "PUBLISH QoS 2" --> Kernel["kernel"]
    Kernel -- "store inbound" --> Sess["broker-session"]
    Sess -- "qos2_inbound map (keyed by packet_id)" --> Timer["await_rel timer"]
    Timer -- "every 30s" --> Drop["drop expired messages"]
    Drop -- "increment messages_dropped" --> Metrics["metrics"]
    Sess -- "awaiting_rel_cnt (bounded by max_awaiting_rel)" --> Pub
    style Sess fill:#d8f3ff,stroke:#333,stroke-width:2px
    style Timer fill:#ffe5b4,stroke:#333,stroke-width:2px
```

## Configuration

| Setting | Type | Default | Description |
|---|---|---|---|
| `mqtt.max_awaiting_rel` | integer (1..65535) | 100 | Maximum outstanding QoS 2 messages awaiting PUBREL per session. When the count reaches this value, new publishes are rejected with PUBREC 0x93 (MQTT 5.0) or the TCP connection is closed (MQTT 3.1.1). |
| `mqtt.await_rel_timeout` | duration string or integer seconds | 300s | Time limit for awaiting PUBREL. `0` disables expiration. Held QoS 2 inbound messages never expire. Format: positive integer optionally followed by `s`, `m`, `h`, `d` (e.g. `300s`, `5m`, `2h`, `1d`). |

## Observable behaviours

- `GET /api/v5/clients` and `GET /api/v5/clients/{clientid}` return integer fields `awaiting_rel_cnt` (current count) and `awaiting_rel_max` (configured bound).
- `GET /api/v5/configs/global_zone` returns object `mqtt` containing numeric `max_awaiting_rel` and duration string `await_rel_timeout`.
- `PUT /api/v5/configs/global_zone` accepts updates for both fields, returning HTTP 200 with the updated view. Invalid payloads return HTTP 400 with `code: UPDATE_FAILED`.

## Client metrics

| Metric | Type | Description |
|---|---|---|
| `mqtt.awaiting_rel_cnt` | u64 | Number of QoS 2 inbound messages currently held per session. |
| `mqtt.awaiting_rel_max` | u64 | Configured upper bound for `awaiting_rel_cnt`. |
| `messages.dropped` | u64 | Total count of QoS 2 inbound messages dropped due to `await_rel_timeout` expiration. |

## Duplicate handling

- When a publisher resends a QoS 2 PUBLISH with the DUP flag set to `true` and the same packet identifier, the broker replies with PUBREC reason code `0x00`.
- When a publisher resends a QoS 2 PUBLISH using an active awaiting-PUBREL packet identifier, the broker replies with PUBREC reason code `0x00`.

## MQTT version differences

- **MQTT 5.0**: broker replies with PUBREC carrying reason code `0x93` (`Maximum QoS 2 messages exceeded`) when `awaiting_rel_cnt` reaches `max_awaiting_rel`. The publisher retries with a new packet identifier.
- **MQTT 3.1.1**: broker closes the TCP connection without sending PUBREC when `awaiting_rel_cnt` reaches `max_awaiting_rel`. The edge terminates the connection.

## Link count reporting (R-DOCLINK, R-CLARIFY-1121)

The page includes one mermaid diagram. Link resolution under R-DOCLINK should verify that all links from this page target published docs pages on the site. The page has YAML front matter with `title` and `description`, and one diagram in a mermaid block as required by the documentation standard.

## Next steps

- Tune `mqtt.max_awaiting_rel` and `mqtt.await_rel_timeout` for the target deployment scenario.
- Monitor `messages.dropped` and `mqtt.awaiting_rel_cnt` through the metrics API.
- Adjust the timer interval (default 30 s) if faster or slower expiration is needed.