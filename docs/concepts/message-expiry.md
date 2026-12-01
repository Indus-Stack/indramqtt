---
title: Message Expiry Interval
description: MQTT 5.0 Message Expiry Interval on offline queues, inflight windows, and retained stores.
sidebar:
  order: 35
---

# Message Expiry Interval

MQTT 5.0 lets a publisher attach a Message Expiry Interval to each PUBLISH. The broker treats it as a deadline: once it passes, the message must not be delivered to any subscriber. This covers offline queues, inflight windows, and retained stores.

```mermaid
flowchart TD
    Pub["publisher"] -- "PUBLISH + message_expiry_interval" --> Broker["broker"]
    Broker -- "store while below deadline" --> Offline["offline queue"]
    Broker -- "hold while below deadline" --> Inflight["inflight window"]
    Broker -- "keep while below deadline" --> Retained["retained store"]
    Offline -- "expired -> drop" --> Drop["delivery.dropped.expired"]
    Inflight -- "expired -> drop" --> Drop
    Retained -- "expired -> drop" --> Drop
    Sub["subscriber"] -- "never receives expired" --> Offline
    Sub -- "never receives expired" --> Inflight
    Sub -- "never receives expired" --> Retained
```

## Before you start

- The broker is built and the `indramqtt` binary is on `PATH`.
- A free TCP port (default `1883`) and API port (default `18083`).
- An MQTT 5.0 client that can set the Message Expiry Interval property.

## Behaviour

- An omitted Message Expiry Interval property prevents expiry. The message never expires.
- A PUBLISH with `message_expiry_interval = 0` causes immediate message drop.
- A PUBLISH with `message_expiry_interval > 0` sets a deadline in seconds from the publish instant.
- Offline queues drop expired messages before replay on reconnect.
- Inflight windows drop expired messages before delivery.
- Retained stores drop expired messages before serving new subscribers.
- Each drop increments the `delivery.dropped.expired` counter exposed by `GET /api/v5/metrics`.
- Remaining expiry is recomputed on replay so subscribers see a refreshed interval.

> **Warning:** An expiry interval of `0` causes immediate message drop. Omit the property to prevent message expiry.

## Minimal example

This config enables the native TCP listener on `127.0.0.1:1883` with default settings, where expiry is enforced.

```toml no-test
# Fixed ports 1883 and 18083; the docs test remaps only 0.0.0.0 binds.
listeners = [
  { bind = "127.0.0.1:1883", kind = "mqtt", native = true }
]
api_bind = "127.0.0.1:18083"
data_dir = "/data/indra"
```

## Check that it works

1. Start the broker with the config above.
2. Connect a subscriber with a non-clean session, subscribe to `test/expiry` at QoS 1, then disconnect.
3. Connect a publisher and publish to `test/expiry` at QoS 1 with `message_expiry_interval = 1` and payload `expired-payload`.
4. Wait more than 1 second.
5. Reconnect the subscriber with the same client ID and clean session false.
6. The subscriber must not receive `expired-payload`.
7. Call `GET /api/v5/metrics` and confirm `delivery.dropped.expired` increased by one.

<!-- screenshot: metrics page showing delivery.dropped.expired counter -->

## Next steps

- [Management API metrics](../reference/metrics.md) — full metric reference including `delivery.dropped.expired`.
