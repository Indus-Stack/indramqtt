---
title: Will Delay Interval
description: MQTT 5.0 Will Delay Interval on abnormal disconnect, reconnect cancellation, and bounded pending will timers.
sidebar:
  order: 36
---

# Will Delay Interval

MQTT 5.0 lets a client attach property `0x18` (Will Delay Interval) in CONNECT Will Properties. The broker waits before publishing the will message when the client disconnects abnormally or sends `DISCONNECT` with reason code `0x04`. If the client reconnects with `Clean Start = false` before the delay expires, the broker cancels the pending will.

```mermaid
sequenceDiagram
    participant Client
    participant Broker as Broker (WillDelayStore)
    participant Sub as Subscriber
    Client->>Broker: CONNECT (Will + 0x18 WillDelay=5s, 0x11 SessionExpiry=30s)
    Broker-->>Client: CONNACK (0x00)
    Client--xBroker: Abnormal disconnect or DISCONNECT 0x04
    Broker->>Broker: Arm timer min(5s, 30s) (bound MAX_PENDING_WILLS=10000)
    alt Reconnects with Clean Start = false before 5s
        Client->>Broker: CONNECT (Clean Start = false)
        Broker->>Broker: Cancel and discard pending will
    else Delay expires without reconnect
        Broker->>Sub: PUBLISH will message
    end
```

## Before you start

- The broker is built and the `indramqtt` binary is on `PATH`.
- A free TCP port (default `1883`) and API port (default `18083`).
- An MQTT 5.0 client that can set Will Properties (`0x18`) and Session Expiry Interval (`0x11`).

## Behaviour

- Property `0x18` specifies the Will Delay Interval as a four-byte integer in seconds.
- If Will Properties omit property `0x18`, the broker sets the Will Delay Interval to `0` seconds.
- Duplicate property `0x18` returns `CONNACK` reason code `0x82` and closes the connection.
- Truncated property `0x18` returns `CONNACK` reason code `0x81` and closes the connection.
- On abnormal disconnect or `DISCONNECT 0x04`, the effective delay is `min(will_delay_interval, session_expiry_interval)` seconds.
- If `session_expiry_interval` is `0`, the effective delay is `0` and the broker publishes the will immediately.
- `DISCONNECT 0x00` discards the will message without publishing.
- Reconnecting with `Clean Start = true` publishes any pending will immediately.
- `DELETE /api/v5/clients/{clientid}` closes the connection abnormally and arms the Will Delay Interval timer.
- `WillDelayStore` enforces `MAX_PENDING_WILLS = 10_000`. When full, it evicts and publishes the oldest pending will immediately and increments `will_delay_overflow_total`.

> **Note:** MQTT 3.1.1 has no Will Delay Interval property and always publishes wills immediately on abnormal disconnect.

## Minimal example

This config enables the native TCP listener on `127.0.0.1:1883` and the HTTP API on `127.0.0.1:18083`.

```toml no-test
# Not verified: illustrative listener and auth config for the will delay walkthrough.
[listeners.tcp]
bind = "127.0.0.1:1883"

[listeners.api]
bind = "127.0.0.1:18083"

[auth]
allow_anonymous = true
```

## Check that it works

1. Start the broker with the config above.
2. Subscribe a client to `will/delayed`.
3. Connect an MQTT 5.0 publisher with `will_delay_interval = 2`, `session_expiry_interval = 30`, and will topic `will/delayed`.
4. Close the publisher TCP socket without sending `DISCONNECT`.
5. Confirm the subscriber receives nothing for 1 second and receives the will message after 2 seconds.

<!-- screenshot: subscriber receiving delayed will message after 2 seconds -->

## Next steps

- [Message Expiry Interval](./message-expiry.md) — expiration of queued, inflight, and retained messages.
- [Management API metrics](../reference/metrics.md) — full metric reference.
