---
title: "Connect a device (starters)"
description: "Copy strict-TLS MQTT starter snippets for ESP32, Python, Node.js, Home Assistant, Node-RED, and CLI."
---

# Connect a device (starters)

The Console **Connect a device** page generates ready-to-run starter code for your deployment or workspace.

## Security defaults

All generated starters use strict TLS verification and never disable certificate checks:

- No `setInsecure()`, `rejectUnauthorized: false`, or `--insecure` flags.
- QoS 1 publishing with a fixed client ID.
- Exponential reconnect backoff.
- A password placeholder so credentials are never printed in shared snippets.

## Available targets

- **ESP32 (Arduino)** — TLS client with system root CA and reconnect loop.
- **Python (`paho-mqtt`)** — TLS v1.2+ with `on_connect` subscription and QoS 1 publish.
- **Node.js (`mqtt`)** — `mqtts://` URL with strict certificate verification.
- **Home Assistant** — MQTT integration YAML snippet.
- **Node-RED** — Broker TLS configuration values.
- **`mosquitto_pub`** — One-line CLI smoke test.

## Verify a connection

```mermaid
flowchart LR
  Open["Open Connect a device"] --> Copy["Pick target and copy TLS snippet"]
  Copy --> Creds["Set username and password"]
  Creds --> Pub["Publish QoS 1 message"]
  Pub --> View["Verify in Live view"]
```

```bash no-test
# Connects to the hosted IndraMQTT Cloud broker using deployment credentials.
mosquitto_pub \
  -h mqtt.indramqtt.com \
  -p 8883 \
  --capath /etc/ssl/certs \
  -u "<username>" \
  -P "<password>" \
  -t "sensors/bench/temp" \
  -m '{"temp":21.5}' \
  -q 1
```

Replace `<username>` and `<password>` with your deployment credentials. Watch the message arrive in the **Live view** or **Test** tab.
