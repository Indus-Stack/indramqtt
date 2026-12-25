---
title: "Listeners and config validation"
description: "Manage MQTT listeners and validate broker configuration changes."
---

# Listeners and config validation

Use this guide to inspect network listeners, update listener settings, control listener states, and validate broker configuration files.

A listener is a network port where the broker accepts incoming MQTT or WebSocket client connections.

![Listener lifecycle and configuration validation flow](../assets/svg/listeners-lifecycle-and-validation.svg)

_Overview: Static `indra.toml` definitions, runtime listener controls, and configuration validation._

## Steps

1. In the left navigation sidebar, click **Broker**, then click **Listeners**.
2. Select a protocol in **Type** to filter the listeners table by `tcp`, `ssl`, `ws`, `wss`, or `quic`.
3. Click **Start**, **Stop**, or **Restart** in a listener row to change its runtime state.
4. Click **Delete**, then click **Confirm delete** to remove a listener from the active runtime table.
5. Click **Edit** on a listener row to open the **Edit listener** drawer.
6. Update **Bind**, **Max connections**, or **Enabled** in the drawer.
7. Click **Advanced parameters** to expand TLS, TCP, and WebSocket settings.
8. Click **Save listener** to apply the updated listener configuration.
9. Click **Validate configuration** in the top bar to open the validation drawer.
10. Paste or edit the configuration text in **Candidate indra.toml configuration**.
11. Click **Run validation** to test the configuration without restarting the broker.
12. Type a setting path in **Configuration key** and click **Explain key** to inspect its effective value.

![Listeners page highlighting Broker Listeners in the left navigation sidebar](../assets/screenshots/s06d/listeners-and-config-validation-step-01.png)

_Step 1: Open Listeners from the Broker section in the left navigation sidebar._

![Edit listener drawer showing Main settings and Save listener button](../assets/screenshots/s06d/listeners-and-config-validation-step-02.png)

_Step 2: Open the Edit listener drawer to modify runtime listener fields._

![Edit listener drawer with Advanced parameters expanded for TLS, TCP, and WebSocket options](../assets/screenshots/s06d/listeners-and-config-validation-step-03.png)

_Step 3: Expand Advanced parameters to configure TLS, TCP, and WebSocket settings._

## Check the result

After clicking **Save listener**, a green status banner displays `Saved listener <id>.` and the table refreshes.

Not verified: see failure record for **Run validation** (`POST /api/v1/config/validate`).

Note that adding brand-new listener ports requires editing `indra.toml` and restarting the broker.

![Listeners page showing Saved listener confirmation banner](../assets/screenshots/s06d/listeners-and-config-validation-step-04.png)

_Step 4: Confirm the Saved listener status banner after updating a listener._

## Every option on this screen

### Main settings

- **Option label and key:** **Type** (`type`).
- **What it does:** Filters the listeners table or sets the transport protocol for the edited listener.
- **Default and allowed values:** Table filter defaults to `All`. Edit drawer allows `tcp`, `ssl`, `ws`, `wss`, or `quic`.
- **Example and error behavior:** Example: `tcp`. Selecting an unsupported protocol fails server validation with a `400` error.

- **Option label and key:** **ID** (`id`).
- **What it does:** Identifies the listener uniquely in the broker, typically formatted as `<type>:<name>`.
- **Default and allowed values:** Read-only string derived from the listener configuration in `indra.toml`.
- **Example and error behavior:** Example: `tcp:default`. Requesting an unknown listener ID returns a `404` error.

- **Option label and key:** **Enabled** (`enable`).
- **What it does:** Controls whether the listener starts accepting client connections when the broker loads or saves it.
- **Default and allowed values:** Default is `true` (checked). Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Unchecking **Enabled** stops new connections after saving.

- **Option label and key:** **Name** (`name`).
- **What it does:** Sets the human-readable listener name within its protocol group.
- **Default and allowed values:** Default is the existing listener name. Optional string.
- **Example and error behavior:** Example: `default`. Leaving **Name** blank omits the field from the update request.

- **Option label and key:** **Bind** (`bind`).
- **What it does:** Specifies the IP address and port where the listener accepts incoming connections.
- **Default and allowed values:** Required `<ip>:<port>` or `<port>` string, such as `0.0.0.0:1883`.
- **Example and error behavior:** Example: `0.0.0.0:1883`. Invalid address or port syntax returns a `400` validation error.

- **Option label and key:** **Acceptors** (`acceptors`).
- **What it does:** Sets the number of background acceptor tasks handling incoming socket handshakes.
- **Default and allowed values:** Optional positive integer. Blank leaves the current broker value unchanged.
- **Example and error behavior:** Example: `16`. Negative or non-numeric input fails validation with a `400` error.

- **Option label and key:** **Max connections** (`max_connections`).
- **What it does:** Limits how many concurrent client connections this listener allows at one time.
- **Default and allowed values:** Optional positive integer. Blank leaves the current limit unchanged.
- **Example and error behavior:** Example: `102400`. Values below `1` are rejected with a `400` error.

- **Option label and key:** **Backlog** (`backlog`).
- **What it does:** Sets the operating system TCP listen queue length for pending connections.
- **Default and allowed values:** Optional positive integer. Blank leaves the current broker default unchanged.
- **Example and error behavior:** Example: `1024`. Non-integer or negative values return a `400` validation error.

- **Option label and key:** **Zone** (`zone`).
- **What it does:** Assigns the listener to a configuration zone that groups shared broker limits.
- **Default and allowed values:** Default is `default`. Optional non-empty zone string.
- **Example and error behavior:** Example: `default`. Referencing an undefined zone returns a `400` error.

- **Option label and key:** **Mountpoint** (`mountpoint`).
- **What it does:** Prepends a fixed topic prefix to every topic published or subscribed through this listener.
- **Default and allowed values:** Default is empty. Optional MQTT topic prefix string.
- **Example and error behavior:** Example: `tenants/acme/`. Invalid MQTT wildcard characters (`+` or `#`) return a `400` error.

- **Option label and key:** **Candidate indra.toml configuration** (`toml`).
- **What it does:** Holds the candidate TOML configuration text tested by **Run validation** without changing live broker state.
- **Default and allowed values:** Pre-filled with a sample `[listeners.tcp.default]` block. Required TOML string.
- **Example and error behavior:** Example: `[listeners.tcp.default]` with `bind = "0.0.0.0:1883"`. Malformed TOML shows an alert banner.

- **Option label and key:** **Configuration key** (`key`).
- **What it does:** Specifies a dotted configuration path to inspect with **Explain key**.
- **Default and allowed values:** Default is `listeners.tcp.default.bind`. Optional dotted configuration key string.
- **Example and error behavior:** Example: `listeners.tcp.default.bind`. Unknown keys return an error or empty explanation.

### Advanced parameters

- **Option label and key:** **TLS options** (`ssl_options`).
- **What it does:** Groups server certificate, private key, and client verification settings for `ssl` and `wss` listeners.
- **Default and allowed values:** Optional object containing `certfile`, `keyfile`, `cacertfile`, `verify`, and `fail_if_no_peer_cert`.
- **Example and error behavior:** Example: configure `certfile` and `keyfile` for TLS. Unreadable paths fail when saving.

- **Option label and key:** **Certificate path** (`certfile`).
- **What it does:** Sets the file path to the PEM-encoded server certificate presented during TLS handshakes.
- **Default and allowed values:** Default is empty. Optional server file path string.
- **Example and error behavior:** Example: `/etc/indramqtt/certs/server.pem`. Missing files cause a `400` error on TLS listeners.

- **Option label and key:** **Private key path** (`keyfile`).
- **What it does:** Sets the file path to the PEM-encoded private key matching the server certificate.
- **Default and allowed values:** Default is empty. Optional server file path string.
- **Example and error behavior:** Example: `/etc/indramqtt/certs/server.key`. Mismatched or missing keys return a `400` error.

- **Option label and key:** **CA certificate path** (`cacertfile`).
- **What it does:** Sets the file path to the Certificate Authority bundle used to verify client certificates.
- **Default and allowed values:** Default is empty. Optional server file path string.
- **Example and error behavior:** Example: `/etc/indramqtt/certs/ca.pem`. Invalid PEM files return a `400` error.

- **Option label and key:** **Peer verification** (`verify`).
- **What it does:** Controls whether the listener requests and verifies client TLS certificates.
- **Default and allowed values:** Allowed values are `verify_none` or `verify_peer`.
- **Example and error behavior:** Example: `verify_peer`. Any other value is rejected with a `400` error.

- **Option label and key:** **Require client certificate** (`fail_if_no_peer_cert`).
- **What it does:** Rejects TLS connections when a client does not send a valid client certificate.
- **Default and allowed values:** Default is `false`. Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Enabling this without `cacertfile` rejects all TLS clients.

- **Option label and key:** **TCP and proxy protocol options** (`tcp_options`).
- **What it does:** Groups socket performance flags and load-balancer Proxy Protocol settings for TCP-based listeners.
- **Default and allowed values:** Optional object containing `proxy_protocol`, `proxy_protocol_timeout`, `nodelay`, `keepalive`, and `reuseaddr`.
- **Example and error behavior:** Example: enable `nodelay` for low-latency telemetry. Invalid subfields return a `400` error.

- **Option label and key:** **Enable proxy protocol** (`proxy_protocol`).
- **What it does:** Parses HAProxy or load-balancer Proxy Protocol headers to preserve the real client IP address.
- **Default and allowed values:** Default is `false`. Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Direct clients without a proxy header are disconnected when enabled.

- **Option label and key:** **Proxy protocol timeout** (`proxy_protocol_timeout`).
- **What it does:** Sets how long the listener waits for the Proxy Protocol header before closing the socket.
- **Default and allowed values:** Default is empty. Duration string such as `3s`.
- **Example and error behavior:** Example: `3s`. Invalid duration strings return a `400` validation error.

- **Option label and key:** **TCP nodelay** (`nodelay`).
- **What it does:** Disables Nagle buffering so small MQTT packets are sent immediately.
- **Default and allowed values:** Default is `true`. Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Non-boolean values are rejected with a `400` error.

- **Option label and key:** **TCP keepalive** (`keepalive`).
- **What it does:** Configures OS-level TCP keepalive probes for idle client sockets.
- **Default and allowed values:** Default is empty. Optional string such as `none` or `idle,interval,count`.
- **Example and error behavior:** Example: `60,10,3`. Malformed keepalive strings return a `400` validation error.

- **Option label and key:** **Reuse address** (`reuseaddr`).
- **What it does:** Allows the socket to bind immediately when restarting a listener in `TIME_WAIT` state.
- **Default and allowed values:** Default is `true`. Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Non-boolean values are rejected with a `400` error.

- **Option label and key:** **WebSocket and rate-limit options** (`websocket`).
- **What it does:** Configures WebSocket endpoint paths, frame limits, compression, and per-listener connection or publish rates.
- **Default and allowed values:** Optional object containing `mqtt_path`, `max_frame_size`, `compress`, `max_conn_rate`, and `max_pub_rate`.
- **Example and error behavior:** Example: set `mqtt_path` to `/mqtt`. Invalid subfields return a `400` error.

- **Option label and key:** **MQTT WebSocket path** (`mqtt_path`).
- **What it does:** Sets the HTTP URL path where WebSocket clients upgrade to MQTT.
- **Default and allowed values:** Default is `/mqtt`. String starting with `/`.
- **Example and error behavior:** Example: `/mqtt`. Paths without a leading slash fail WebSocket routing.

- **Option label and key:** **Max frame size (bytes)** (`max_frame_size`).
- **What it does:** Limits the maximum WebSocket frame payload size in bytes.
- **Default and allowed values:** Optional positive integer. Blank uses the broker default.
- **Example and error behavior:** Example: `1048576`. Values below `1` return a `400` validation error.

- **Option label and key:** **Enable per-message deflate** (`compress`).
- **What it does:** Enables WebSocket per-message deflate compression to reduce bandwidth for large payloads.
- **Default and allowed values:** Default is `false`. Boolean (`true` or `false`).
- **Example and error behavior:** Example: `true`. Non-boolean values return a `400` error.

- **Option label and key:** **Max connections per second** (`max_conn_rate`).
- **What it does:** Caps how many new client connections this listener accepts each second.
- **Default and allowed values:** Optional positive integer. Blank means unlimited.
- **Example and error behavior:** Example: `1000`. Negative numbers return a `400` validation error.

- **Option label and key:** **Max publishes per second** (`max_pub_rate`).
- **What it does:** Caps how many incoming `PUBLISH` packets this listener accepts each second.
- **Default and allowed values:** Optional positive integer. Blank means unlimited.
- **Example and error behavior:** Example: `5000`. Negative numbers return a `400` validation error.
