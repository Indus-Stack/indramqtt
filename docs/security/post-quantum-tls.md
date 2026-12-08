---
title: Post-quantum TLS
description: Hybrid post-quantum key exchange (X25519MLKEM768) for TLS 1.3 listeners.
sidebar:
  order: 35
---

# Post-quantum TLS

Hybrid post-quantum key exchange protects TLS 1.3 sessions against harvest-now, decrypt-later attacks. IndraMQTT negotiates `X25519MLKEM768` by default and falls back to classical ECDHE when a peer does not support ML-KEM.

```mermaid
sequenceDiagram
    participant Cli as Client
    participant Kernel as Kernel
    Cli->>Kernel: ClientHello (X25519MLKEM768, X25519)
    alt post_quantum = "hybrid"
        Kernel-->>Cli: ServerHello (X25519MLKEM768 or X25519)
    else post_quantum = "required"
        Kernel-->>Cli: ServerHello (X25519MLKEM768 only, classical fails)
    else post_quantum = "disabled"
        Kernel-->>Cli: ServerHello (X25519, SECP256R1, SECP384R1)
    end
```

## Before you start

- Read [TLS and client certificates](./tls.md) for certificate setup.
- Prepare a server certificate and private key on disk.
- Keep ports 8883 and 18083 free.

## Minimal example

This configuration starts the management API and plain MQTT. Keep TLS disabled until certificate files exist.

```toml test
[node]
id = "docs-pqc-tls"

[listeners.tcp]
bind = "0.0.0.0:1883"

[listeners.ws]
bind = "0.0.0.0:8083"
path = "/mqtt"

[listeners.api]
bind = "0.0.0.0:18083"

[logging]
level = "warn"

[auth]
allow_anonymous = true
```

Enable hybrid post-quantum key exchange on the TLS listener.

```toml no-test
# Needs certificate files on disk. The docs test boots without them.
[listeners.tls]
enabled = true
bind = "0.0.0.0:8883"
cert_file = "/etc/indramqtt/server.pem"
key_file = "/etc/indramqtt/server.key"
post_quantum = "hybrid"
```

Require `X25519MLKEM768` on the TLS listener to reject classical-only clients.

```toml no-test
# Needs certificate files on disk. The docs test boots without them.
[listeners.tls]
enabled = true
bind = "0.0.0.0:8883"
cert_file = "/etc/indramqtt/server.pem"
key_file = "/etc/indramqtt/server.key"
post_quantum = "required"
```

## Check that it works

Validate the configuration directory before you start the broker.

```sh test
"${INDRAMQTT_BIN:-indramqtt}" --config-dir "${DOCS_CFG_DIR:-./docs-start}" --check-config
```

```output
ok
```

## Modes

| Mode | Offered groups | Classical-only client |
|---|---|---|
| `hybrid` (default) | `X25519MLKEM768`, `X25519`, `SECP256R1`, `SECP384R1` | Falls back to `X25519`. |
| `required` | `X25519MLKEM768` (TLS 1.3 only) | Fails at TLS handshake. |
| `disabled` | `X25519`, `SECP256R1`, `SECP384R1` | Negotiates classical ECDHE. |

## Observability

- Prometheus exposes `indramqtt_tls_handshakes_total{kx_group="...",pqc="true|false"}` on `GET /api/v1/metrics`.
- The client detail endpoint `GET /api/v5/clients/{clientid}` includes `tls_kx_group` and `tls_pqc` for TLS sessions.

## Limits

- Only `hybrid`, `required`, and `disabled` are valid values for `post_quantum`. Other values fail configuration validation.
- `X25519MLKEM768` requires TLS 1.3. Clients limited to TLS 1.2 fail when `post_quantum = "required"`.

## Next steps

- Configure certificates in [TLS and client certificates](./tls.md).
- Inspect every configuration key in the [settings reference](../reference/settings.md).