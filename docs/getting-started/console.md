---
title: "Console"
description: "Check the broker management API and open the standalone IndraMQTT Console."
sidebar:
  order: 15
---

# Console

Start the broker from [First start](./first-start.md). Check the management API on port 18083, then open the standalone IndraMQTT Console:

## Before you start

- Start the broker from [First start](./first-start.md).
- Use a browser on the same machine.
- Use the file below. It allows anonymous clients.

```toml test
[node]
id = "docs-console"

[listeners.tcp]
bind = "0.0.0.0:1883"

[listeners.api]
bind = "0.0.0.0:18083"

[logging]
level = "warn"

[auth]
allow_anonymous = true
```

## Check that it works

Send a request to `http://localhost:18083/status`. Use port 18083 or your API bind. The management API returns a 200 answer. Open the standalone IndraMQTT Console to manage the broker.


```mermaid
flowchart LR
    Console["Console"] -- "call :18083" --> API["listeners.api"]
    API -- "GET /status" --> Ok["status 200"]
    API -- "status" --> Ctl["indra ctl status"]
```

```sh test
python3 - <<'PY'
import os, socket
port = int(os.environ.get("API_PORT", "18083"))
sock = socket.create_connection(("127.0.0.1", port), timeout=5)
sock.sendall(b"GET /status HTTP/1.0\r\nHost: docs\r\n\r\n")
print(sock.makefile().read().splitlines()[0].split()[1])
PY
```

```output
200
```

The operator command shows the same broker in a terminal:

```sh no-test
# Output lists live nodes and varies. The example test does not compare it.
indra ctl --endpoint http://localhost:18083 --api-key "$API_KEY" status
```

## Next steps

Learn the model in [Concepts](../concepts/index.md). It explains topics, sessions and delivery.
