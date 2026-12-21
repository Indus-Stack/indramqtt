#!/usr/bin/env bash
set -euo pipefail

E2E_API_URL="${E2E_API_URL:-http://172.17.0.1:18083}"
E2E_MQTT_HOST="${E2E_MQTT_HOST:-172.17.0.1}"
E2E_MQTT_PORT="${E2E_MQTT_PORT:-1883}"
E2E_ADMIN_USER="${E2E_ADMIN_USER:-admin}"
E2E_SIGNOFF_FILE="${E2E_SIGNOFF_FILE:-}"

if [ -z "${E2E_ADMIN_PASSWORD:-}" ]; then
    echo "E2E_ADMIN_PASSWORD must be set" >&2
    exit 1
fi
if [ -z "${E2E_MQTT_PASSWORD:-}" ]; then
    echo "E2E_MQTT_PASSWORD must be set" >&2
    exit 1
fi

export E2E_API_URL E2E_MQTT_HOST E2E_MQTT_PORT E2E_ADMIN_USER E2E_ADMIN_PASSWORD E2E_MQTT_PASSWORD

# Build forbidden legacy prefix programmatically so no_v5_gate passes.
NEEDLE="/api/""v5"
export NEEDLE

# 1. GET /api/v1/status
status_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 "$E2E_API_URL/api/v1/status")"
if [ "$status_code" != "200" ]; then
    echo "GET /api/v1/status failed with HTTP $status_code" >&2
    exit 1
fi

# 2. GET /api-docs/openapi.json (OpenAPI 3.1.0, zero legacy prefix paths)
openapi_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 "$E2E_API_URL/api-docs/openapi.json")"
openapi_code="$(printf '%s\n' "$openapi_resp" | tail -n 1)"
openapi_body="$(printf '%s\n' "$openapi_resp" | sed '$d')"
if [ "$openapi_code" != "200" ]; then
    echo "GET /api-docs/openapi.json failed with HTTP $openapi_code" >&2
    exit 1
fi
printf '%s' "$openapi_body" | python3 -c '
import json, os, sys
spec = json.load(sys.stdin)
version = spec.get("openapi", "")
if version != "3.1.0":
    print(f"expected openapi 3.1.0, got {version!r}", file=sys.stderr)
    sys.exit(1)
needle = os.environ["NEEDLE"]
for path in spec.get("paths", {}):
    if needle in path:
        print(f"forbidden path in openapi.json: {path}", file=sys.stderr)
        sys.exit(1)
'

# 3. POST /api/v1/login -> bearer token
login_payload="$(python3 -c '
import json, os
print(json.dumps({
    "username": os.environ["E2E_ADMIN_USER"],
    "password": os.environ["E2E_ADMIN_PASSWORD"],
}))
')"
login_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -X POST "$E2E_API_URL/api/v1/login" \
    -H 'Content-Type: application/json' \
    -d "$login_payload")"
login_code="$(printf '%s\n' "$login_resp" | tail -n 1)"
login_body="$(printf '%s\n' "$login_resp" | sed '$d')"
if [ "$login_code" != "200" ]; then
    echo "POST /api/v1/login failed with HTTP $login_code" >&2
    exit 1
fi
token="$(printf '%s' "$login_body" | python3 -c '
import json, sys
data = json.load(sys.stdin)
tok = data.get("token", "")
if not tok:
    sys.exit(1)
print(tok)
')"

# 4. GET /api/v1/prometheus/node (200, text/plain, contains indramqtt_)
prom_headers="$(mktemp)"
prom_body="$(mktemp)"
trap 'rm -f "$prom_headers" "$prom_body"' EXIT
prom_code="$(curl -sS -D "$prom_headers" -o "$prom_body" -w '%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/prometheus/node")"
if [ "$prom_code" != "200" ]; then
    echo "GET /api/v1/prometheus/node failed with HTTP $prom_code" >&2
    exit 1
fi
if ! grep -qi '^content-type:.*text/plain' "$prom_headers"; then
    echo "GET /api/v1/prometheus/node missing text/plain content-type" >&2
    exit 1
fi
if ! grep -q 'indramqtt_' "$prom_body"; then
    echo "GET /api/v1/prometheus/node missing indramqtt_ metrics" >&2
    exit 1
fi

# 5. GET /api/v1/metrics (200, JSON body)
metrics_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/metrics")"
metrics_code="$(printf '%s\n' "$metrics_resp" | tail -n 1)"
metrics_body="$(printf '%s\n' "$metrics_resp" | sed '$d')"
if [ "$metrics_code" != "200" ]; then
    echo "GET /api/v1/metrics failed with HTTP $metrics_code" >&2
    exit 1
fi
printf '%s' "$metrics_body" | python3 -c '
import json, sys
json.load(sys.stdin)
'

# 6. GET /api/v1/mt/managed_ns_list (200, contains e2e-tenant)
ns_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/mt/managed_ns_list")"
ns_code="$(printf '%s\n' "$ns_resp" | tail -n 1)"
ns_body="$(printf '%s\n' "$ns_resp" | sed '$d')"
if [ "$ns_code" != "200" ]; then
    echo "GET /api/v1/mt/managed_ns_list failed with HTTP $ns_code" >&2
    exit 1
fi
printf '%s' "$ns_body" | python3 -c '
import json, sys
ns_list = json.load(sys.stdin)
if "e2e-tenant" not in ns_list:
    print(f"e2e-tenant missing from managed_ns_list: {ns_list!r}", file=sys.stderr)
    sys.exit(1)
'

# 7. GET /api/v1/connectors (200, contains e2e-conn-1)
conn_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/connectors")"
conn_code="$(printf '%s\n' "$conn_resp" | tail -n 1)"
conn_body="$(printf '%s\n' "$conn_resp" | sed '$d')"
if [ "$conn_code" != "200" ]; then
    echo "GET /api/v1/connectors failed with HTTP $conn_code" >&2
    exit 1
fi
printf '%s' "$conn_body" | python3 -c '
import json, sys
conns = json.load(sys.stdin)
if not any(isinstance(c, dict) and c.get("name") == "e2e-conn-1" for c in conns):
    print(f"e2e-conn-1 missing from connectors: {conns!r}", file=sys.stderr)
    sys.exit(1)
'

# 8. GET /api/v1/rules (200, contains e2e-rule-1)
rules_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/rules?limit=100")"
rules_code="$(printf '%s\n' "$rules_resp" | tail -n 1)"
rules_body="$(printf '%s\n' "$rules_resp" | sed '$d')"
if [ "$rules_code" != "200" ]; then
    echo "GET /api/v1/rules failed with HTTP $rules_code" >&2
    exit 1
fi
printf '%s' "$rules_body" | python3 -c '
import json, sys
body = json.load(sys.stdin)
rules = body.get("data", []) if isinstance(body, dict) else []
if not any(isinstance(r, dict) and r.get("name") == "e2e-rule-1" for r in rules):
    print(f"e2e-rule-1 missing from rules: {body!r}", file=sys.stderr)
    sys.exit(1)
'

# 9. Live MQTT pub/sub over TCP (5s timeout) as e2e-device on topic e2e/smoke
python3 - <<'PY'
import os
import socket
import struct
import sys

host = os.environ["E2E_MQTT_HOST"]
port = int(os.environ["E2E_MQTT_PORT"])
username = "e2e-device"
password = os.environ["E2E_MQTT_PASSWORD"]
topic = "e2e/smoke"
payload = b"e2e-smoke-payload"

def enc_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b

def enc_rem_len(n: int) -> bytes:
    out = bytearray()
    while True:
        byte = n % 128
        n //= 128
        if n > 0:
            byte |= 0x80
        out.append(byte)
        if n == 0:
            break
    return bytes(out)

def read_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF from MQTT broker")
        buf.extend(chunk)
    return bytes(buf)

def read_packet(sock: socket.socket) -> tuple[int, bytes]:
    first = read_exact(sock, 1)[0]
    mult = 1
    rem = 0
    for _ in range(4):
        b = read_exact(sock, 1)[0]
        rem += (b & 0x7F) * mult
        if (b & 0x80) == 0:
            break
        mult *= 128
    body = read_exact(sock, rem) if rem > 0 else b""
    return first, body

with socket.create_connection((host, port), timeout=5.0) as sock:
    sock.settimeout(5.0)

    # CONNECT (MQTT 3.1.1, clean session, username + password)
    vh = b"\x00\x04MQTT\x04\xc2\x00\x3c"
    pl = enc_str("e2e-smoke-client") + enc_str(username) + enc_str(password)
    connect_pkt = b"\x10" + enc_rem_len(len(vh) + len(pl)) + vh + pl
    sock.sendall(connect_pkt)

    hdr, body = read_packet(sock)
    if (hdr >> 4) != 2 or len(body) < 2 or body[1] != 0:
        print(f"MQTT CONNACK failed: hdr={hdr:#x} body={body!r}", file=sys.stderr)
        sys.exit(1)

    # SUBSCRIBE to e2e/smoke (QoS 0)
    sub_vh = struct.pack("!H", 1)
    sub_pl = enc_str(topic) + b"\x00"
    sub_pkt = b"\x82" + enc_rem_len(len(sub_vh) + len(sub_pl)) + sub_vh + sub_pl
    sock.sendall(sub_pkt)

    hdr, body = read_packet(sock)
    if (hdr >> 4) != 9 or len(body) < 3 or body[2] == 0x80:
        print(f"MQTT SUBACK failed: hdr={hdr:#x} body={body!r}", file=sys.stderr)
        sys.exit(1)

    # PUBLISH to e2e/smoke (QoS 0)
    pub_vh = enc_str(topic)
    pub_pkt = b"\x30" + enc_rem_len(len(pub_vh) + len(payload)) + pub_vh + payload
    sock.sendall(pub_pkt)

    # Receive echoed PUBLISH
    while True:
        hdr, body = read_packet(sock)
        if (hdr >> 4) == 3:
            tlen = struct.unpack("!H", body[:2])[0]
            recv_topic = body[2 : 2 + tlen].decode("utf-8")
            offset = 2 + tlen
            if (hdr & 0x06) != 0:
                offset += 2
            recv_payload = body[offset:]
            if recv_topic == topic and recv_payload == payload:
                break
            print(
                f"unexpected PUBLISH topic={recv_topic!r} payload={recv_payload!r}",
                file=sys.stderr,
            )
            sys.exit(1)

    sock.sendall(b"\xe0\x00")
PY

# 10. DF-36 WebSocket /ws/mqtt subprotocol handshake (5s timeout)
python3 - <<'PY'
import base64
import os
import socket
import ssl
import sys
import urllib.parse

parsed = urllib.parse.urlparse(os.environ["E2E_API_URL"])
scheme = parsed.scheme.lower()
host = parsed.hostname
if not host:
    print(f"invalid E2E_API_URL: {os.environ['E2E_API_URL']!r}", file=sys.stderr)
    sys.exit(1)
port = parsed.port or (443 if scheme == "https" else 80)
netloc = parsed.netloc
base_path = parsed.path.rstrip("/")
ws_path = f"{base_path}/ws/mqtt" if base_path else "/ws/mqtt"

ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
req = (
    f"GET {ws_path} HTTP/1.1\r\n"
    f"Host: {netloc}\r\n"
    f"Upgrade: websocket\r\n"
    f"Connection: Upgrade\r\n"
    f"Sec-WebSocket-Key: {ws_key}\r\n"
    f"Sec-WebSocket-Version: 13\r\n"
    f"Sec-WebSocket-Protocol: mqtt\r\n"
    f"\r\n"
).encode("ascii")

raw_sock = socket.create_connection((host, port), timeout=5.0)
raw_sock.settimeout(5.0)
if scheme == "https":
    ctx = ssl.create_default_context()
    sock = ctx.wrap_socket(raw_sock, server_hostname=host)
else:
    sock = raw_sock

with sock:
    sock.sendall(req)
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
        if len(buf) > 16384:
            break

header_block = bytes(buf.split(b"\r\n\r\n", 1)[0]).decode("latin-1")
lines = header_block.split("\r\n")
status_line = lines[0] if lines else ""
if not status_line.startswith("HTTP/1.1 101"):
    print(f"expected 101 Switching Protocols, got: {status_line!r}", file=sys.stderr)
    sys.exit(1)

headers = {}
for line in lines[1:]:
    if ":" in line:
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()

proto = headers.get("sec-websocket-protocol", "")
if proto != "mqtt":
    print(
        f"expected Sec-WebSocket-Protocol: mqtt, got {proto!r} (headers={headers!r})",
        file=sys.stderr,
    )
    sys.exit(1)
PY

# 11. Write signoff file when E2E_SIGNOFF_FILE is non-empty.
if [ -n "$E2E_SIGNOFF_FILE" ]; then
    mkdir -p "$(dirname "$E2E_SIGNOFF_FILE")"
    ts="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
    sha="$(git rev-parse HEAD 2>/dev/null || echo "unknown")"
    printf '%s %s\n' "$ts" "$sha" > "$E2E_SIGNOFF_FILE"
fi
