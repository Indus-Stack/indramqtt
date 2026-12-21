#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

E2E_MQTT_BIND="${E2E_MQTT_BIND:-172.17.0.1:1883}"
E2E_API_BIND="${E2E_API_BIND:-172.17.0.1:18083}"
E2E_API_URL="${E2E_API_URL:-http://${E2E_API_BIND}}"
E2E_CONFIG_DIR="${E2E_CONFIG_DIR:-/tmp/indramqtt-live-config}"
E2E_DATA_DIR="${E2E_DATA_DIR:-/tmp/indramqtt-live-data}"
E2E_PID_FILE="${E2E_PID_FILE:-/tmp/indramqtt-live.pid}"
E2E_BIN="${E2E_BIN:-indramqtt}"
E2E_ADMIN_USER="${E2E_ADMIN_USER:-admin}"
E2E_INIT_PASSWORD="${E2E_INIT_PASSWORD:-public}"

export E2E_ADMIN_USER E2E_INIT_PASSWORD

# Validate E2E_ADMIN_PASSWORD against strong-password rules.
if ! python3 -c '
import os, sys
pw = os.environ.get("E2E_ADMIN_PASSWORD", "")
ok = (
    len(pw) >= 12
    and any(c.isascii() and c.isalpha() for c in pw)
    and any(c.isascii() and c.isdigit() for c in pw)
)
sys.exit(0 if ok else 1)
'; then
    echo "E2E_ADMIN_PASSWORD must be set with >= 12 chars, one ASCII letter, and one ASCII digit" >&2
    exit 1
fi

mkdir -p "$E2E_CONFIG_DIR" "$E2E_DATA_DIR"

need_start=1
if [ -f "$E2E_PID_FILE" ]; then
    existing_pid="$(tr -d '[:space:]' < "$E2E_PID_FILE" || true)"
    if [ -n "$existing_pid" ] && kill -0 "$existing_pid" 2>/dev/null; then
        need_start=0
    else
        rm -f "$E2E_PID_FILE"
    fi
fi

if [ "$need_start" -eq 1 ]; then
    cp "$SCRIPT_DIR/indra.toml" "$E2E_CONFIG_DIR/indra.toml"
    export INDRA_ADMIN_INITIAL_PASSWORD="$E2E_ADMIN_PASSWORD"
    "$E2E_BIN" \
        --bind "$E2E_MQTT_BIND" \
        --api-bind "$E2E_API_BIND" \
        --config-dir "$E2E_CONFIG_DIR" \
        --data-dir "$E2E_DATA_DIR" \
        </dev/null >"$E2E_DATA_DIR/broker.log" 2>&1 &
    echo $! > "$E2E_PID_FILE"
fi

# Poll /api/v1/status until HTTP 200 (max 30 seconds).
ready=0
for _ in $(seq 1 60); do
    status_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 2 "$E2E_API_URL/api/v1/status" || true)"
    if [ "$status_code" = "200" ]; then
        ready=1
        break
    fi
    sleep 0.5
done

if [ "$ready" -ne 1 ]; then
    echo "broker did not become ready at $E2E_API_URL/api/v1/status within 30s" >&2
    tail -n 40 "$E2E_DATA_DIR/broker.log" >&2 || true
    exit 1
fi

login_with_password() {
    local pw_env_name="$1"
    local payload
    payload="$(PW_ENV="$pw_env_name" python3 -c '
import json, os
print(json.dumps({
    "username": os.environ["E2E_ADMIN_USER"],
    "password": os.environ[os.environ["PW_ENV"]],
}))
')"
    curl -sS -w '\n%{http_code}' --max-time 5 \
        -X POST "$E2E_API_URL/api/v1/login" \
        -H 'Content-Type: application/json' \
        -d "$payload"
}

extract_token() {
    python3 -c '
import json, sys
data = json.load(sys.stdin)
token = data.get("token", "")
if not token:
    sys.exit(1)
print(token)
'
}

resp="$(login_with_password E2E_ADMIN_PASSWORD)"
code="$(printf '%s\n' "$resp" | tail -n 1)"
body="$(printf '%s\n' "$resp" | sed '$d')"

if [ "$code" = "200" ]; then
    token="$(printf '%s' "$body" | extract_token)"
elif [ "$code" = "401" ]; then
    init_resp="$(login_with_password E2E_INIT_PASSWORD)"
    init_code="$(printf '%s\n' "$init_resp" | tail -n 1)"
    init_body="$(printf '%s\n' "$init_resp" | sed '$d')"
    if [ "$init_code" != "200" ]; then
        echo "login failed with both E2E_ADMIN_PASSWORD (401) and E2E_INIT_PASSWORD ($init_code)" >&2
        exit 1
    fi
    init_token="$(printf '%s' "$init_body" | extract_token)"

    change_payload="$(python3 -c '
import json, os
print(json.dumps({
    "old_pwd": os.environ["E2E_INIT_PASSWORD"],
    "new_pwd": os.environ["E2E_ADMIN_PASSWORD"],
}))
')"
    change_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
        -X PUT "$E2E_API_URL/api/v1/users/$E2E_ADMIN_USER/change_pwd" \
        -H "Authorization: Bearer $init_token" \
        -H 'Content-Type: application/json' \
        -d "$change_payload")"
    if [ "$change_code" != "204" ]; then
        echo "password rotation failed with HTTP $change_code" >&2
        exit 1
    fi

    resp="$(login_with_password E2E_ADMIN_PASSWORD)"
    code="$(printf '%s\n' "$resp" | tail -n 1)"
    body="$(printf '%s\n' "$resp" | sed '$d')"
    if [ "$code" != "200" ]; then
        echo "login after password rotation failed with HTTP $code" >&2
        exit 1
    fi
    token="$(printf '%s' "$body" | extract_token)"
else
    echo "unexpected login HTTP status: $code" >&2
    exit 1
fi

nodes_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/nodes")"
if [ "$nodes_code" != "200" ]; then
    echo "GET /api/v1/nodes failed with HTTP $nodes_code" >&2
    exit 1
fi
