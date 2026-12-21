#!/usr/bin/env bash
set -euo pipefail

E2E_API_URL="${E2E_API_URL:-http://172.17.0.1:18083}"
E2E_ADMIN_USER="${E2E_ADMIN_USER:-admin}"

if [ -z "${E2E_ADMIN_PASSWORD:-}" ]; then
    echo "E2E_ADMIN_PASSWORD must be set" >&2
    exit 1
fi
if [ -z "${E2E_MQTT_PASSWORD:-}" ]; then
    echo "E2E_MQTT_PASSWORD must be set" >&2
    exit 1
fi

export E2E_ADMIN_USER E2E_ADMIN_PASSWORD E2E_MQTT_PASSWORD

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

# 1. Provision non-reserved managed tenant namespace e2e-tenant.
ns_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
    -X POST "$E2E_API_URL/api/v1/mt/ns/e2e-tenant" \
    -H "Authorization: Bearer $token" \
    -H 'Content-Type: application/json' \
    -d '{}')"
if [ "$ns_code" != "204" ] && [ "$ns_code" != "409" ]; then
    echo "POST /api/v1/mt/ns/e2e-tenant failed with HTTP $ns_code" >&2
    exit 1
fi

# 2. Upsert tenant MQTT user e2e-device.
user_payload="$(python3 -c '
import json, os
print(json.dumps({
    "username": "e2e-device",
    "password": os.environ["E2E_MQTT_PASSWORD"],
}))
')"
user_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
    -X POST "$E2E_API_URL/api/v1/auth/users?tenant=e2e-tenant" \
    -H "Authorization: Bearer $token" \
    -H 'Content-Type: application/json' \
    -d "$user_payload")"
if [ "$user_code" != "201" ]; then
    echo "POST /api/v1/auth/users?tenant=e2e-tenant failed with HTTP $user_code" >&2
    exit 1
fi

# 3. Provision explicit DF-15 allow ACLs for publish and subscribe.
acls_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/auth/acls?tenant=e2e-tenant")"
acls_code="$(printf '%s\n' "$acls_resp" | tail -n 1)"
acls_body="$(printf '%s\n' "$acls_resp" | sed '$d')"
if [ "$acls_code" != "200" ]; then
    echo "GET /api/v1/auth/acls?tenant=e2e-tenant failed with HTTP $acls_code" >&2
    exit 1
fi

for action in publish subscribe; do
    if ! printf '%s' "$acls_body" | ACTION="$action" python3 -c '
import json, os, sys
rules = json.load(sys.stdin)
wanted = os.environ["ACTION"].lower()
found = any(
    isinstance(r, dict)
    and r.get("client_pattern") == "*"
    and str(r.get("action", "")).lower() == wanted
    and r.get("topic_pattern") == "e2e/#"
    and r.get("allow") is True
    for r in rules
)
sys.exit(0 if found else 1)
'; then
        acl_payload="$(ACTION="$action" python3 -c '
import json, os
print(json.dumps({
    "client_pattern": "*",
    "action": os.environ["ACTION"],
    "topic_pattern": "e2e/#",
    "allow": True,
}))
')"
        acl_post_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
            -X POST "$E2E_API_URL/api/v1/auth/acls?tenant=e2e-tenant" \
            -H "Authorization: Bearer $token" \
            -H 'Content-Type: application/json' \
            -d "$acl_payload")"
        if [ "$acl_post_code" != "201" ]; then
            echo "POST /api/v1/auth/acls?tenant=e2e-tenant ($action) failed with HTTP $acl_post_code" >&2
            exit 1
        fi
    fi
done

# 4. Provision API key e2e-console-key.
key_get_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/api_key/e2e-console-key")"
if [ "$key_get_code" = "404" ]; then
    key_post_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
        -X POST "$E2E_API_URL/api/v1/api_key" \
        -H "Authorization: Bearer $token" \
        -H 'Content-Type: application/json' \
        -d '{"name":"e2e-console-key"}')"
    if [ "$key_post_code" != "200" ]; then
        echo "POST /api/v1/api_key failed with HTTP $key_post_code" >&2
        exit 1
    fi
elif [ "$key_get_code" != "200" ]; then
    echo "GET /api/v1/api_key/e2e-console-key failed with HTTP $key_get_code" >&2
    exit 1
fi

# 5. Provision SSRF-safe Ready mqtt connector e2e-conn-1.
conn_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/connectors")"
conn_code="$(printf '%s\n' "$conn_resp" | tail -n 1)"
conn_body="$(printf '%s\n' "$conn_resp" | sed '$d')"
if [ "$conn_code" != "200" ]; then
    echo "GET /api/v1/connectors failed with HTTP $conn_code" >&2
    exit 1
fi

if ! printf '%s' "$conn_body" | python3 -c '
import json, sys
items = json.load(sys.stdin)
found = any(
    isinstance(c, dict)
    and (c.get("name") == "e2e-conn-1" or c.get("id") == "mqtt:e2e-conn-1")
    for c in items
)
sys.exit(0 if found else 1)
'; then
    conn_post_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
        -X POST "$E2E_API_URL/api/v1/connectors" \
        -H "Authorization: Bearer $token" \
        -H 'Content-Type: application/json' \
        -d '{"type":"mqtt","name":"e2e-conn-1","server":"198.51.100.10:1883","enable":false}')"
    if [ "$conn_post_code" != "201" ]; then
        echo "POST /api/v1/connectors failed with HTTP $conn_post_code" >&2
        exit 1
    fi
fi

# 6. Provision SQL rule e2e-rule-1.
rules_resp="$(curl -sS -w '\n%{http_code}' --max-time 5 \
    -H "Authorization: Bearer $token" \
    "$E2E_API_URL/api/v1/rules?limit=100")"
rules_code="$(printf '%s\n' "$rules_resp" | tail -n 1)"
rules_body="$(printf '%s\n' "$rules_resp" | sed '$d')"
if [ "$rules_code" != "200" ]; then
    echo "GET /api/v1/rules failed with HTTP $rules_code" >&2
    exit 1
fi

if ! printf '%s' "$rules_body" | python3 -c '
import json, sys
payload = json.load(sys.stdin)
rows = payload.get("data", []) if isinstance(payload, dict) else payload
found = any(
    isinstance(r, dict)
    and (r.get("name") == "e2e-rule-1" or r.get("id") == "e2e-rule-1")
    for r in rows
)
sys.exit(0 if found else 1)
'; then
    rule_post_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 \
        -X POST "$E2E_API_URL/api/v1/rules" \
        -H "Authorization: Bearer $token" \
        -H 'Content-Type: application/json' \
        -d '{"name":"e2e-rule-1","sql":"SELECT payload FROM \"e2e/#\"","actions":[{"function":"console"}]}')"
    if [ "$rule_post_code" != "201" ]; then
        echo "POST /api/v1/rules failed with HTTP $rule_post_code" >&2
        exit 1
    fi
fi