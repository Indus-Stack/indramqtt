"""OpenAPI 3.1.0 paths for /healthz, native /api/v1 ops, and /api/v1/direct/*."""
from __future__ import annotations
from typing import Any
from tools.gen_openapi import error_responses, json_body, json_resp, op, path_param, query_param, register_routes

_CL, _AUTH, _RULE, _CONN, _CFG, _LIC = (
    "Cluster & Nodes", "Authentication & ACL", "Rule Engine", "Data Connectors", "Configuration", "Licence",
)
_OBJ, _STR, _INT, _BOOL = {"type": "object"}, {"type": "string"}, {"type": "integer"}, {"type": "boolean"}
_TENANT_Q = [query_param("tenant", "Tenant namespace; absent targets default tenant")]
_RULE_ID = [path_param("id", "Rule identifier")]
_HIST_ID = [path_param("id", "Configuration history version identifier", _INT)]
_TEXT_OK = {"description": "Node is healthy and operating normally", "content": {"text/plain": {"schema": {"type": "string", "example": "OK"}}}}
_TEST_RULE_REQ = {
    "type": "object", "required": ["topic", "payload"],
    "properties": {"sql_query": _STR, "topic_filter": _STR, "topic": _STR, "payload": _STR},
}
_USER_REQ = {
    "type": "object", "required": ["username", "password"],
    "properties": {"username": _STR, "password": _STR, "quotas": _OBJ},
}
_ACL_REQ = {
    "type": "object", "required": ["client_pattern", "action", "topic_pattern", "allow"],
    "properties": {"client_pattern": _STR, "action": {"type": "string", "enum": ["publish", "subscribe", "all"]}, "topic_pattern": _STR, "allow": _BOOL},
}
_ERR_T400 = error_responses("400", tenant_scoped=True)


def register_paths(paths: dict[str, Any]) -> None:
    routes: list[tuple[str, str, dict[str, Any]]] = [
        ("/healthz", "get", op(_CL, "healthCheck", "Node health check", responses={"200": _TEXT_OK}, public=True)),
        ("/api/v1/auth/users", "get", op(_AUTH, "listUsers", "List configured users and quotas", params=_TENANT_Q, responses={"200": json_resp("User list", {"type": "array", "items": _OBJ}), **_ERR_T400})),
        ("/api/v1/auth/users", "post", op(_AUTH, "createUser", "Create or update user", params=_TENANT_Q, body=json_body(_USER_REQ), responses={"201": json_resp("User created"), **error_responses("400", "409", "500", tenant_scoped=True)})),
        ("/api/v1/auth/users/{username}", "delete", op(_AUTH, "deleteUser", "Delete user by username", params=[path_param("username", "Username to delete"), *_TENANT_Q], responses={"204": json_resp("User deleted"), **error_responses("400", "404", "500", tenant_scoped=True)})),
        ("/api/v1/auth/acls", "get", op(_AUTH, "listAcls", "List ACL rules", params=_TENANT_Q, responses={"200": json_resp("ACL rule list", {"type": "array", "items": _OBJ}), **_ERR_T400})),
        ("/api/v1/auth/acls", "post", op(_AUTH, "createAcl", "Create ACL rule", params=_TENANT_Q, body=json_body(_ACL_REQ), responses={"201": json_resp("ACL rule registered"), **error_responses("400", "500", tenant_scoped=True)})),
        ("/api/v1/auth/acls/{id}", "delete", op(_AUTH, "deleteAcl", "Delete ACL rule by index", params=[path_param("id", "ACL rule index in tenant list", _INT), *_TENANT_Q], responses={"204": json_resp("ACL rule deleted"), **error_responses("400", "404", "500", tenant_scoped=True)})),
        ("/api/v1/auth/verify_stats", "get", op(_AUTH, "getVerifyStats", "Get password verification cache statistics", responses={"200": json_resp("Verification statistics", _OBJ)})),
        ("/api/v1/rules/test", "post", op(_RULE, "testRule", "Test SQL rule against mock payload", body=json_body(_TEST_RULE_REQ), responses={"200": json_resp("Rule evaluation result", {"type": "object", "properties": {"matched": _BOOL, "projected": {}}}), **error_responses("400")})),
        ("/api/v1/rules/functions", "get", op(_RULE, "listFunctions", "List available rule SQL functions", responses={"200": json_resp("Function catalog", {"type": "array", "items": _OBJ})})),
        ("/api/v1/rules/sources", "get", op(_RULE, "listRuleSources", "List available rule event sources", responses={"200": json_resp("Rule source catalog", {"type": "array", "items": _OBJ})})),
        ("/api/v1/config/validate", "post", op(_CFG, "validateConfig", "Validate candidate configuration", body=json_body(_OBJ), responses={"200": json_resp("Validation result", _OBJ), **error_responses("400")})),
        ("/api/v1/config/diff", "post", op(_CFG, "diffConfig", "Diff candidate configuration against active", body=json_body(_OBJ), responses={"200": json_resp("Configuration diff", _OBJ), **error_responses("400")})),
        ("/api/v1/config/reload", "post", op(_CFG, "reloadConfig", "Reload configuration from disk", responses={"200": json_resp("Reload result", _OBJ), **error_responses("400", "500")})),
        ("/api/v1/config/history", "get", op(_CFG, "listConfigHistory", "List configuration change history", responses={"200": json_resp("Configuration history", {"type": "array", "items": _OBJ})})),
        ("/api/v1/config/history/{id}", "get", op(_CFG, "getConfigHistoryVersion", "Get configuration history version", params=_HIST_ID, responses={"200": json_resp("Configuration snapshot", _OBJ), **error_responses("404")})),
        ("/api/v1/config/history/{id}/restore", "post", op(_CFG, "restoreConfigHistoryVersion", "Restore configuration history version", params=_HIST_ID, body=json_body({"type": "object", "properties": {"actor": _STR}}, required=False), responses={"200": json_resp("Restored configuration", _OBJ), **error_responses("400", "404", "500")})),
        ("/api/v1/config/explain", "get", op(_CFG, "explainConfig", "Explain effective configuration key", params=[query_param("key", "Configuration key path")], responses={"200": json_resp("Configuration explanation", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/licence/request", "get", op(_LIC, "getLicenceRequest", "Generate commercial licence request", responses={"200": json_resp("Licence request payload", _OBJ)})),
        ("/api/v1/licence/install", "post", op(_LIC, "installLicence", "Install signed commercial licence", body=json_body(_OBJ), responses={"200": json_resp("Licence installed", _OBJ), **error_responses("400", "500")})),
        ("/api/v1/licence/status", "get", op(_LIC, "getLicenceStatus", "Get commercial licence status", responses={"200": json_resp("Licence status", _OBJ)})),
        ("/api/v1/direct/connectors", "get", op(_CONN, "listDirectConnectors", "List super-admin direct sink connectors", responses={"200": json_resp("Direct connector list", {"type": "array", "items": _OBJ})})),
        ("/api/v1/direct/connectors", "post", op(_CONN, "createDirectConnector", "Create super-admin direct sink connector", body=json_body(_OBJ), responses={"201": json_resp("Direct connector created", _OBJ), **error_responses("400", "409", "500")})),
        ("/api/v1/direct/rules", "get", op(_RULE, "listDirectRules", "List super-admin direct sink rules", responses={"200": json_resp("Direct rule list", {"type": "array", "items": _OBJ})})),
        ("/api/v1/direct/rules", "post", op(_RULE, "createDirectRule", "Create super-admin direct sink rule", body=json_body(_OBJ), responses={"201": json_resp("Direct rule created", _OBJ), **error_responses("400", "500")})),
        ("/api/v1/direct/rules/{id}", "get", op(_RULE, "getDirectRule", "Get super-admin direct sink rule", params=_RULE_ID, responses={"200": json_resp("Direct rule details", _OBJ), **error_responses("404")})),
        ("/api/v1/direct/rules/{id}", "delete", op(_RULE, "deleteDirectRule", "Delete super-admin direct sink rule", params=_RULE_ID, responses={"204": json_resp("Direct rule deleted"), **error_responses("404")})),
        (
            "/api/v1/tenants/{namespace}/limits",
            "get",
            op(
                _AUTH,
                "getTenantLimits",
                "Get per-tenant connection and publish-rate quotas",
                params=[path_param("namespace", "Existing tenant namespace identifier")],
                responses={
                    "200": json_resp(
                        "Current tenant quotas",
                        {
                            "type": "object",
                            "required": ["namespace", "max_connections", "max_msg_rate", "version", "max_rules"],
                            "properties": {
                                "namespace": _STR,
                                "max_connections": {"type": ["integer", "null"], "minimum": 0, "maximum": 1000000},
                                "max_msg_rate": {"type": ["integer", "null"], "minimum": 0, "maximum": 10000000},
                                "version": {"type": ["integer", "null"], "minimum": 0},
                                "max_rules": {
                                    "type": ["integer", "null"],
                                    "minimum": 0,
                                    "maximum": 1024,
                                    "description": "Maximum rules allowed for the tenant; null uses the global broker limit (1024). 0 blocks new rules.",
                                },
                            },
                        },
                    ),
                    **error_responses("403", "404"),
                },
            ),
        ),
        (
            "/api/v1/tenants/{namespace}/limits",
            "put",
            op(
                _AUTH,
                "putTenantLimits",
                "Set per-tenant connection and publish-rate quotas",
                params=[path_param("namespace", "Existing tenant namespace identifier")],
                body=json_body(
                    {
                        "type": "object",
                        "properties": {
                            "max_connections": {
                                "type": ["integer", "null"],
                                "minimum": 0,
                                "maximum": 1000000,
                                "description": (
                                    "Maximum concurrent connections; null uses the broker default "
                                    "(10,000 by default; 0 in config enables unlimited). "
                                    "Raising a tenant above 10,000 requires an explicit integer "
                                    "value (for example 20000). 0 blocks new connections."
                                ),
                            },
                            "max_msg_rate": {
                                "type": ["integer", "null"],
                                "minimum": 0,
                                "maximum": 10000000,
                                "description": "Maximum publish messages per second; null is unlimited and 0 blocks all publishes.",
                            },
                            "version": {
                                "type": ["integer", "null"],
                                "minimum": 0,
                                "description": "Optional monotonic quota version; a value lower than the current version fails with 409.",
                            },
                            "max_rules": {
                                "type": ["integer", "null"],
                                "minimum": 0,
                                "maximum": 1024,
                                "description": "Maximum rules allowed for the tenant; null uses the global broker limit (1024). 0 blocks new rules.",
                            },
                        },
                    }
                ),
                responses={
                    "200": json_resp(
                        "Updated tenant quotas",
                        {
                            "type": "object",
                            "required": ["namespace", "max_connections", "max_msg_rate"],
                            "properties": {
                                "namespace": _STR,
                                "max_connections": {
                                    "type": ["integer", "null"],
                                    "minimum": 0,
                                    "maximum": 1000000,
                                    "description": (
                                        "Maximum concurrent connections; null uses the broker default "
                                        "(10,000 by default; 0 in config enables unlimited). "
                                        "Raising a tenant above 10,000 requires an explicit integer "
                                        "value (for example 20000). 0 blocks new connections."
                                    ),
                                },
                                "max_msg_rate": {
                                    "type": ["integer", "null"],
                                    "minimum": 0,
                                    "maximum": 10000000,
                                    "description": "Maximum publish messages per second; null is unlimited and 0 blocks all publishes.",
                                },
                                "version": {
                                    "type": ["integer", "null"],
                                    "minimum": 0,
                                    "description": "Optional monotonic quota version.",
                                },
                                "max_rules": {
                                    "type": ["integer", "null"],
                                    "minimum": 0,
                                    "maximum": 1024,
                                    "description": "Maximum rules allowed for the tenant; null uses the global broker limit (1024). 0 blocks new rules.",
                                },
                            },
                        },
                    ),
                    **error_responses("400", "403", "404", "409"),
                },
            ),
        ),
    ]
    register_routes(paths, routes)
