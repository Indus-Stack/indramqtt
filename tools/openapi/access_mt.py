"""OpenAPI 3.1.0 paths for auth, users, MFA, AuthN, AuthZ, SSO, API keys, audit, /mt/*, and /certs/*."""
from __future__ import annotations

from typing import Any

from tools.gen_openapi import (
    _ERR_REF,
    error_responses,
    json_body,
    json_resp,
    op,
    page_params,
    path_param,
    query_param,
    register_routes,
)

A = "Authentication & ACL"
_OBJ = {"type": "object"}
_STR = {"type": "string"}
_INT = {"type": "integer"}
_BOOL = {"type": "boolean"}
_ARR_STR = {"type": "array", "items": _STR}
_ARR_OBJ = {"type": "array", "items": _OBJ}
_PAGED = {
    "type": "object",
    "required": ["data", "meta"],
    "properties": {"data": _ARR_OBJ, "meta": {"$ref": "#/components/schemas/PageMeta"}},
}

_USER_P = path_param("username", "Dashboard or auth username")
_BACKEND_P = path_param("backend", "SSO backend identifier")
_ID_P = path_param("id", "Authentication chain entry identifier")
_UID_P = path_param("user_id", "Authentication user identifier")
_POS_P = path_param("position", "Target 1-based position or 'front'/'rear'")
_TYPE_P = path_param("type", "Authorization source type")
_IDX_P = path_param("index", "0-based rule index")
_CID_P = path_param("clientid", "MQTT client identifier")
_KEY_P = path_param("name", "API key name")
_NS_P = path_param("ns", "Tenant namespace identifier")
_CERT_NS_P = path_param("namespace", "Tenant namespace identifier")
_CERT_NAME_P = path_param("name", "Certificate bundle name")

_RESERVED_NS_DESC = (
    "Invalid or reserved namespace name (global, undefined, null, none, default) -> BAD_REQUEST"
)
_Q_MT_PAGE = [
    query_param("last_ns", "Keyset cursor after this namespace"),
    query_param("first_ns", "Keyset cursor before this namespace"),
    query_param("limit", "Maximum items to return", {"type": "integer", "minimum": 1, "maximum": 1000}),
]
_Q_AUDIT = page_params() + [
    query_param("action", "Filter by audit action"),
    query_param("actor", "Filter by actor username"),
    query_param("result", "Filter by audit outcome"),
]

_LOGIN_BODY = json_body(
    {"type": "object", "required": ["username", "password"], "properties": {"username": _STR, "password": _STR}}
)
_USER_CREATE_BODY = json_body(
    {
        "type": "object",
        "required": ["username", "password"],
        "properties": {"username": _STR, "password": _STR, "role": _STR, "description": _STR},
    }
)
_USER_UPDATE_BODY = json_body({"type": "object", "properties": {"role": _STR, "description": _STR}})
_PWD_BODY = json_body(
    {
        "type": "object",
        "required": ["old_pwd", "new_pwd"],
        "properties": {"old_pwd": _STR, "new_pwd": _STR},
    }
)
_API_KEY_BODY = json_body(
    {
        "type": "object",
        "required": ["name"],
        "properties": {"name": _STR, "enable": _BOOL, "desc": _STR, "role": _STR, "expired_at": _STR, "scopes": _ARR_STR},
    }
)
_CERT_BODY = json_body(
    {
        "type": "object",
        "properties": {"cert": _STR, "key": _STR, "cacert": _STR, "description": _STR},
    }
)


def _r_ok(schema: dict[str, Any] = _OBJ, *errs: str) -> dict[str, Any]:
    return {"200": json_resp("Successful operation", schema), **error_responses(*errs)}


def _r_201(schema: dict[str, Any] = _OBJ, *errs: str) -> dict[str, Any]:
    return {"201": json_resp("Resource created", schema), **error_responses(*errs)}


def _r_204(*errs: str) -> dict[str, Any]:
    return {"204": json_resp("Operation completed with no content"), **error_responses(*errs)}


def _login_resps() -> dict[str, Any]:
    resps = _r_ok(_OBJ, "400", "401")
    resps["403"] = json_resp("PASSWORD_CHANGE_REQUIRED: password change required before session access", _ERR_REF)
    return resps


def register_paths(paths: dict[str, Any]) -> None:
    routes: list[tuple[str, str, dict[str, Any]]] = [
        # 9 public auth and SSO paths
        ("/api/v1/login/challenge", "post", op(A, "scramChallenge", "Start SCRAM login challenge", body=json_body({"type": "object", "required": ["username", "client_first"], "properties": {"username": _STR, "client_first": _STR}}), responses=_r_ok(_OBJ, "400", "401"), public=True)),
        ("/api/v1/login/verify", "post", op(A, "scramVerify", "Complete SCRAM login verification", body=json_body({"type": "object", "required": ["challenge_id", "client_final"], "properties": {"challenge_id": _STR, "client_final": _STR}}), responses=_login_resps(), public=True)),
        ("/api/v1/login", "post", op(A, "login", "Authenticate dashboard user", body=_LOGIN_BODY, responses=_login_resps(), public=True)),
        ("/api/v1/sso/login/{backend}", "post", op(A, "ssoLogin", "Initiate SSO login for backend", params=[_BACKEND_P], body=json_body(_OBJ, required=False), responses=_r_ok(_OBJ, "400", "401", "404"), public=True)),
        ("/api/v1/sso/oidc/callback", "get", op(A, "ssoOidcCallback", "Handle OIDC authorization callback", params=[query_param("code", "Authorization code"), query_param("state", "OIDC state token")], responses=_r_ok(_OBJ, "400", "401"), public=True)),
        ("/api/v1/sso/running", "get", op(A, "listRunningSso", "List enabled SSO backends for login", responses=_r_ok(_ARR_OBJ), public=True)),
        ("/api/v1/sso/saml/acs", "post", op(A, "ssoSamlAcs", "Handle SAML Assertion Consumer Service POST", body=json_body(_OBJ, required=False), responses=_r_ok(_OBJ, "400", "401"), public=True)),
        ("/api/v1/sso/saml/metadata", "get", op(A, "ssoSamlMetadata", "Get SAML SP metadata", responses=_r_ok(_STR), public=True)),
        ("/api/v1/sso/token_exchange", "post", op(A, "ssoTokenExchange", "Exchange SSO assertion for API token", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "401"), public=True)),
        # Users, session, MFA
        ("/api/v1/logout", "post", op(A, "logout", "Revoke current dashboard session", responses=_r_204())),
        ("/api/v1/current_user", "get", op(A, "getCurrentUser", "Get authenticated user profile", responses=_r_ok(_OBJ))),
        ("/api/v1/user_scopes", "get", op(A, "getUserScopes", "Get effective permission scopes for current user", responses=_r_ok(_ARR_STR))),
        ("/api/v1/users", "get", op(A, "listDashboardUsers", "List dashboard users", params=page_params(), responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/users", "post", op(A, "createDashboardUser", "Create dashboard user", body=_USER_CREATE_BODY, responses=_r_201(_OBJ, "400", "409"))),
        ("/api/v1/users/{username}", "delete", op(A, "deleteDashboardUser", "Delete dashboard user", params=[_USER_P], responses=_r_204("400", "404"))),
        ("/api/v1/users/{username}", "put", op(A, "updateDashboardUser", "Update dashboard user", params=[_USER_P], body=_USER_UPDATE_BODY, responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/users/{username}/change_pwd", "put", op(A, "putDashboardUserPassword", "Change dashboard user password", params=[_USER_P], body=_PWD_BODY, responses=_r_204("400", "404"))),
        ("/api/v1/users/{username}/change_pwd", "post", op(A, "postDashboardUserPassword", "Change dashboard user password (POST)", params=[_USER_P], body=_PWD_BODY, responses=_r_204("400", "404"))),
        ("/api/v1/users/{username}/mfa", "post", op(A, "enrolUserMfa", "Enrol user in TOTP MFA", params=[_USER_P], body=json_body(_OBJ, required=False), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/users/{username}/mfa", "delete", op(A, "disableUserMfa", "Disable user TOTP MFA", params=[_USER_P], responses=_r_204("404"))),
        # AuthN chain, status, cache, settings, built-in users
        ("/api/v1/authentication", "get", op(A, "listAuthnChain", "List configured authenticators", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/authentication", "post", op(A, "createAuthnChain", "Create authenticator", body=json_body(_OBJ), responses=_r_201(_OBJ, "400", "409"))),
        ("/api/v1/authentication/order", "put", op(A, "replaceAuthnOrder", "Reorder authenticator chain", body=json_body(_ARR_STR), responses=_r_204("400"))),
        ("/api/v1/authentication/{id}", "get", op(A, "getAuthnEntry", "Get authenticator configuration", params=[_ID_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authentication/{id}", "put", op(A, "putAuthnEntry", "Update authenticator configuration", params=[_ID_P], body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/authentication/{id}", "delete", op(A, "deleteAuthnEntry", "Delete authenticator", params=[_ID_P], responses=_r_204("404"))),
        ("/api/v1/authentication/{id}/position/{position}", "put", op(A, "moveAuthnPosition", "Move authenticator position", params=[_ID_P, _POS_P], responses=_r_204("400", "404"))),
        ("/api/v1/authentication/{id}/status", "get", op(A, "getAuthnStatus", "Get authenticator status and metrics", params=[_ID_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authentication/{id}/metrics/reset", "post", op(A, "resetAuthnMetrics", "Reset authenticator metrics", params=[_ID_P], responses=_r_204("404"))),
        ("/api/v1/authentication/node_cache/status", "get", op(A, "getAuthnNodeCacheStatus", "Get AuthN node cache status", responses=_r_ok(_OBJ))),
        ("/api/v1/authentication/node_cache/reset", "post", op(A, "resetAuthnNodeCache", "Reset AuthN node cache", responses=_r_204())),
        ("/api/v1/authentication/settings", "get", op(A, "getAuthnSettings", "Get global AuthN settings", responses=_r_ok(_OBJ))),
        ("/api/v1/authentication/settings", "put", op(A, "putAuthnSettings", "Update global AuthN settings", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/authentication/{id}/users", "get", op(A, "listAuthnUsers", "List users in authenticator", params=[_ID_P] + page_params(), responses=_r_ok(_PAGED, "404"))),
        ("/api/v1/authentication/{id}/users", "post", op(A, "createAuthnUser", "Create user in authenticator", params=[_ID_P], body=json_body(_OBJ), responses=_r_201(_OBJ, "400", "404", "409"))),
        ("/api/v1/authentication/{id}/users/{user_id}", "get", op(A, "getAuthnUser", "Get authenticator user", params=[_ID_P, _UID_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authentication/{id}/users/{user_id}", "put", op(A, "updateAuthnUser", "Update authenticator user", params=[_ID_P, _UID_P], body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/authentication/{id}/users/{user_id}", "delete", op(A, "deleteAuthnUser", "Delete authenticator user", params=[_ID_P, _UID_P], responses=_r_204("404"))),
        ("/api/v1/authentication/{id}/import_users", "post", op(A, "importAuthnUsers", "Bulk import users into authenticator", params=[_ID_P], body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "404"))),
        # AuthZ cache, settings, sources, rules
        ("/api/v1/authorization/cache", "delete", op(A, "clearAuthzCache", "Clear global authorization cache", responses=_r_204())),
        ("/api/v1/authorization/node_cache", "get", op(A, "getAuthzNodeCache", "Get AuthZ node cache config", responses=_r_ok(_OBJ))),
        ("/api/v1/authorization/node_cache", "put", op(A, "putAuthzNodeCache", "Update AuthZ node cache config", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/authorization/node_cache/reset", "post", op(A, "resetAuthzNodeCache", "Reset AuthZ node cache", responses=_r_204())),
        ("/api/v1/authorization/node_cache/status", "get", op(A, "getAuthzNodeCacheStatus", "Get AuthZ node cache status", responses=_r_ok(_OBJ))),
        ("/api/v1/authorization/settings", "get", op(A, "getAuthzSettings", "Get authorization settings", responses=_r_ok(_OBJ))),
        ("/api/v1/authorization/settings", "put", op(A, "putAuthzSettings", "Update authorization settings", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/authorization/sources", "get", op(A, "listAuthzSources", "List authorization sources", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/authorization/sources", "post", op(A, "createAuthzSource", "Create authorization source", body=json_body(_OBJ), responses=_r_201(_OBJ, "400", "409"))),
        ("/api/v1/authorization/sources/built_in_database/rules", "get", op(A, "listBuiltInAuthzRules", "List built-in database AuthZ rules", params=page_params(), responses=_r_ok(_PAGED))),
        ("/api/v1/authorization/sources/built_in_database/rules", "post", op(A, "createBuiltInAuthzRule", "Create built-in database AuthZ rule", body=json_body(_OBJ), responses=_r_201(_OBJ, "400"))),
        ("/api/v1/authorization/sources/built_in_database/rules", "delete", op(A, "clearBuiltInAuthzRules", "Clear built-in database AuthZ rules", responses=_r_204())),
        ("/api/v1/authorization/sources/built_in_database/rules/all", "get", op(A, "listCatchAllAuthzRules", "List catch-all AuthZ rules", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/authorization/sources/built_in_database/rules/all", "post", op(A, "replaceCatchAllAuthzRules", "Replace catch-all AuthZ rules", body=json_body(_OBJ), responses=_r_204("400"))),
        ("/api/v1/authorization/sources/built_in_database/rules/all", "delete", op(A, "clearCatchAllAuthzRules", "Clear catch-all AuthZ rules", responses=_r_204())),
        ("/api/v1/authorization/sources/built_in_database/rules/clients", "get", op(A, "listClientAuthzRules", "List client-scoped AuthZ rules", params=page_params(), responses=_r_ok(_PAGED))),
        ("/api/v1/authorization/sources/built_in_database/rules/clients", "post", op(A, "createClientAuthzRule", "Create client-scoped AuthZ rules", body=json_body(_ARR_OBJ), responses=_r_204("400"))),
        ("/api/v1/authorization/sources/built_in_database/rules/clients/{clientid}", "get", op(A, "getClientAuthzRules", "Get AuthZ rules for client", params=[_CID_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authorization/sources/built_in_database/rules/clients/{clientid}", "put", op(A, "replaceClientAuthzRules", "Replace AuthZ rules for client", params=[_CID_P], body=json_body(_OBJ), responses=_r_204("400"))),
        ("/api/v1/authorization/sources/built_in_database/rules/clients/{clientid}", "delete", op(A, "deleteClientAuthzRules", "Delete AuthZ rules for client", params=[_CID_P], responses=_r_204("404"))),
        ("/api/v1/authorization/sources/built_in_database/rules/users", "get", op(A, "listUserAuthzRules", "List user-scoped AuthZ rules", params=page_params(), responses=_r_ok(_PAGED))),
        ("/api/v1/authorization/sources/built_in_database/rules/users", "post", op(A, "createUserAuthzRule", "Create user-scoped AuthZ rules", body=json_body(_ARR_OBJ), responses=_r_204("400"))),
        ("/api/v1/authorization/sources/built_in_database/rules/users/{username}", "get", op(A, "getUserAuthzRules", "Get AuthZ rules for user", params=[_USER_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authorization/sources/built_in_database/rules/users/{username}", "put", op(A, "replaceUserAuthzRules", "Replace AuthZ rules for user", params=[_USER_P], body=json_body(_OBJ), responses=_r_204("400"))),
        ("/api/v1/authorization/sources/built_in_database/rules/users/{username}", "delete", op(A, "deleteUserAuthzRules", "Delete AuthZ rules for user", params=[_USER_P], responses=_r_204("404"))),
        ("/api/v1/authorization/sources/order", "put", op(A, "replaceAuthzOrder", "Reorder authorization sources", body=json_body(_ARR_STR), responses=_r_204("400"))),
        ("/api/v1/authorization/sources/{type}", "get", op(A, "getAuthzSource", "Get authorization source", params=[_TYPE_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authorization/sources/{type}", "put", op(A, "putAuthzSource", "Update authorization source", params=[_TYPE_P], body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/authorization/sources/{type}", "delete", op(A, "deleteAuthzSource", "Delete authorization source", params=[_TYPE_P], responses=_r_204("404"))),
        ("/api/v1/authorization/sources/{type}/metrics/reset", "post", op(A, "resetAuthzSourceMetrics", "Reset AuthZ source metrics", params=[_TYPE_P], responses=_r_204("404"))),
        ("/api/v1/authorization/sources/{type}/move", "post", op(A, "moveAuthzSource", "Move AuthZ source in chain", params=[_TYPE_P], body=json_body({"type": "object", "required": ["position"], "properties": {"position": _STR}}), responses=_r_204("400", "404"))),
        ("/api/v1/authorization/sources/{type}/status", "get", op(A, "getAuthzSourceStatus", "Get AuthZ source status", params=[_TYPE_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/authorization/sources/{type}/rules", "get", op(A, "listAuthzSourceRules", "List rules for AuthZ source", params=[_TYPE_P], responses=_r_ok(_ARR_OBJ, "404"))),
        ("/api/v1/authorization/sources/{type}/rules", "post", op(A, "createAuthzSourceRule", "Add rule to AuthZ source", params=[_TYPE_P], body=json_body(_OBJ), responses=_r_201(_OBJ, "400", "404"))),
        ("/api/v1/authorization/sources/{type}/rules/{index}", "delete", op(A, "deleteAuthzSourceRule", "Delete rule from AuthZ source", params=[_TYPE_P, _IDX_P], responses=_r_204("404"))),
        # Protected SSO, MFA setup, API keys, audit
        ("/api/v1/sso", "get", op(A, "listSsoBackends", "List SSO backend configurations", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/sso/{backend}", "get", op(A, "getSsoBackend", "Get SSO backend configuration", params=[_BACKEND_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/sso/{backend}", "put", op(A, "putSsoBackend", "Update SSO backend configuration", params=[_BACKEND_P], body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/sso/{backend}", "delete", op(A, "deleteSsoBackend", "Delete SSO backend configuration", params=[_BACKEND_P], responses=_r_204("404"))),
        ("/api/v1/sso/mfa/setup", "post", op(A, "setupSsoMfa", "Provision MFA secret during SSO login", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "401"))),
        ("/api/v1/sso/mfa/setup_info", "post", op(A, "getSsoMfaSetupInfo", "Get MFA setup QR/URI info", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/sso/mfa/verify", "post", op(A, "verifySsoMfa", "Verify TOTP code during SSO login", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "401"))),
        ("/api/v1/api_key", "get", op(A, "listApiKeys", "List API keys", params=page_params(), responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/api_key", "post", op(A, "createApiKey", "Create API key", body=_API_KEY_BODY, responses=_r_201(_OBJ, "400", "409"))),
        ("/api/v1/api_key/{name}", "get", op(A, "getApiKey", "Get API key metadata", params=[_KEY_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/api_key/{name}", "put", op(A, "updateApiKey", "Update API key", params=[_KEY_P], body=_API_KEY_BODY, responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/api_key/{name}", "delete", op(A, "deleteApiKey", "Delete API key", params=[_KEY_P], responses=_r_204("404"))),
        ("/api/v1/api_key_scopes", "get", op(A, "listApiKeyScopes", "List available API key scopes", responses=_r_ok(_ARR_STR))),
        ("/api/v1/audit", "get", op(A, "listAuditLogs", "Query management audit log", params=_Q_AUDIT, responses=_r_ok(_PAGED, "400"))),
        # 14 /api/v1/mt/* paths
        ("/api/v1/mt/bulk_delete_ns", "delete", op(A, "bulkDeleteNamespaces", "Bulk delete managed namespaces", body=json_body({"type": "object", "required": ["ns_list"], "properties": {"ns_list": _ARR_STR}}), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/mt/bulk_export_ns_configs", "post", op(A, "bulkExportNamespaceConfigs", "Bulk export namespace configurations", body=json_body(_OBJ, required=False), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/mt/bulk_import_configs", "post", op(A, "bulkImportConfigs", "Bulk import tenant configurations", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/mt/bulk_import_ns_configs", "post", op(A, "bulkImportNamespaceConfigs", "Bulk import namespace configurations", body=json_body(_OBJ), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/mt/managed_ns_list", "get", op(A, "listManagedNamespaces", "List managed namespace IDs", params=_Q_MT_PAGE, responses=_r_ok(_ARR_STR, "400"))),
        ("/api/v1/mt/managed_ns_list_details", "get", op(A, "listManagedNamespaceDetails", "List managed namespaces with config details", params=_Q_MT_PAGE, responses=_r_ok(_ARR_OBJ, "400"))),
        ("/api/v1/mt/ns_list", "get", op(A, "listNamespaces", "List all active namespace IDs", params=_Q_MT_PAGE, responses=_r_ok(_ARR_STR, "400"))),
        ("/api/v1/mt/ns_list_details", "get", op(A, "listNamespaceDetails", "List all active namespaces with details", params=_Q_MT_PAGE, responses=_r_ok(_ARR_OBJ, "400"))),
        ("/api/v1/mt/ns/{ns}", "post", op(A, "createNamespace", "Create managed tenant namespace", params=[_NS_P], responses={"204": json_resp("Namespace created"), "400": json_resp(_RESERVED_NS_DESC, _ERR_REF), "409": json_resp("CONFLICT: duplicate managed namespace", _ERR_REF), **error_responses("401", "403")})),
        ("/api/v1/mt/ns/{ns}", "delete", op(A, "deleteNamespace", "Delete managed tenant namespace", params=[_NS_P], responses=_r_204("400", "404"))),
        ("/api/v1/mt/ns/{ns}/client_count", "get", op(A, "getNamespaceClientCount", "Get connected client count for namespace", params=[_NS_P], responses=_r_ok(_INT, "400", "404"))),
        ("/api/v1/mt/ns/{ns}/client_list", "get", op(A, "listNamespaceClients", "List connected clients in namespace", params=[_NS_P] + _Q_MT_PAGE, responses=_r_ok(_ARR_STR, "400", "404"))),
        ("/api/v1/mt/ns/{ns}/config", "get", op(A, "getNamespaceConfig", "Get namespace configuration", params=[_NS_P], responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/mt/ns/{ns}/config", "put", op(A, "putNamespaceConfig", "Update namespace configuration", params=[_NS_P], body=json_body(_OBJ), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/mt/ns/{ns}/kick_all_clients", "post", op(A, "kickNamespaceClients", "Disconnect all clients in namespace", params=[_NS_P], responses=_r_204("400", "404"))),
        ("/api/v1/mt/ns/{ns}/metrics", "get", op(A, "getNamespaceMetrics", "Get namespace metrics", params=[_NS_P], responses=_r_ok(_OBJ, "400", "404"))),
        # 4 /api/v1/certs/* paths
        ("/api/v1/certs/global/list", "get", op(A, "listGlobalCertBundles", "List global TLS certificate bundles", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/certs/global/name/{name}", "get", op(A, "getGlobalCertBundle", "Get global TLS certificate bundle", params=[_CERT_NAME_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/certs/global/name/{name}", "post", op(A, "uploadGlobalCertBundle", "Upload global TLS certificate bundle", params=[_CERT_NAME_P], body=_CERT_BODY, responses=_r_204("400"))),
        ("/api/v1/certs/global/name/{name}", "delete", op(A, "deleteGlobalCertBundle", "Delete global TLS certificate bundle", params=[_CERT_NAME_P], responses=_r_204("404"))),
        ("/api/v1/certs/ns/{namespace}/list", "get", op(A, "listNamespaceCertBundles", "List namespace TLS certificate bundles", params=[_CERT_NS_P], responses=_r_ok(_ARR_OBJ, "400", "404"))),
        ("/api/v1/certs/ns/{namespace}/name/{name}", "get", op(A, "getNamespaceCertBundle", "Get namespace TLS certificate bundle", params=[_CERT_NS_P, _CERT_NAME_P], responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/certs/ns/{namespace}/name/{name}", "post", op(A, "uploadNamespaceCertBundle", "Upload namespace TLS certificate bundle", params=[_CERT_NS_P, _CERT_NAME_P], body=_CERT_BODY, responses=_r_204("400", "404"))),
        ("/api/v1/certs/ns/{namespace}/name/{name}", "delete", op(A, "deleteNamespaceCertBundle", "Delete namespace TLS certificate bundle", params=[_CERT_NS_P, _CERT_NAME_P], responses=_r_204("400", "404"))),
    ]
    register_routes(paths, routes)
