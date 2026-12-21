"""OpenAPI 3.1.0 paths for core MQTT, clients, retainer, delayed, and listeners."""
from __future__ import annotations
from typing import Any
from tools.gen_openapi import error_responses, json_body, json_resp, op, page_params, path_param, query_param, register_routes

C = "Clients & Sessions"
CFG = "Configuration"
_OBJ = {"type": "object"}
_STR = {"type": "string"}
_INT = {"type": "integer"}
_BOOL = {"type": "boolean"}
_ARR_OBJ = {"type": "array", "items": _OBJ}
_PAGED = {"type": "object", "required": ["data", "meta"], "properties": {"data": _ARR_OBJ, "meta": {"$ref": "#/components/schemas/PageMeta"}}}

_CID = path_param("clientid", "MQTT client identifier")
_NODE = path_param("node", "Cluster node identifier")
_LID = path_param("id", "Listener identifier in {type}:{name} form")
_TOPIC_P = path_param("topic", "MQTT topic or URL-encoded topic filter")
_Q_TENANT = query_param("tenant", "Optional tenant namespace filter")
_Q_MSG = [
    query_param("position", "Opaque cursor position for message pagination"),
    query_param("page", "1-based page number", {"type": "integer", "minimum": 1}),
    query_param("limit", "Maximum messages to return", {"type": "integer", "minimum": 1, "maximum": 1000}),
    query_param("payload", "Payload encoding format", {"type": "string", "enum": ["plain", "base64", "none"]}),
    query_param("max_payload_bytes", "Maximum payload bytes to return before truncation", _INT),
]
_Q_CLIENTS = page_params() + [
    query_param("conn_state", "Filter by connection state", {"type": "string", "enum": ["connected", "idle", "disconnected"]}),
    query_param("clientid", "Filter by exact client ID"),
    _Q_TENANT,
]
_SUB_SCHEMA = {
    "type": "object", "required": ["topic"],
    "properties": {
        "topic": _STR, "qos": {"type": "integer", "enum": [0, 1, 2]},
        "nl": {"type": "integer", "enum": [0, 1]}, "rap": {"type": "integer", "enum": [0, 1]},
        "rh": {"type": "integer", "enum": [0, 1, 2]},
    },
}
_PUB_SCHEMA = {
    "type": "object", "required": ["topic"],
    "properties": {
        "topic": _STR, "payload": _STR, "qos": {"type": "integer", "enum": [0, 1, 2]},
        "retain": _BOOL, "payload_encoding": {"type": "string", "enum": ["plain", "base64"]},
    },
}
_RETAINER_CFG_SCHEMA = {
    "type": "object",
    "properties": {
        "enable": _BOOL, "msg_expiry_interval": _STR, "msg_expiry_interval_override": _STR,
        "allow_never_expire": _BOOL, "msg_clear_interval": _STR, "msg_clear_limit": _INT,
        "max_payload_size": _STR, "stop_publish_clear_msg": _BOOL, "delivery_rate": _STR,
        "max_publish_rate": _STR, "backend": _OBJ, "flow_control": _OBJ,
    },
}
_LISTENER_KINDS = {"type": "string", "enum": ["tcp", "ssl", "ws", "wss", "quic"]}
_LISTENER_BODY = {
    "type": "object",
    "properties": {
        "type": _LISTENER_KINDS, "name": _STR, "bind": _STR, "enable": _BOOL,
        "max_connections": _INT, "acceptors": _INT, "backlog": _INT,
        "zone": _STR, "mountpoint": _STR, "tcp_options": _OBJ, "ssl_options": _OBJ, "websocket": _OBJ,
    },
}
_BANNED_FILTERS = [
    query_param(k, f"Mutually exclusive filter by {k}")
    for k in ("clientid", "username", "peerhost", "like_clientid", "like_username", "like_peerhost", "like_peerhost_net")
] + [_Q_TENANT]

def _r_ok(schema: dict[str, Any] = _OBJ, *errs: str) -> dict[str, Any]:
    return {"200": json_resp("Successful operation", schema), **error_responses(*errs)}

def _r_204(*errs: str) -> dict[str, Any]:
    return {"204": json_resp("Operation completed with no content"), **error_responses(*errs)}

def register_paths(paths: dict[str, Any]) -> None:
    routes: list[tuple[str, str, dict[str, Any]]] = [
        ("/api/v1/clients", "get", op(C, "listClients", "List active client sessions", params=_Q_CLIENTS, responses=_r_ok(_PAGED, "400"))),
        ("/api/v1/clients_v2", "get", op(C, "listClientsV2", "List client sessions (v2 paged)", params=_Q_CLIENTS, responses=_r_ok(_PAGED, "400"))),
        ("/api/v1/clients/kickout/bulk", "post", op(C, "batchKickClients", "Disconnect multiple clients", body=json_body({"type": "array", "items": _STR}), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/clients/{clientid}", "get", op(C, "getClientDetail", "Get client session details", params=[_CID, _Q_TENANT], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/clients/{clientid}", "delete", op(C, "kickClient", "Disconnect and remove client session", params=[_CID], responses=_r_204("404"))),
        ("/api/v1/nodes/{node}/clients/{clientid}", "get", op(C, "getNodeClient", "Get client session on a node", params=[_NODE, _CID, _Q_TENANT], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/clients/{clientid}/subscriptions", "get", op(C, "getClientSubscriptions", "List client subscriptions", params=[_CID, _Q_TENANT] + page_params(), responses=_r_ok(_ARR_OBJ, "404"))),
        ("/api/v1/clients/{clientid}/subscribe", "post", op(C, "clientSubscribe", "Subscribe client to a topic", params=[_CID], body=json_body(_SUB_SCHEMA), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/clients/{clientid}/subscribe/bulk", "post", op(C, "bulkSubscribe", "Subscribe client to multiple topics", params=[_CID], body=json_body({"type": "array", "items": _SUB_SCHEMA}), responses=_r_ok(_ARR_OBJ, "400", "404"))),
        ("/api/v1/clients/{clientid}/unsubscribe", "post", op(C, "clientUnsubscribe", "Unsubscribe client from a topic", params=[_CID], body=json_body({"type": "object", "required": ["topic"], "properties": {"topic": _STR}}), responses=_r_204("400", "404"))),
        ("/api/v1/clients/{clientid}/unsubscribe/bulk", "post", op(C, "bulkUnsubscribe", "Unsubscribe client from multiple topics", params=[_CID], body=json_body({"type": "array", "items": {"type": "object", "required": ["topic"], "properties": {"topic": _STR}}}), responses=_r_204("400", "404"))),
        ("/api/v1/clients/{clientid}/mqueue_messages", "get", op(C, "getClientMqueue", "List queued messages for client", params=[_CID] + _Q_MSG, responses=_r_ok(_PAGED, "400", "404"))),
        ("/api/v1/clients/{clientid}/authorization/cache", "get", op(C, "getClientAuthzCache", "Get client authorization cache", params=[_CID], responses=_r_ok(_ARR_OBJ, "404"))),
        ("/api/v1/clients/{clientid}/authorization/cache", "delete", op(C, "clearClientAuthzCache", "Clear client authorization cache", params=[_CID], responses=_r_204("404"))),
        ("/api/v1/clients/{clientid}/keepalive", "put", op(C, "putClientKeepalive", "Update client keepalive interval", params=[_CID], body=json_body({"type": "object", "required": ["interval"], "properties": {"interval": {"type": "integer", "minimum": 0, "maximum": 65535}}}), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/clients/{clientid}/inflight_messages", "get", op(C, "getClientInflight", "List inflight messages for client", params=[_CID] + _Q_MSG, responses=_r_ok(_PAGED, "400", "404"))),
        ("/api/v1/subscriptions", "get", op(C, "listSubscriptions", "List global subscriptions", params=page_params() + [query_param("qos", "Filter by QoS level", {"type": "string", "enum": ["0", "1", "2"]}), _Q_TENANT], responses=_r_ok(_ARR_OBJ, "400"))),
        ("/api/v1/topics", "get", op(C, "listTopics", "List active MQTT topics", params=page_params(), responses=_r_ok(_PAGED))),
        ("/api/v1/topics/{topic}", "get", op(C, "getTopic", "Get topic details", params=[_TOPIC_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/sessions_count", "get", op(C, "getSessionsCount", "Get non-expired session count", params=[query_param("since", "Non-negative whole number of seconds")], responses=_r_ok(_STR, "400"))),
        ("/api/v1/publish", "post", op(C, "publishMessage", "Publish an MQTT message", body=json_body(_PUB_SCHEMA), responses={"200": json_resp("Message published", _OBJ), "202": json_resp("No matching subscribers", _OBJ), **error_responses("400", "503")})),
        ("/api/v1/publish/bulk", "post", op(C, "publishBulk", "Publish multiple MQTT messages", body=json_body({"type": "array", "items": _PUB_SCHEMA}), responses={"200": json_resp("Batch published", _ARR_OBJ), "202": json_resp("Some messages had no matching subscribers", _ARR_OBJ), **error_responses("400", "503")})),
        ("/api/v1/mqtt/auto_subscribe", "get", op(C, "getAutoSubscribe", "Get auto-subscribe rules", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/mqtt/auto_subscribe", "put", op(C, "putAutoSubscribe", "Replace auto-subscribe rules", body=json_body({"type": "array", "items": _SUB_SCHEMA}), responses=_r_ok(_ARR_OBJ, "400"))),
        ("/api/v1/mqtt/retainer", "get", op(C, "getRetainerConfig", "Get retainer configuration", responses=_r_ok(_RETAINER_CFG_SCHEMA))),
        ("/api/v1/mqtt/retainer", "put", op(C, "putRetainerConfig", "Update retainer configuration", body=json_body(_RETAINER_CFG_SCHEMA), responses=_r_ok(_RETAINER_CFG_SCHEMA, "400"))),
        ("/api/v1/mqtt/retainer/message/{topic}", "get", op(C, "getRetainerMessage", "Get retained message for topic", params=[_TOPIC_P], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/mqtt/retainer/message/{topic}", "delete", op(C, "deleteRetainerMessage", "Delete retained message for topic", params=[_TOPIC_P], responses=_r_204("404"))),
        ("/api/v1/mqtt/retainer/messages", "get", op(C, "listRetainerMessages", "List retained messages", params=page_params() + [query_param("topic", "Wildcard topic filter (DF-43)")], responses=_r_ok(_PAGED, "400"))),
        ("/api/v1/mqtt/retainer/messages", "delete", op(C, "clearRetainerMessages", "Delete all retained messages", responses=_r_204())),
        ("/api/v1/mqtt/delayed", "get", op(C, "getDelayedConfig", "Get delayed publish configuration", responses=_r_ok(_OBJ))),
        ("/api/v1/mqtt/delayed", "put", op(C, "putDelayedConfig", "Update delayed publish configuration", body=json_body({"type": "object", "properties": {"enable": _BOOL, "max_delayed_messages": {"type": "integer", "minimum": 0}}}), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/mqtt/delayed/messages", "get", op(C, "listDelayedMessages", "List delayed messages", params=page_params(), responses=_r_ok(_PAGED))),
        ("/api/v1/mqtt/delayed/messages/{node}/{msgid}", "get", op(C, "getDelayedMessage", "Get delayed message by node and ID", params=[_NODE, path_param("msgid", "Delayed message identifier")], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/mqtt/delayed/messages/{node}/{msgid}", "delete", op(C, "deleteDelayedMessage", "Delete delayed message by node and ID", params=[_NODE, path_param("msgid", "Delayed message identifier")], responses=_r_204("404"))),
        ("/api/v1/mqtt/delayed/messages/{topic}", "delete", op(C, "deleteDelayedByTopic", "Delete delayed messages matching topic", params=[_TOPIC_P], responses=_r_204("400"))),
        ("/api/v1/mqtt/topic_rewrite", "get", op(C, "listTopicRewrites", "List topic rewrite rules", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/mqtt/topic_rewrite", "put", op(C, "putTopicRewrites", "Replace topic rewrite rules", body=json_body({"type": "array", "items": {"type": "object", "required": ["action", "source_topic", "dest_topic", "re"], "properties": {"action": {"type": "string", "enum": ["publish", "subscribe", "all"]}, "source_topic": _STR, "dest_topic": _STR, "re": _STR}}}), responses=_r_ok(_ARR_OBJ, "400", "413"))),
        ("/api/v1/mqtt/topic_metrics2", "get", op(C, "listTopicMetricCollections", "List topic metric collections", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/mqtt/topic_metrics2", "post", op(C, "createTopicMetricCollection", "Create topic metric collection", body=json_body({"type": "object", "required": ["topic"], "properties": {"topic": _STR}}), responses=_r_ok(_OBJ, "400"))),
        ("/api/v1/mqtt/topic_metrics2", "delete", op(C, "deleteAllTopicMetricCollections", "Delete all topic metric collections", responses=_r_204())),
        ("/api/v1/mqtt/topic_metrics2/{name}", "get", op(C, "getTopicMetricCollection", "Get topic metric collection", params=[path_param("name", "Metric collection name"), query_param("ns", "Optional namespace")], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/mqtt/topic_metrics2/{name}", "delete", op(C, "deleteTopicMetricCollection", "Delete topic metric collection", params=[path_param("name", "Metric collection name"), query_param("ns", "Optional namespace")], responses=_r_204("404"))),
        ("/api/v1/mqtt/topic_metrics2/{name}/reset", "put", op(C, "resetTopicMetricCollection", "Reset topic metric collection", params=[path_param("name", "Metric collection name"), query_param("ns", "Optional namespace")], responses=_r_204("404"))),
        ("/api/v1/listeners", "get", op(CFG, "listListeners", "List configured listeners", params=[query_param("type", "Filter by listener kind", _LISTENER_KINDS)], responses=_r_ok(_ARR_OBJ, "400"))),
        ("/api/v1/listeners", "post", op(CFG, "createListener", "Create listener (refused at runtime per DF-20)", body=json_body(_LISTENER_BODY), responses=error_responses("400"))),
        ("/api/v1/listeners/{id}", "get", op(CFG, "getListener", "Get listener configuration and state", params=[_LID], responses=_r_ok(_OBJ, "404"))),
        ("/api/v1/listeners/{id}", "put", op(CFG, "updateListener", "Update mutable listener configuration", params=[_LID], body=json_body(_LISTENER_BODY), responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/listeners/{id}", "post", op(CFG, "createListenerWithId", "Create listener by ID (refused at runtime per DF-20)", params=[_LID], body=json_body(_LISTENER_BODY), responses=error_responses("400"))),
        ("/api/v1/listeners/{id}", "delete", op(CFG, "deleteListener", "Delete listener", params=[_LID], responses=_r_204("400", "404"))),
        ("/api/v1/listeners/{id}/start", "post", op(CFG, "startListener", "Start listener socket", params=[_LID], responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/listeners/{id}/stop", "post", op(CFG, "stopListener", "Stop listener socket", params=[_LID], responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/listeners/{id}/restart", "post", op(CFG, "restartListener", "Restart listener socket", params=[_LID], responses=_r_ok(_OBJ, "400", "404"))),
        ("/api/v1/listeners_status", "get", op(CFG, "listenersStatus", "Get listener socket statuses", responses=_r_ok(_ARR_OBJ))),
        ("/api/v1/banned", "get", op(C, "listBanned", "List banned clients, users, or hosts", params=page_params() + _BANNED_FILTERS, responses=_r_ok(_PAGED, "400"))),
        ("/api/v1/banned", "post", op(C, "createBanned", "Create a ban entry", body=json_body({"type": "object", "required": ["as", "who"], "properties": {"as": {"type": "string", "enum": ["clientid", "username", "peerhost", "peerhost_net"]}, "who": _STR, "by": _STR, "reason": _STR, "at": _STR, "until": _STR, "tenant": _STR}}), responses={"201": json_resp("Ban created", _OBJ), **error_responses("400", "409")})),
        ("/api/v1/banned", "delete", op(C, "clearBanned", "Clear all ban entries", responses=_r_204())),
        ("/api/v1/banned/{as}/{who}", "delete", op(C, "deleteBannedOne", "Remove a single ban entry", params=[path_param("as", "Ban dimension", {"type": "string", "enum": ["clientid", "username", "peerhost", "peerhost_net"]}), path_param("who", "Banned target identifier")], responses=_r_204("404"))),
        ("/api/v1/slow_subscriptions", "get", op(C, "listSlowSubscriptions", "List slow subscription records", params=page_params(), responses=_r_ok(_PAGED))),
        ("/api/v1/slow_subscriptions", "delete", op(C, "clearSlowSubscriptions", "Clear slow subscription records", responses=_r_204())),
        ("/api/v1/slow_subscriptions/settings", "get", op(C, "getSlowSubsSettings", "Get slow subscriptions settings", responses=_r_ok(_OBJ))),
        ("/api/v1/slow_subscriptions/settings", "put", op(C, "putSlowSubsSettings", "Update slow subscriptions settings", body=json_body({"type": "object", "properties": {"enable": _BOOL, "threshold": _STR, "top_k_num": _INT, "expire_interval": _STR, "stats_type": {"type": "string", "enum": ["whole", "internal", "response"]}}}), responses=_r_ok(_OBJ, "400"))),
    ]
    register_routes(paths, routes)
