"""OpenAPI 3.1.0 paths for rules, connectors, actions, sources, transforms, schemas, AI, queues, streams, and gateways."""
from __future__ import annotations
from typing import Any
from tools.gen_openapi import error_responses, json_body, json_resp, op, page_params, path_param, query_param, register_routes

R, DC, CFG = "Rule Engine", "Data Connectors", "Configuration"
_OBJ, _STR, _INT, _BOOL = {"type": "object"}, {"type": "string"}, {"type": "integer"}, {"type": "boolean"}
_ARR_OBJ = {"type": "array", "items": _OBJ}
_PAGED = {"type": "object", "required": ["data", "meta"], "properties": {"data": _ARR_OBJ, "meta": {"$ref": "#/components/schemas/PageMeta"}}}

_ID = path_param("id", "Resource identifier (for example rule ID, connector ID, action ID, or source ID)")
_RULE_ID = path_param("id", "Rule id")
_NODE = path_param("node", "Cluster node identifier")
_NAME = path_param("name", "Resource name")
_ENABLE = path_param("enable", "Enable or disable flag", _BOOL)
_OP = path_param("operation", "Lifecycle operation (start, stop, or restart)", {"type": "string", "enum": ["start", "stop", "restart"]})
_Q_TENANT = query_param("tenant", "Optional tenant namespace filter")
_Q_PAGE = page_params() + [_Q_TENANT]

READY_CONNECTOR_KINDS = [
    "alloydb", "azure_blob", "azure_eventhubs", "bigquery", "clickhouse", "cockroachdb",
    "confluent", "console", "couchbase", "datalayers", "disk_log", "doris", "dynamodb",
    "elasticsearch", "gcp_pubsub", "greptimedb", "http", "influxdb", "iotdb", "kafka",
    "kinesis", "mongodb", "mqtt_bridge", "mssql", "mysql", "opc_ua", "opentsdb", "oracle",
    "pgsql", "pulsar", "rabbitmq", "redis", "redshift", "s3", "snowflake", "sparkplug_b",
    "tablestore", "tdengine", "timescaledb", "timestream", "webhook",
]
READY_ACTION_KINDS = [
    "alloydb", "aws_timestream", "azure_blob_storage", "azure_event_hub_producer", "bigquery",
    "clickhouse", "cockroachdb", "confluent_producer", "console", "couchbase", "datalayers",
    "disk_log", "doris", "dynamo", "elasticsearch", "gcp_pubsub_producer", "greptimedb", "http",
    "influxdb", "iotdb", "kafka_producer", "kinesis", "mongodb", "mqtt", "mysql", "opc_ua",
    "opents", "oracle", "pgsql", "pulsar", "rabbitmq", "redis", "redshift", "s3", "snowflake",
    "sparkplug_b", "sqlserver", "tablestore", "tdengine", "timescale",
]
READY_SOURCE_KINDS = [k for k in READY_CONNECTOR_KINDS if k != "gcp_pubsub"]

_SSRF_NOTE = (
    "SSRF guard: targets are validated against rule_engine.ssrf (including deny_loopback and "
    "link-local metadata CIDRs 169.254.0.0/16, fe80::/10, ::ffff:169.254.0.0/112); HTTP sinks do not follow 3xx redirects."
)
_CONNECTOR_PROPS = {
    "id": _STR, "name": _STR, "type": {"type": "string", "enum": READY_CONNECTOR_KINDS},
    "enable": _BOOL, "description": _STR, "pool_size": {"type": "integer", "minimum": 1, "maximum": 64, "default": 8, "description": "Connection pool size (RabbitMQ 1..64, default 8)"},
    "authentication": {
        "type": "object",
        "description": "Nested authentication object (for example Pulsar type: none | token)",
        "properties": {"type": {"type": "string", "enum": ["none", "token"]}, "token": _STR},
    },
    "storage_model_type": {"type": "string", "enum": ["timeseries", "wide_column"], "description": "Tablestore storage model"},
    "parameters": _OBJ,
}
_CONNECTOR_BODY = {"type": "object", "required": ["type", "name"], "properties": _CONNECTOR_PROPS}
_ACTION_BODY = {
    "type": "object", "required": ["type", "name", "connector"],
    "properties": {
        "type": {"type": "string", "enum": READY_ACTION_KINDS}, "name": _STR, "connector": _STR, "enable": _BOOL,
        "parameters": {
            "type": "object",
            "description": "Action parameters including s3/azure_blob NDJSON batching and RabbitMQ properties_template",
            "properties": {
                "format": {"type": "string", "enum": ["ndjson", "raw", "csv"]},
                "properties_template": {"type": "array", "items": {"type": "object", "required": ["key", "value"], "properties": {"key": _STR, "value": _STR}}},
            },
        },
        "resource_opts": {
            "type": "object",
            "description": "Batching options (s3 and azure_blob NDJSON batching via batch_size and batch_time)",
            "properties": {"batch_size": {"type": "integer", "minimum": 1}, "batch_time": _STR, "worker_pool_size": _INT},
        },
    },
}
_SOURCE_BODY = {
    "type": "object", "required": ["type", "name", "connector"],
    "properties": {"type": {"type": "string", "enum": READY_SOURCE_KINDS}, "name": _STR, "connector": _STR, "enable": _BOOL, "parameters": _OBJ},
}
_RULE_BODY = {"type": "object", "required": ["sql"], "properties": {"id": _STR, "name": _STR, "sql": _STR, "actions": _ARR_OBJ, "enable": _BOOL, "description": _STR}}
_STR_ARR = {"type": "array", "items": _STR}
_RULE_ENGINE_BODY = {"type": "object", "properties": {"ignore_sys_message": _BOOL, "jq_function_default_timeout": _STR, "ssrf": {"type": "object", "properties": {"enable": _BOOL, "allow_cidrs": _STR_ARR, "deny_cidrs": _STR_ARR, "deny_hosts": _STR_ARR}}}}

def _crud(prefix: str, tag: str, kind: str, id_param: dict[str, Any], body_schema: dict[str, Any], list_op_id: str | None = None, create_op_id: str | None = None) -> list[tuple[str, str, dict[str, Any]]]:
    k = kind.lower()
    cap = kind.capitalize()
    return [
        (prefix, "get", op(tag, list_op_id or f"list{cap}s", f"List {k}s", params=_Q_PAGE, responses={"200": json_resp(f"List of {k}s", _PAGED)})),
        (prefix, "post", op(tag, create_op_id or f"create{cap}", f"Create {k}", params=[_Q_TENANT], body=json_body(body_schema), responses={"201": json_resp(f"Created {k}", _OBJ), **error_responses("400", "409")})),
        (f"{prefix}/{{{id_param['name']}}}", "get", op(tag, f"get{cap}", f"Get {k}", params=[id_param, _Q_TENANT], responses={"200": json_resp(f"{cap} details", _OBJ), **error_responses("404")})),
        (f"{prefix}/{{{id_param['name']}}}", "put", op(tag, f"update{cap}", f"Update {k}", params=[id_param, _Q_TENANT], body=json_body(body_schema), responses={"200": json_resp(f"Updated {k}", _OBJ), **error_responses("400", "404")})),
        (f"{prefix}/{{{id_param['name']}}}", "delete", op(tag, f"delete{cap}", f"Delete {k}", params=[id_param, _Q_TENANT], responses={"204": json_resp(f"{cap} deleted"), **error_responses("404")})),
    ]

def _metrics_and_ops(prefix: str, tag: str, kind: str, *, has_metrics: bool = True, metrics_reset_method: str = "put", has_enable: bool = True, has_node_op: bool = True) -> list[tuple[str, str, dict[str, Any]]]:
    cap = kind.capitalize()
    out: list[tuple[str, str, dict[str, Any]]] = []
    if has_enable:
        out.append((f"{prefix}/{{id}}/enable/{{enable}}", "put", op(tag, f"set{cap}Enabled", f"Enable or disable {kind}", params=[_ID, _ENABLE, _Q_TENANT], responses={"204": json_resp("Updated"), **error_responses("404")})))
    if has_metrics:
        out.append((f"{prefix}/{{id}}/metrics", "get", op(tag, f"get{cap}Metrics", f"Get {kind} metrics", params=[_ID, _Q_TENANT], responses={"200": json_resp("Metrics", _OBJ), **error_responses("404")})))
        out.append((f"{prefix}/{{id}}/metrics/reset", metrics_reset_method, op(tag, f"reset{cap}Metrics", f"Reset {kind} metrics", params=[_ID, _Q_TENANT], responses={"204": json_resp("Metrics reset"), **error_responses("404")})))
    out.append((f"{prefix}/{{id}}/{{operation}}", "post", op(tag, f"run{cap}Operation", f"Run {kind} lifecycle operation", params=[_ID, _OP, _Q_TENANT], responses={"200": json_resp("Operation completed", _OBJ), **error_responses("400", "404")})))
    if has_node_op:
        out.append((f"/api/v1/nodes/{{node}}/{prefix.removeprefix('/api/v1/')}/{{id}}/{{operation}}", "post", op(tag, f"runNode{cap}Operation", f"Run {kind} operation on node", params=[_NODE, _ID, _OP, _Q_TENANT], responses={"200": json_resp("Operation completed", _OBJ), **error_responses("400", "404")})))
    return out

def _named_pipeline(prefix: str, item_seg: str, cap: str) -> list[tuple[str, str, dict[str, Any]]]:
    return [
        (prefix, "get", op(CFG, f"list{cap}s", f"List {cap}s", responses={"200": json_resp("List", _ARR_OBJ)})),
        (prefix, "post", op(CFG, f"create{cap}", f"Create {cap}", body=json_body(_OBJ), responses={"201": json_resp("Created", _OBJ), **error_responses("400", "409")})),
        (prefix, "put", op(CFG, f"replace{cap}s", f"Replace {cap}s", body=json_body(_ARR_OBJ), responses={"200": json_resp("Updated", _ARR_OBJ), **error_responses("400")})),
        (f"{prefix}/reorder", "post", op(CFG, f"reorder{cap}s", f"Reorder {cap}s", body=json_body(_OBJ), responses={"204": json_resp("Reordered"), **error_responses("400")})),
        (f"{prefix}/{item_seg}/{{name}}", "get", op(CFG, f"get{cap}", f"Get {cap}", params=[_NAME], responses={"200": json_resp("Item", _OBJ), **error_responses("404")})),
        (f"{prefix}/{item_seg}/{{name}}", "delete", op(CFG, f"delete{cap}", f"Delete {cap}", params=[_NAME], responses={"204": json_resp("Deleted"), **error_responses("404")})),
        (f"{prefix}/{item_seg}/{{name}}/enable/{{enable}}", "post", op(CFG, f"set{cap}Enabled", f"Enable or disable {cap}", params=[_NAME, _ENABLE], responses={"204": json_resp("Updated"), **error_responses("404")})),
        (f"{prefix}/{item_seg}/{{name}}/metrics", "get", op(CFG, f"get{cap}Metrics", f"Get {cap} metrics", params=[_NAME], responses={"200": json_resp("Metrics", _OBJ), **error_responses("404")})),
        (f"{prefix}/{item_seg}/{{name}}/metrics/reset", "post", op(CFG, f"reset{cap}Metrics", f"Reset {cap} metrics", params=[_NAME], responses={"204": json_resp("Reset"), **error_responses("404")})),
    ]

def _named_resource(col: str, item: str, cap: str) -> list[tuple[str, str, dict[str, Any]]]:
    return [
        (col, "get", op(CFG, f"list{cap}s", f"List {cap}s", responses={"200": json_resp("List", _ARR_OBJ)})),
        (col, "post", op(CFG, f"create{cap}", f"Create {cap}", body=json_body(_OBJ), responses={"201": json_resp("Created", _OBJ), **error_responses("400", "409")})),
        (f"{col}/config", "get", op(CFG, f"get{cap}Config", f"Get {cap} config", responses={"200": json_resp("Config", _OBJ)})),
        (f"{col}/config", "put", op(CFG, f"put{cap}Config", f"Update {cap} config", body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400")})),
        (f"{item}/{{name}}", "get", op(CFG, f"get{cap}", f"Get {cap}", params=[_NAME], responses={"200": json_resp("Item", _OBJ), **error_responses("404")})),
        (f"{item}/{{name}}", "put", op(CFG, f"update{cap}", f"Update {cap}", params=[_NAME], body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400", "404")})),
        (f"{item}/{{name}}", "delete", op(CFG, f"delete{cap}", f"Delete {cap}", params=[_NAME], responses={"204": json_resp("Deleted"), **error_responses("404")})),
    ]

def register_paths(paths: dict[str, Any]) -> None:
    """Register all 68 rules, connectors, actions, sources, transforms, schemas, AI, queues, streams, and gateways paths."""
    routes: list[tuple[str, str, dict[str, Any]]] = [
        ("/api/v1/rule_engine", "get", op(R, "getRuleEngine", "Get rule engine configuration", responses={"200": json_resp("Rule engine config", _RULE_ENGINE_BODY)})),
        ("/api/v1/rule_engine", "put", op(R, "putRuleEngine", "Update rule engine configuration", body=json_body(_RULE_ENGINE_BODY), responses={"200": json_resp("Updated config", _RULE_ENGINE_BODY), **error_responses("400")})),
        ("/api/v1/rule_events", "get", op(R, "listRuleEvents", "List rule trigger events", responses={"200": json_resp("Rule events", _ARR_OBJ)})),
        ("/api/v1/rule_test", "post", op(R, "testRuleOffline", "Test rule SQL against sample payload", body=json_body(_OBJ), responses={"200": json_resp("Evaluation output", _OBJ), **error_responses("400"), "429": json_resp("Too many concurrent rule tests", {"$ref": "#/components/schemas/ApiError"})})),
        *_crud("/api/v1/rules", R, "rule", _RULE_ID, _RULE_BODY),
        ("/api/v1/rules/{id}/metrics", "get", op(R, "getRuleMetrics", "Get rule metrics", params=[_RULE_ID, _Q_TENANT], responses={"200": json_resp("Rule metrics", _OBJ), **error_responses("404")})),
        ("/api/v1/rules/{id}/metrics/reset", "put", op(R, "resetRuleMetrics", "Reset rule metrics", params=[_RULE_ID, _Q_TENANT], responses={"204": json_resp("Metrics reset"), **error_responses("404")})),
        ("/api/v1/rules/{id}/test", "post", op(R, "testStoredRule", "Test stored rule by ID", params=[_RULE_ID, _Q_TENANT], body=json_body(_OBJ), responses={"200": json_resp("Evaluation output", _OBJ), **error_responses("400", "404"), "429": json_resp("Too many concurrent rule tests", {"$ref": "#/components/schemas/ApiError"})})),
        ("/api/v1/connectors", "get", op(DC, "listConnectors", f"List registered data connectors. {_SSRF_NOTE}", params=_Q_PAGE, responses={"200": json_resp("List of connectors", _PAGED)})),
        ("/api/v1/connectors", "post", op(DC, "createConnector", f"Create data connector. {_SSRF_NOTE}", params=[_Q_TENANT], body=json_body(_CONNECTOR_BODY), responses={"201": json_resp("Created connector", _OBJ), **error_responses("400", "409")})),
        ("/api/v1/connectors/{id}", "get", op(DC, "getConnector", "Get connector by ID", params=[_ID, _Q_TENANT], responses={"200": json_resp("Connector details", _OBJ), **error_responses("404")})),
        ("/api/v1/connectors/{id}", "put", op(DC, "updateConnector", f"Update connector by ID. {_SSRF_NOTE}", params=[_ID, _Q_TENANT], body=json_body(_CONNECTOR_BODY), responses={"200": json_resp("Updated connector", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/connectors/{id}", "delete", op(DC, "deleteConnector", "Delete connector by ID", params=[_ID, _Q_TENANT], responses={"204": json_resp("Connector deleted"), **error_responses("404")})),
        ("/api/v1/connectors_probe", "post", op(DC, "probeConnector", f"Probe connector connectivity. {_SSRF_NOTE}", params=[_Q_TENANT], body=json_body(_CONNECTOR_BODY), responses={"204": json_resp("Connectivity probe succeeded"), **error_responses("400")})),
        *_metrics_and_ops("/api/v1/connectors", DC, "connector", has_metrics=False),
        *_crud("/api/v1/actions", DC, "action", _ID, _ACTION_BODY),
        *_metrics_and_ops("/api/v1/actions", DC, "action"),
        ("/api/v1/actions_summary", "get", op(DC, "getActionsSummary", "Get action metrics summary", params=[_Q_TENANT], responses={"200": json_resp("Actions summary", _ARR_OBJ)})),
        ("/api/v1/action_types", "get", op(DC, "getActionTypes", "List supported Ready action kinds", responses={"200": json_resp("Action types", {"type": "array", "items": {"type": "string", "enum": READY_ACTION_KINDS}})})),
        ("/api/v1/actions_probe", "post", op(DC, "probeAction", f"Probe action connectivity. {_SSRF_NOTE}", params=[_Q_TENANT], body=json_body(_ACTION_BODY), responses={"204": json_resp("Action probe succeeded"), **error_responses("400")})),
        ("/api/v1/sources_probe", "post", op(DC, "probeSource", f"Probe source connectivity. {_SSRF_NOTE}", params=[_Q_TENANT], body=json_body(_SOURCE_BODY), responses={"204": json_resp("Source probe succeeded"), **error_responses("400")})),
        ("/api/v1/source_types", "get", op(DC, "listSourceTypes", "List supported Ready source kinds", responses={"200": json_resp("Source types", {"type": "array", "items": {"type": "string", "enum": READY_SOURCE_KINDS}})})),
        *_crud("/api/v1/sources", DC, "source", _ID, _SOURCE_BODY),
        *_metrics_and_ops("/api/v1/sources", DC, "source"),
        ("/api/v1/sources_summary", "get", op(DC, "getSourcesSummary", "Get source metrics summary", params=[_Q_TENANT], responses={"200": json_resp("Sources summary", _ARR_OBJ)})),
        ("/api/v1/schemas", "get", op(CFG, "listConnectorSchemas", "List Ready connector configuration schemas", responses={"200": json_resp("Connector schemas", _ARR_OBJ)})),
        ("/api/v1/schemas/{name}", "get", op(CFG, "getConnectorSchema", "Get connector schema by kind", params=[_NAME], responses={"200": json_resp("Connector schema", _OBJ), **error_responses("404")})),
        *_named_pipeline("/api/v1/message_transformations", "transformation", "Transformation"),
        ("/api/v1/message_transformations/dryrun", "post", op(CFG, "dryrunTransformations", "Dry-run message transformations", body=json_body(_OBJ), responses={"200": json_resp("Dry-run result", _OBJ), **error_responses("400")})),
        ("/api/v1/schema_registry", "get", op(CFG, "listSchemaRegistry", "List schema registry entries", responses={"200": json_resp("Registry schemas", _ARR_OBJ)})),
        ("/api/v1/schema_registry", "post", op(CFG, "createSchemaRegistry", "Register schema entry", body=json_body(_OBJ), responses={"201": json_resp("Created", _OBJ), **error_responses("400", "409")})),
        ("/api/v1/schema_registry/{name}", "get", op(CFG, "getSchemaRegistry", "Get schema registry entry", params=[_NAME], responses={"200": json_resp("Schema entry", _OBJ), **error_responses("404")})),
        ("/api/v1/schema_registry/{name}", "put", op(CFG, "updateSchemaRegistry", "Update schema registry entry", params=[_NAME], body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/schema_registry/{name}", "delete", op(CFG, "deleteSchemaRegistry", "Delete schema registry entry", params=[_NAME], responses={"204": json_resp("Deleted"), **error_responses("404")})),
        ("/api/v1/schema_registry_protobuf/bundle", "post", op(CFG, "createProtobufBundle", "Upload protobuf schema bundle", body=json_body(_OBJ), responses={"201": json_resp("Bundle created", _OBJ), **error_responses("400")})),
        ("/api/v1/schema_registry_protobuf/bundle", "put", op(CFG, "updateProtobufBundle", "Update protobuf schema bundle", body=json_body(_OBJ), responses={"200": json_resp("Bundle updated", _OBJ), **error_responses("400")})),
        *_named_pipeline("/api/v1/schema_validations", "validation", "SchemaValidation"),
        ("/api/v1/ai/providers", "get", op(CFG, "listAiProviders", "List AI providers", responses={"200": json_resp("AI providers", _ARR_OBJ)})),
        ("/api/v1/ai/providers", "post", op(CFG, "createAiProvider", "Create AI provider", body=json_body(_OBJ), responses={"201": json_resp("Created", _OBJ), **error_responses("400", "409")})),
        ("/api/v1/ai/providers/{name}", "get", op(CFG, "getAiProvider", "Get AI provider", params=[_NAME], responses={"200": json_resp("AI provider", _OBJ), **error_responses("404")})),
        ("/api/v1/ai/providers/{name}", "put", op(CFG, "updateAiProvider", "Update AI provider", params=[_NAME], body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/ai/providers/{name}", "delete", op(CFG, "deleteAiProvider", "Delete AI provider", params=[_NAME], responses={"204": json_resp("Deleted"), **error_responses("404")})),
        ("/api/v1/ai/providers/{name}/models", "get", op(CFG, "listAiProviderModels", "List models for AI provider", params=[_NAME], responses={"200": json_resp("Models", _ARR_OBJ), **error_responses("404")})),
        ("/api/v1/ai/models", "post", op(CFG, "listAiModels", "Query available AI models", body=json_body(_OBJ), responses={"200": json_resp("Models", _ARR_OBJ), **error_responses("400")})),
        ("/api/v1/ai/completion_profiles", "get", op(CFG, "listAiCompletionProfiles", "List AI completion profiles", responses={"200": json_resp("Profiles", _ARR_OBJ)})),
        ("/api/v1/ai/completion_profiles", "post", op(CFG, "createAiCompletionProfile", "Create AI completion profile", body=json_body(_OBJ), responses={"201": json_resp("Created", _OBJ), **error_responses("400", "409")})),
        ("/api/v1/ai/completion_profiles/{name}", "get", op(CFG, "getAiCompletionProfile", "Get AI completion profile", params=[_NAME], responses={"200": json_resp("Profile", _OBJ), **error_responses("404")})),
        ("/api/v1/ai/completion_profiles/{name}", "put", op(CFG, "updateAiCompletionProfile", "Update AI completion profile", params=[_NAME], body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/ai/completion_profiles/{name}", "delete", op(CFG, "deleteAiCompletionProfile", "Delete AI completion profile", params=[_NAME], responses={"204": json_resp("Deleted"), **error_responses("404")})),
        *_named_resource("/api/v1/queues", "/api/v1/queue", "Queue"),
        *_named_resource("/api/v1/streams", "/api/v1/stream", "Stream"),
        ("/api/v1/gateways", "get", op(CFG, "listGateways", "List protocol gateways", responses={"200": json_resp("Gateways", _ARR_OBJ)})),
        ("/api/v1/gateways/{name}", "get", op(CFG, "getGateway", "Get gateway configuration", params=[_NAME], responses={"200": json_resp("Gateway", _OBJ), **error_responses("404")})),
        ("/api/v1/gateways/{name}", "put", op(CFG, "updateGateway", "Update gateway configuration", params=[_NAME], body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/gateways/{name}/enable/{enable}", "put", op(CFG, "setGatewayEnabled", "Enable or disable gateway", params=[_NAME, _ENABLE], responses={"204": json_resp("Updated"), **error_responses("404")})),
        ("/api/v1/gateways/{name}/authentication", "get", op(CFG, "getGatewayAuthn", "Get gateway authentication", params=[_NAME], responses={"200": json_resp("Authn config", _OBJ), **error_responses("404")})),
        ("/api/v1/gateways/{name}/authentication", "post", op(CFG, "createGatewayAuthn", "Create gateway authentication", params=[_NAME], body=json_body(_OBJ), responses={"201": json_resp("Created", _OBJ), **error_responses("400", "409")})),
        ("/api/v1/gateways/{name}/authentication", "put", op(CFG, "updateGatewayAuthn", "Update gateway authentication", params=[_NAME], body=json_body(_OBJ), responses={"200": json_resp("Updated", _OBJ), **error_responses("400", "404")})),
        ("/api/v1/gateways/{name}/authentication", "delete", op(CFG, "deleteGatewayAuthn", "Delete gateway authentication", params=[_NAME], responses={"204": json_resp("Deleted"), **error_responses("404")})),
    ]
    register_routes(paths, routes)