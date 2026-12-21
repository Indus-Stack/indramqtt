"""OpenAPI 3.1.0 paths for cluster, configs, nodes, license, and observability."""
from __future__ import annotations
from typing import Any
from tools.gen_openapi import error_responses, json_body, json_resp, op, path_param, register_routes

_CL, _CFG, _OBS, _LIC = "Cluster & Nodes", "Configuration", "Observability", "Licence"
_OBJ, _ARR = {"type": "object"}, {"type": "array", "items": {"type": "object"}}
_NODE = [path_param("node", "Cluster node identifier")]
_TRACE = [path_param("name", "Trace session name")]
_PROM = {"description": "Prometheus text exposition", "content": {"text/plain; version=0.0.4": {"schema": {"type": "string"}}}}
_BIN = {"description": "Binary download stream", "content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}}}


def _get(tag: str, op_id: str, summary: str, params: list[dict[str, Any]] | None = None, public: bool = False, resp: dict[str, Any] | None = None) -> dict[str, Any]:
    return op(tag, op_id, summary, params=params, responses=resp or {"200": json_resp(summary, _OBJ)}, public=public)


def _put(tag: str, op_id: str, summary: str, params: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return op(tag, op_id, summary, params=params, body=json_body(_OBJ), responses={"200": json_resp(summary, _OBJ), **error_responses("400")})


def _post(tag: str, op_id: str, summary: str, params: list[dict[str, Any]] | None = None, body_req: bool = False) -> dict[str, Any]:
    body = json_body(_OBJ) if body_req else None
    return op(tag, op_id, summary, params=params, body=body, responses={"200": json_resp(summary, _OBJ), **error_responses("400")})


def register_paths(paths: dict[str, Any]) -> None:
    routes: list[tuple[str, str, dict[str, Any]]] = [
        ("/api/v1/status", "get", _get(_CL, "getStatus", "Get node status summary", public=True)),
        ("/api/v1/load_rebalance/availability_check", "get", _get(_CL, "checkLoadRebalanceAvailability", "Check load rebalance availability", public=True)),
        ("/api/v1/cluster", "get", _get(_CL, "getCluster", "Get cluster configuration")),
        ("/api/v1/cluster", "put", _put(_CL, "updateCluster", "Update cluster configuration")),
        ("/api/v1/cluster/topology", "get", _get(_CL, "getClusterTopology", "Get cluster node topology")),
        ("/api/v1/cluster/links", "get", _get(_CL, "listClusterLinks", "List cluster links", resp={"200": json_resp("Cluster links", _ARR)})),
        ("/api/v1/cluster/links", "post", _post(_CL, "createClusterLink", "Create cluster link", body_req=True)),
        ("/api/v1/nodes", "get", _get(_CL, "getNodes", "Get cluster node status and metrics")),
        ("/api/v1/nodes/{node}", "get", _get(_CL, "getNode", "Get single cluster node status", _NODE)),
        ("/api/v1/load_rebalance/status", "get", _get(_CL, "getLoadRebalanceStatus", "Get node load rebalance status")),
        ("/api/v1/load_rebalance/global_status", "get", _get(_CL, "getLoadRebalanceGlobalStatus", "Get cluster load rebalance status")),
        ("/api/v1/load_rebalance/{node}/start", "post", _post(_CL, "startLoadRebalance", "Start load rebalance on node", _NODE)),
        ("/api/v1/load_rebalance/{node}/stop", "post", _post(_CL, "stopLoadRebalance", "Stop load rebalance on node", _NODE)),
        ("/api/v1/load_rebalance/{node}/evacuation/start", "post", _post(_CL, "startNodeEvacuation", "Start node evacuation", _NODE)),
        ("/api/v1/load_rebalance/{node}/evacuation/stop", "post", _post(_CL, "stopNodeEvacuation", "Stop node evacuation", _NODE)),
        ("/api/v1/node_eviction/status", "get", _get(_CL, "getNodeEvictionStatus", "Get node eviction status")),
        ("/api/v1/license", "get", _get(_LIC, "getLicense", "Get active license information")),
        ("/api/v1/license", "post", _post(_LIC, "updateLicense", "Install or update license", body_req=True)),
        ("/api/v1/license/setting", "get", _get(_LIC, "getLicenseSetting", "Get license alarm settings")),
        ("/api/v1/license/setting", "put", _put(_LIC, "updateLicenseSetting", "Update license alarm settings")),
        ("/api/v1/license/session_hwm_history", "get", _get(_LIC, "getLicenseSessionHwmHistory", "Get session high-water mark history", resp={"200": json_resp("HWM history", _ARR)})),
        ("/api/v1/configs", "get", _get(_CFG, "getConfigs", "Get full broker configuration")),
        ("/api/v1/configs", "put", _put(_CFG, "updateConfigs", "Update full broker configuration")),
        ("/api/v1/configs/global_zone", "get", _get(_CFG, "getGlobalZoneConfig", "Get global zone configuration")),
        ("/api/v1/configs/global_zone", "put", _put(_CFG, "updateGlobalZoneConfig", "Update global zone configuration")),
        ("/api/v1/configs/broker", "get", _get(_CFG, "getBrokerConfig", "Get broker core configuration")),
        ("/api/v1/configs/broker", "put", _put(_CFG, "updateBrokerConfig", "Update broker core configuration")),
        ("/api/v1/configs/log", "get", _get(_CFG, "getLogConfig", "Get logging configuration")),
        ("/api/v1/configs/log", "put", _put(_CFG, "updateLogConfig", "Update logging configuration")),
        ("/api/v1/configs/sysmon", "get", _get(_CFG, "getSysmonConfig", "Get system monitor configuration")),
        ("/api/v1/configs/sysmon", "put", _put(_CFG, "updateSysmonConfig", "Update system monitor configuration")),
        ("/api/v1/configs/sys_topics", "get", _get(_CFG, "getSysTopicsConfig", "Get $SYS topics configuration")),
        ("/api/v1/configs/sys_topics", "put", _put(_CFG, "updateSysTopicsConfig", "Update $SYS topics configuration")),
        ("/api/v1/configs/alarm", "get", _get(_CFG, "getAlarmConfig", "Get alarm configuration")),
        ("/api/v1/configs/alarm", "put", _put(_CFG, "updateAlarmConfig", "Update alarm configuration")),
        ("/api/v1/configs/dashboard", "get", _get(_CFG, "getDashboardConfig", "Get dashboard configuration")),
        ("/api/v1/configs/dashboard", "put", _put(_CFG, "updateDashboardConfig", "Update dashboard configuration")),
        ("/api/v1/configs_reset/{rootname}", "post", _post(_CFG, "resetConfigRoot", "Reset configuration root to defaults", [path_param("rootname", "Configuration root section name")])),
        ("/api/v1/error_codes", "get", _get(_CFG, "listErrorCodes", "List broker error codes", resp={"200": json_resp("Error codes", _ARR)})),
        ("/api/v1/error_codes/{code}", "get", _get(_CFG, "getErrorCode", "Get error code details", [path_param("code", "Broker error code identifier")])),
        ("/api/v1/features", "get", _get(_CFG, "listFeatures", "List enabled broker features")),
        ("/api/v1/data/export", "post", _post(_CFG, "exportData", "Export broker configuration and data")),
        ("/api/v1/data/files", "get", _get(_CFG, "listBackupFiles", "List backup archive files", resp={"200": json_resp("Backup files", _ARR)})),
        ("/api/v1/data/files", "post", _post(_CFG, "uploadBackupFile", "Upload backup archive file", body_req=True)),
        ("/api/v1/data/files/{filename}", "get", _get(_CFG, "downloadBackupFile", "Download backup archive file", [path_param("filename", "Backup archive filename")], resp={"200": _BIN, **error_responses("404")})),
        ("/api/v1/data/files/{filename}", "delete", op(_CFG, "deleteBackupFile", "Delete backup archive file", params=[path_param("filename", "Backup archive filename")], responses={"204": json_resp("Backup file deleted"), **error_responses("404")})),
        ("/api/v1/data/import", "post", _post(_CFG, "importData", "Import broker configuration and data", body_req=True)),
        ("/api/v1/metrics", "get", _get(_OBS, "getMetrics", "Get broker metrics")),
        ("/api/v1/nodes/{node}/metrics", "get", _get(_OBS, "getNodeMetrics", "Get node metrics", _NODE)),
        ("/api/v1/nodes/{node}/stats", "get", _get(_OBS, "getNodeStats", "Get node runtime statistics", _NODE)),
        ("/api/v1/prometheus", "get", _get(_OBS, "getPrometheusConfig", "Get Prometheus push/scrape config")),
        ("/api/v1/prometheus", "put", _put(_OBS, "updatePrometheusConfig", "Update Prometheus push/scrape config")),
        ("/api/v1/prometheus/node", "get", _get(_OBS, "getPrometheusNode", "Get node Prometheus metrics", resp={"200": _PROM})),
        ("/api/v1/prometheus/stats", "get", _get(_OBS, "getPrometheusStats", "Get Prometheus broker stats", resp={"200": _PROM})),
        ("/api/v1/prometheus/auth", "get", _get(_OBS, "getPrometheusAuth", "Get Prometheus auth metrics", resp={"200": _PROM})),
        ("/api/v1/prometheus/data_integration", "get", _get(_OBS, "getPrometheusDataIntegration", "Get Prometheus data integration metrics", resp={"200": _PROM})),
        ("/api/v1/prometheus/message_transformation", "get", _get(_OBS, "getPrometheusMessageTransformation", "Get Prometheus transformation metrics", resp={"200": _PROM})),
        ("/api/v1/prometheus/namespaced_stats", "get", _get(_OBS, "getPrometheusNamespacedStats", "Get Prometheus namespaced stats", resp={"200": _PROM})),
        ("/api/v1/prometheus/schema_validation", "get", _get(_OBS, "getPrometheusSchemaValidation", "Get Prometheus schema validation metrics", resp={"200": _PROM})),
        ("/api/v1/prometheus/topic_metrics", "get", _get(_OBS, "getPrometheusTopicMetrics", "Get Prometheus topic metrics", resp={"200": _PROM})),
        ("/api/v1/monitor", "get", _get(_OBS, "listMonitor", "List node monitor samples", resp={"200": json_resp("Monitor samples", _ARR)})),
        ("/api/v1/monitor", "delete", op(_OBS, "clearMonitor", "Clear monitor history", responses={"204": json_resp("Monitor history cleared")})),
        ("/api/v1/monitor/nodes/{node}", "get", _get(_OBS, "getMonitorNode", "Get node monitor samples", _NODE, resp={"200": json_resp("Node monitor samples", _ARR)})),
        ("/api/v1/monitor_current", "get", _get(_OBS, "getMonitorCurrent", "Get current monitor snapshot")),
        ("/api/v1/monitor_current/nodes/{node}", "get", _get(_OBS, "getMonitorCurrentNode", "Get current node monitor snapshot", _NODE)),
        ("/api/v1/stats", "get", _get(_OBS, "getStats", "Get cluster runtime statistics", resp={"200": json_resp("Cluster stats", _ARR)})),
        ("/api/v1/alarms", "get", _get(_OBS, "listAlarms", "List active and historical alarms", resp={"200": json_resp("Alarms", _ARR)})),
        ("/api/v1/alarms", "delete", op(_OBS, "clearAlarms", "Clear deactivated alarms", responses={"204": json_resp("Alarms cleared")})),
        ("/api/v1/alarms/force_deactivate", "post", _post(_OBS, "forceDeactivateAlarms", "Force deactivate active alarms")),
        ("/api/v1/tracing", "get", _get(_OBS, "getTracing", "Get distributed tracing config")),
        ("/api/v1/tracing", "put", _put(_OBS, "updateTracing", "Update distributed tracing config")),
        ("/api/v1/trace", "get", _get(_OBS, "listTraces", "List packet traces", resp={"200": json_resp("Traces", _ARR)})),
        ("/api/v1/trace", "post", _post(_OBS, "createTrace", "Start a new packet trace", body_req=True)),
        ("/api/v1/trace", "delete", op(_OBS, "clearTraces", "Delete all packet traces", responses={"204": json_resp("Traces cleared")})),
        ("/api/v1/trace/{name}", "delete", op(_OBS, "deleteTrace", "Delete a packet trace", params=_TRACE, responses={"204": json_resp("Trace deleted"), **error_responses("404")})),
        ("/api/v1/trace/{name}/stop", "put", _put(_OBS, "stopTrace", "Stop a running packet trace", _TRACE)),
        ("/api/v1/trace/{name}/download", "get", _get(_OBS, "downloadTrace", "Download packet trace log", _TRACE, resp={"200": _BIN, **error_responses("404")})),
        ("/api/v1/trace/{name}/log", "get", _get(_OBS, "getTraceLog", "Stream packet trace log", _TRACE)),
        ("/api/v1/trace/{name}/log_detail", "get", _get(_OBS, "getTraceLogDetail", "Get packet trace log metadata", _TRACE)),
        ("/api/v1/telemetry/status", "get", _get(_OBS, "getTelemetryStatus", "Get telemetry status")),
        ("/api/v1/telemetry/status", "put", _put(_OBS, "updateTelemetryStatus", "Update telemetry status")),
        ("/api/v1/telemetry/data", "get", _get(_OBS, "getTelemetryData", "Get telemetry payload")),
        ("/api/v1/opentelemetry", "get", _get(_OBS, "getOpenTelemetry", "Get OpenTelemetry configuration")),
        ("/api/v1/opentelemetry", "put", _put(_OBS, "updateOpenTelemetry", "Update OpenTelemetry configuration")),
    ]
    register_routes(paths, routes)
