//! Status, cluster, configs, nodes, load rebalance, license, error-code,
//! feature, and telemetry routes mounted under `/api/v1`.
//!
//! `/nodes` stays unmounted here while the native inline route remains
//! registered in `lib.rs` until atomic cutover in `API4-02b`.
//! Native `/api/v1/config/*` and `/api/v1/licence/*` routes in `lib.rs` also
//! remain untouched with zero collision against `/configs*` and `/license*`.

use axum::routing::{delete, get, post, put};
use axum::Router;

use crate::v5::{
    alarms, backup, cluster, configs, data, empty_states, error_codes, features, license, monitor,
    monitoring, nodes, prometheus, status, trace, tracing,
};
use crate::ApiState;

/// Unauthenticated status and rebalance-availability routes nested under `/api/v1`.
pub(super) fn public_router() -> Router<ApiState> {
    Router::new()
        .route("/status", get(status::get_status))
        .route(
            "/load_rebalance/availability_check",
            get(empty_states::get_rebalance_availability),
        )
}

/// Authenticated cluster, configs, nodes, rebalance, license, error-code,
/// feature, and telemetry routes nested under `/api/v1`.
pub(super) fn protected_router() -> Router<ApiState> {
    Router::new()
        .route(
            "/cluster",
            get(cluster::get_cluster).put(cluster::put_cluster),
        )
        .route("/cluster/topology", get(cluster::get_topology))
        .route(
            "/cluster/links",
            get(empty_states::list_cluster_links).post(empty_states::create_cluster_link),
        )
        .route(
            "/configs",
            get(configs::get_configs).put(configs::put_configs),
        )
        .route(
            "/configs/global_zone",
            get(configs::get_global_zone).put(configs::put_global_zone),
        )
        .route(
            "/configs/broker",
            get(configs::get_broker).put(configs::put_broker),
        )
        .route("/configs/log", get(configs::get_log).put(configs::put_log))
        .route(
            "/configs/sysmon",
            get(configs::get_sysmon).put(configs::put_sysmon),
        )
        .route(
            "/configs/sys_topics",
            get(configs::get_sys_topics).put(configs::put_sys_topics),
        )
        .route(
            "/configs/alarm",
            get(configs::get_alarm).put(configs::put_alarm),
        )
        .route(
            "/configs/dashboard",
            get(configs::get_dashboard).put(configs::put_dashboard),
        )
        .route("/configs_reset/:rootname", post(configs::post_reset))
        .route("/nodes/:node", get(nodes::get_node))
        .route("/nodes/:node/metrics", get(monitoring::get_metrics_node))
        .route("/nodes/:node/stats", get(monitoring::get_stats_node))
        .route(
            "/load_rebalance/status",
            get(empty_states::get_rebalance_status),
        )
        .route(
            "/load_rebalance/global_status",
            get(empty_states::get_rebalance_global_status),
        )
        .route(
            "/load_rebalance/:node/start",
            post(empty_states::start_rebalance),
        )
        .route(
            "/load_rebalance/:node/stop",
            post(empty_states::stop_rebalance),
        )
        .route(
            "/load_rebalance/:node/evacuation/start",
            post(empty_states::start_evacuation),
        )
        .route(
            "/load_rebalance/:node/evacuation/stop",
            post(empty_states::stop_evacuation),
        )
        .route(
            "/node_eviction/status",
            get(empty_states::get_node_eviction_status),
        )
        .route(
            "/license",
            get(license::get_license).post(license::update_license),
        )
        .route(
            "/license/setting",
            get(license::get_license_setting).put(license::put_license_setting),
        )
        .route(
            "/license/session_hwm_history",
            get(license::get_session_hwm_history),
        )
        .route("/error_codes", get(error_codes::list_error_codes))
        .route("/error_codes/:code", get(error_codes::get_error_code))
        .route("/features", get(features::list_features))
        .route(
            "/telemetry/status",
            get(empty_states::get_telemetry_status).put(empty_states::put_telemetry_status),
        )
        .route("/telemetry/data", get(empty_states::get_telemetry_data))
        .route(
            "/opentelemetry",
            get(empty_states::get_opentelemetry).put(empty_states::put_opentelemetry),
        )
        .route(
            "/alarms",
            get(alarms::list_alarms).delete(alarms::clear_alarms),
        )
        .route("/alarms/force_deactivate", post(alarms::force_deactivate))
        .route(
            "/monitor",
            get(monitor::list_monitor).delete(monitor::clear_monitor),
        )
        .route("/monitor/nodes/:node", get(monitor::get_monitor_node))
        .route("/monitor_current", get(monitoring::monitor_current))
        .route(
            "/monitor_current/nodes/:node",
            get(monitoring::monitor_current_node),
        )
        .route("/stats", get(monitoring::get_stats))
        .route(
            "/prometheus",
            get(prometheus::get_prometheus).put(prometheus::put_prometheus),
        )
        .route("/prometheus/node", get(prometheus::get_prometheus_node))
        .route("/prometheus/stats", get(prometheus::get_prometheus_stats))
        .route("/prometheus/auth", get(prometheus::get_prometheus_auth))
        .route(
            "/prometheus/data_integration",
            get(prometheus::get_prometheus_data_integration),
        )
        .route(
            "/prometheus/message_transformation",
            get(prometheus::get_prometheus_message_transformation),
        )
        .route(
            "/prometheus/namespaced_stats",
            get(prometheus::get_prometheus_namespaced_stats),
        )
        .route(
            "/prometheus/schema_validation",
            get(prometheus::get_prometheus_schema_validation),
        )
        .route(
            "/prometheus/topic_metrics",
            get(prometheus::get_prometheus_topic_metrics),
        )
        .route(
            "/tracing",
            get(tracing::get_tracing).put(tracing::put_tracing),
        )
        .route(
            "/trace",
            get(trace::list_traces)
                .post(trace::create_trace)
                .delete(trace::clear_traces),
        )
        .route("/trace/:name", delete(trace::delete_trace))
        .route("/trace/:name/stop", put(trace::stop_trace))
        .route("/trace/:name/download", get(trace::download_trace))
        .route("/trace/:name/log", get(trace::get_trace_log))
        .route("/trace/:name/log_detail", get(trace::get_trace_log_detail))
        .route("/data/export", post(data::export_data))
        .route(
            "/data/files",
            get(data::list_backup_files).post(data::upload_backup_file),
        )
        .route(
            "/data/files/:filename",
            get(data::download_backup_file).delete(data::delete_backup_file),
        )
        .route("/data/import", post(backup::import_data))
}
