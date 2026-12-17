//! Equivalent connector tests for TC-018 behaviours proven by broker-connectors.
//!
//! SQL template rendering (render_template / render_template_with).
//! Connector tier tags and compiled kinds.
//! TLS e2e and lib tests live in broker-node.
//! Channel op coalescing has no Rust equivalent.

use broker_connectors::{compiled_kinds, connector_tier, render_template, render_template_with};
use std::collections::HashSet;

/// t_render_sql_hyphen: a hyphenated variable name parses as a placeholder
/// and renders its bound value via render_template vars list.
#[test]
fn tc_018_render_template_hyphenated_names() {
    let vars = [
        ("a-b", "1".to_string()),
        ("client_attrs.user-token", "tok".to_string()),
    ];
    let out = render_template("a:${a-b},tok:${client_attrs.user-token}", &vars).expect("render ok");
    assert_eq!(out, "a:1,tok:tok");
}

/// t_render_sql_hyphen: hyphenated name via lookup closure (render_template_with).
#[test]
fn tc_018_render_template_with_hyphenated_lookup() {
    let out = render_template_with(
        "a:${a-b},tok:${client_attrs.user-token}",
        |name| match name {
            "a-b" => Some("1".to_string()),
            "client_attrs.user-token" => Some("tok".to_string()),
            _ => None,
        },
    )
    .expect("render ok");
    assert_eq!(out, "a:1,tok:tok");
}

/// t_render_sql_strip_double_quote: ${$} escapes to a literal dollar sign.
#[test]
fn tc_018_render_template_dollar_escape() {
    let out = render_template_with("cost:${$}5", |_| None).expect("render ok");
    assert_eq!(out, "cost:$5");
}

/// t_render_sql_strip_double_quote: ${$}{name} renders literal ${name}.
#[test]
fn tc_018_render_template_escaped_dollar_name() {
    let out = render_template_with("a:${$}{b}", |_| None).expect("render ok");
    assert_eq!(out, "a:${b}");
}

/// t_check_config: connector_tier tags enterprise kinds as enterprise.
#[test]
fn tc_018_connector_tier_enterprise() {
    for kind in [
        "kinesis",
        "gcp_pubsub",
        "azure_eventhubs",
        "pulsar",
        "sparkplug_b",
        "mssql",
        "cassandra",
        "couchbase",
        "tdengine",
        "iotdb",
        "timestream",
        "dynamodb",
        "snowflake",
        "databricks",
        "doris",
        "bigquery",
        "redshift",
        "mongodb",
    ] {
        assert_eq!(
            connector_tier(kind),
            "enterprise",
            "{kind} must be enterprise"
        );
    }
}

/// t_check_config: connector_tier tags community kinds as community.
#[test]
fn tc_018_connector_tier_community() {
    for kind in [
        "kafka",
        "postgres",
        "redis",
        "webhook",
        "logger",
        "nope",
        "mqtt_bridge",
        "http",
        "disk_log",
        "console",
        "test",
    ] {
        assert_eq!(
            connector_tier(kind),
            "community",
            "{kind} must be community"
        );
    }
}

/// t_check_config / t_list_filter: compiled_kinds returns light kinds with no duplicates.
#[test]
fn tc_018_compiled_kinds_light_and_unique() {
    let kinds = compiled_kinds();
    let mut seen = HashSet::new();
    for kind in &kinds {
        assert!(seen.insert(*kind), "duplicate kind {kind}");
    }
    for kind in [
        "postgres",
        "mysql",
        "redis",
        "mqtt_bridge",
        "http",
        "disk_log",
        "influxdb",
        "opentsdb",
        "timescaledb",
        "webhook",
        "console",
        "test",
    ] {
        assert!(kinds.contains(&kind), "compiled_kinds must include {kind}");
    }
}
