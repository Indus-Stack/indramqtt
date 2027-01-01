use super::*;

#[cfg(feature = "clickhouse")]
fn build_clickhouse_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    super::build_clickhouse_sink(record, connector_doc, &broker_config::SsrfConf::default())
}

fn build_influxdb_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    super::build_influxdb_sink(record, connector_doc, &broker_config::SsrfConf::default())
}

fn build_greptimedb_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    super::build_greptimedb_sink(record, connector_doc, &broker_config::SsrfConf::default())
}

#[test]
fn canonical_action_kind_maps_every_mv02b_alias() {
    assert_eq!(canonical_action_kind("aws_timestream"), "timestream");
    assert_eq!(canonical_action_kind("opents"), "opentsdb");
    assert_eq!(canonical_action_kind("scylla"), "cassandra");
    assert_eq!(canonical_action_kind("scylladb"), "cassandra");
    assert_eq!(canonical_action_kind("cql"), "cassandra");
    assert_eq!(canonical_action_kind("greptime"), "greptimedb");
    assert_eq!(canonical_action_kind("ch"), "clickhouse");
    assert_eq!(canonical_action_kind("timestream"), "timestream");
    assert_eq!(canonical_action_kind("mqtt_bridge"), "mqtt_bridge");
}

#[test]
fn action_owned_kind_covers_the_mv02b_kinds() {
    for kind in [
        "pgsql",
        "webhook",
        "http",
        "clickhouse",
        "tdengine",
        "greptimedb",
        "iotdb",
        "opentsdb",
        "doris",
        "datalayers",
        "influxdb",
        "timestream",
        "cassandra",
        "aws_timestream",
        "opents",
        "scylla",
        "scylladb",
        "cql",
        "greptime",
        "ch",
    ] {
        assert!(action_owned_kind(kind), "{kind} owns a runtime");
    }
    // CN-14 owns the timescaledb action runtime via the PG-family builder.
    assert!(action_owned_kind("timescaledb"));
}

/// Read the shape error of present-but-invalid action parameters.
/// Presence is checked against the merged view (action parameter,
/// else connector document) by the builders below.
fn invalid_action_shape(
    action_type: &str,
    connector: &str,
    parameters: serde_json::Value,
) -> String {
    let rec = mv02b_record("act", action_type, connector, parameters);
    required_action_parameters(&rec).expect_err("an invalid action shape refuses")
}

#[cfg(feature = "clickhouse")]
#[tokio::test]
async fn clickhouse_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "clickhouse",
        "clickhouse:up",
        serde_json::json!({"table": "events"}),
    );
    let error = build_clickhouse_sink(&rec, &serde_json::json!({"database": "db"}))
        .err()
        .expect("a missing url refuses");
    assert!(error.contains("url"), "{error}");
    // A table missing in both the action and the connector refuses.
    let bare = mv02b_record("act", "clickhouse", "clickhouse:up", serde_json::json!({}));
    let error = build_clickhouse_sink(
        &bare,
        &serde_json::json!({"url": "http://127.0.0.1:8123", "database": "db"}),
    )
    .err()
    .expect("a table missing in both refuses");
    assert!(error.contains("table"), "{error}");
    // The connector table covers a bare action (merged view).
    let sink = build_clickhouse_sink(
        &bare,
        &serde_json::json!({"url": "http://127.0.0.1:8123", "database": "db", "table": "events"}),
    )
    .expect("a connector table covers a bare action");
    assert_eq!(sink.kind(), "clickhouse");
    let sink = build_clickhouse_sink(
        &rec,
        &serde_json::json!({"url": "http://127.0.0.1:8123", "database": "db"}),
    )
    .expect("a full clickhouse pair builds");
    assert_eq!(sink.kind(), "clickhouse");
}

#[tokio::test]
async fn influxdb_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "influxdb",
        "influxdb:up",
        serde_json::json!({"measurement": "m"}),
    );
    let error = build_influxdb_sink(&rec, &serde_json::json!({"bucket": "b", "org": "o"}))
        .err()
        .expect("a missing token refuses");
    assert!(error.contains("token"), "{error}");
    let bare = mv02b_record("act", "influxdb", "influxdb:up", serde_json::json!({}));
    let error = build_influxdb_sink(
        &bare,
        &serde_json::json!({"server": "127.0.0.1:8086", "bucket": "b", "org": "o", "token": "t"}),
    )
    .err()
    .expect("a measurement missing in both refuses");
    assert!(error.contains("measurement"), "{error}");
    let error = invalid_action_shape(
        "influxdb",
        "influxdb:up",
        serde_json::json!({"measurement": "m", "precision": "fortnight"}),
    );
    assert!(error.contains("precision"), "{error}");
    for precision in ["s", "ms", "us", "ns"] {
        let rec = mv02b_record(
            "act",
            "influxdb",
            "influxdb:up",
            serde_json::json!({"measurement": "m", "precision": precision}),
        );
        let sink = build_influxdb_sink(
            &rec,
            &serde_json::json!({"server": "127.0.0.1:8086", "bucket": "b", "org": "o", "token": "t"}),
        )
        .expect("every precision builds");
        assert_eq!(sink.kind(), "influxdb");
    }
}

#[tokio::test]
async fn greptimedb_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "greptimedb",
        "greptimedb:up",
        serde_json::json!({"table": "events"}),
    );
    let error = build_greptimedb_sink(&rec, &serde_json::json!({"server": "127.0.0.1:4001"}))
        .err()
        .expect("a missing database refuses");
    assert!(error.contains("database"), "{error}");
    let bare = mv02b_record("act", "greptimedb", "greptimedb:up", serde_json::json!({}));
    let error = build_greptimedb_sink(
        &bare,
        &serde_json::json!({"server": "127.0.0.1:4001", "database": "db"}),
    )
    .err()
    .expect("a table missing in both refuses");
    assert!(error.contains("table"), "{error}");
    let error = invalid_action_shape(
        "greptimedb",
        "greptimedb:up",
        serde_json::json!({"table": "t", "precision": "fortnight"}),
    );
    assert!(error.contains("precision"), "{error}");
    let error = build_greptimedb_sink(
        &rec,
        &serde_json::json!({"server": "127.0.0.1:4001", "database": "db", "username": "u"}),
    )
    .err()
    .expect("a half credential pair refuses");
    assert!(error.contains("username"), "{error}");
    for (precision, format) in [
        ("s", "sql"),
        ("ms", "influx"),
        ("us", "sql"),
        ("ns", "influx"),
    ] {
        let rec = mv02b_record(
            "act",
            "greptime",
            "greptimedb:up",
            serde_json::json!({"table": "events", "precision": precision, "format": format}),
        );
        let sink = build_greptimedb_sink(
            &rec,
            &serde_json::json!({"server": "127.0.0.1:4001", "dbname": "public"}),
        )
        .expect("every precision and format builds");
        assert_eq!(sink.kind(), "greptimedb");
    }

    // Default server: no server field → 127.0.0.1:4001.
    let rec = mv02b_record(
        "act",
        "greptimedb",
        "greptimedb:up",
        serde_json::json!({"table": "events"}),
    );
    let sink = build_greptimedb_sink(&rec, &serde_json::json!({"database": "db"}))
        .expect("default server builds");
    assert_eq!(sink.kind(), "greptimedb");
}

#[test]
fn greptimedb_endpoint_applies_the_reference_default() {
    // Omitted/empty server uses GreptimeDB HTTP port 4000.
    assert_eq!(
        greptimedb_endpoint(None, None).expect("absent server resolves"),
        "http://127.0.0.1:4000",
        "absent server uses 127.0.0.1:4000"
    );
    assert_eq!(
        greptimedb_endpoint(Some(""), None).expect("blank server resolves"),
        "http://127.0.0.1:4000",
        "blank server uses 127.0.0.1:4000"
    );
    assert_eq!(
        greptimedb_endpoint(None, Some(true)).expect("absent server with ssl resolves"),
        "https://127.0.0.1:4000",
        "absent server with ssl.enable=true uses https://127.0.0.1:4000"
    );
    // A bare host gains GreptimeDB HTTP port 4000 (never 8086 or 4001).
    assert_eq!(
        greptimedb_endpoint(Some("greptime.local"), None).expect("bare host resolves"),
        "http://greptime.local:4000",
        "bare host gains port 4000"
    );
    assert_eq!(
        greptimedb_endpoint(Some("greptime.local"), Some(true))
            .expect("bare host with ssl resolves"),
        "https://greptime.local:4000",
        "bare host with ssl.enable=true uses https and port 4000"
    );
    // A host with an explicit port keeps it.
    assert_eq!(
        greptimedb_endpoint(Some("example.com:4001"), None).expect("host:port resolves"),
        "http://example.com:4001",
        "host with port keeps its port"
    );
    // A full URL stays unchanged.
    assert_eq!(
        greptimedb_endpoint(Some("https://example.com:7443/db"), None).expect("full URL resolves"),
        "https://example.com:7443/db",
        "full URL stays unchanged"
    );
    // Conflicting scheme + ssl.enable fails closed.
    let err = greptimedb_endpoint(Some("http://greptime.local:4000"), Some(true))
        .expect_err("http:// + ssl.enable=true must fail");
    assert!(err.contains("conflicting"), "{err}");
    let err = greptimedb_endpoint(Some("https://greptime.local:4000"), Some(false))
        .expect_err("https:// + ssl.enable=false must fail");
    assert!(err.contains("conflicting"), "{err}");
}

#[test]
fn datalayers_endpoint_applies_the_reference_default() {
    // No server field: the reference default applies.
    assert_eq!(
        datalayers_endpoint(None),
        "http://127.0.0.1:8361",
        "absent server uses 127.0.0.1:8361"
    );
    assert_eq!(
        datalayers_endpoint(Some("")),
        "http://127.0.0.1:8361",
        "blank server uses 127.0.0.1:8361"
    );
    // A host with a port keeps it.
    assert_eq!(
        datalayers_endpoint(Some("example.com:8361")),
        "http://example.com:8361",
        "host with port keeps its port"
    );
}

#[tokio::test]
async fn opentsdb_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "opentsdb",
        "opentsdb:up",
        serde_json::json!({"metric": "m", "value": "${payload.temp}"}),
    );
    let error = build_opentsdb_sink(
        &rec,
        &serde_json::json!({}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing server refuses");
    assert!(error.contains("server"), "{error}");
    let bare = mv02b_record("act", "opentsdb", "opentsdb:up", serde_json::json!({}));
    let error = build_opentsdb_sink(
        &bare,
        &serde_json::json!({"server": "http://127.0.0.1:4242"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a metric missing in both refuses");
    assert!(error.contains("metric"), "{error}");
    // The connector metric and value cover a bare action.
    let sink = build_opentsdb_sink(
        &bare,
        &serde_json::json!({"server": "http://127.0.0.1:4242", "metric": "m", "value": "temperature"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("connector fields cover a bare action");
    assert_eq!(sink.kind(), "opentsdb");
    for endpoint in ["http://127.0.0.1:4242", "telnet://127.0.0.1:4242"] {
        let sink = build_opentsdb_sink(
            &rec,
            &serde_json::json!({"server": endpoint}),
            &broker_config::SsrfConf::default(),
        )
        .expect("both wire schemes build");
        assert_eq!(sink.kind(), "opentsdb");
    }
}

#[tokio::test]
async fn tdengine_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "tdengine",
        "tdengine:up",
        serde_json::json!({
            "stable": "meters",
            "subtable": "d_${client_id}",
            "metrics": {"temp": "${payload.temperature}"},
            "tags": {"location": "room1"},
        }),
    );
    let error = build_tdengine_sink(
        &rec,
        &serde_json::json!({"database": "power"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing server refuses");
    assert!(error.contains("server"), "{error}");
    let bare = mv02b_record("act", "tdengine", "tdengine:up", serde_json::json!({}));
    let error = build_tdengine_sink(
        &bare,
        &serde_json::json!({"server": "127.0.0.1:6041", "database": "power"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a stable missing in both refuses");
    assert!(error.contains("stable"), "{error}");
    let error = invalid_action_shape(
        "tdengine",
        "tdengine:up",
        serde_json::json!({"stable": "s", "subtable": "d", "metrics": {"m": "1"}, "tags": {}}),
    );
    assert!(error.contains("tags"), "{error}");
    let sink = build_tdengine_sink(
        &rec,
        &serde_json::json!({"server": "127.0.0.1:6041", "database": "power"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full tdengine pair builds");
    assert_eq!(sink.kind(), "tdengine");
}

#[tokio::test]
async fn mv02b_connector_level_settings_apply_and_refuse() {
    // IoTDB: a bare host gains `/rest/v2`; a carried path stays.
    assert_eq!(
        iotdb_endpoint("127.0.0.1:6667"),
        "http://127.0.0.1:6667/rest/v2"
    );
    assert_eq!(iotdb_endpoint("http://h:1/rest/v2"), "http://h:1/rest/v2");
    assert_eq!(iotdb_endpoint("http://h:1/rest/v2/"), "http://h:1/rest/v2");
    // TDengine: a half Basic pair refuses; a token builds.
    let rec = mv02b_record("act", "tdengine", "tdengine:up", serde_json::json!({}));
    let base = serde_json::json!({"server": "127.0.0.1:6041", "database": "power",
        "stable": "s", "subtable": "d",
        "metrics": {"m": "1"}, "tags": {"t": "2"}});
    let mut half = base.clone();
    half["username"] = serde_json::json!("u");
    let error = build_tdengine_sink(&rec, &half, &broker_config::SsrfConf::default())
        .err()
        .expect("a half credential pair refuses");
    assert!(error.contains("together"), "{error}");
    let mut both = base.clone();
    both["username"] = serde_json::json!("u");
    both["password"] = serde_json::json!("p");
    both["token"] = serde_json::json!("tok");
    let error = build_tdengine_sink(&rec, &both, &broker_config::SsrfConf::default())
        .err()
        .expect("a token mixed with Basic refuses");
    assert!(error.contains("token"), "{error}");
    let mut token = base.clone();
    token["token"] = serde_json::json!("tok");
    let sink = build_tdengine_sink(&rec, &token, &broker_config::SsrfConf::default())
        .expect("a token builds");
    assert_eq!(sink.kind(), "tdengine");
    // GreptimeDB: the build reads the connector precision and format; an
    // unknown connector value refuses the build.
    let grec = mv02b_record("act", "greptimedb", "greptimedb:up", serde_json::json!({}));
    let error = build_greptimedb_sink(
        &grec,
        &serde_json::json!({"server": "127.0.0.1:4001", "database": "db",
            "table": "t", "precision": "fortnight"}),
    )
    .err()
    .expect("an unknown connector precision refuses");
    assert!(error.contains("connector setting `precision`"), "{error}");
    assert!(!error.contains("parameters.precision"), "{error}");
    let sink = build_greptimedb_sink(
        &grec,
        &serde_json::json!({"server": "127.0.0.1:4001", "database": "db",
            "table": "t", "precision": "s", "format": "influx"}),
    )
    .expect("a connector precision and format builds");
    assert_eq!(sink.kind(), "greptimedb");
    // Timestream: the build reads the connector precision and format; an
    // unknown connector value refuses the build.
    let trec = mv02b_record("act", "timestream", "timestream:up", serde_json::json!({}));
    let error = build_timestream_sink(
        &trec,
        &serde_json::json!({"database": "db", "table": "m", "region": "r",
            "access_key_id": "k", "secret_access_key": "s",
            "measures": {"f": "DOUBLE"}, "precision": "fortnight"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("an unknown connector precision refuses");
    assert!(error.contains("connector setting `precision`"), "{error}");
    assert!(!error.contains("parameters.precision"), "{error}");
    let sink = build_timestream_sink(
        &trec,
        &serde_json::json!({"database": "db", "table": "m", "region": "r",
            "access_key_id": "k", "secret_access_key": "s",
            "measures": {"f": "DOUBLE"}, "precision": "us"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a connector precision builds");
    assert_eq!(sink.kind(), "timestream");
}

#[tokio::test]
async fn iotdb_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "iotdb",
        "iotdb:up",
        serde_json::json!({"device": "root.factory.d1", "measurements": ["temperature"], "types": ["float"]}),
    );
    let error = build_iotdb_sink(
        &rec,
        &serde_json::json!({"endpoint": "http://127.0.0.1:6667", "username": "root"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing password refuses");
    assert!(error.contains("password"), "{error}");
    let bare = mv02b_record("act", "iotdb", "iotdb:up", serde_json::json!({}));
    let error = build_iotdb_sink(
        &bare,
        &serde_json::json!({"endpoint": "http://127.0.0.1:6667", "username": "root", "password": "root"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a device missing in both refuses");
    assert!(error.contains("device"), "{error}");
    let error = invalid_action_shape(
        "iotdb",
        "iotdb:up",
        serde_json::json!({"device": "root.d", "measurements": ["a", "b"], "types": ["float"]}),
    );
    assert!(error.contains("same count"), "{error}");
    let error = invalid_action_shape(
        "iotdb",
        "iotdb:up",
        serde_json::json!({"device": "root.d", "measurements": ["a"], "types": ["furlong"]}),
    );
    assert!(error.contains("types"), "{error}");
    let sink = build_iotdb_sink(
        &rec,
        &serde_json::json!({"endpoint": "http://127.0.0.1:6667", "username": "root", "password": "root"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full iotdb pair builds");
    assert_eq!(sink.kind(), "iotdb");
}

#[tokio::test]
async fn doris_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "doris",
        "doris:up",
        serde_json::json!({"table": "events"}),
    );
    let error = build_doris_sink(
        &rec,
        &serde_json::json!({"database": "db"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing server refuses");
    assert!(error.contains("server"), "{error}");
    let bare = mv02b_record("act", "doris", "doris:up", serde_json::json!({}));
    let error = build_doris_sink(
        &bare,
        &serde_json::json!({"server": "127.0.0.1", "database": "db"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a table missing in both refuses");
    assert!(error.contains("table"), "{error}");
    let error = invalid_action_shape(
        "doris",
        "doris:up",
        serde_json::json!({"table": "t", "format": "csv"}),
    );
    assert!(error.contains("format"), "{error}");
    let sink = build_doris_sink(
        &rec,
        &serde_json::json!({"server": "127.0.0.1", "database": "db"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full doris pair builds");
    assert_eq!(sink.kind(), "doris");
}

#[tokio::test]
async fn datalayers_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "datalayers",
        "datalayers:up",
        serde_json::json!({"table": "events"}),
    );
    let error = build_datalayers_sink(
        &rec,
        &serde_json::json!({"server": "127.0.0.1:8360"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing database refuses");
    assert!(error.contains("database"), "{error}");
    let bare = mv02b_record("act", "datalayers", "datalayers:up", serde_json::json!({}));
    let error = build_datalayers_sink(
        &bare,
        &serde_json::json!({"server": "127.0.0.1:8360", "database": "db"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a table missing in both refuses");
    assert!(error.contains("table"), "{error}");
    let error = build_datalayers_sink(
        &rec,
        &serde_json::json!({"server": "127.0.0.1:8360", "database": "db", "auth_token": "t", "username": "u"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("conflicting auth modes refuse");
    assert!(error.contains("auth"), "{error}");
    let sink = build_datalayers_sink(
        &rec,
        &serde_json::json!({"server": "127.0.0.1:8360", "database": "db"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full datalayers pair builds");
    assert_eq!(sink.kind(), "datalayers");
}

#[tokio::test]
async fn datalayers_sink_defaults_server() {
    let rec = mv02b_record(
        "act",
        "datalayers",
        "datalayers:up",
        serde_json::json!({"table": "events"}),
    );
    // No server field: the default 127.0.0.1:8361 is used.
    let sink = build_datalayers_sink(
        &rec,
        &serde_json::json!({"database": "db"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("default server builds");
    assert_eq!(sink.kind(), "datalayers");
}

#[tokio::test]
async fn timestream_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "timestream",
        "timestream:up",
        serde_json::json!({"table": "metrics", "measures": {"temperature": "DOUBLE"}}),
    );
    let error = build_timestream_sink(
        &rec,
        &serde_json::json!({"database": "db", "region": "us-east-1", "access_key_id": "k"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing secret refuses");
    assert!(error.contains("secret_access_key"), "{error}");
    let bare = mv02b_record("act", "timestream", "timestream:up", serde_json::json!({}));
    let full_connector = serde_json::json!({"database": "db", "region": "us-east-1", "access_key_id": "k", "secret_access_key": "s"});
    let error = build_timestream_sink(&bare, &full_connector, &broker_config::SsrfConf::default())
        .err()
        .expect("a table missing in both refuses");
    assert!(error.contains("table"), "{error}");
    let error = build_timestream_sink(
        &mv02b_record(
            "act",
            "timestream",
            "timestream:up",
            serde_json::json!({"table": "t"}),
        ),
        &full_connector,
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("measures missing in both refuse");
    assert!(error.contains("measures"), "{error}");
    let error = invalid_action_shape(
        "timestream",
        "timestream:up",
        serde_json::json!({"table": "t", "measures": {"m": "DOUBLE"}, "precision": "fortnight"}),
    );
    assert!(error.contains("precision"), "{error}");
    let sink = build_timestream_sink(
        &rec,
        &serde_json::json!({"database": "db", "region": "us-east-1", "access_key_id": "k", "secret_access_key": "s"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full timestream pair builds");
    assert_eq!(sink.kind(), "timestream");
}

#[cfg(feature = "cassandra")]
#[tokio::test]
async fn cassandra_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "cassandra",
        "cassandra:up",
        serde_json::json!({"table": "events"}),
    );
    let error = build_cassandra_sink(&rec, &serde_json::json!({"keyspace": "ks"}))
        .err()
        .expect("missing servers refuse");
    assert!(error.contains("servers"), "{error}");
    let bare = mv02b_record("act", "scylla", "cassandra:up", serde_json::json!({}));
    let error = build_cassandra_sink(
        &bare,
        &serde_json::json!({"servers": "127.0.0.1:9042", "keyspace": "telemetry"}),
    )
    .err()
    .expect("a table missing in both refuses");
    assert!(error.contains("table"), "{error}");
    let invalid = mv02b_record(
        "act",
        "cql",
        "cassandra:up",
        serde_json::json!({"table": "has space"}),
    );
    let error = build_cassandra_sink(
        &invalid,
        &serde_json::json!({"servers": "127.0.0.1:9042", "keyspace": "telemetry"}),
    )
    .err()
    .expect("a non-identifier table refuses");
    assert!(error.contains("table"), "{error}");
    let sink = build_cassandra_sink(
        &rec,
        &serde_json::json!({"servers": "127.0.0.1:9042", "keyspace": "telemetry"}),
    )
    .expect("a full cassandra pair builds");
    assert_eq!(sink.kind(), "cassandra");
}

#[tokio::test]
async fn mv02b_stage_builds_the_sink_live_through_the_connector_store() {
    let connectors = ConnectorStore::new();
    connectors.upsert(serde_json::json!({
        "id": "influxdb:up",
        "name": "up",
        "type": "influxdb",
        "server": "127.0.0.1:8086",
        "bucket": "b",
        "org": "o",
        "token": "t",
    }));
    let stage = stage_action_sink(
        &connectors,
        &mv02b_record(
            "act",
            "influxdb",
            "influxdb:up",
            serde_json::json!({"measurement": "m"}),
        ),
    )
    .expect("a resolvable influxdb connector stages");
    assert_eq!(stage.wiring, ActionWiring::Live);
    let sink = stage.sink.expect("live wiring carries the sink");
    assert_eq!(sink.kind(), "influxdb");
}

#[tokio::test]
async fn influxdb_connector_omits_measurement_and_action_supplies_or_inherits_it() {
    let (server, _state) = crate::tests::support::TestServer::start().await;
    let token = server.login_as_admin().await;
    let (st, body) = server
        .put_auth(
            "/api/v1/rule_engine",
            serde_json::json!({"ssrf": {"enable": false}}),
            &token,
        )
        .await;
    assert_eq!(st, 200, "disable ssrf: {body}");

    let (st, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "influxdb",
                "name": "i147-ifx-no-meas",
                "server": "127.0.0.1:8086",
                "bucket": "b",
                "org": "o",
                "token": "t",
            }),
            &token,
        )
        .await;
    assert_eq!(
        st, 201,
        "influxdb connector without measurement must succeed: {body}"
    );

    let (st, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "influxdb",
                "name": "i147-ifx-act-ok",
                "connector": "i147-ifx-no-meas",
                "measurement": "telemetry",
            }),
            &token,
        )
        .await;
    assert_eq!(
        st, 201,
        "influxdb action with measurement must succeed: {body}"
    );

    let (st, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "influxdb",
                "name": "i147-ifx-act-missing",
                "connector": "i147-ifx-no-meas",
            }),
            &token,
        )
        .await;
    assert_eq!(
        st, 400,
        "influxdb action without measurement on connector without default must 400: {body}"
    );
    assert!(
        body.to_string().contains("measurement"),
        "error must name measurement: {body}"
    );

    // Connector supplying a default measurement satisfies an action that omits it.
    let (st, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "influxdb",
                "name": "i147-ifx-with-meas",
                "server": "127.0.0.1:8086",
                "bucket": "b",
                "org": "o",
                "token": "t",
                "measurement": "default_m",
            }),
            &token,
        )
        .await;
    assert_eq!(
        st, 201,
        "influxdb connector with default measurement: {body}"
    );
    let (st, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "influxdb",
                "name": "i147-ifx-act-inherit",
                "connector": "i147-ifx-with-meas",
            }),
            &token,
        )
        .await;
    assert_eq!(
        st, 201,
        "influxdb action inheriting connector measurement must succeed: {body}"
    );
}

#[test]
fn cx03_doris_scheme_port_and_ssl_resolution() {
    use crate::v5::doris_greptime_endpoint::resolve_doris_endpoint;

    // Explicit https:// with port preserves TLS and port 8030.
    let ep = resolve_doris_endpoint("https://doris.corp:8030", &serde_json::json!({}), "doris")
        .expect("https://doris.corp:8030 resolves");
    assert!(ep.use_tls);
    assert_eq!(ep.fe_host, "doris.corp");
    assert_eq!(ep.http_port, 8030);

    // Bare host with ssl.enable=true enables TLS and defaults port to 443.
    let ep = resolve_doris_endpoint(
        "doris.corp",
        &serde_json::json!({"ssl": {"enable": true}}),
        "doris",
    )
    .expect("bare host with ssl.enable=true resolves");
    assert!(ep.use_tls);
    assert_eq!(ep.fe_host, "doris.corp");
    assert_eq!(ep.http_port, 443);

    // Bare host without TLS defaults port to 8030.
    let ep = resolve_doris_endpoint("doris.corp", &serde_json::json!({}), "doris")
        .expect("bare host without ssl resolves");
    assert!(!ep.use_tls);
    assert_eq!(ep.fe_host, "doris.corp");
    assert_eq!(ep.http_port, 8030);

    // Conflicting scheme and ssl.enable fail closed.
    let err = resolve_doris_endpoint(
        "http://doris.corp:8030",
        &serde_json::json!({"ssl": {"enable": true}}),
        "doris",
    )
    .expect_err("http:// + ssl.enable=true must fail");
    assert!(err.contains("conflicting"), "{err}");

    let err = resolve_doris_endpoint(
        "https://doris.corp:8030",
        &serde_json::json!({"ssl": {"enable": false}}),
        "doris",
    )
    .expect_err("https:// + ssl.enable=false must fail");
    assert!(err.contains("conflicting"), "{err}");

    // Unsupported scheme fails closed.
    let err = resolve_doris_endpoint("ftp://doris.corp:8030", &serde_json::json!({}), "doris")
        .expect_err("ftp:// must fail");
    assert!(err.contains("unsupported"), "{err}");

    // Custom ssl cert files fail closed before CXP-04 wires http_tls.
    for field in ["cacertfile", "certfile", "keyfile"] {
        let err = resolve_doris_endpoint(
            "https://doris.corp:8030",
            &serde_json::json!({"ssl": {"enable": true, field: "/etc/ssl/test.pem"}}),
            "doris",
        )
        .expect_err("custom ssl cert file must fail closed");
        assert!(err.contains(field), "{err}");
    }
}

#[tokio::test]
async fn cx03_operator_http_api_doris_and_greptimedb_tls_and_ports() {
    let (server, _state) = crate::tests::support::TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .put_auth(
            "/api/v1/rule_engine",
            serde_json::json!({"ssrf": {"enable": false}}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "disable ssrf for synthetic fqdn: {body}");

    // Doris: conflicting http:// + ssl.enable: true -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "doris",
                "name": "cx03-doris-conflict",
                "server": "http://doris.corp:8030",
                "database": "telemetry",
                "table": "events",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "conflicting Doris scheme/ssl must 400: {body}");

    // Doris: custom ssl.cacertfile -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "doris",
                "name": "cx03-doris-cacert",
                "server": "https://doris.corp:8030",
                "database": "telemetry",
                "table": "events",
                "ssl": {"enable": true, "cacertfile": "/etc/ssl/ca.pem"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "custom Doris ssl.cacertfile must 400: {body}");

    // Doris: valid https://doris.corp:8030 and bare host + ssl.enable: true -> HTTP 201.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "doris",
                "name": "cx03-doris-https",
                "server": "https://doris.corp:8030",
                "database": "telemetry",
                "table": "events"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "valid HTTPS Doris connector must 201: {body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "doris",
                "name": "cx03-doris-tls-443",
                "server": "doris.corp",
                "database": "telemetry",
                "table": "events",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "bare host + ssl.enable=true Doris must 201: {body}"
    );

    // GreptimeDB: conflicting http:// + ssl.enable: true -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "greptimedb",
                "name": "cx03-gt-conflict",
                "server": "http://greptime.local:4000",
                "database": "public",
                "table": "events",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "conflicting GreptimeDB scheme/ssl must 400: {body}"
    );

    // GreptimeDB: omitted server, bare host, and bare host + ssl.enable=true -> HTTP 201
    // with resolved endpoint URL in response and stored connector state.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "greptimedb",
                "name": "cx03-gt-default",
                "database": "public",
                "table": "events"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "omitted server GreptimeDB must 201: {body}");
    assert_eq!(
        body["server"], "http://127.0.0.1:4000",
        "omitted server must resolve to http://127.0.0.1:4000: {body}"
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "greptimedb",
                "name": "cx03-gt-bare",
                "server": "greptime.local",
                "database": "public",
                "table": "events"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "bare host GreptimeDB must 201: {body}");
    assert_eq!(
        body["server"], "http://greptime.local:4000",
        "bare host must resolve to http://greptime.local:4000: {body}"
    );

    let (status, stored) = server
        .get_auth("/api/v1/connectors/cx03-gt-bare", &token)
        .await;
    assert_eq!(status, 200, "GET stored GreptimeDB connector: {stored}");
    assert_eq!(
        stored["server"], "http://greptime.local:4000",
        "stored connector must persist resolved endpoint: {stored}"
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "greptimedb",
                "name": "cx03-gt-tls",
                "server": "greptime.local",
                "database": "public",
                "table": "events",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "bare host + ssl.enable=true GreptimeDB must 201: {body}"
    );
    assert_eq!(
        body["server"], "https://greptime.local:4000",
        "bare host + ssl.enable=true must resolve to https://greptime.local:4000: {body}"
    );
}

#[tokio::test]
async fn tdengine_driver_action_sink_blocks_loopback_under_ssrf() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let accept_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    });

    let rec = mv02b_record(
        "td_driver_ssrf",
        "tdengine",
        "tdengine:up",
        serde_json::json!({
            "stable": "meters",
            "subtable": "d1",
            "metrics": { "temp": "1.0" },
            "tags": { "loc": "r1" }
        }),
    );
    let connector_doc = serde_json::json!({
        "server": format!("http://127.0.0.1:{port}"),
        "database": "power",
        "username": "root",
        "password": "pw"
    });
    let ssrf = broker_config::SsrfConf::default();
    let sink = build_action_sink_with_dir(
        &rec,
        &connector_doc,
        &ActionResourceOpts::default(),
        std::path::Path::new("./data"),
        &ssrf,
    )
    .expect("build tdengine driver action sink")
    .expect("tdengine sink should be constructed");

    let topic = broker_protocol::Topic::new("sensors/t1").expect("topic");
    let err = sink
        .send(
            &topic,
            &bytes::Bytes::from_static(br#"{"temp":1}"#),
            broker_protocol::QoS::AtLeastOnce,
        )
        .await
        .expect_err("tdengine driver action must refuse loopback under SSRF");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("address policy") || msg.contains("ssrf") || msg.contains("denied"),
        "unexpected tdengine driver error: {err}"
    );
    accept_task.abort();
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
}
