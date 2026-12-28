//! Tests for broker startup failure on invalid configuration path parents.

mod common;

use std::process::Command;

use common::{kernel_binary, BrokerBuilder};

#[test]
fn test_broker_startup_with_conflicting_path_parents_exits_one() {
    let temp_dir = tempfile::TempDir::new().expect("create temp dir");
    std::fs::write(
        temp_dir.path().join("indra.toml"),
        "listeners = \"invalid\"\n",
    )
    .expect("write indra.toml");

    let output = Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(temp_dir.path())
        .env("INDRA_LISTENERS__TCP__BIND", "127.0.0.1:1883")
        .output()
        .expect("execute broker binary");

    assert_eq!(
        output.status.code(),
        Some(1),
        "broker binary must exit with code 1"
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("path parent 'listeners' in 'listeners.tcp.bind' is not a table"),
        "stderr must contain path parent error, got: {stderr}"
    );
    assert!(
        !stderr.contains("panic"),
        "stderr must not contain panic text, got: {stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "stderr must not contain panicked text, got: {stderr}"
    );
}

// Uses tempfile::TempDir and common::BrokerBuilder.

#[test]
fn df18_broker_refuses_unapplied_config_knobs_and_invalid_observability_on_boot() {
    let cases = [
        ("auth_disabled", "[auth]\nenabled = false\n", "auth.enabled"),
        (
            "prom_push",
            "[prometheus.push_gateway]\nenable = true\n",
            "prometheus.push_gateway.enable",
        ),
        (
            "cluster_bind",
            "[cluster]\nbind = \"127.0.0.1:19999\"\n",
            "cluster.bind",
        ),
        (
            "cluster_gossip",
            "[cluster]\ngossip_bind = \"127.0.0.1:7999\"\n",
            "cluster.gossip_bind",
        ),
        (
            "cluster_quic",
            "[cluster]\nquic_bind = \"127.0.0.1:9999\"\n",
            "cluster.quic_bind",
        ),
        (
            "obs_sample",
            "[observability]\nmonitor_sample_secs = 3601\n",
            "observability.monitor_sample_secs",
        ),
    ];

    for (tag, toml_body, expected_field) in cases {
        let dir = tempfile::TempDir::new().expect("create temp dir");
        std::fs::write(dir.path().join("indra.toml"), toml_body).expect("write indra.toml");

        let output = Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(dir.path())
            .output()
            .expect("execute broker binary");

        assert!(
            !output.status.success(),
            "case {tag} must exit non-zero, got {:?}",
            output.status
        );
        let combined = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            combined.contains(expected_field),
            "case {tag} output must name `{expected_field}`, got: {combined}"
        );
        assert!(
            !combined.contains("panicked"),
            "case {tag} must fail cleanly without panic, got: {combined}"
        );
    }
}

#[test]
fn df18_args_defaults_match_broker_config_and_boot_logs_actual_bound_addresses() {
    use std::io::{Read, Write};
    use std::time::Duration;

    // 1. CLI --help defaults align with BrokerConfig defaults (0.0.0.0:1883 / 0.0.0.0:18083).
    let cfg_defaults = broker_config::schema::BrokerConfig::default();
    assert_eq!(cfg_defaults.listeners.tcp.bind, "0.0.0.0:1883");
    assert_eq!(cfg_defaults.listeners.api.bind, "0.0.0.0:18083");

    let help = Command::new(kernel_binary())
        .arg("--help")
        .output()
        .expect("run --help");
    assert!(help.status.success(), "--help must succeed");
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(
        help_text.contains("0.0.0.0:1883"),
        "--help must advertise default --bind 0.0.0.0:1883, got:\n{help_text}"
    );
    assert!(
        help_text.contains("0.0.0.0:18083"),
        "--help must advertise default --api-bind 0.0.0.0:18083, got:\n{help_text}"
    );

    // 2. Boot with port 0 via BrokerBuilder, check startup logs and explain parity.
    let api_key = "df18-bind-parity-key";
    let mut broker = BrokerBuilder::new()
        .config_toml(
            "[node]\ndata_dir = \"{DATA_DIR}\"\n\
             [listeners.tcp]\nbind = \"127.0.0.1:0\"\n\
             [listeners.api]\nbind = \"127.0.0.1:0\"\n\
             [listeners.ws]\nenabled = false\n\
             [listeners.tls]\nenabled = false\n\
             [listeners.wss]\nenabled = false\n",
        )
        .api_key(api_key)
        .start();
    let mqtt_bind = broker.mqtt_addr().to_string();
    let api_bind = broker.api_addr().to_string();

    // Verify MQTT TCP socket is actually listening on `mqtt_bind`.
    assert!(
        std::net::TcpStream::connect(&mqtt_bind).is_ok(),
        "MQTT listener must accept TCP on {mqtt_bind}"
    );

    // Verify `explain` matches actual bound sockets for both tcp and api binds.
    for (key, expected_bind) in [
        ("listeners.tcp.bind", mqtt_bind.as_str()),
        ("listeners.api.bind", api_bind.as_str()),
    ] {
        let mut stream = std::net::TcpStream::connect(&api_bind).expect("connect api");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("timeout");
        let req = format!(
            "GET /api/v1/config/explain?key={key} HTTP/1.1\r\n\
             Host: {api_bind}\r\n\
             Authorization: Bearer {api_key}\r\n\
             Connection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).expect("write request");
        let mut resp = String::new();
        stream.read_to_string(&mut resp).expect("read response");
        assert!(
            resp.contains("200 OK"),
            "explain {key} must return 200 OK, got:\n{resp}"
        );
        let (_, json_body) = resp.split_once("\r\n\r\n").expect("HTTP body separator");
        let parsed: serde_json::Value = serde_json::from_str(json_body).expect("explain JSON");
        let explained = parsed["value"]
            .as_str()
            .map(|s| s.trim_matches('"'))
            .unwrap_or_default();
        assert_eq!(
            explained, expected_bind,
            "explain `{key}` must match actual bound socket: {parsed}"
        );
    }

    let logs = broker.combined_output();
    broker.stop();
    assert!(
        logs.contains(&format!("Management API listening on {api_bind}")),
        "startup log must report actual API bind {api_bind}, got:\n{logs}"
    );
    assert!(
        logs.contains(&format!("Kernel MQTT listener on {mqtt_bind}")),
        "startup log must report actual MQTT bind {mqtt_bind}, got:\n{logs}"
    );
}
