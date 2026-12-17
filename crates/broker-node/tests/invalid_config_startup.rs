//! Tests for broker startup failure on invalid configuration path parents.

use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn kernel_binary() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        return PathBuf::from(built);
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
        manifest.join("../../target/release/indramqtt"),
        manifest.join("../target/debug/indramqtt"),
        manifest.join("../target/release/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("kernel binary not found: build the workspace first");
}

#[test]
fn test_broker_startup_with_conflicting_path_parents_exits_one() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temp_dir = std::env::temp_dir().join(format!(
        "indra_test_startup_invalid_{}_{}",
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&temp_dir).expect("create temp dir");
    std::fs::write(temp_dir.join("indra.toml"), "listeners = \"invalid\"\n")
        .expect("write indra.toml");

    let output = Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&temp_dir)
        .env("INDRA_LISTENERS__TCP__BIND", "127.0.0.1:1883")
        .output()
        .expect("execute broker binary");

    let _ = std::fs::remove_dir_all(&temp_dir);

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

fn unique_test_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "indra_test_df18_{}_{}_{}",
        tag,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn free_loopback_port() -> u16 {
    let sock = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().expect("local addr").port()
}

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
        let dir = unique_test_dir(tag);
        std::fs::write(dir.join("indra.toml"), toml_body).expect("write indra.toml");

        let output = Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&dir)
            .output()
            .expect("execute broker binary");

        let _ = std::fs::remove_dir_all(&dir);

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
    use std::process::Stdio;
    use std::time::{Duration, Instant};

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

    // 2. Boot with explicit CLI --bind and --api-bind, check startup logs and explain parity.
    let dir = unique_test_dir("bind_parity");
    let data_dir = dir.join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let mqtt_port = free_loopback_port();
    let api_port = free_loopback_port();
    let ws_port = free_loopback_port();
    let mqtt_bind = format!("127.0.0.1:{mqtt_port}");
    let api_bind = format!("127.0.0.1:{api_port}");
    let api_key = "df18-bind-parity-key";

    std::fs::write(
        dir.join("indra.toml"),
        format!(
            "[listeners.ws]\nenabled = false\nbind = \"127.0.0.1:{ws_port}\"\n\
             [listeners.tls]\nenabled = false\n\
             [listeners.wss]\nenabled = false\n"
        ),
    )
    .expect("write indra.toml");

    let log_path = dir.join("broker.log");
    let log_file = std::fs::File::create(&log_path).expect("create log file");
    let err_file = log_file.try_clone().expect("clone log file");

    let mut child = Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&dir)
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--bind")
        .arg(&mqtt_bind)
        .arg("--api-bind")
        .arg(&api_bind)
        .env("INDRA_API_KEYS", api_key)
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(err_file))
        .spawn()
        .expect("spawn broker binary");

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut ready = false;
    while Instant::now() < deadline {
        if let Ok(mut stream) = std::net::TcpStream::connect(&api_bind) {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let req =
                format!("GET /healthz HTTP/1.1\r\nHost: {api_bind}\r\nConnection: close\r\n\r\n");
            if stream.write_all(req.as_bytes()).is_ok() {
                let mut resp = String::new();
                if stream.read_to_string(&mut resp).is_ok() && resp.contains("200 OK") {
                    ready = true;
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        ready,
        "broker did not become healthy on {api_bind}; log:\n{}",
        std::fs::read_to_string(&log_path).unwrap_or_default()
    );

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

    let _ = child.kill();
    let _ = child.wait();

    let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        logs.contains(&format!("Management API listening on {api_bind}")),
        "startup log must report actual API bind {api_bind}, got:\n{logs}"
    );
    assert!(
        logs.contains(&format!("Kernel MQTT listener on {mqtt_bind}")),
        "startup log must report actual MQTT bind {mqtt_bind}, got:\n{logs}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
