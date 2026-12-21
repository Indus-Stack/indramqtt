//! Integration tests for `tools/e2e_broker/start.sh` and `tools/e2e_broker/seed.sh`.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

const TEST_ADMIN_PASSWORD: &str = "E2eBrokerPass123";
const TEST_MQTT_PASSWORD: &str = "E2eMqttPass123";

struct BrokerGuard {
    pid_file: PathBuf,
    base_dir: PathBuf,
}

impl Drop for BrokerGuard {
    fn drop(&mut self) {
        if let Ok(raw) = std::fs::read_to_string(&self.pid_file) {
            let pid = raw.trim();
            if !pid.is_empty() {
                let _ = Command::new("kill").args(["-TERM", pid]).status();
                let _ = Command::new("kill").args(["-KILL", pid]).status();
            }
        }
        let _ = std::fs::remove_dir_all(&self.base_dir);
    }
}

fn free_loopback_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral loopback port")
        .local_addr()
        .expect("read ephemeral local addr")
        .port()
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{}-{nanos}", std::process::id())
}

#[tokio::test]
async fn e2e_broker_start_script_boots_and_authenticates() {
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    let start_script = workspace_root.join("tools/e2e_broker/start.sh");
    assert!(start_script.is_file(), "start.sh must exist");

    let suffix = unique_suffix();
    let base_tmp = std::env::temp_dir().join(format!("e2e-broker-start-{suffix}"));
    let config_dir = base_tmp.join("config");
    let data_dir = base_tmp.join("data");
    let pid_file = base_tmp.join("broker.pid");
    let _guard = BrokerGuard {
        pid_file: pid_file.clone(),
        base_dir: base_tmp.clone(),
    };

    let mqtt_port = free_loopback_port();
    let api_port = free_loopback_port();
    let mqtt_bind = format!("127.0.0.1:{mqtt_port}");
    let api_bind = format!("127.0.0.1:{api_port}");
    let api_url = format!("http://{api_bind}");

    let status = Command::new("bash")
        .arg(&start_script)
        .current_dir(workspace_root)
        .env("E2E_MQTT_BIND", &mqtt_bind)
        .env("E2E_API_BIND", &api_bind)
        .env("E2E_API_URL", &api_url)
        .env("E2E_CONFIG_DIR", &config_dir)
        .env("E2E_DATA_DIR", &data_dir)
        .env("E2E_PID_FILE", &pid_file)
        .env("E2E_BIN", env!("CARGO_BIN_EXE_indramqtt"))
        .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
        .status()
        .expect("execute tools/e2e_broker/start.sh");
    assert!(status.success(), "start.sh must exit 0: {status}");

    let pid_text = std::fs::read_to_string(&pid_file).expect("read pid file");
    let pid: u32 = pid_text.trim().parse().expect("valid numeric pid");
    assert!(pid > 0, "pid must be positive");

    // Verify idempotent second run against the live broker.
    let second_status = Command::new("bash")
        .arg(&start_script)
        .current_dir(workspace_root)
        .env("E2E_MQTT_BIND", &mqtt_bind)
        .env("E2E_API_BIND", &api_bind)
        .env("E2E_API_URL", &api_url)
        .env("E2E_CONFIG_DIR", &config_dir)
        .env("E2E_DATA_DIR", &data_dir)
        .env("E2E_PID_FILE", &pid_file)
        .env("E2E_BIN", env!("CARGO_BIN_EXE_indramqtt"))
        .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
        .status()
        .expect("execute tools/e2e_broker/start.sh second time");
    assert!(
        second_status.success(),
        "idempotent start.sh must exit 0: {second_status}"
    );

    let http = reqwest::Client::new();
    let status_res = http
        .get(format!("{api_url}/api/v1/status"))
        .send()
        .await
        .expect("GET /api/v1/status");
    assert_eq!(status_res.status(), reqwest::StatusCode::OK);

    let login_res = http
        .post(format!("{api_url}/api/v1/login"))
        .json(&serde_json::json!({
            "username": "admin",
            "password": TEST_ADMIN_PASSWORD,
        }))
        .send()
        .await
        .expect("POST /api/v1/login");
    assert_eq!(login_res.status(), reqwest::StatusCode::OK);
    let login_body: serde_json::Value = login_res.json().await.expect("parse login json");
    let token = login_body["token"]
        .as_str()
        .expect("login response must include token");

    let nodes_res = http
        .get(format!("{api_url}/api/v1/nodes"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/nodes");
    assert_eq!(nodes_res.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn e2e_broker_seed_script_is_idempotent_and_persists_resources() {
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    let start_script = workspace_root.join("tools/e2e_broker/start.sh");
    let seed_script = workspace_root.join("tools/e2e_broker/seed.sh");
    assert!(start_script.is_file(), "start.sh must exist");
    assert!(seed_script.is_file(), "seed.sh must exist");

    let suffix = unique_suffix();
    let base_tmp = std::env::temp_dir().join(format!("e2e-broker-seed-{suffix}"));
    let config_dir = base_tmp.join("config");
    let data_dir = base_tmp.join("data");
    let pid_file = base_tmp.join("broker.pid");
    let _guard = BrokerGuard {
        pid_file: pid_file.clone(),
        base_dir: base_tmp.clone(),
    };

    let mqtt_port = free_loopback_port();
    let api_port = free_loopback_port();
    let mqtt_bind = format!("127.0.0.1:{mqtt_port}");
    let api_bind = format!("127.0.0.1:{api_port}");
    let api_url = format!("http://{api_bind}");

    let start_status = Command::new("bash")
        .arg(&start_script)
        .current_dir(workspace_root)
        .env("E2E_MQTT_BIND", &mqtt_bind)
        .env("E2E_API_BIND", &api_bind)
        .env("E2E_API_URL", &api_url)
        .env("E2E_CONFIG_DIR", &config_dir)
        .env("E2E_DATA_DIR", &data_dir)
        .env("E2E_PID_FILE", &pid_file)
        .env("E2E_BIN", env!("CARGO_BIN_EXE_indramqtt"))
        .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
        .status()
        .expect("execute tools/e2e_broker/start.sh");
    assert!(
        start_status.success(),
        "start.sh must exit 0: {start_status}"
    );

    for run_num in 1..=2 {
        let seed_status = Command::new("bash")
            .arg(&seed_script)
            .current_dir(workspace_root)
            .env("E2E_API_URL", &api_url)
            .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
            .env("E2E_MQTT_PASSWORD", TEST_MQTT_PASSWORD)
            .status()
            .expect("execute tools/e2e_broker/seed.sh");
        assert!(
            seed_status.success(),
            "seed.sh run #{run_num} must exit 0: {seed_status}"
        );
    }

    let http = reqwest::Client::new();
    let login_res = http
        .post(format!("{api_url}/api/v1/login"))
        .json(&serde_json::json!({
            "username": "admin",
            "password": TEST_ADMIN_PASSWORD,
        }))
        .send()
        .await
        .expect("POST /api/v1/login");
    assert_eq!(login_res.status(), reqwest::StatusCode::OK);
    let login_body: serde_json::Value = login_res.json().await.expect("parse login json");
    let token = login_body["token"]
        .as_str()
        .expect("login response must include token");

    let ns_res = http
        .get(format!("{api_url}/api/v1/mt/managed_ns_list"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/mt/managed_ns_list");
    assert_eq!(ns_res.status(), reqwest::StatusCode::OK);
    let ns_list: Vec<String> = ns_res.json().await.expect("parse managed_ns_list json");
    assert!(
        ns_list.iter().any(|ns| ns == "e2e-tenant"),
        "e2e-tenant must exist in managed_ns_list: {ns_list:?}"
    );

    let users_res = http
        .get(format!("{api_url}/api/v1/auth/users?tenant=e2e-tenant"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/auth/users");
    assert_eq!(users_res.status(), reqwest::StatusCode::OK);
    let users: Vec<serde_json::Value> = users_res.json().await.expect("parse auth users json");
    assert_eq!(
        users
            .iter()
            .filter(|u| u["username"].as_str() == Some("e2e-device"))
            .count(),
        1,
        "e2e-device must appear exactly once in e2e-tenant: {users:?}"
    );

    let acls_res = http
        .get(format!("{api_url}/api/v1/auth/acls?tenant=e2e-tenant"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/auth/acls");
    assert_eq!(acls_res.status(), reqwest::StatusCode::OK);
    let acls: Vec<serde_json::Value> = acls_res.json().await.expect("parse auth acls json");
    let matching_acls: Vec<&serde_json::Value> = acls
        .iter()
        .filter(|r| {
            r["client_pattern"].as_str() == Some("*")
                && r["topic_pattern"].as_str() == Some("e2e/#")
                && r["allow"].as_bool() == Some(true)
        })
        .collect();
    assert_eq!(
        matching_acls.len(),
        2,
        "publish and subscribe allow ACLs for e2e/# must not duplicate: {acls:?}"
    );
    for wanted in ["publish", "subscribe"] {
        assert!(
            matching_acls.iter().any(|r| {
                r["action"]
                    .as_str()
                    .is_some_and(|a| a.eq_ignore_ascii_case(wanted))
            }),
            "missing {wanted} ACL for e2e/#: {matching_acls:?}"
        );
    }

    let key_res = http
        .get(format!("{api_url}/api/v1/api_key/e2e-console-key"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/api_key/e2e-console-key");
    assert_eq!(key_res.status(), reqwest::StatusCode::OK);
    let key_body: serde_json::Value = key_res.json().await.expect("parse api key json");
    assert_eq!(key_body["name"].as_str(), Some("e2e-console-key"));

    let conn_res = http
        .get(format!("{api_url}/api/v1/connectors"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/connectors");
    assert_eq!(conn_res.status(), reqwest::StatusCode::OK);
    let conns: Vec<serde_json::Value> = conn_res.json().await.expect("parse connectors json");
    let matching_conns: Vec<&serde_json::Value> = conns
        .iter()
        .filter(|c| c["name"].as_str() == Some("e2e-conn-1"))
        .collect();
    assert_eq!(
        matching_conns.len(),
        1,
        "e2e-conn-1 must exist without duplicates: {conns:?}"
    );
    assert_eq!(matching_conns[0]["type"].as_str(), Some("mqtt"));

    let rules_res = http
        .get(format!("{api_url}/api/v1/rules?limit=100"))
        .bearer_auth(token)
        .send()
        .await
        .expect("GET /api/v1/rules");
    assert_eq!(rules_res.status(), reqwest::StatusCode::OK);
    let rules_body: serde_json::Value = rules_res.json().await.expect("parse rules json");
    let rules = rules_body["data"]
        .as_array()
        .expect("rules response must contain data array");
    assert_eq!(
        rules
            .iter()
            .filter(|r| r["name"].as_str() == Some("e2e-rule-1"))
            .count(),
        1,
        "e2e-rule-1 must exist without duplicates: {rules:?}"
    );
}

#[tokio::test]
async fn e2e_broker_start_seed_and_smoke_writes_signoff() {
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    let start_script = workspace_root.join("tools/e2e_broker/start.sh");
    let seed_script = workspace_root.join("tools/e2e_broker/seed.sh");
    let smoke_script = workspace_root.join("tools/e2e_broker/smoke.sh");
    assert!(start_script.is_file(), "start.sh must exist");
    assert!(seed_script.is_file(), "seed.sh must exist");
    assert!(smoke_script.is_file(), "smoke.sh must exist");

    let suffix = unique_suffix();
    let base_tmp = std::env::temp_dir().join(format!("e2e-broker-smoke-{suffix}"));
    let config_dir = base_tmp.join("config");
    let data_dir = base_tmp.join("data");
    let pid_file = base_tmp.join("broker.pid");
    let signoff_file = base_tmp.join("signoff-API_V1_READY");
    let _guard = BrokerGuard {
        pid_file: pid_file.clone(),
        base_dir: base_tmp.clone(),
    };

    let mqtt_port = free_loopback_port();
    let api_port = free_loopback_port();
    let mqtt_bind = format!("127.0.0.1:{mqtt_port}");
    let api_bind = format!("127.0.0.1:{api_port}");
    let api_url = format!("http://{api_bind}");

    let start_status = Command::new("bash")
        .arg(&start_script)
        .current_dir(workspace_root)
        .env("E2E_MQTT_BIND", &mqtt_bind)
        .env("E2E_API_BIND", &api_bind)
        .env("E2E_API_URL", &api_url)
        .env("E2E_CONFIG_DIR", &config_dir)
        .env("E2E_DATA_DIR", &data_dir)
        .env("E2E_PID_FILE", &pid_file)
        .env("E2E_BIN", env!("CARGO_BIN_EXE_indramqtt"))
        .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
        .status()
        .expect("execute tools/e2e_broker/start.sh");
    assert!(
        start_status.success(),
        "start.sh must exit 0: {start_status}"
    );

    let seed_status = Command::new("bash")
        .arg(&seed_script)
        .current_dir(workspace_root)
        .env("E2E_API_URL", &api_url)
        .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
        .env("E2E_MQTT_PASSWORD", TEST_MQTT_PASSWORD)
        .status()
        .expect("execute tools/e2e_broker/seed.sh");
    assert!(seed_status.success(), "seed.sh must exit 0: {seed_status}");

    let smoke_status = Command::new("bash")
        .arg(&smoke_script)
        .current_dir(workspace_root)
        .env("E2E_API_URL", &api_url)
        .env("E2E_MQTT_HOST", "127.0.0.1")
        .env("E2E_MQTT_PORT", mqtt_port.to_string())
        .env("E2E_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
        .env("E2E_MQTT_PASSWORD", TEST_MQTT_PASSWORD)
        .env("E2E_SIGNOFF_FILE", &signoff_file)
        .status()
        .expect("execute tools/e2e_broker/smoke.sh");
    assert!(
        smoke_status.success(),
        "smoke.sh must exit 0: {smoke_status}"
    );

    assert!(signoff_file.is_file(), "temp signoff file must exist");
    let signoff_contents = std::fs::read_to_string(&signoff_file).expect("read temp signoff file");
    assert!(
        !signoff_contents.trim().is_empty(),
        "temp signoff file must be non-empty"
    );
}
