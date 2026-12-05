//! Listener, session limits, and quota configuration parsing tests.

use broker_config::{load_layered_with_env, CliOverrides};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "broker-config-tr064-{label}-{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp config dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[test]
fn tr_064_read_tls_listener() {
    let dir = TempDir::new("tls-listener");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.tls]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8883\"\n\
         cert_file = \"/path/to/cert.pem\"\n\
         key_file = \"/path/to/key.pem\"\n\
         verify_client_cert = true\n\
         verify = \"verify_peer\"\n\
         cacertfile = \"/path/to/ca.pem\"\n\
         fail_if_no_peer_cert = false\n",
    )
    .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("valid tls listener config loads");
    let tls = &resolved.config().listeners.tls;
    assert!(tls.enabled);
    assert_eq!(tls.bind, "0.0.0.0:8883");
    assert_eq!(tls.cert_file, "/path/to/cert.pem");
    assert_eq!(tls.key_file, "/path/to/key.pem");
    assert!(tls.verify_client_cert);
    assert_eq!(tls.verify, "verify_peer");
    assert_eq!(tls.cacertfile, "/path/to/ca.pem");
    assert!(!tls.fail_if_no_peer_cert);
}

#[test]
fn tr_064_read_tls_listener_without_trust_store() {
    let dir = TempDir::new("tls-no-ca");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.tls]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8883\"\n\
         cert_file = \"/path/to/cert.pem\"\n\
         key_file = \"/path/to/key.pem\"\n",
    )
    .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("tls listener without trust store loads");
    let tls = &resolved.config().listeners.tls;
    assert!(tls.enabled);
    assert_eq!(tls.bind, "0.0.0.0:8883");
    assert_eq!(tls.cert_file, "/path/to/cert.pem");
    assert_eq!(tls.key_file, "/path/to/key.pem");
    assert!(tls.cacertfile.is_empty());
    assert_eq!(tls.verify, "verify_none");
    assert!(!tls.verify_client_cert);
}

#[test]
fn tr_064_read_tls_websocket_listener() {
    let dir = TempDir::new("wss-listener");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.wss]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8084\"\n\
         path = \"/mqtt\"\n\
         cert_file = \"/path/to/cert.pem\"\n\
         key_file = \"/path/to/key.pem\"\n\
         verify_client_cert = true\n\
         verify = \"verify_peer\"\n\
         cacertfile = \"/path/to/ca.pem\"\n",
    )
    .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("valid wss listener config loads");
    let wss = &resolved.config().listeners.wss;
    assert!(wss.enabled);
    assert_eq!(wss.bind, "0.0.0.0:8084");
    assert_eq!(wss.path, "/mqtt");
    assert_eq!(wss.cert_file, "/path/to/cert.pem");
    assert_eq!(wss.key_file, "/path/to/key.pem");
    assert!(wss.verify_client_cert);
    assert_eq!(wss.verify, "verify_peer");
    assert_eq!(wss.cacertfile, "/path/to/ca.pem");
}

#[test]
fn tr_064_read_websocket_listener() {
    let dir = TempDir::new("ws-listener");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.ws]\n\
         enabled = true\n\
         bind = \"0.0.0.0:8083\"\n\
         path = \"/mqtt\"\n\
         check_origin_enable = true\n\
         allow_origin_absence = false\n",
    )
    .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("valid ws listener config loads");
    let ws = &resolved.config().listeners.ws;
    assert!(ws.enabled);
    assert_eq!(ws.bind, "0.0.0.0:8083");
    assert_eq!(ws.path, "/mqtt");
    assert!(ws.check_origin_enable);
    assert!(!ws.allow_origin_absence);
}

#[test]
fn tr_064_max_packet_size_max() {
    let dir = TempDir::new("max-packet-max");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(&main_file, "[session]\nmax_packet_size = 268435455\n")
        .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("max packet size at wire ceiling loads");
    assert_eq!(resolved.config().session.max_packet_size, 268_435_455);
}

#[test]
fn tr_064_max_packet_size_min() {
    let dir = TempDir::new("max-packet-min");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(&main_file, "[session]\nmax_packet_size = 1\n").expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("max packet size at minimum loads");
    assert_eq!(resolved.config().session.max_packet_size, 1);
}

#[test]
fn tr_064_mqtt_toml() {
    let dir = TempDir::new("mqtt-toml");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[session]\n\
         max_session_expiry_secs = 3600\n\
         max_offline_queue = 100\n\
         max_inflight_messages = 120\n\
         max_qos0_backlog = 250\n\
         max_qos1_inflight = 50\n\
         max_qos1_spill = 500\n\
         topic_alias_maximum = 5\n\
         max_packet_size = 2684\n\
         keep_alive_grace = 2.0\n",
    )
    .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("valid session config loads");
    let session = &resolved.config().session;
    assert_eq!(session.max_session_expiry_secs, 3600);
    assert_eq!(session.max_offline_queue, 100);
    assert_eq!(session.max_inflight_messages, 120);
    assert_eq!(session.max_qos0_backlog, 250);
    assert_eq!(session.max_qos1_inflight, 50);
    assert_eq!(session.max_qos1_spill, 500);
    assert_eq!(session.topic_alias_maximum, 5);
    assert_eq!(session.max_packet_size, 2684);
    assert!((session.keep_alive_grace - 2.0).abs() < f64::EPSILON);
}

#[test]
fn tr_064_restrictions_toml() {
    let dir = TempDir::new("restrictions-toml");
    let main_file = dir.path().join("indra.toml");
    std::fs::write(
        &main_file,
        "[listeners.tcp]\n\
         max_connections = 500\n\
         \n\
         [quotas]\n\
         default_max_connections = 500\n\
         default_max_publish_rate = 200\n",
    )
    .expect("write indra.toml");
    let resolved = load_layered_with_env(dir.path(), &[], &CliOverrides::default())
        .expect("valid restrictions config loads");
    assert_eq!(resolved.config().listeners.tcp.max_connections, 500);
    assert_eq!(resolved.config().quotas.default_max_connections, 500);
    assert_eq!(resolved.config().quotas.default_max_publish_rate, 200);
}
