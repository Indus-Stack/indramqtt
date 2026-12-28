//! Shared helper for starting isolated `indramqtt` broker processes in
//! integration tests.
//!
//! Uses `tempfile::TempDir` for data and configuration directories and
//! defaults every listener to port `0` so the operating system picks a free
//! port. Ready detection reads the real bound addresses from the broker's
//! own stdout/stderr lines.

#![allow(dead_code)]

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use tempfile::TempDir;

pub const API_LISTENING_PREFIX: &str = "Management API listening on ";
pub const MQTT_LISTENING_PREFIX: &str = "Kernel MQTT listener on ";
pub const COAP_LISTENING_PREFIX: &str = "CoAP gateway listening on ";
const MAX_ADDR_IN_USE_RETRIES: usize = 3;
const DEFAULT_BOOT_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns the path to the compiled `indramqtt` binary.
pub fn kernel_binary() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indramqtt") {
        let path = PathBuf::from(built);
        if path.is_file() {
            return path;
        }
    }
    if let Ok(target) = std::env::var("CARGO_TARGET_DIR") {
        let path = PathBuf::from(target).join("debug/indramqtt");
        if path.is_file() {
            return path;
        }
    }
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join("../../target/debug/indramqtt"),
        manifest.join("../../target/ci-check/debug/indramqtt"),
        manifest.join("../../../target/debug/indramqtt"),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("indramqtt binary not found: build the workspace first");
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            if chars.peek() == Some(&'[') {
                chars.next();
                for c in chars.by_ref() {
                    if c.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// Extracts the `SocketAddr` immediately following `prefix` in a log line.
pub fn parse_bound_addr(line: &str, prefix: &str) -> Option<SocketAddr> {
    let clean = strip_ansi(line);
    let rest = clean.split_once(prefix)?.1.trim();
    let token = rest
        .split_whitespace()
        .next()?
        .trim_end_matches([',', ';', ')', ']']);
    token.parse::<SocketAddr>().ok()
}

struct SpawnSpec {
    args: Vec<String>,
    envs: Vec<(String, String)>,
    expect_api: bool,
    expect_coap: bool,
    expect_listeners: usize,
    boot_timeout: Duration,
    cli_defaults: bool,
}

/// Builder for an isolated `indramqtt` broker process.
pub struct BrokerBuilder {
    data_dir: TempDir,
    config_dir: TempDir,
    toml: Option<String>,
    args: Vec<String>,
    envs: Vec<(String, String)>,
    expect_api: bool,
    expect_coap: bool,
    expect_listeners: usize,
    boot_timeout: Duration,
    cli_defaults: Option<bool>,
    with_coap: bool,
    allow_anonymous: bool,
}

impl Default for BrokerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BrokerBuilder {
    /// Creates a new builder with fresh `TempDir` data and config directories.
    pub fn new() -> Self {
        Self {
            data_dir: TempDir::new().expect("create broker data tempdir"),
            config_dir: TempDir::new().expect("create broker config tempdir"),
            toml: None,
            args: Vec::new(),
            envs: Vec::new(),
            expect_api: true,
            expect_coap: false,
            expect_listeners: 1,
            boot_timeout: DEFAULT_BOOT_TIMEOUT,
            cli_defaults: None,
            with_coap: false,
            allow_anonymous: false,
        }
    }

    pub fn data_dir(&self) -> &Path {
        self.data_dir.path()
    }

    pub fn config_dir(&self) -> &Path {
        self.config_dir.path()
    }

    /// Writes `config_dir/indra.toml`. Replaces `{DATA_DIR}` with the temp data dir path.
    pub fn config_toml(mut self, toml: impl Into<String>) -> Self {
        let rendered = toml
            .into()
            .replace("{DATA_DIR}", &self.data_dir.path().to_string_lossy());
        self.toml = Some(rendered);
        self
    }

    /// Writes an extra file inside `config_dir` (for example TLS cert/key or ACL files).
    pub fn write_config_file(self, name: &str, contents: impl AsRef<[u8]>) -> Self {
        let path = self.config_dir.path().join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create config file parent");
        }
        std::fs::write(&path, contents).expect("write config file");
        self
    }

    /// Writes an extra file inside `data_dir`.
    pub fn write_data_file(self, name: &str, contents: impl AsRef<[u8]>) -> Self {
        let path = self.data_dir.path().join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create data file parent");
        }
        std::fs::write(&path, contents).expect("write data file");
        self
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.envs.push((key.into(), value.into()));
        self
    }

    /// Sets `INDRA_API_KEYS`.
    pub fn api_key(self, key: impl Into<String>) -> Self {
        self.env("INDRA_API_KEYS", key)
    }

    /// Passes `--allow-anonymous`.
    pub fn allow_anonymous(mut self) -> Self {
        self.allow_anonymous = true;
        self
    }

    /// Enables `--coap-bind 127.0.0.1:0` and waits for `CoAP gateway listening on ...`.
    pub fn with_coap(mut self) -> Self {
        self.with_coap = true;
        self.expect_coap = true;
        self
    }

    /// Controls whether startup waits for `Management API listening on ...` (default: `true`).
    pub fn expect_api(mut self, expect: bool) -> Self {
        self.expect_api = expect;
        self
    }

    /// Controls whether startup waits for `CoAP gateway listening on ...` (default: `false`).
    pub fn expect_coap(mut self, expect: bool) -> Self {
        self.expect_coap = expect;
        self
    }

    /// Number of `Kernel MQTT listener on ...` lines to wait for (default: `1`).
    pub fn expect_listeners(mut self, count: usize) -> Self {
        self.expect_listeners = count;
        self
    }

    pub fn boot_timeout(mut self, timeout: Duration) -> Self {
        self.boot_timeout = timeout;
        self
    }

    /// Enables or disables automatic `--bind 127.0.0.1:0 --api-bind 127.0.0.1:0 --data-dir <tmp>`.
    /// Defaults to `true` when `config_toml` is not set and `false` when it is set.
    pub fn cli_defaults(mut self, enable: bool) -> Self {
        self.cli_defaults = Some(enable);
        self
    }

    /// Starts the broker and waits until all expected listeners are bound and logged.
    ///
    /// Panics immediately with the full captured stdout and stderr if the broker exits
    /// before becoming ready or times out.
    pub fn start(self) -> TestBroker {
        let cli_defaults = self.cli_defaults.unwrap_or(self.toml.is_none());
        if let Some(toml) = &self.toml {
            std::fs::write(self.config_dir.path().join("indra.toml"), toml)
                .expect("write indra.toml");
        }

        let mut args = Vec::new();
        if self.toml.is_some() {
            args.push("--config-dir".to_string());
            args.push(self.config_dir.path().to_string_lossy().into_owned());
        } else if cli_defaults {
            args.push("--data-dir".to_string());
            args.push(self.data_dir.path().to_string_lossy().into_owned());
            args.push("--bind".to_string());
            args.push("127.0.0.1:0".to_string());
            args.push("--api-bind".to_string());
            args.push("127.0.0.1:0".to_string());
        }
        if self.with_coap {
            args.push("--coap-bind".to_string());
            args.push("127.0.0.1:0".to_string());
        }
        if self.allow_anonymous {
            args.push("--allow-anonymous".to_string());
        }
        args.extend(self.args);

        let spec = SpawnSpec {
            args,
            envs: self.envs,
            expect_api: self.expect_api,
            expect_coap: self.expect_coap,
            expect_listeners: self.expect_listeners,
            boot_timeout: self.boot_timeout,
            cli_defaults,
        };

        let (
            child,
            stdout_buf,
            stderr_buf,
            stdout_thread,
            stderr_thread,
            api_addr,
            coap_addr,
            listener_addrs,
        ) = spawn_and_wait(&spec, 0).unwrap_or_else(|err| panic!("{err}"));

        TestBroker {
            child: Some(child),
            data_dir: self.data_dir,
            config_dir: self.config_dir,
            spec,
            first_api_addr: api_addr,
            first_coap_addr: coap_addr,
            first_listener_addrs: listener_addrs.clone(),
            api_addr,
            coap_addr,
            listener_addrs,
            stdout_buf,
            stderr_buf,
            stdout_thread: Some(stdout_thread),
            stderr_thread: Some(stderr_thread),
        }
    }
}

fn spawn_reader<R: std::io::Read + Send + 'static>(
    reader: R,
    buf: Arc<Mutex<String>>,
    tx: mpsc::Sender<String>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut lines = BufReader::new(reader);
        let mut line = String::new();
        loop {
            line.clear();
            match lines.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if let Ok(mut guard) = buf.lock() {
                        guard.push_str(&line);
                    }
                    let _ = tx.send(line.clone());
                }
            }
        }
    })
}

fn format_output(stdout_buf: &Arc<Mutex<String>>, stderr_buf: &Arc<Mutex<String>>) -> String {
    let stdout = stdout_buf.lock().map(|s| s.clone()).unwrap_or_default();
    let stderr = stderr_buf.lock().map(|s| s.clone()).unwrap_or_default();
    format!("--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}")
}

fn drain_lines(
    rx: &Receiver<String>,
    expect_api: bool,
    expect_coap: bool,
    expect_listeners: usize,
    api_addr: &mut Option<SocketAddr>,
    coap_addr: &mut Option<SocketAddr>,
    listener_addrs: &mut Vec<SocketAddr>,
) -> bool {
    while let Ok(line) = rx.try_recv() {
        if let Some(addr) = parse_bound_addr(&line, API_LISTENING_PREFIX) {
            *api_addr = Some(addr);
        }
        if let Some(addr) = parse_bound_addr(&line, COAP_LISTENING_PREFIX) {
            *coap_addr = Some(addr);
        }
        if let Some(addr) = parse_bound_addr(&line, MQTT_LISTENING_PREFIX) {
            listener_addrs.push(addr);
        }
    }
    (!expect_api || api_addr.is_some())
        && (!expect_coap || coap_addr.is_some())
        && listener_addrs.len() >= expect_listeners
}

type SpawnResult = (
    Child,
    Arc<Mutex<String>>,
    Arc<Mutex<String>>,
    JoinHandle<()>,
    JoinHandle<()>,
    Option<SocketAddr>,
    Option<SocketAddr>,
    Vec<SocketAddr>,
);

fn spawn_and_wait(spec: &SpawnSpec, max_addr_in_use_retries: usize) -> Result<SpawnResult, String> {
    let bin = kernel_binary();
    for attempt in 0..=max_addr_in_use_retries {
        let mut cmd = Command::new(&bin);
        cmd.args(&spec.args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in &spec.envs {
            cmd.env(k, v);
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn {}: {e}", bin.display()))?;

        let stdout = child.stdout.take().expect("stdout piped");
        let stderr = child.stderr.take().expect("stderr piped");
        let stdout_buf = Arc::new(Mutex::new(String::new()));
        let stderr_buf = Arc::new(Mutex::new(String::new()));
        let (tx, rx) = mpsc::channel();
        let mut stdout_thread = Some(spawn_reader(stdout, stdout_buf.clone(), tx.clone()));
        let mut stderr_thread = Some(spawn_reader(stderr, stderr_buf.clone(), tx));

        let mut api_addr = None;
        let mut coap_addr = None;
        let mut listener_addrs = Vec::new();
        let deadline = Instant::now() + spec.boot_timeout;

        let retry = loop {
            if drain_lines(
                &rx,
                spec.expect_api,
                spec.expect_coap,
                spec.expect_listeners,
                &mut api_addr,
                &mut coap_addr,
                &mut listener_addrs,
            ) {
                return Ok((
                    child,
                    stdout_buf,
                    stderr_buf,
                    stdout_thread.take().expect("stdout thread"),
                    stderr_thread.take().expect("stderr thread"),
                    api_addr,
                    coap_addr,
                    listener_addrs,
                ));
            }

            if let Ok(Some(status)) = child.try_wait() {
                if let Some(t) = stdout_thread.take() {
                    let _ = t.join();
                }
                if let Some(t) = stderr_thread.take() {
                    let _ = t.join();
                }
                let _ = drain_lines(
                    &rx,
                    spec.expect_api,
                    spec.expect_coap,
                    spec.expect_listeners,
                    &mut api_addr,
                    &mut coap_addr,
                    &mut listener_addrs,
                );
                let output = format_output(&stdout_buf, &stderr_buf);
                let addr_in_use = output.contains("Address already in use");
                if addr_in_use && attempt < max_addr_in_use_retries {
                    break true;
                }
                return Err(format!(
                    "indramqtt exited before ready (status: {status}, attempt {}):\n{output}",
                    attempt + 1
                ));
            }

            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                if let Some(t) = stdout_thread.take() {
                    let _ = t.join();
                }
                if let Some(t) = stderr_thread.take() {
                    let _ = t.join();
                }
                let output = format_output(&stdout_buf, &stderr_buf);
                return Err(format!(
                    "indramqtt did not report expected listeners within {:?} (api={api_addr:?}, coap={coap_addr:?}, listeners={listener_addrs:?}/{expected}):\n{output}",
                    spec.boot_timeout,
                    expected = spec.expect_listeners
                ));
            }

            std::thread::sleep(Duration::from_millis(10));
        };
        if retry {
            continue;
        }
    }

    Err("indramqtt failed to start after retries".to_string())
}

fn replace_flag_value(args: &mut Vec<String>, flag: &str, value: SocketAddr) {
    let mut i = 0;
    while i < args.len() {
        if args[i] == flag && i + 1 < args.len() {
            args[i + 1] = value.to_string();
            return;
        }
        i += 1;
    }
    args.push(flag.to_string());
    args.push(value.to_string());
}

/// Running isolated `indramqtt` broker instance.
///
/// The child process is killed and waited on when dropped, and the `TempDir`
/// directories are removed afterwards.
pub struct TestBroker {
    child: Option<Child>,
    data_dir: TempDir,
    config_dir: TempDir,
    spec: SpawnSpec,
    first_api_addr: Option<SocketAddr>,
    first_coap_addr: Option<SocketAddr>,
    first_listener_addrs: Vec<SocketAddr>,
    api_addr: Option<SocketAddr>,
    coap_addr: Option<SocketAddr>,
    listener_addrs: Vec<SocketAddr>,
    stdout_buf: Arc<Mutex<String>>,
    stderr_buf: Arc<Mutex<String>>,
    stdout_thread: Option<JoinHandle<()>>,
    stderr_thread: Option<JoinHandle<()>>,
}

impl TestBroker {
    pub fn mqtt_addr(&self) -> SocketAddr {
        self.listener_addrs[0]
    }

    pub fn mqtt_port(&self) -> u16 {
        self.mqtt_addr().port()
    }

    pub fn api_addr(&self) -> SocketAddr {
        self.api_addr
            .expect("Management API address was not expected/captured")
    }

    pub fn api_port(&self) -> u16 {
        self.api_addr().port()
    }

    pub fn coap_addr(&self) -> Option<SocketAddr> {
        self.coap_addr
    }

    pub fn coap_port(&self) -> Option<u16> {
        self.coap_addr.map(|a| a.port())
    }

    pub fn listener_addrs(&self) -> &[SocketAddr] {
        &self.listener_addrs
    }

    pub fn listener_port(&self, index: usize) -> Option<u16> {
        self.listener_addrs.get(index).map(|a| a.port())
    }

    pub fn first_api_addr(&self) -> Option<SocketAddr> {
        self.first_api_addr
    }

    pub fn first_coap_addr(&self) -> Option<SocketAddr> {
        self.first_coap_addr
    }

    pub fn first_listener_addrs(&self) -> &[SocketAddr] {
        &self.first_listener_addrs
    }

    pub fn data_dir(&self) -> &Path {
        self.data_dir.path()
    }

    pub fn config_dir(&self) -> &Path {
        self.config_dir.path()
    }

    pub fn stdout(&self) -> String {
        self.stdout_buf
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }

    pub fn stderr(&self) -> String {
        self.stderr_buf
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }

    pub fn combined_output(&self) -> String {
        format_output(&self.stdout_buf, &self.stderr_buf)
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    pub fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        match self.child.as_mut() {
            Some(child) => child.try_wait(),
            None => Ok(None),
        }
    }

    /// Stops the running broker process and joins its output reader threads.
    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(handle) = self.stdout_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }

    /// Restarts the broker using the exact same `TempDir` directories.
    ///
    /// Without `config_toml` (CLI defaults mode), reuses the listener and API
    /// bound addresses from the first start; CoAP always reuses its first-start
    /// address when enabled. With `config_toml`, the broker re-reads the TOML
    /// file, so any `port 0` listener receives a new ephemeral port.
    ///
    /// Retries up to 3 times ONLY when output contains `"Address already in use"`.
    pub fn restart(&mut self) {
        self.stop();

        if self.spec.cli_defaults {
            if let Some(addr) = self.first_listener_addrs.first().copied() {
                replace_flag_value(&mut self.spec.args, "--bind", addr);
            }
            if let Some(addr) = self.first_api_addr {
                replace_flag_value(&mut self.spec.args, "--api-bind", addr);
            }
        }
        if let Some(addr) = self.first_coap_addr {
            replace_flag_value(&mut self.spec.args, "--coap-bind", addr);
        }

        let (
            child,
            stdout_buf,
            stderr_buf,
            stdout_thread,
            stderr_thread,
            api_addr,
            coap_addr,
            listener_addrs,
        ) = spawn_and_wait(&self.spec, MAX_ADDR_IN_USE_RETRIES)
            .unwrap_or_else(|err| panic!("{err}"));

        self.child = Some(child);
        self.stdout_buf = stdout_buf;
        self.stderr_buf = stderr_buf;
        self.stdout_thread = Some(stdout_thread);
        self.stderr_thread = Some(stderr_thread);
        self.api_addr = api_addr;
        self.coap_addr = coap_addr;
        self.listener_addrs = listener_addrs;
    }

    /// Restarts the broker after rewriting `config_dir/indra.toml`.
    ///
    /// Retries up to 3 times ONLY when output contains `"Address already in use"`.
    pub fn restart_with_toml(&mut self, toml: &str) {
        self.stop();
        let rendered = toml.replace("{DATA_DIR}", &self.data_dir.path().to_string_lossy());
        std::fs::write(self.config_dir.path().join("indra.toml"), rendered)
            .expect("rewrite indra.toml");
        let (
            child,
            stdout_buf,
            stderr_buf,
            stdout_thread,
            stderr_thread,
            api_addr,
            coap_addr,
            listener_addrs,
        ) = spawn_and_wait(&self.spec, MAX_ADDR_IN_USE_RETRIES)
            .unwrap_or_else(|err| panic!("{err}"));

        self.child = Some(child);
        self.stdout_buf = stdout_buf;
        self.stderr_buf = stderr_buf;
        self.stdout_thread = Some(stdout_thread);
        self.stderr_thread = Some(stderr_thread);
        self.api_addr = api_addr;
        self.coap_addr = coap_addr;
        self.listener_addrs = listener_addrs;
    }
}

impl Drop for TestBroker {
    fn drop(&mut self) {
        self.stop();
    }
}
