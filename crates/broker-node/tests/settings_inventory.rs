//! Entry proof for the temporary accepted-settings inventory.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Extracts each failure and error traceback block from the test suite output.
/// Each block begins with a FAIL or ERROR line.
/// Each block ends before the next failure line or before the line of dashes and Ran.
fn extract_failure_blocks(output: &str) -> Vec<String> {
    let lines: Vec<&str> = output.lines().collect();
    let mut blocks = Vec::new();
    let mut current_block: Option<Vec<&str>> = None;

    for (i, &line) in lines.iter().enumerate() {
        let is_fail_or_error = line.starts_with("FAIL: ") || line.starts_with("ERROR: ");
        let is_dashes_before_ran = line.starts_with("---")
            && lines[i + 1..]
                .iter()
                .find(|l| !l.trim().is_empty())
                .is_some_and(|next| next.starts_with("Ran "));
        let is_ran = line.starts_with("Ran ");
        let is_end_at_ran = is_dashes_before_ran || is_ran;

        if is_fail_or_error {
            if let Some(mut block_lines) = current_block.take() {
                while let Some(last) = block_lines.last() {
                    if last.trim().is_empty() || last.starts_with("===") {
                        block_lines.pop();
                    } else {
                        break;
                    }
                }
                if !block_lines.is_empty() {
                    blocks.push(block_lines.join("\n"));
                }
            }
            current_block = Some(vec![line]);
        } else if is_end_at_ran {
            if let Some(mut block_lines) = current_block.take() {
                while let Some(last) = block_lines.last() {
                    if last.trim().is_empty() || last.starts_with("===") {
                        block_lines.pop();
                    } else {
                        break;
                    }
                }
                if !block_lines.is_empty() {
                    blocks.push(block_lines.join("\n"));
                }
            }
        } else if let Some(ref mut block_lines) = current_block {
            block_lines.push(line);
        }
    }

    if let Some(mut block_lines) = current_block.take() {
        while let Some(last) = block_lines.last() {
            if last.trim().is_empty() || last.starts_with("===") {
                block_lines.pop();
            } else {
                break;
            }
        }
        if !block_lines.is_empty() {
            blocks.push(block_lines.join("\n"));
        }
    }

    blocks
}

/// Formats the failure message of the entry suite.
/// Places FAIL: and ERROR: traceback blocks before the full stdout and stderr.
fn format_failure_message(stdout: &str, stderr: &str) -> String {
    let full = format!("{stdout}\n{stderr}");
    let blocks = extract_failure_blocks(&full);
    if blocks.is_empty() {
        full
    } else {
        let mut msg = String::new();
        for block in &blocks {
            msg.push_str(block);
            msg.push('\n');
            msg.push('\n');
        }
        msg.push_str(&full);
        msg
    }
}

#[test]
fn az01_settings_through_the_real_broker() {
    let sample_stdout = "entry suite stdout banner\n";
    let sample_stderr = "\
======================================================================
FAIL: test_listener (__main__.InventoryEntry.test_listener)
----------------------------------------------------------------------
Traceback (most recent call last):
  File \"entry.py\", line 10, in test_listener
AssertionError: connection not refused

======================================================================
ERROR: test_edge (__main__.InventoryEntry.test_edge)
----------------------------------------------------------------------
Traceback (most recent call last):
  File \"entry.py\", line 20, in test_edge
RuntimeError: timeout

----------------------------------------------------------------------
Ran 2 tests in 1.000s

FAILED (failures=1, errors=1)
";
    let formatted = format_failure_message(sample_stdout, sample_stderr);
    let fail_pos = match formatted.find("FAIL: test_listener") {
        Some(pos) => pos,
        None => panic!("FAIL block missing"),
    };
    let error_pos = match formatted.find("ERROR: test_edge") {
        Some(pos) => pos,
        None => panic!("ERROR block missing"),
    };
    let full_pos = match formatted.find("entry suite stdout banner") {
        Some(pos) => pos,
        None => panic!("full output missing"),
    };
    assert!(
        fail_pos < error_pos && error_pos < full_pos,
        "traceback blocks must appear before full output"
    );

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = std::process::Command::new("python3")
        .arg(root.join("tests/settings_inventory/entry.py"))
        .arg(common::kernel_binary())
        .env(
            "AZ01_RABBITMQ_COMPILED",
            if cfg!(feature = "rabbitmq") { "1" } else { "0" },
        )
        .env(
            "AZ01_CLICKHOUSE_COMPILED",
            if cfg!(feature = "clickhouse") {
                "1"
            } else {
                "0"
            },
        )
        .env(
            "AZ01_ELASTICSEARCH_COMPILED",
            if cfg!(feature = "elasticsearch") {
                "1"
            } else {
                "0"
            },
        )
        .env(
            "AZ01_S3_COMPILED",
            if cfg!(feature = "s3") { "1" } else { "0" },
        )
        .env(
            "AZ01_AZURE_BLOB_COMPILED",
            if cfg!(feature = "azure_blob") {
                "1"
            } else {
                "0"
            },
        )
        .env(
            "AZ01_DYNAMODB_COMPILED",
            if cfg!(feature = "dynamodb") { "1" } else { "0" },
        )
        .env(
            "AZ01_KINESIS_COMPILED",
            if cfg!(feature = "kinesis") { "1" } else { "0" },
        )
        .env(
            "AZ01_BIGQUERY_COMPILED",
            if cfg!(feature = "bigquery") { "1" } else { "0" },
        )
        .current_dir(&root)
        .output()
        .expect("run the inventory entry checks");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{}",
        format_failure_message(&stdout, &stderr)
    );
    assert!(stderr.contains("Ran "), "the entry suite must run cases");
    println!("{stdout}\n{stderr}");
}

#[test]
fn az01_typed_field_coverage_and_table_are_current() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for (script, args) in [("audit.py", &[][..]), ("render.py", &["--check"][..])] {
        let output = std::process::Command::new("python3")
            .arg(root.join("tests/settings_inventory").join(script))
            .args(args)
            .current_dir(&root)
            .output()
            .expect("run the inventory document checks");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{script}: {stdout}\n{stderr}");
        println!("{stdout}");
    }
}

fn reap_closed_streams(active: &mut Vec<tokio::net::TcpStream>, buf: &mut [u8]) {
    active.retain_mut(|existing| loop {
        match existing.try_read(buf) {
            Ok(0) => return false,
            Ok(_) => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return true,
            Err(_) => return false,
        }
    });
}

async fn spawn_silent_ldap_listener(
    expected_limit: usize,
    drain_wait: Duration,
) -> (u16, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fake ldap listener binds");
    let port = listener.local_addr().unwrap().port();
    let max_seen = Arc::new(AtomicUsize::new(0));
    let maxc = max_seen.clone();
    tokio::spawn(async move {
        let mut active: Vec<tokio::net::TcpStream> = Vec::new();
        let mut buf = [0u8; 1024];
        while let Ok((stream, _)) = listener.accept().await {
            reap_closed_streams(&mut active, &mut buf);
            active.push(stream);
            if active.len() > expected_limit {
                // Wait briefly so the runtime can deliver readiness events for
                // streams whose client already closed before releasing its pool
                // permit, then reap and recount. Genuine over-limit connections
                // stay open until the read timeout (3 s), so they remain counted.
                tokio::time::sleep(drain_wait).await;
                reap_closed_streams(&mut active, &mut buf);
            }
            maxc.fetch_max(active.len(), Ordering::Relaxed);
        }
    });
    (port, max_seen)
}

// Regression test: LDAP pool_size and timeouts from indra.toml reach the
// live authenticator. Boots the kernel from a file with pool_size=4 and
// 3000 ms timeouts. Drives concurrent credentialed CONNECTs against a silent
// fake directory and asserts 4 simultaneous directory connections (the pool
// bound). Before the fix the default
// pool_size of 8 lets 8 concurrent connections reach the directory, so
// this assert fails. The explain API then reports the live values
// 4 / 3000 / 3000 instead of the defaults 8 / 5000 / 5000.
#[tokio::test]
async fn ldap_file_pool_and_timeouts_reach_live_authenticator() {
    const POOL_SIZE: usize = 4;
    const CONNECT_TIMEOUT_MS: u64 = 3000;
    const READ_TIMEOUT_MS: u64 = 3000;
    const API_KEY: &str = "ldap-pool-test-key-000001";
    const CLIENT_COUNT: usize = 8;
    const DRAIN_WAIT: Duration = Duration::from_millis(200);

    // Fake LDAP directory: accepts TCP connections and holds them open.
    // The bind never completes, so the LDAP client times out after
    // read_timeout_ms and releases its pool slot. Tracks the maximum
    // number of simultaneous connections ever accepted.
    let (ldap_port, max_seen) = spawn_silent_ldap_listener(POOL_SIZE, DRAIN_WAIT).await;

    // Boot the kernel from indra.toml with pool_size=4 and 3000 ms timeouts.
    let mut broker = common::BrokerBuilder::new()
        .config_toml(format!(
            "[node]\n\
             id = \"ldap-pool-test\"\n\
             data_dir = \"{{DATA_DIR}}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:0\"\n\
             \n\
             [listeners.tls]\n\
             enabled = false\n\
             \n\
             [listeners.ws]\n\
             enabled = false\n\
             \n\
             [listeners.wss]\n\
             enabled = false\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:0\"\n\
             \n\
             [auth]\n\
             enabled = true\n\
             allow_anonymous = true\n\
             password_hash = \"bcrypt\"\n\
             \n\
             [ldap]\n\
             server_url = \"ldap://127.0.0.1:{ldap_port}\"\n\
             base_dn = \"dc=example,dc=com\"\n\
             bind_dn = \"cn=admin,dc=example,dc=com\"\n\
             bind_password = \"secret\"\n\
             user_filter = \"(uid={{username}})\"\n\
              pool_size = {POOL_SIZE}\n\
              connect_timeout_ms = {CONNECT_TIMEOUT_MS}\n\
              read_timeout_ms = {READ_TIMEOUT_MS}\n"
        ))
        .api_key(API_KEY)
        .boot_timeout(Duration::from_secs(60))
        .start();
    let mqtt_port = broker.mqtt_port();
    let api_port = broker.api_port();
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");

    // Drive CLIENT_COUNT concurrent credentialed CONNECTs. Each triggers
    // LDAP auth, which acquires the pool semaphore before the TCP connect
    // to the fake directory. With pool_size=4, at most 4 simultaneous
    // directory connections are ever open. The binds time out after
    // read_timeout_ms, freeing slots for the remaining connects.
    let gate = Arc::new(tokio::sync::Barrier::new(CLIENT_COUNT + 1));
    let mut tasks = Vec::with_capacity(CLIENT_COUNT);
    for index in 0..CLIENT_COUNT {
        let gate = gate.clone();
        let port = mqtt_port;
        tasks.push(tokio::spawn(async move {
            gate.wait().await;
            let mut sock = tokio::time::timeout(
                Duration::from_secs(10),
                tokio::net::TcpStream::connect(("127.0.0.1", port)),
            )
            .await
            .expect("dial in time")
            .expect("dial succeeds");
            let packet = connect311_auth(
                &format!("ldap-client-{index:03}"),
                "ldap-user",
                b"ldap-password",
                60,
            );
            tokio::time::timeout(Duration::from_secs(10), sock.write_all(&packet))
                .await
                .expect("send in time")
                .expect("send succeeds");
            // Wait for the refusal CONNACK (LDAP bind times out) or close.
            let _ =
                tokio::time::timeout(Duration::from_secs(45), read_mqtt_packet(&mut sock)).await;
        }))
    }
    // Release all clients at once.
    gate.wait().await;
    for task in tasks {
        let _ = tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .expect("client task ends");
    }

    // Pool bound applied: exactly POOL_SIZE simultaneous directory
    // connections. Before the fix (default pool_size=8) this would be 8.
    let max = max_seen.load(Ordering::Relaxed);
    assert_eq!(
        max, POOL_SIZE,
        "pool bound not applied: {max} concurrent directory connections, expected {POOL_SIZE}"
    );

    // The explain API reports the live file values, not the defaults
    // 8 / 5000 / 5000.
    for (key, expected) in [
        ("ldap.pool_size", "4"),
        ("ldap.connect_timeout_ms", "3000"),
        ("ldap.read_timeout_ms", "3000"),
    ] {
        let res = tokio::time::timeout(
            Duration::from_secs(10),
            http.get(format!("{base}/api/v1/config/explain?key={key}"))
                .bearer_auth(API_KEY)
                .send(),
        )
        .await
        .expect("explain answers in time")
        .expect("explain sends");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::OK,
            "explain {key} answers 200"
        );
        let body: serde_json::Value = res.json().await.expect("explain decodes");
        assert_eq!(body["value"], expected, "explain {key} value is {expected}");
    }

    broker.stop();
}

#[tokio::test]
async fn ldap_mock_listener_detects_over_limit_pool() {
    const EXPECTED_LIMIT: usize = 4;
    const OVER_LIMIT_POOL: usize = 6;
    const CLIENT_COUNT: usize = 8;
    const DRAIN_WAIT: Duration = Duration::from_millis(200);
    const HOLD_DURATION: Duration = Duration::from_secs(1);

    let (port, max_seen) = spawn_silent_ldap_listener(EXPECTED_LIMIT, DRAIN_WAIT).await;
    let pool = Arc::new(tokio::sync::Semaphore::new(OVER_LIMIT_POOL));
    let gate = Arc::new(tokio::sync::Barrier::new(CLIENT_COUNT + 1));
    let mut tasks = Vec::with_capacity(CLIENT_COUNT);
    for _ in 0..CLIENT_COUNT {
        let pool = pool.clone();
        let gate = gate.clone();
        tasks.push(tokio::spawn(async move {
            gate.wait().await;
            let permit = pool.acquire_owned().await.expect("permit acquired");
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .expect("connect to mock listener");
            tokio::time::sleep(HOLD_DURATION).await;
            let _ = stream.shutdown().await;
            drop(stream);
            drop(permit);
        }));
    }
    gate.wait().await;
    for task in tasks {
        task.await.expect("client task succeeds");
    }

    let max = max_seen.load(Ordering::Relaxed);
    assert_eq!(
        max, OVER_LIMIT_POOL,
        "drain wait must still catch an unenforced pool limit: got {max}, expected {OVER_LIMIT_POOL}"
    );
}

// Encodes a remaining length.
fn rl(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
    out
}

// Encodes an MQTT string.
fn mqtt_str(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + s.len());
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    out
}

// Encodes a password field.
fn mqtt_bytes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + raw.len());
    out.extend_from_slice(&(raw.len() as u16).to_be_bytes());
    out.extend_from_slice(raw);
    out
}

// Builds an MQTT 3.1.1 CONNECT with username and password.
fn connect311_auth(client_id: &str, username: &str, password: &[u8], keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC2];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(username));
    rest.extend_from_slice(&mqtt_bytes(password));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

// Reads one MQTT packet from the socket.
async fn read_mqtt_packet(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 1];
    sock.read_exact(&mut head).await?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0u8; 1];
        sock.read_exact(&mut byte).await?;
        remaining += ((byte[0] & 0x7F) as usize) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
        if multiplier > 128 * 128 * 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "remaining length overflow",
            ));
        }
    }
    let mut body = vec![0u8; remaining];
    sock.read_exact(&mut body).await?;
    Ok((head[0], body))
}
