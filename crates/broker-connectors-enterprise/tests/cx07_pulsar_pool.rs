//! CX-07: Pulsar token auth, bounded producer caching, and no per-send TCP probe.
//!
//! Unit and local-listener tests that verify:
//! - `PulsarAuth::Token` sends `auth_method_name = "token"` and verified token bytes.
//! - `file:` and `env:` secret references resolve (trimming trailing CR/LF on `file:`)
//!   and fail closed (`ConnectorError::Dispatch`) when missing, unreadable, non-UTF-8, or empty.
//! - Bounded LRU producer cache reuses entries, evicts the least recently used topic past
//!   128 entries, clears on `reconnect()`, and evicts on send error.
//! - Cached sends perform zero per-send `TcpStream::connect` probes against a local TCP listener.

use broker_config::secrets::{is_secret_ref, resolve_maybe_secret};
use broker_connectors::ConnectorError;
use broker_connectors_enterprise::pulsar::{
    parse_service_url, DriverPulsarTransport, PulsarAuth, PulsarMessage, PulsarSinkConfig,
    PulsarTransport,
};
use broker_connectors_enterprise::pulsar_pool::{
    build_authenticated_client, PulsarClientPool, MAX_CACHED_PRODUCERS,
};
use prost::Message as ProstMessage;
use pulsar::message::proto;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Debug)]
struct RecordedAuth {
    method: Option<String>,
    data: Option<Vec<u8>>,
}

struct ServerState {
    service_url: String,
    expected_token: Option<String>,
    tcp_accepts: AtomicUsize,
    connect_auths: StdMutex<Vec<RecordedAuth>>,
    auth_rejections: AtomicUsize,
    producer_creates: AtomicUsize,
    sends: AtomicUsize,
    fail_next_send: AtomicBool,
}

/// Socket read deadline for the local test server.
/// Reason: bounds stalled client reads so connection tasks exit cleanly.
const SERVER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Minimal local Pulsar binary-protocol TCP server for offline tests.
/// Verifies token credentials when `expected_token` is configured.
struct LocalPulsarServer {
    state: Arc<ServerState>,
    task: tokio::task::JoinHandle<()>,
    connections: Arc<StdMutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl LocalPulsarServer {
    async fn start(expected_token: Option<&str>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local pulsar listener");
        let addr = listener.local_addr().expect("listener local addr");
        let state = Arc::new(ServerState {
            service_url: format!("pulsar://{addr}"),
            expected_token: expected_token.map(str::to_string),
            tcp_accepts: AtomicUsize::new(0),
            connect_auths: StdMutex::new(Vec::new()),
            auth_rejections: AtomicUsize::new(0),
            producer_creates: AtomicUsize::new(0),
            sends: AtomicUsize::new(0),
            fail_next_send: AtomicBool::new(false),
        });
        let connections: Arc<StdMutex<Vec<tokio::task::JoinHandle<()>>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let task_connections = Arc::clone(&connections);
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                accept_state.tcp_accepts.fetch_add(1, Ordering::SeqCst);
                let conn_state = Arc::clone(&accept_state);
                let conn = tokio::spawn(async move {
                    let _ = handle_pulsar_conn(stream, conn_state).await;
                });
                if let Ok(mut tracked) = task_connections.lock() {
                    tracked.retain(|handle| !handle.is_finished());
                    tracked.push(conn);
                }
            }
        });
        Self {
            state,
            task,
            connections,
        }
    }

    fn service_url(&self) -> &str {
        &self.state.service_url
    }

    fn tcp_accepts(&self) -> usize {
        self.state.tcp_accepts.load(Ordering::SeqCst)
    }

    fn producer_creates(&self) -> usize {
        self.state.producer_creates.load(Ordering::SeqCst)
    }

    fn sends(&self) -> usize {
        self.state.sends.load(Ordering::SeqCst)
    }

    fn arm_fail_next_send(&self) {
        self.state.fail_next_send.store(true, Ordering::SeqCst);
    }

    fn auth_rejections(&self) -> usize {
        self.state.auth_rejections.load(Ordering::SeqCst)
    }

    fn recorded_auths(&self) -> Vec<RecordedAuth> {
        self.state.connect_auths.lock().expect("auth mutex").clone()
    }
}

impl Drop for LocalPulsarServer {
    fn drop(&mut self) {
        self.task.abort();
        if let Ok(mut tracked) = self.connections.lock() {
            for handle in tracked.drain(..) {
                handle.abort();
            }
        }
    }
}

async fn read_exact_bounded(
    stream: &mut TcpStream,
    buf: &mut [u8],
    label: &str,
) -> std::io::Result<()> {
    match tokio::time::timeout(SERVER_READ_TIMEOUT, stream.read_exact(buf)).await {
        Ok(res) => res.map(|_| ()),
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("pulsar test server read {label} timed out"),
        )),
    }
}

async fn read_command(stream: &mut TcpStream) -> std::io::Result<Option<proto::BaseCommand>> {
    let mut len_buf = [0u8; 4];
    match read_exact_bounded(stream, &mut len_buf, "header").await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let total_size = u32::from_be_bytes(len_buf) as usize;
    if total_size < 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "pulsar frame smaller than command_size header",
        ));
    }
    let mut frame = vec![0u8; total_size];
    read_exact_bounded(stream, &mut frame, "frame").await?;
    let cmd_size = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
    if 4 + cmd_size > total_size {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "pulsar command_size exceeds frame length",
        ));
    }
    proto::BaseCommand::decode(&frame[4..4 + cmd_size])
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

async fn write_command(stream: &mut TcpStream, cmd: proto::BaseCommand) -> std::io::Result<()> {
    let mut cmd_bytes = Vec::with_capacity(cmd.encoded_len());
    cmd.encode(&mut cmd_bytes)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let mut frame = Vec::with_capacity(8 + cmd_bytes.len());
    frame.extend_from_slice(&((4 + cmd_bytes.len()) as u32).to_be_bytes());
    frame.extend_from_slice(&(cmd_bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(&cmd_bytes);
    stream.write_all(&frame).await?;
    stream.flush().await
}

async fn handle_pulsar_conn(mut stream: TcpStream, state: Arc<ServerState>) -> std::io::Result<()> {
    use proto::base_command::Type as CmdType;
    while let Some(cmd) = read_command(&mut stream).await? {
        if let Some(connect) = cmd.connect {
            state
                .connect_auths
                .lock()
                .expect("auth mutex")
                .push(RecordedAuth {
                    method: connect.auth_method_name.clone(),
                    data: connect.auth_data.clone(),
                });

            if let Some(expected) = &state.expected_token {
                let valid = connect.auth_method_name.as_deref() == Some("token")
                    && connect.auth_data.as_deref() == Some(expected.as_bytes());
                if !valid {
                    state.auth_rejections.fetch_add(1, Ordering::SeqCst);
                    write_command(
                        &mut stream,
                        proto::BaseCommand {
                            r#type: CmdType::Error as i32,
                            error: Some(proto::CommandError {
                                request_id: 0,
                                error: proto::ServerError::AuthenticationError as i32,
                                message: "invalid pulsar token".to_string(),
                            }),
                            ..Default::default()
                        },
                    )
                    .await?;
                    return Ok(());
                }
            }

            write_command(
                &mut stream,
                proto::BaseCommand {
                    r#type: CmdType::Connected as i32,
                    connected: Some(proto::CommandConnected {
                        server_version: "local-test".to_string(),
                        protocol_version: Some(15),
                        max_message_size: Some(5 * 1024 * 1024),
                    }),
                    ..Default::default()
                },
            )
            .await?;
        } else if let Some(req) = cmd.partition_metadata {
            write_command(
                &mut stream,
                proto::BaseCommand {
                    r#type: CmdType::PartitionedMetadataResponse as i32,
                    partition_metadata_response: Some(
                        proto::CommandPartitionedTopicMetadataResponse {
                            partitions: Some(0),
                            request_id: req.request_id,
                            response: Some(
                                proto::command_partitioned_topic_metadata_response::LookupType::Success
                                    as i32,
                            ),
                            ..Default::default()
                        },
                    ),
                    ..Default::default()
                },
            )
            .await?;
        } else if let Some(req) = cmd.lookup_topic {
            write_command(
                &mut stream,
                proto::BaseCommand {
                    r#type: CmdType::LookupResponse as i32,
                    lookup_topic_response: Some(proto::CommandLookupTopicResponse {
                        broker_service_url: Some(state.service_url.clone()),
                        response: Some(
                            proto::command_lookup_topic_response::LookupType::Connect as i32,
                        ),
                        request_id: req.request_id,
                        authoritative: Some(true),
                        proxy_through_service_url: Some(false),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await?;
        } else if let Some(req) = cmd.producer {
            state.producer_creates.fetch_add(1, Ordering::SeqCst);
            write_command(
                &mut stream,
                proto::BaseCommand {
                    r#type: CmdType::ProducerSuccess as i32,
                    producer_success: Some(proto::CommandProducerSuccess {
                        request_id: req.request_id,
                        producer_name: format!("local-producer-{}", req.producer_id),
                        last_sequence_id: Some(-1),
                        producer_ready: Some(true),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await?;
        } else if let Some(send) = cmd.send {
            state.sends.fetch_add(1, Ordering::SeqCst);
            let reply = if state.fail_next_send.swap(false, Ordering::SeqCst) {
                proto::BaseCommand {
                    r#type: CmdType::SendError as i32,
                    send_error: Some(proto::CommandSendError {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        error: proto::ServerError::NotAllowedError as i32,
                        message: "injected send failure".to_string(),
                    }),
                    ..Default::default()
                }
            } else {
                proto::BaseCommand {
                    r#type: CmdType::SendReceipt as i32,
                    send_receipt: Some(proto::CommandSendReceipt {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        message_id: Some(proto::MessageIdData {
                            ledger_id: 1,
                            entry_id: send.sequence_id,
                            ..Default::default()
                        }),
                        highest_sequence_id: Some(send.sequence_id),
                    }),
                    ..Default::default()
                }
            };
            write_command(&mut stream, reply).await?;
        } else if let Some(close) = cmd.close_producer {
            write_command(
                &mut stream,
                proto::BaseCommand {
                    r#type: CmdType::Success as i32,
                    success: Some(proto::CommandSuccess {
                        request_id: close.request_id,
                        schema: None,
                    }),
                    ..Default::default()
                },
            )
            .await?;
        } else if cmd.ping.is_some() {
            write_command(
                &mut stream,
                proto::BaseCommand {
                    r#type: CmdType::Pong as i32,
                    pong: Some(proto::CommandPong {}),
                    ..Default::default()
                },
            )
            .await?;
        }
    }
    Ok(())
}

/// Build a test `PulsarSinkConfig` for the given URL and auth mode.
fn test_config(service_url: &str, auth: PulsarAuth) -> PulsarSinkConfig {
    PulsarSinkConfig {
        service_url: service_url.to_string(),
        tenant: "public".to_string(),
        namespace: "default".to_string(),
        topic: "${topic}".to_string(),
        auth,
        partition_key_template: None,
        strategy: "random".to_string(),
        properties: HashMap::new(),
        batch_size: Some(200),
        batch_bytes: Some(2_097_152),
        linger_ms: Some(10),
        max_retries: Some(3),
        initial_backoff_ms: Some(100),
        max_backoff_ms: Some(2_000),
        timeout_ms: Some(5000),
    }
}

fn token_config(service_url: &str, token: impl Into<String>) -> PulsarSinkConfig {
    test_config(
        service_url,
        PulsarAuth::Token {
            token: token.into(),
        },
    )
}

async fn assert_token_dispatch_err(token: impl Into<String>, needle: &str) {
    let err = build_authenticated_client(&token_config("pulsar://127.0.0.1:6650", token))
        .await
        .err()
        .expect("invalid token must fail closed");
    assert!(
        matches!(err, ConnectorError::Dispatch(ref m) if m.contains(needle)),
        "expected Dispatch containing {needle:?}, got {err:?}"
    );
}

fn sample_message(seq: u64) -> PulsarMessage {
    PulsarMessage {
        sequence_id: seq,
        event_time_ms: 1_700_000_000_000 + seq,
        partition_key: Some("k1".to_string()),
        properties: vec![("mqtt_topic".to_string(), "sensors/t1".to_string())],
        payload: format!("payload-{seq}").into_bytes(),
    }
}

#[tokio::test]
async fn token_auth_constructs_authenticated_payload() {
    let expected = "eyJhbGciOiJIUzI1NiJ9.test";
    let server = LocalPulsarServer::start(Some(expected)).await;

    let client = build_authenticated_client(&token_config(server.service_url(), expected))
        .await
        .expect("matching token authenticates against local pulsar server");
    drop(client);
    let auths = server.recorded_auths();
    assert_eq!(auths.len(), 1);
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(auths[0].data.as_deref(), Some(expected.as_bytes()));

    // The server rejects a wrong token instead of accepting it blindly.
    let err = build_authenticated_client(&token_config(server.service_url(), "wrong-token"))
        .await
        .err()
        .expect("wrong token fails authentication");
    assert!(
        matches!(err, ConnectorError::Connection(ref msg) if msg.contains("connect failed")),
        "expected connection failure for wrong token, got: {err:?}"
    );
    assert_eq!(server.auth_rejections(), 1);
    let auths = server.recorded_auths();
    assert_eq!(auths.len(), 2);
    assert_eq!(auths[1].method.as_deref(), Some("token"));
    assert_eq!(auths[1].data.as_deref(), Some(b"wrong-token".as_slice()));
}

#[tokio::test]
async fn file_secret_ref_resolves_and_trims_newline() {
    let dir = std::env::temp_dir().join(format!("pulsar-file-secret-cx07-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("token.txt");
    std::fs::write(&path, "file-secret-token\r\n").unwrap();

    let reference = format!("file:{}", path.display());
    assert!(is_secret_ref(&reference));
    let token = String::from_utf8(resolve_maybe_secret(&reference).unwrap()).unwrap();
    assert_eq!(token, "file-secret-token");

    let server = LocalPulsarServer::start(Some("file-secret-token")).await;
    build_authenticated_client(&token_config(server.service_url(), reference))
        .await
        .expect("file: secret token authenticates over the wire");
    let auths = server.recorded_auths();
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(
        auths[0].data.as_deref(),
        Some(b"file-secret-token".as_slice())
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn env_secret_ref_resolves() {
    // Keep trailing LF verbatim for env: values.
    let expected = "env-secret-value\n";
    std::env::set_var("PULSAR_TEST_TOKEN_CX07", expected);
    let reference = "env:PULSAR_TEST_TOKEN_CX07";
    assert!(is_secret_ref(reference));
    assert_eq!(
        String::from_utf8(resolve_maybe_secret(reference).unwrap()).unwrap(),
        expected
    );

    let server = LocalPulsarServer::start(Some(expected)).await;
    build_authenticated_client(&token_config(server.service_url(), reference))
        .await
        .expect("env: secret token authenticates over the wire");
    let auths = server.recorded_auths();
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(auths[0].data.as_deref(), Some(expected.as_bytes()));
    std::env::remove_var("PULSAR_TEST_TOKEN_CX07");
}

#[tokio::test]
async fn missing_file_secret_fails_closed() {
    let reference = "file:/definitely/does/not/exist/token.txt";
    assert!(resolve_maybe_secret(reference)
        .unwrap_err()
        .to_string()
        .contains("file:"));
    assert_token_dispatch_err(reference, "file:").await;
}

#[tokio::test]
async fn missing_env_secret_fails_closed() {
    let reference = "env:PULSAR_DEFINITELY_UNSET_CX07_9F3A";
    assert!(resolve_maybe_secret(reference)
        .unwrap_err()
        .to_string()
        .contains("PULSAR_DEFINITELY_UNSET_CX07_9F3A"));
    assert_token_dispatch_err(reference, "PULSAR_DEFINITELY_UNSET_CX07_9F3A").await;
}

#[tokio::test]
async fn empty_and_whitespace_plain_tokens_fail_closed() {
    for bad in ["", "   \t\n  "] {
        assert_token_dispatch_err(bad, "empty").await;
    }
}

#[tokio::test]
async fn non_utf8_file_secret_fails_closed() {
    let dir = std::env::temp_dir().join(format!("pulsar-bad-utf8-cx07-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("bad.bin");
    std::fs::write(&path, [0xFF, 0xFE, 0xFD]).unwrap();
    let reference = format!("file:{}", path.display());
    assert!(resolve_maybe_secret(&reference).is_ok());
    assert_token_dispatch_err(reference, "UTF-8").await;
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn producer_cache_reuses_entries() {
    let server = LocalPulsarServer::start(None).await;
    let config = test_config(server.service_url(), PulsarAuth::None);
    let client = build_authenticated_client(&config)
        .await
        .expect("client builds");
    let pool = PulsarClientPool::new(client);

    let topic = "persistent://public/default/topic1";
    let producer1 = pool
        .get_or_create_producer(topic)
        .await
        .expect("first producer creation");
    let producer2 = pool
        .get_or_create_producer(topic)
        .await
        .expect("second producer lookup reuses cache");

    assert!(
        Arc::ptr_eq(&producer1, &producer2),
        "second lookup must return the cached producer Arc"
    );
    assert_eq!(pool.len().await, 1);
    assert_eq!(
        server.producer_creates(),
        1,
        "server must receive only one CommandProducer for a reused topic"
    );
}

#[tokio::test]
async fn producer_cache_evicts_lru_past_capacity() {
    let server = LocalPulsarServer::start(None).await;
    let config = test_config(server.service_url(), PulsarAuth::None);
    let client = build_authenticated_client(&config)
        .await
        .expect("client builds");
    let pool = PulsarClientPool::new(client);

    for i in 0..MAX_CACHED_PRODUCERS {
        let topic = format!("persistent://public/default/topic{i}");
        pool.get_or_create_producer(&topic)
            .await
            .expect("producer creation");
    }
    assert_eq!(pool.len().await, MAX_CACHED_PRODUCERS);

    // Touch topic0 so it becomes most recently used; topic1..topic5 are now oldest.
    let touched = "persistent://public/default/topic0";
    pool.get_or_create_producer(touched)
        .await
        .expect("touch topic0");

    for i in MAX_CACHED_PRODUCERS..MAX_CACHED_PRODUCERS + 5 {
        let topic = format!("persistent://public/default/topic{i}");
        pool.get_or_create_producer(&topic)
            .await
            .expect("producer creation past capacity");
    }

    assert_eq!(pool.len().await, MAX_CACHED_PRODUCERS);
    assert!(
        pool.contains_topic(touched).await,
        "recently used topic0 must stay in cache"
    );
    for evicted in 1..=5 {
        let topic = format!("persistent://public/default/topic{evicted}");
        assert!(
            !pool.contains_topic(&topic).await,
            "least recently used {topic} must be evicted"
        );
    }
}

#[tokio::test]
async fn reconnect_clears_cache() {
    let server = LocalPulsarServer::start(None).await;
    let config = test_config(server.service_url(), PulsarAuth::None);
    let client = build_authenticated_client(&config)
        .await
        .expect("client builds");
    let pool = PulsarClientPool::new(client);
    for i in 0..5 {
        let topic = format!("persistent://public/default/clear-topic{i}");
        pool.get_or_create_producer(&topic).await.unwrap();
    }
    assert_eq!(pool.len().await, 5);
    pool.clear().await;
    assert_eq!(pool.len().await, 0, "cache must be empty after clear()");

    // Production transport reconnect() drops cached client and producers so next send redials.
    let transport_server = LocalPulsarServer::start(None).await;
    let transport_cfg = test_config(transport_server.service_url(), PulsarAuth::None);
    let transport = DriverPulsarTransport::new(&transport_cfg).expect("transport builds");
    let topic = "persistent://public/default/reconnect-topic";

    transport
        .produce(topic, vec![sample_message(1)])
        .await
        .expect("initial produce succeeds");
    assert_eq!(transport_server.tcp_accepts(), 1);
    assert_eq!(transport_server.producer_creates(), 1);

    transport.reconnect().await.expect("reconnect succeeds");

    transport
        .produce(topic, vec![sample_message(2)])
        .await
        .expect("produce after reconnect succeeds");
    assert_eq!(
        transport_server.tcp_accepts(),
        2,
        "reconnect() must clear the client so the next send opens a fresh TCP connection"
    );
    assert_eq!(
        transport_server.producer_creates(),
        2,
        "reconnect() must clear cached producers so the next send creates a fresh producer"
    );
}

#[tokio::test]
async fn send_error_evicts_producer() {
    let server = LocalPulsarServer::start(None).await;
    let config = test_config(server.service_url(), PulsarAuth::None);
    let transport = DriverPulsarTransport::new(&config).expect("transport builds");
    let topic = "persistent://public/default/evict-topic";

    transport
        .produce(topic, vec![sample_message(1)])
        .await
        .expect("first produce succeeds");
    assert_eq!(server.producer_creates(), 1);
    assert_eq!(server.sends(), 1);

    server.arm_fail_next_send();
    let err = transport
        .produce(topic, vec![sample_message(2)])
        .await
        .expect_err("injected send error must fail produce");
    assert!(matches!(err, ConnectorError::Connection(_)));
    assert_eq!(server.sends(), 2);

    transport
        .produce(topic, vec![sample_message(3)])
        .await
        .expect("produce after send error recreates producer and succeeds");
    assert_eq!(
        server.producer_creates(),
        2,
        "send error must evict the cached producer so the next send recreates it"
    );
    assert_eq!(server.sends(), 3);
}

#[tokio::test]
async fn no_per_send_tcp_probe_against_local_listener() {
    let server = LocalPulsarServer::start(None).await;
    let config = test_config(server.service_url(), PulsarAuth::None);
    let transport = DriverPulsarTransport::new(&config).expect("transport builds");
    let topic = "persistent://public/default/no-probe-topic";

    for seq in 1..=5 {
        transport
            .produce(topic, vec![sample_message(seq)])
            .await
            .expect("cached produce succeeds");
    }

    assert_eq!(server.sends(), 5);
    assert_eq!(server.producer_creates(), 1);
    assert_eq!(
        server.tcp_accepts(),
        1,
        "cached sends must perform zero per-send TcpStream::connect probes"
    );
}

#[tokio::test]
async fn parse_service_url_accepts_pulsar_scheme() {
    let endpoint = parse_service_url("pulsar://127.0.0.1:6650").unwrap();
    assert_eq!(endpoint.host, "127.0.0.1");
    assert_eq!(endpoint.port, 6650);
}

#[tokio::test]
async fn parse_service_url_accepts_http_and_driver_rejects_it() {
    let endpoint = parse_service_url("http://127.0.0.1:8080").unwrap();
    assert_eq!(endpoint.host, "127.0.0.1");
    assert_eq!(endpoint.port, 8080);

    let bad = parse_service_url("kafka://127.0.0.1:9092");
    assert!(bad.is_err());
    assert!(bad
        .unwrap_err()
        .to_string()
        .contains("pulsar service_url scheme must be pulsar:// or http(s)://, got \"kafka\""));

    let config = test_config("http://127.0.0.1:8080", PulsarAuth::None);
    let err = build_authenticated_client(&config)
        .await
        .err()
        .expect("binary driver must reject http:// service_url");
    assert!(
        matches!(err, ConnectorError::Dispatch(ref msg) if msg.contains("pulsar://")),
        "expected Dispatch error naming pulsar://, got: {err:?}"
    );
}

#[tokio::test]
async fn unreadable_empty_and_whitespace_secret_refs_fail_closed() {
    let dir = std::env::temp_dir().join(format!("pulsar-secret-edges-cx07-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();

    // Unreadable file: path (directory) fails closed with Dispatch.
    assert_token_dispatch_err(format!("file:{}", dir.display()), "file:").await;

    // Empty and whitespace-only file: secrets fail closed with Dispatch.
    for (name, content) in [("empty.txt", ""), ("ws.txt", "  \t\r\n\n")] {
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        assert_token_dispatch_err(format!("file:{}", path.display()), "empty").await;
    }
    std::fs::remove_dir_all(&dir).ok();

    // Empty and whitespace-only env: secrets fail closed with Dispatch.
    for (var, val) in [
        ("PULSAR_CX07_EMPTY_ENV", ""),
        ("PULSAR_CX07_WS_ENV", " \t\n "),
    ] {
        std::env::set_var(var, val);
        assert_token_dispatch_err(format!("env:{var}"), "empty").await;
        std::env::remove_var(var);
    }
}

#[tokio::test]
async fn plain_token_passes_through_verbatim() {
    let expected = "plain-jwt-token \n";
    let server = LocalPulsarServer::start(Some(expected)).await;
    build_authenticated_client(&token_config(server.service_url(), expected))
        .await
        .expect("plain token passes through verbatim");
    let auths = server.recorded_auths();
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(auths[0].data.as_deref(), Some(expected.as_bytes()));
}
