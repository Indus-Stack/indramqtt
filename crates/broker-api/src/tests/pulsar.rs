use super::*;

/// Protobuf helpers for the MV-03a Pulsar fake: varint fields and
/// length-delimited fields with real PulsarApi field numbers.
#[cfg(test)]
fn mv03a_pb_varint(field: u32, value: u64, out: &mut Vec<u8>) {
    let mut tag = u64::from(field) << 3;
    loop {
        let mut byte = (tag & 0x7F) as u8;
        tag >>= 7;
        if tag != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if tag == 0 {
            break;
        }
    }
    let mut value = value;
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

#[cfg(test)]
fn mv03a_pb_string(field: u32, value: &str, out: &mut Vec<u8>) {
    let mut tag = (u64::from(field) << 3) | 2;
    loop {
        let mut byte = (tag & 0x7F) as u8;
        tag >>= 7;
        if tag != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if tag == 0 {
            break;
        }
    }
    let mut len = value.len() as u64;
    loop {
        let mut byte = (len & 0x7F) as u8;
        len >>= 7;
        if len != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
    out.extend_from_slice(value.as_bytes());
}

#[cfg(test)]
fn mv03a_pb_sub(field: u32, body: &[u8], out: &mut Vec<u8>) {
    mv03a_pb_string(field, "", out);
    out.truncate(out.len() - 1);
    let mut len = body.len() as u64;
    loop {
        let mut byte = (len & 0x7F) as u8;
        len >>= 7;
        if len != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
}

/// Scan one protobuf command for a varint field value.
#[cfg(test)]
fn mv03a_pb_find_varint(command: &[u8], want: u32) -> Option<u64> {
    let mut pos = 0;
    while pos < command.len() {
        let (tag, used) = mv03a_pb_read_varint(&command[pos..])?;
        pos += used;
        let field = (tag >> 3) as u32;
        let wire = (tag & 0x07) as u32;
        match wire {
            0 => {
                let (value, used) = mv03a_pb_read_varint(&command[pos..])?;
                if field == want {
                    return Some(value);
                }
                pos += used;
            }
            2 => {
                let (len, used) = mv03a_pb_read_varint(&command[pos..])?;
                pos += used;
                pos += len as usize;
            }
            1 => pos += 8,
            5 => pos += 4,
            _ => return None,
        }
    }
    None
}

#[cfg(test)]
fn mv03a_pb_read_varint(buf: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for (index, byte) in buf.iter().enumerate() {
        value |= ((byte & 0x7F) as u64) << shift;
        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
    None
}

/// Scan one protobuf command for a length-delimited field.
#[cfg(test)]
fn mv03a_pb_find_bytes(command: &[u8], want: u32) -> Option<&[u8]> {
    let mut pos = 0;
    while pos < command.len() {
        let (tag, used) = mv03a_pb_read_varint(&command[pos..])?;
        pos += used;
        let field = (tag >> 3) as u32;
        let wire = (tag & 0x07) as u32;
        match wire {
            0 => {
                let (_, used) = mv03a_pb_read_varint(&command[pos..])?;
                pos += used;
            }
            2 => {
                let (len, used) = mv03a_pb_read_varint(&command[pos..])?;
                pos += used;
                if field == want {
                    return Some(&command[pos..pos + len as usize]);
                }
                pos += len as usize;
            }
            1 => pos += 8,
            5 => pos += 4,
            _ => return None,
        }
    }
    None
}

/// Wrap one command in a Pulsar frame: total size, command size,
/// command bytes.
#[cfg(test)]
fn mv03a_pulsar_frame(command: &[u8]) -> Vec<u8> {
    let mut frame = ((command.len() + 4) as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(&(command.len() as u32).to_be_bytes());
    frame.extend_from_slice(command);
    frame
}

/// Read one Pulsar frame: total size, command size, command bytes,
/// plus the optional message payload after the magic.
#[cfg(test)]
async fn mv03a_pulsar_read_frame(
    stream: &mut tokio::net::TcpStream,
) -> Option<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut total = [0u8; 4];
    // A closed client socket ends the fake connection, as a real
    // broker ends it: stop the task instead of panicking.
    stream.read_exact(&mut total).await.ok()?;
    let total = u32::from_be_bytes(total) as usize;
    if total < 4 {
        return None;
    }
    let mut command_size = [0u8; 4];
    stream.read_exact(&mut command_size).await.ok()?;
    let command_size = u32::from_be_bytes(command_size) as usize;
    if command_size > total - 4 {
        return None;
    }
    let mut command = vec![0u8; command_size];
    stream.read_exact(&mut command).await.ok()?;
    let mut rest = vec![0u8; total - 4 - command_size];
    if !rest.is_empty() {
        stream.read_exact(&mut rest).await.ok()?;
    }
    // Split metadata and payload after the 0x0E01 magic.
    if rest.len() > 10 && rest[0] == 0x0E && rest[1] == 0x01 {
        let checksum_len = 4;
        let meta_len = u32::from_be_bytes([
            rest[2 + checksum_len],
            rest[3 + checksum_len],
            rest[4 + checksum_len],
            rest[5 + checksum_len],
        ]) as usize;
        let meta_start = 2 + checksum_len + 4;
        if meta_start + meta_len > rest.len() {
            return None;
        }
        let metadata = rest[meta_start..meta_start + meta_len].to_vec();
        let payload = rest[meta_start + meta_len..].to_vec();
        Some((command, metadata, payload))
    } else {
        Some((command, Vec::new(), rest))
    }
}

/// One captured Pulsar message of the MV-03a Pulsar fake.
#[derive(Clone)]
#[cfg(test)]
struct Mv03aPulsarMessage {
    topic_path: String,
    payload: Vec<u8>,
    partition_key: Option<String>,
    properties: Vec<(String, String)>,
}

/// Recorded `CommandConnect` auth metadata observed by the fake server.
#[derive(Clone, Debug)]
#[cfg(test)]
struct Mv03aPulsarAuth {
    method: Option<String>,
    data: Option<Vec<u8>>,
}

/// Minimal Pulsar broker for the MV-03a delivery tests: answers
/// Connect, PartitionedMetadata (zero partitions), Lookup
/// (Connect to self), Producer and Send with canned receipts.
/// The test asserts the topic path, the payload, the partition
/// key and the properties on the wire.
#[cfg(test)]
struct Mv03aPulsarFake {
    port: u16,
    received: std::sync::Arc<std::sync::Mutex<Vec<Mv03aPulsarMessage>>>,
    auths: std::sync::Arc<std::sync::Mutex<Vec<Mv03aPulsarAuth>>>,
    error_sends: std::sync::Arc<std::sync::Mutex<bool>>,
    _task: tokio::task::JoinHandle<()>,
    connections: std::sync::Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

#[cfg(test)]
impl Drop for Mv03aPulsarFake {
    #[cfg(test)]
    fn drop(&mut self) {
        // Stop the listener and every accepted connection. A
        // dropped fake must refuse the next publish, as a stopped
        // server does. Finished handles are not kept.
        self._task.abort();
        let mut connections = self.connections.lock().expect("fake tracks connections");
        for connection in connections.drain(..) {
            connection.abort();
        }
    }
}

#[cfg(test)]
impl Mv03aPulsarFake {
    #[cfg(test)]
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake");
        Self::serve(listener, None).await
    }

    #[cfg(test)]
    async fn start_with_token(expected_token: &str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake");
        Self::serve(listener, Some(expected_token.to_string())).await
    }

    #[cfg(test)]
    async fn start_on(port: u16) -> Self {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("rebind fake");
        Self::serve(listener, None).await
    }

    #[cfg(test)]
    async fn serve(listener: tokio::net::TcpListener, expected_token: Option<String>) -> Self {
        use tokio::io::AsyncWriteExt;
        let port = listener.local_addr().expect("fake addr").port();
        let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let auths = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let error_sends = std::sync::Arc::new(std::sync::Mutex::new(false));
        let connections: std::sync::Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let task_connections = std::sync::Arc::clone(&connections);
        let task_received = std::sync::Arc::clone(&received);
        let task_auths = std::sync::Arc::clone(&auths);
        let task_errors = std::sync::Arc::clone(&error_sends);
        let task_expected = std::sync::Arc::new(expected_token);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let received = std::sync::Arc::clone(&task_received);
                let auths = std::sync::Arc::clone(&task_auths);
                let error_sends = std::sync::Arc::clone(&task_errors);
                let expected_token = std::sync::Arc::clone(&task_expected);
                let connection = tokio::spawn(async move {
                    let mut stream = stream;
                    let mut last_topic = String::new();
                    // BaseCommand helpers, real PulsarApi numbers:
                    // type field 1; Connect 2; Connected 3; Producer
                    // 5; Send 6; SendReceipt 7; ProducerSuccess 17;
                    // Ping 18; Pong 19; PartitionedMetadata 21 and
                    // its response 22; Lookup 23 and its response 24.
                    let command = |message_type: u64, body: &[u8]| {
                        let mut command = Vec::new();
                        mv03a_pb_varint(1, message_type, &mut command);
                        command.extend_from_slice(body);
                        command
                    };
                    loop {
                        let Some((frame, metadata, payload)) =
                            mv03a_pulsar_read_frame(&mut stream).await
                        else {
                            break;
                        };
                        let message_type =
                            mv03a_pb_find_varint(&frame, 1).expect("command carries a type");
                        match message_type as u32 {
                            2 => {
                                // Connect: record and optionally verify token auth.
                                let connect_inner = mv03a_pb_find_bytes(&frame, 2).unwrap_or(&[]);
                                let method = mv03a_pb_find_bytes(connect_inner, 5)
                                    .map(|b| String::from_utf8_lossy(b).into_owned());
                                let data =
                                    mv03a_pb_find_bytes(connect_inner, 3).map(<[u8]>::to_vec);
                                auths
                                    .lock()
                                    .expect("fake records auth")
                                    .push(Mv03aPulsarAuth {
                                        method: method.clone(),
                                        data: data.clone(),
                                    });
                                if let Some(expected) = expected_token.as_deref() {
                                    let ok = method.as_deref() == Some("token")
                                        && data.as_deref() == Some(expected.as_bytes());
                                    if !ok {
                                        break;
                                    }
                                }
                                let mut body = Vec::new();
                                mv03a_pb_string(1, "pulsar-fake-3.0", &mut body);
                                mv03a_pb_varint(2, 12, &mut body);
                                let frame = command(3, &{
                                    let mut connected = Vec::new();
                                    mv03a_pb_sub(3, &body, &mut connected);
                                    connected
                                });
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes connected");
                            }
                            21 => {
                                // PartitionedMetadata: zero
                                // partitions for a plain topic.
                                let inner = mv03a_pb_find_bytes(&frame, 21)
                                    .expect("partitioned metadata body");
                                let request_id =
                                    mv03a_pb_find_varint(inner, 2).expect("request id");
                                let mut body = Vec::new();
                                mv03a_pb_varint(1, 0, &mut body);
                                mv03a_pb_varint(2, request_id, &mut body);
                                mv03a_pb_varint(3, 0, &mut body);
                                let mut response = Vec::new();
                                mv03a_pb_sub(22, &body, &mut response);
                                let frame = command(22, &response);
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes partitioned metadata");
                            }
                            23 => {
                                // Lookup: Connect to this fake.
                                let inner = mv03a_pb_find_bytes(&frame, 23).expect("lookup body");
                                let request_id =
                                    mv03a_pb_find_varint(inner, 2).expect("request id");
                                let mut body = Vec::new();
                                mv03a_pb_string(
                                    1,
                                    &format!("pulsar://127.0.0.1:{port}"),
                                    &mut body,
                                );
                                mv03a_pb_varint(3, 1, &mut body);
                                mv03a_pb_varint(4, request_id, &mut body);
                                mv03a_pb_varint(5, 1, &mut body);
                                let mut response = Vec::new();
                                mv03a_pb_sub(24, &body, &mut response);
                                let frame = command(24, &response);
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes lookup");
                            }
                            5 => {
                                // Producer: success with the name.
                                let inner = mv03a_pb_find_bytes(&frame, 5).expect("producer body");
                                let request_id =
                                    mv03a_pb_find_varint(inner, 3).expect("request id");
                                if let Some(topic) = mv03a_pb_find_bytes(inner, 1) {
                                    last_topic = String::from_utf8_lossy(topic).to_string();
                                }
                                let mut body = Vec::new();
                                mv03a_pb_varint(1, request_id, &mut body);
                                mv03a_pb_string(2, "pulsar-fake-producer", &mut body);
                                let mut response = Vec::new();
                                mv03a_pb_sub(17, &body, &mut response);
                                let frame = command(17, &response);
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes producer success");
                            }
                            6 => {
                                // Send: capture the message, answer
                                // the receipt - or an armed
                                // authorization error.
                                let inner = mv03a_pb_find_bytes(&frame, 6).expect("send body");
                                let producer_id =
                                    mv03a_pb_find_varint(inner, 1).expect("producer id");
                                let sequence_id =
                                    mv03a_pb_find_varint(inner, 2).expect("sequence id");
                                if *error_sends.lock().expect("fake reads") {
                                    let mut body = Vec::new();
                                    mv03a_pb_varint(1, producer_id, &mut body);
                                    mv03a_pb_varint(2, sequence_id, &mut body);
                                    mv03a_pb_varint(3, 4, &mut body);
                                    let mut response = Vec::new();
                                    mv03a_pb_sub(8, &body, &mut response);
                                    let frame = command(8, &response);
                                    stream
                                        .write_all(&mv03a_pulsar_frame(&frame))
                                        .await
                                        .expect("fake writes send error");
                                    continue;
                                }
                                let mut properties = Vec::new();
                                let mut cursor = 0;
                                while let Some((tag, used)) =
                                    mv03a_pb_read_varint(&metadata[cursor..])
                                {
                                    cursor += used;
                                    let field = (tag >> 3) as u32;
                                    let wire = (tag & 0x07) as u32;
                                    if wire != 2 {
                                        if wire == 0 {
                                            let (_, used) =
                                                mv03a_pb_read_varint(&metadata[cursor..])
                                                    .expect("metadata varint");
                                            cursor += used;
                                        } else {
                                            break;
                                        }
                                        continue;
                                    }
                                    let (len, used) = mv03a_pb_read_varint(&metadata[cursor..])
                                        .expect("metadata length");
                                    cursor += used;
                                    let bytes = &metadata[cursor..cursor + len as usize];
                                    cursor += len as usize;
                                    if field == 4 {
                                        // properties: repeated KeyValue.
                                        let key = mv03a_pb_find_bytes(bytes, 1)
                                            .map(|b| String::from_utf8_lossy(b).to_string());
                                        let value = mv03a_pb_find_bytes(bytes, 2)
                                            .map(|b| String::from_utf8_lossy(b).to_string());
                                        if let (Some(key), Some(value)) = (key, value) {
                                            properties.push((key, value));
                                        }
                                    }
                                }
                                let partition_key = mv03a_pb_find_bytes(&metadata, 6)
                                    .map(|b| String::from_utf8_lossy(b).to_string());
                                // The topic path stays in the fake:
                                // the driver opens one producer per
                                // path before it sends.
                                received
                                    .lock()
                                    .expect("fake records")
                                    .push(Mv03aPulsarMessage {
                                        topic_path: last_topic.clone(),
                                        payload,
                                        partition_key,
                                        properties,
                                    });
                                let mut body = Vec::new();
                                mv03a_pb_varint(1, producer_id, &mut body);
                                mv03a_pb_varint(2, sequence_id, &mut body);
                                let mut response = Vec::new();
                                mv03a_pb_sub(7, &body, &mut response);
                                let frame = command(7, &response);
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes receipt");
                            }
                            18 => {
                                // Ping: Pong.
                                let frame = command(19, &[]);
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes pong");
                            }
                            other @ 15 | other @ 16 => {
                                // Close producer or consumer: answer
                                // success. The driver sends this on
                                // cleanup. A real broker answers it.
                                let inner = mv03a_pb_find_bytes(&frame, other).unwrap_or(&[]);
                                let request_id = mv03a_pb_find_varint(inner, 2).unwrap_or(0);
                                let mut body = Vec::new();
                                mv03a_pb_varint(1, request_id, &mut body);
                                let mut response = Vec::new();
                                mv03a_pb_sub(13, &body, &mut response);
                                let frame = command(13, &response);
                                stream
                                    .write_all(&mv03a_pulsar_frame(&frame))
                                    .await
                                    .expect("fake writes close success");
                            }
                            other => panic!("fake speaks no pulsar command {other}"),
                        }
                    }
                });
                let mut tracked = task_connections.lock().expect("fake tracks connections");
                tracked.retain(|connection| !connection.is_finished());
                tracked.push(connection);
            }
        });
        Self {
            port,
            received,
            auths,
            error_sends,
            _task: task,
            connections,
        }
    }

    #[cfg(test)]
    fn recorded_auths(&self) -> Vec<Mv03aPulsarAuth> {
        self.auths.lock().expect("fake reads auth").clone()
    }

    #[cfg(test)]
    fn arm_error_sends(&self) {
        *self.error_sends.lock().expect("fake arms") = true;
    }

    #[cfg(test)]
    async fn wait_for(&self, count: usize) -> Vec<Mv03aPulsarMessage> {
        for _ in 0..300 {
            let got = self.received.lock().expect("fake reads").clone();
            if got.len() >= count {
                return got;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!(
            "pulsar fake got {} messages, wanted {count}",
            self.received.lock().expect("fake reads").len()
        );
    }
}

#[tokio::test]
async fn mv03a_pulsar_delivers_keyed_messages_and_counts_a_send_error() {
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let dir = unique_data_dir("mv03a-pulsar");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let fake = Mv03aPulsarFake::start().await;
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;
    let servers = format!("pulsar://127.0.0.1:{}", fake.port);

    let (status, _) = server
        .post_auth(
            "/api/v1/connectors",
            json!({"type": "pulsar", "name": "mv03a-pu", "servers": servers}),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({"type": "pulsar", "name": "mv03a-pu-token",
                       "servers": servers, "authentication": "token"}),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "bare-string \"token\" authentication is refused: {body}"
    );
    assert!(
        body["message"]
            .as_str()
            .unwrap_or("")
            .contains("authentication"),
        "{body}"
    );
    let (status, _) = server
        .post_auth(
            "/api/v1/actions",
            json!({"type": "pulsar", "name": "mv03a-pu-act",
                       "connector": "mv03a-pu",
                       "parameters": {"pulsar_topic": "events",
                                      "message": {"key": "${client_id}"},
                                      "strategy": "key_dispatch"}}),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    let (status, _) = server
        .post_auth(
            "/api/v1/rules",
            json!({"id": "mv03a-pu-rule", "name": "mv03a-pu-rule",
                       "sql": "SELECT * FROM \"mv03a/pulsar\"", "actions": ["mv03a-pu-act"]}),
            &token,
        )
        .await;
    assert_eq!(status, 201);

    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    let got = fake.wait_for(1).await;
    assert_eq!(got[0].topic_path, "persistent://public/default/events");
    assert_eq!(got[0].payload, br#"{"client_id":"edge-3"}"#.to_vec());
    assert_eq!(got[0].partition_key.as_deref(), Some("edge-3"));
    assert!(
        got[0]
            .properties
            .iter()
            .any(|(key, value)| key == "mqtt_topic" && value == "mv03a/pulsar"),
        "broker properties ride along: {:?}",
        got[0].properties
    );
    mv02b_wait_success(&server, &token, "mv03a-pu-act", 1).await;

    let (status, _) = server
        .put_auth(
            "/api/v1/actions/mv03a-pu-act",
            json!({"type": "pulsar", "name": "mv03a-pu-act",
                       "connector": "mv03a-pu",
                       "parameters": {"pulsar_topic": "events2",
                                      "message": {"key": "${client_id}"},
                                      "strategy": "key_dispatch"}}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    let got = fake.wait_for(2).await;
    assert_eq!(got[1].topic_path, "persistent://public/default/events2");
    mv02b_wait_success(&server, &token, "mv03a-pu-act", 2).await;

    let (status, body) = server
        .put_auth(
            "/api/v1/actions/mv03a-pu-act",
            json!({"type": "pulsar", "name": "mv03a-pu-act",
                       "connector": "mv03a-pu",
                       "parameters": {"pulsar_topic": "events2", "strategy": "bogus"}}),
            &token,
        )
        .await;
    assert_eq!(status, 400, "an unknown strategy refuses: {body}");
    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    let got = fake.wait_for(3).await;
    assert_eq!(
        got[2].topic_path, "persistent://public/default/events2",
        "the refused update keeps the old target"
    );
    mv02b_wait_success(&server, &token, "mv03a-pu-act", 3).await;

    let down_port = fake.port;
    drop(fake);
    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    mv03a_wait_failed(&server, &token, "mv03a-pu-act", 1).await;
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let fake = Mv03aPulsarFake::start_on(down_port).await;
    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    let got = fake.wait_for(1).await;
    assert_eq!(got[0].payload, br#"{"client_id":"edge-3"}"#.to_vec());
    mv02b_wait_success(&server, &token, "mv03a-pu-act", 4).await;

    // A broker send error counts one failed forward after the
    // driver retries exhaust.
    fake.arm_error_sends();
    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    mv03a_wait_failed(&server, &token, "mv03a-pu-act", 2).await;

    // A connector update through the production entry keeps delivery.
    let (status, _) = server
        .put_auth(
            "/api/v1/connectors/mv03a-pu",
            json!({"type": "pulsar", "name": "mv03a-pu",
                       "servers": format!("pulsar://127.0.0.1:{}", fake.port)}),
            &token,
        )
        .await;
    assert_eq!(status, 200);
    // A broker restart keeps the stored connector and delivery resumes.
    let restart_port = fake.port;
    drop(fake);
    drop(server);
    drop(registry);
    let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("reload data dir"));
    let (server, _state) = TestServer::start_with_registry(reloaded).await;
    // The restart keeps the changed password. Use it.
    let (status, body) = server
        .post(
            "/api/v1/login",
            json!({"username": "admin", "password": "Adm1n-test-pass!"}),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(body["must_change_password"], json!(false));
    let token = body["token"].as_str().expect("login token").to_string();
    let (status, _) = server.get_auth("/api/v1/connectors/mv03a-pu", &token).await;
    assert_eq!(status, 200, "stored connector survives the restart");
    let fake = Mv03aPulsarFake::start_on(restart_port).await;
    mv02b_publish(
        &server,
        &token,
        "mv03a/pulsar",
        "{\"client_id\":\"edge-3\"}",
    )
    .await;
    let got = fake.wait_for(1).await;
    assert_eq!(got[0].topic_path, "persistent://public/default/events2");
    mv02b_wait_success(&server, &token, "mv03a-pu-act", 1).await;
    drop(_state);
    drop(server);
    std::fs::remove_dir_all(&dir).ok();
}

/// Verify Pulsar token auth through the v5 HTTP API (`/api/v1/connectors` and
/// `/api/v1/actions`) and confirm wire token delivery through rules.
#[tokio::test]
async fn cx07_pulsar_token_auth_http_api() {
    let _connector_guard = CONNECTOR_TEST_SERIAL.lock().await;
    let dir = unique_data_dir("cx07-pulsar-http");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;

    // 1. Plain token auth creates connector and action and delivers authenticated traffic.
    let fake_plain = Mv03aPulsarFake::start_with_token("cx07-plain-jwt").await;
    let plain_servers = format!("pulsar://127.0.0.1:{}", fake_plain.port);
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-plain",
                "servers": plain_servers,
                "authentication": {"type": "token", "token": "cx07-plain-jwt"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "plain token connector must create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "type": "pulsar",
                "name": "cx07-act-plain",
                "connector": "cx07-pu-plain",
                "parameters": {"pulsar_topic": "plain-events"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "plain token action must create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "id": "cx07-rule-plain",
                "name": "cx07-rule-plain",
                "sql": "SELECT * FROM \"cx07/plain\"",
                "actions": ["cx07-act-plain"]
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "plain token rule must create: {body}");
    mv02b_publish(&server, &token, "cx07/plain", "{\"v\":1}").await;
    let got = fake_plain.wait_for(1).await;
    assert_eq!(
        got[0].topic_path,
        "persistent://public/default/plain-events"
    );
    let auths = fake_plain.recorded_auths();
    assert!(!auths.is_empty(), "fake must observe Connect auth");
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(auths[0].data.as_deref(), Some(b"cx07-plain-jwt".as_slice()));

    // 2. file: secret ref trims trailing CR/LF and never double-resolves secret text.
    let secret_dir = dir.join("secrets");
    std::fs::create_dir_all(&secret_dir).unwrap();
    let tok_file = secret_dir.join("pulsar.tok");
    std::fs::write(&tok_file, "env:CX07_NOT_DOUBLE_RESOLVED\r\n").unwrap();
    let fake_file = Mv03aPulsarFake::start_with_token("env:CX07_NOT_DOUBLE_RESOLVED").await;
    let file_servers = format!("pulsar://127.0.0.1:{}", fake_file.port);
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-file",
                "servers": file_servers,
                "authentication": {"type": "token", "token": format!("file:{}", tok_file.display())}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "file: token connector must create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "type": "pulsar",
                "name": "cx07-act-file",
                "connector": "cx07-pu-file",
                "parameters": {"pulsar_topic": "file-events"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "file: token action must create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "id": "cx07-rule-file",
                "name": "cx07-rule-file",
                "sql": "SELECT * FROM \"cx07/file\"",
                "actions": ["cx07-act-file"]
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "file: token rule must create: {body}");
    mv02b_publish(&server, &token, "cx07/file", "{\"v\":2}").await;
    let got = fake_file.wait_for(1).await;
    assert_eq!(got[0].topic_path, "persistent://public/default/file-events");
    let auths = fake_file.recorded_auths();
    assert!(!auths.is_empty());
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(
        auths[0].data.as_deref(),
        Some(b"env:CX07_NOT_DOUBLE_RESOLVED".as_slice())
    );

    // 3. env: secret ref keeps trailing LF verbatim and delivers authenticated traffic.
    std::env::set_var("CX07_HTTP_PULSAR_ENV_TOK", "cx07-env-jwt\n");
    let fake_env = Mv03aPulsarFake::start_with_token("cx07-env-jwt\n").await;
    let env_servers = format!("pulsar://127.0.0.1:{}", fake_env.port);
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-env",
                "servers": env_servers,
                "authentication": {"type": "token", "token": "env:CX07_HTTP_PULSAR_ENV_TOK"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "env: token connector must create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            json!({
                "type": "pulsar",
                "name": "cx07-act-env",
                "connector": "cx07-pu-env",
                "parameters": {"pulsar_topic": "env-events"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "env: token action must create: {body}");
    let (status, body) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "id": "cx07-rule-env",
                "name": "cx07-rule-env",
                "sql": "SELECT * FROM \"cx07/env\"",
                "actions": ["cx07-act-env"]
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "env: token rule must create: {body}");
    mv02b_publish(&server, &token, "cx07/env", "{\"v\":3}").await;
    let got = fake_env.wait_for(1).await;
    assert_eq!(got[0].topic_path, "persistent://public/default/env-events");
    let auths = fake_env.recorded_auths();
    assert!(!auths.is_empty());
    assert_eq!(auths[0].method.as_deref(), Some("token"));
    assert_eq!(auths[0].data.as_deref(), Some(b"cx07-env-jwt\n".as_slice()));
    std::env::remove_var("CX07_HTTP_PULSAR_ENV_TOK");

    // 4. {"type":"none"} creates and PUT /api/v1/connectors/:id validates updates.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-none",
                "servers": plain_servers,
                "authentication": {"type": "none"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "none auth object must create: {body}");
    let (status, body) = server
        .put_auth(
            "/api/v1/connectors/cx07-pu-none",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-none",
                "servers": plain_servers,
                "authentication": {"type": "token", "token": "cx07-updated-jwt"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 200, "valid token update must succeed: {body}");
    for bad_auth in [
        json!({"type": "token", "token": ""}),
        json!({"type": "basic"}),
        json!("token"),
    ] {
        let (status, body) = server
            .put_auth(
                "/api/v1/connectors/cx07-pu-none",
                json!({
                    "type": "pulsar",
                    "name": "cx07-pu-none",
                    "servers": plain_servers,
                    "authentication": bad_auth
                }),
                &token,
            )
            .await;
        assert_eq!(status, 400, "bad update auth must fail: {body}");
        assert_eq!(body["code"], json!("BAD_REQUEST"), "{body}");
    }

    // 5. Invalid and unresolvable auth forms return HTTP 400 BAD_REQUEST on POST /api/v1/connectors.
    let bad_utf8_file = secret_dir.join("bad-utf8.bin");
    std::fs::write(&bad_utf8_file, [0xFF, 0xFE, 0xFD]).unwrap();
    let empty_file = secret_dir.join("empty.tok");
    std::fs::write(&empty_file, "  \r\n").unwrap();
    std::env::set_var("CX07_HTTP_EMPTY_ENV", " \t\n ");
    let bad_connector_auths = [
        ("bare-token", json!("token")),
        ("basic", json!({"type": "basic"})),
        ("missing-token", json!({"type": "token"})),
        ("empty-token", json!({"type": "token", "token": ""})),
        ("ws-token", json!({"type": "token", "token": "  \t\n"})),
        (
            "missing-file",
            json!({"type": "token", "token": "file:/definitely/missing/cx07.tok"}),
        ),
        (
            "dir-file",
            json!({"type": "token", "token": format!("file:{}", secret_dir.display())}),
        ),
        (
            "bad-utf8-file",
            json!({"type": "token", "token": format!("file:{}", bad_utf8_file.display())}),
        ),
        (
            "empty-file",
            json!({"type": "token", "token": format!("file:{}", empty_file.display())}),
        ),
        (
            "missing-env",
            json!({"type": "token", "token": "env:CX07_HTTP_UNSET_9F3A"}),
        ),
        (
            "empty-env",
            json!({"type": "token", "token": "env:CX07_HTTP_EMPTY_ENV"}),
        ),
    ];
    for (suffix, bad_auth) in bad_connector_auths {
        let (status, body) = server
            .post_auth(
                "/api/v1/connectors",
                json!({
                    "type": "pulsar",
                    "name": format!("cx07-bad-{suffix}"),
                    "servers": plain_servers,
                    "authentication": bad_auth
                }),
                &token,
            )
            .await;
        assert_eq!(status, 400, "case {suffix} must return 400: {body}");
        assert_eq!(
            body["code"],
            json!("BAD_REQUEST"),
            "case {suffix} must return BAD_REQUEST: {body}"
        );
    }
    std::env::remove_var("CX07_HTTP_EMPTY_ENV");

    // 6. POST /api/v1/actions returns HTTP 400 BAD_REQUEST (not ALREADY_EXISTS) when
    // the referenced connector secret becomes empty, non-UTF-8, missing, or unreadable.
    let mut_file = secret_dir.join("rotatable.tok");
    std::fs::write(&mut_file, "initial-valid-token\n").unwrap();
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-mut-file",
                "servers": plain_servers,
                "authentication": {"type": "token", "token": format!("file:{}", mut_file.display())}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "mutable file connector must create: {body}");

    for (name, action_fn) in [
        ("cx07-act-empty-file", 0u8),
        ("cx07-act-utf8-file", 1u8),
        ("cx07-act-missing-file", 2u8),
        ("cx07-act-dir-file", 3u8),
    ] {
        match action_fn {
            0 => std::fs::write(&mut_file, "  \r\n").unwrap(),
            1 => std::fs::write(&mut_file, [0xFF, 0xFE]).unwrap(),
            2 => std::fs::remove_file(&mut_file).unwrap(),
            _ => std::fs::create_dir_all(&mut_file).unwrap(),
        }
        let (status, body) = server
            .post_auth(
                "/api/v1/actions",
                json!({
                    "type": "pulsar",
                    "name": name,
                    "connector": "cx07-pu-mut-file",
                    "parameters": {"pulsar_topic": "events"}
                }),
                &token,
            )
            .await;
        assert_eq!(status, 400, "action {name} must return 400: {body}");
        assert_eq!(body["code"], json!("BAD_REQUEST"), "{body}");
    }

    std::env::set_var("CX07_ACTION_MUT_ENV", "initial-env-token");
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            json!({
                "type": "pulsar",
                "name": "cx07-pu-mut-env",
                "servers": plain_servers,
                "authentication": {"type": "token", "token": "env:CX07_ACTION_MUT_ENV"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "mutable env connector must create: {body}");

    for (name, val) in [
        ("cx07-act-ws-env", Some("   ")),
        ("cx07-act-unset-env", None),
    ] {
        match val {
            Some(v) => std::env::set_var("CX07_ACTION_MUT_ENV", v),
            None => std::env::remove_var("CX07_ACTION_MUT_ENV"),
        }
        let (status, body) = server
            .post_auth(
                "/api/v1/actions",
                json!({
                    "type": "pulsar",
                    "name": name,
                    "connector": "cx07-pu-mut-env",
                    "parameters": {"pulsar_topic": "events"}
                }),
                &token,
            )
            .await;
        assert_eq!(status, 400, "action {name} must return 400: {body}");
        assert_eq!(body["code"], json!("BAD_REQUEST"), "{body}");
    }

    drop(fake_plain);
    drop(fake_file);
    drop(fake_env);
    drop(_state);
    drop(server);
    drop(registry);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn mn31_pulsar_post_schema_exposes_token_authentication_http() {
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (status, raw_body) = server.get_auth("/api/v1/schemas/pulsar.post", &token).await;
    assert_eq!(
        status, 200,
        "GET /api/v1/schemas/pulsar.post must return 200: {raw_body}"
    );
    let schema_text = raw_body
        .as_str()
        .expect("schema response body must be a JSON string");
    let schema: Value =
        serde_json::from_str(schema_text).expect("schema body string must parse as JSON");

    let auth = &schema["properties"]["authentication"];
    assert_eq!(auth["type"], json!("object"));
    assert_eq!(auth["properties"]["type"]["type"], json!("string"));
    assert_eq!(auth["properties"]["type"]["enum"], json!(["none", "token"]));
    assert_eq!(auth["properties"]["type"]["default"], json!("none"));
    assert_eq!(auth["properties"]["token"]["type"], json!("string"));
    assert_eq!(auth["properties"]["token"]["format"], json!("password"));
    assert_eq!(auth["properties"]["token"]["default"], json!(""));
    assert_eq!(schema["required"], json!(["name", "servers"]));
}
