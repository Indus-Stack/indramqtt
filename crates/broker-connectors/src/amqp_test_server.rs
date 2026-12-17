//! Minimal loopback AMQP 0-9-1 server for offline driver tests.
//! Verifies protocol header, SASL PLAIN/AMQPLAIN credentials, vhost,
//! channel opens, publisher-confirm mode, and frame bounds.
//! Decodes `Basic.Publish` and `BasicProperties` on confirmed channels.

#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpListener;
use tokio::sync::{Barrier, Mutex as AsyncMutex};

/// AMQP 0-9-1 frame-end octet.
/// Reason: AMQP 0-9-1 section 2.3.5 terminates every frame with 0xCE.
pub(crate) const AMQP_FRAME_END: u8 = 0xCE;

/// Maximum AMQP frame size negotiated in Connection.Tune.
/// Reason: Matches the RabbitMQ default frame_max of 128 KiB and bounds wire allocation.
const AMQP_FRAME_MAX: u32 = 131_072;

/// Per-read socket deadline for loopback test connections.
/// Reason: Matches LAPIN_CONFIRM_TIMEOUT (10 s) so idle or stalled peers cannot hang tests.
const AMQP_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// AMQP 0-9-1 protocol header sent on new connections.
/// Reason: AMQP 0-9-1 section 2.2 requires this 8-byte handshake banner.
pub(crate) const AMQP_PROTOCOL_HEADER: &[u8; 8] = b"AMQP\x00\x00\x09\x01";

/// AMQP 0-9-1 method frame type (section 2.3.5).
const FRAME_METHOD: u8 = 1;
/// AMQP 0-9-1 content-header frame type (section 2.3.5).
const FRAME_HEADER: u8 = 2;
/// AMQP 0-9-1 content-body frame type (section 2.3.5).
const FRAME_BODY: u8 = 3;

#[derive(Debug, Clone, Default)]
pub(crate) struct CapturedAmqpPublish {
    pub channel: u16,
    pub exchange: String,
    pub routing_key: String,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub delivery_mode: Option<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    pub expiration: Option<String>,
    pub message_id: Option<String>,
    pub timestamp: Option<u64>,
    pub kind: Option<String>,
    pub user_id: Option<String>,
    pub app_id: Option<String>,
    pub body: Vec<u8>,
}

pub(crate) struct LoopbackAmqpOptions {
    pub username: String,
    pub password: String,
    pub vhost: String,
    pub barrier_count: usize,
    pub ack_delay: Duration,
    pub nack: bool,
}

impl Default for LoopbackAmqpOptions {
    fn default() -> Self {
        Self {
            username: "guest".to_string(),
            password: "guest".to_string(),
            vhost: "/".to_string(),
            barrier_count: 0,
            ack_delay: Duration::ZERO,
            nack: false,
        }
    }
}

pub(crate) struct LoopbackAmqpState {
    pub connections: AtomicUsize,
    pub publishes: AtomicUsize,
    pub in_flight: AtomicUsize,
    pub peak_in_flight: AtomicUsize,
    pub protocol_violations: AtomicUsize,
    pub opened_channels: Mutex<HashSet<u16>>,
    pub records: Mutex<Vec<CapturedAmqpPublish>>,
    options: LoopbackAmqpOptions,
    barrier: Option<Arc<Barrier>>,
}

struct PendingPublish {
    record: CapturedAmqpPublish,
    body_remaining: usize,
}

#[derive(Default)]
struct ConnState {
    authenticated: bool,
    conn_open: bool,
    open_channels: HashSet<u16>,
    confirm_channels: HashSet<u16>,
}

impl ConnState {
    fn publish_ready(&self, ch: u16) -> bool {
        self.authenticated
            && self.conn_open
            && self.open_channels.contains(&ch)
            && self.confirm_channels.contains(&ch)
    }
}

async fn read_exact_bounded(rd: &mut OwnedReadHalf, buf: &mut [u8]) -> bool {
    matches!(
        tokio::time::timeout(AMQP_READ_TIMEOUT, rd.read_exact(buf)).await,
        Ok(Ok(_))
    )
}

async fn write_frame(w: &AsyncMutex<OwnedWriteHalf>, ftype: u8, ch: u16, payload: &[u8]) {
    let mut buf = Vec::with_capacity(8 + payload.len());
    buf.push(ftype);
    buf.extend_from_slice(&ch.to_be_bytes());
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    buf.push(AMQP_FRAME_END);
    let mut guard = w.lock().await;
    let _ = guard.write_all(&buf).await;
}

fn read_shortstr(data: &[u8], pos: &mut usize) -> Option<String> {
    let len = *data.get(*pos)? as usize;
    *pos += 1;
    let slice = data.get(*pos..*pos + len)?;
    *pos += len;
    Some(String::from_utf8_lossy(slice).into_owned())
}

fn verify_start_ok(data: &[u8], expected_user: &str, expected_pass: &str) -> bool {
    if data.len() < 8 {
        return false;
    }
    let table_len = u32::from_be_bytes([data[4], data[5], data[6], data[7]]) as usize;
    let mut pos = 8 + table_len;
    let Some(mech) = read_shortstr(data, &mut pos) else {
        return false;
    };
    let Some(len_bytes) = data.get(pos..pos + 4) else {
        return false;
    };
    pos += 4;
    let resp_len =
        u32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
    let Some(resp) = data.get(pos..pos + resp_len) else {
        return false;
    };
    match mech.as_str() {
        "PLAIN" => resp == format!("\0{expected_user}\0{expected_pass}").as_bytes(),
        "AMQPLAIN" => {
            let mut exp = Vec::new();
            exp.extend_from_slice(b"\x05LOGINS");
            exp.extend_from_slice(&(expected_user.len() as u32).to_be_bytes());
            exp.extend_from_slice(expected_user.as_bytes());
            exp.extend_from_slice(b"\x08PASSWORDS");
            exp.extend_from_slice(&(expected_pass.len() as u32).to_be_bytes());
            exp.extend_from_slice(expected_pass.as_bytes());
            resp == exp.as_slice()
        }
        _ => false,
    }
}

fn parse_header_properties(data: &[u8], rec: &mut CapturedAmqpPublish) -> Option<usize> {
    if data.len() < 14 {
        return None;
    }
    let body_size = u64::from_be_bytes(data[4..12].try_into().ok()?) as usize;
    let flags = u16::from_be_bytes([data[12], data[13]]);
    let mut pos = 14;
    if flags & 0x8000 != 0 {
        rec.content_type = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x4000 != 0 {
        rec.content_encoding = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x2000 != 0 {
        let len_bytes = data.get(pos..pos + 4)?;
        let table_len =
            u32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
        pos += 4 + table_len;
    }
    if flags & 0x1000 != 0 {
        rec.delivery_mode = Some(*data.get(pos)?);
        pos += 1;
    }
    if flags & 0x0800 != 0 {
        pos += 1;
    }
    if flags & 0x0400 != 0 {
        rec.correlation_id = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0200 != 0 {
        rec.reply_to = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0100 != 0 {
        rec.expiration = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0080 != 0 {
        rec.message_id = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0040 != 0 {
        let ts_bytes = data.get(pos..pos + 8)?;
        rec.timestamp = Some(u64::from_be_bytes(ts_bytes.try_into().ok()?));
        pos += 8;
    }
    if flags & 0x0020 != 0 {
        rec.kind = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0010 != 0 {
        rec.user_id = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0008 != 0 {
        rec.app_id = Some(read_shortstr(data, &mut pos)?);
    }
    if flags & 0x0004 != 0 {
        let _ = read_shortstr(data, &mut pos)?;
    }
    Some(body_size)
}

async fn handle_connection(stream: tokio::net::TcpStream, st: Arc<LoopbackAmqpState>) {
    let (mut rd, wr) = stream.into_split();
    let wr = Arc::new(AsyncMutex::new(wr));
    let mut proto = [0u8; 8];
    if !read_exact_bounded(&mut rd, &mut proto).await {
        return;
    }
    if &proto != AMQP_PROTOCOL_HEADER {
        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
        return;
    }
    st.connections.fetch_add(1, Ordering::SeqCst);
    let mut start = vec![0, 10, 0, 10, 0, 9, 0, 0, 0, 0];
    start.extend_from_slice(&14u32.to_be_bytes());
    start.extend_from_slice(b"PLAIN AMQPLAIN");
    start.extend_from_slice(&5u32.to_be_bytes());
    start.extend_from_slice(b"en_US");
    write_frame(&wr, FRAME_METHOD, 0, &start).await;

    let mut cs = ConnState::default();
    let mut tags = HashMap::<u16, u64>::new();
    let mut pending = HashMap::<u16, PendingPublish>::new();
    loop {
        let mut hdr = [0u8; 7];
        if !read_exact_bounded(&mut rd, &mut hdr).await {
            break;
        }
        let ftype = hdr[0];
        let ch = u16::from_be_bytes([hdr[1], hdr[2]]);
        let sz = u32::from_be_bytes([hdr[3], hdr[4], hdr[5], hdr[6]]) as usize;
        if sz > AMQP_FRAME_MAX as usize {
            st.protocol_violations.fetch_add(1, Ordering::SeqCst);
            break;
        }
        let mut payload = vec![0u8; sz + 1];
        if !read_exact_bounded(&mut rd, &mut payload).await {
            break;
        }
        if payload[sz] != AMQP_FRAME_END {
            st.protocol_violations.fetch_add(1, Ordering::SeqCst);
            break;
        }
        let data = &payload[..sz];
        let mut completed: Option<CapturedAmqpPublish> = None;
        match ftype {
            FRAME_METHOD if data.len() >= 4 => match (
                u16::from_be_bytes([data[0], data[1]]),
                u16::from_be_bytes([data[2], data[3]]),
            ) {
                (10, 11) => {
                    if ch != 0
                        || cs.authenticated
                        || !verify_start_ok(data, &st.options.username, &st.options.password)
                    {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    cs.authenticated = true;
                    let mut tune = vec![0, 10, 0, 30, 0, 0];
                    tune.extend_from_slice(&AMQP_FRAME_MAX.to_be_bytes());
                    tune.extend_from_slice(&0u16.to_be_bytes());
                    write_frame(&wr, FRAME_METHOD, 0, &tune).await;
                }
                (10, 31) => {
                    if ch != 0 || !cs.authenticated {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                }
                (10, 40) => {
                    let mut pos = 4;
                    let vhost = read_shortstr(data, &mut pos).unwrap_or_default();
                    if ch != 0 || !cs.authenticated || cs.conn_open || vhost != st.options.vhost {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    cs.conn_open = true;
                    write_frame(&wr, FRAME_METHOD, 0, &[0, 10, 0, 41, 0]).await;
                }
                (20, 10) => {
                    if !cs.authenticated || !cs.conn_open || ch == 0 || !cs.open_channels.insert(ch)
                    {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    st.opened_channels
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(ch);
                    write_frame(&wr, FRAME_METHOD, ch, &[0, 20, 0, 11, 0, 0, 0, 0]).await;
                }
                (85, 10) => {
                    if !cs.authenticated || !cs.conn_open || !cs.open_channels.contains(&ch) {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    cs.confirm_channels.insert(ch);
                    write_frame(&wr, FRAME_METHOD, ch, &[0, 85, 0, 11]).await;
                }
                (60, 40) => {
                    if !cs.publish_ready(ch) {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    let mut pos = 6;
                    let exchange = read_shortstr(data, &mut pos).unwrap_or_default();
                    let routing_key = read_shortstr(data, &mut pos).unwrap_or_default();
                    pending.insert(
                        ch,
                        PendingPublish {
                            record: CapturedAmqpPublish {
                                channel: ch,
                                exchange,
                                routing_key,
                                ..Default::default()
                            },
                            body_remaining: 0,
                        },
                    );
                }
                (20, 40) => {
                    if !cs.authenticated || !cs.conn_open || !cs.open_channels.remove(&ch) {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    cs.confirm_channels.remove(&ch);
                    pending.remove(&ch);
                    tags.remove(&ch);
                    write_frame(&wr, FRAME_METHOD, ch, &[0, 20, 0, 41]).await;
                }
                (10, 50) => {
                    if ch != 0 {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    write_frame(&wr, FRAME_METHOD, 0, &[0, 10, 0, 51]).await;
                    break;
                }
                _ => {}
            },
            FRAME_HEADER => {
                if !cs.publish_ready(ch) {
                    st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                if let Some(mut p) = pending.remove(&ch) {
                    if let Some(bsz) = parse_header_properties(data, &mut p.record) {
                        if bsz == 0 {
                            completed = Some(p.record);
                        } else {
                            p.body_remaining = bsz;
                            pending.insert(ch, p);
                        }
                    } else {
                        st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                } else {
                    st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                    break;
                }
            }
            FRAME_BODY => {
                if !cs.publish_ready(ch) {
                    st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                if let Some(mut p) = pending.remove(&ch) {
                    p.record.body.extend_from_slice(data);
                    p.body_remaining = p.body_remaining.saturating_sub(data.len());
                    if p.body_remaining == 0 {
                        completed = Some(p.record);
                    } else {
                        pending.insert(ch, p);
                    }
                } else {
                    st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                    break;
                }
            }
            _ => {}
        }
        if let Some(rec) = completed {
            if !cs.publish_ready(ch) {
                st.protocol_violations.fetch_add(1, Ordering::SeqCst);
                break;
            }
            st.records
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(rec);
            let tag = {
                let entry = tags.entry(ch).or_insert(0);
                *entry += 1;
                *entry
            };
            let seq = st.publishes.fetch_add(1, Ordering::SeqCst);
            let now = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            st.peak_in_flight.fetch_max(now, Ordering::SeqCst);
            let wr_ack = Arc::clone(&wr);
            let st_ack = Arc::clone(&st);
            tokio::spawn(async move {
                if seq < st_ack.options.barrier_count {
                    if let Some(b) = &st_ack.barrier {
                        b.wait().await;
                    }
                }
                if !st_ack.options.ack_delay.is_zero() {
                    tokio::time::sleep(st_ack.options.ack_delay).await;
                }
                st_ack.in_flight.fetch_sub(1, Ordering::SeqCst);
                let mut ack = if st_ack.options.nack {
                    vec![0, 60, 0, 120]
                } else {
                    vec![0, 60, 0, 80]
                };
                ack.extend_from_slice(&tag.to_be_bytes());
                ack.push(0);
                write_frame(&wr_ack, FRAME_METHOD, ch, &ack).await;
            });
        }
    }
}

pub(crate) async fn start_loopback_amqp(
    options: LoopbackAmqpOptions,
) -> (u16, String, Arc<LoopbackAmqpState>) {
    let listener = TcpListener::bind("127.0.0.1:0").await;
    // INVARIANT: Loopback ephemeral bind on 127.0.0.1:0 succeeds in local offline tests.
    let listener = listener.expect("bind loopback amqp");
    // INVARIANT: A bound TCP listener always returns a local socket address.
    let port = listener.local_addr().expect("amqp local addr").port();
    let url = format!(
        "amqp://{}:{}@127.0.0.1:{port}/%2f",
        options.username, options.password
    );
    let barrier =
        (options.barrier_count > 0).then(|| Arc::new(Barrier::new(options.barrier_count)));
    let state = Arc::new(LoopbackAmqpState {
        connections: AtomicUsize::new(0),
        publishes: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        peak_in_flight: AtomicUsize::new(0),
        protocol_violations: AtomicUsize::new(0),
        opened_channels: Mutex::new(HashSet::new()),
        records: Mutex::new(Vec::new()),
        options,
        barrier,
    });
    let accept_state = Arc::clone(&state);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let st = Arc::clone(&accept_state);
            tokio::spawn(handle_connection(stream, st));
        }
    });
    (port, url, state)
}
