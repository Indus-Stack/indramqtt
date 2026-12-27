//! Fixed-rate 8 KB QoS 1 loopback latency benchmark.
//!
//! Boots the broker binary on an ephemeral loopback TCP port, connects one
//! publisher and one subscriber with `TCP_NODELAY`, sends `200` warmup and
//! `2000` measured 8,192-byte QoS 1 messages carrying an 8-byte LE `u64`
//! timestamp prefix, and records end-to-end delivery latency into a fixed-size
//! bucket array with zero heap growth during measurement.

use std::io::Write as _;
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PAYLOAD_BYTES: usize = 8192;
const WARMUP_MSGS: usize = 200;
const MEASURED_MSGS: usize = 2000;
const TOTAL_MSGS: usize = WARMUP_MSGS + MEASURED_MSGS;
const DEFAULT_RATE_MSG_PER_SEC: u64 = 1000;
const KEEP_ALIVE_SECS: u16 = 60;
const TOPIC: &str = "bench/qos1/8kb";
const IO_TIMEOUT: Duration = Duration::from_secs(30);

/// Tier 1: 0..10 ms in 10 us buckets (1,000 buckets).
const TIER1_BUCKETS: usize = 1000;
const TIER1_STEP_US: u64 = 10;
const TIER1_LIMIT_US: u64 = (TIER1_BUCKETS as u64) * TIER1_STEP_US;

/// Tier 2: 10..100 ms in 100 us buckets (900 buckets).
const TIER2_BUCKETS: usize = 900;
const TIER2_STEP_US: u64 = 100;
const TIER2_LIMIT_US: u64 = TIER1_LIMIT_US + (TIER2_BUCKETS as u64) * TIER2_STEP_US;

/// Tier 3: 100..1,000 ms in 1 ms buckets (900 buckets).
const TIER3_BUCKETS: usize = 900;
const TIER3_STEP_US: u64 = 1000;
const TIER3_LIMIT_US: u64 = TIER2_LIMIT_US + (TIER3_BUCKETS as u64) * TIER3_STEP_US;

/// One overflow bucket for latencies >= 1,000 ms.
const HIST_BUCKETS: usize = TIER1_BUCKETS + TIER2_BUCKETS + TIER3_BUCKETS + 1;

struct FixedHistogram {
    buckets: [u64; HIST_BUCKETS],
    count: u64,
    sum_ns: u128,
    max_ns: u64,
}

impl FixedHistogram {
    const fn new() -> Self {
        Self {
            buckets: [0u64; HIST_BUCKETS],
            count: 0,
            sum_ns: 0,
            max_ns: 0,
        }
    }

    fn record(&mut self, latency_ns: u64) {
        let us = latency_ns / 1000;
        let idx = if us < TIER1_LIMIT_US {
            (us / TIER1_STEP_US) as usize
        } else if us < TIER2_LIMIT_US {
            TIER1_BUCKETS + ((us - TIER1_LIMIT_US) / TIER2_STEP_US) as usize
        } else if us < TIER3_LIMIT_US {
            TIER1_BUCKETS + TIER2_BUCKETS + ((us - TIER2_LIMIT_US) / TIER3_STEP_US) as usize
        } else {
            HIST_BUCKETS - 1
        };
        self.buckets[idx] += 1;
        self.count += 1;
        self.sum_ns += u128::from(latency_ns);
        if latency_ns > self.max_ns {
            self.max_ns = latency_ns;
        }
    }

    fn bucket_upper_ms(&self, idx: usize) -> f64 {
        let us = if idx < TIER1_BUCKETS {
            (idx as u64 + 1) * TIER1_STEP_US
        } else if idx < TIER1_BUCKETS + TIER2_BUCKETS {
            TIER1_LIMIT_US + ((idx - TIER1_BUCKETS) as u64 + 1) * TIER2_STEP_US
        } else if idx < TIER1_BUCKETS + TIER2_BUCKETS + TIER3_BUCKETS {
            TIER2_LIMIT_US + ((idx - TIER1_BUCKETS - TIER2_BUCKETS) as u64 + 1) * TIER3_STEP_US
        } else {
            self.max_ns / 1000
        };
        us as f64 / 1000.0
    }

    fn percentile_ms(&self, pct: u64) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let target = (self.count * pct).div_ceil(100);
        let mut seen = 0u64;
        for (idx, &n) in self.buckets.iter().enumerate() {
            seen += n;
            if seen >= target {
                return self.bucket_upper_ms(idx);
            }
        }
        self.max_ns as f64 / 1_000_000.0
    }

    fn avg_ms(&self) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        self.sum_ns as f64 / self.count as f64 / 1_000_000.0
    }

    fn max_ms(&self) -> f64 {
        self.max_ns as f64 / 1_000_000.0
    }
}

struct Kernel {
    child: tokio::process::Child,
    mqtt_port: u16,
    scratch: PathBuf,
    config_dir: PathBuf,
}

impl Kernel {
    async fn finish(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        let _ = std::fs::remove_dir_all(&self.scratch);
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

fn free_loopback_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral loopback port")
        .local_addr()
        .expect("read ephemeral loopback addr")
        .port()
}

fn unique_tag(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("qos1-8kb-{name}-{}-{nanos}", std::process::id())
}

async fn boot_broker() -> Kernel {
    let scratch = std::env::temp_dir().join(unique_tag("data"));
    let config_dir = std::env::temp_dir().join(unique_tag("cfg"));
    std::fs::create_dir_all(&scratch).expect("create scratch dir");
    std::fs::create_dir_all(&config_dir).expect("create config dir");

    let mqtt_port = free_loopback_port();
    let api_port = free_loopback_port();
    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"qos1-8kb-bench\"\n\
             data_dir = \"{}\"\n\
             \n\
             [listeners.tcp]\n\
             bind = \"127.0.0.1:{mqtt_port}\"\n\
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
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [auth]\n\
             allow_anonymous = true\n",
            scratch.display()
        ),
    )
    .expect("write indra.toml");

    let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_indramqtt"))
        .arg("--config-dir")
        .arg(&config_dir)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn broker binary");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(("127.0.0.1", mqtt_port)).await.is_ok() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "broker did not open port {mqtt_port} in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    Kernel {
        child,
        mqtt_port,
        scratch,
        config_dir,
    }
}

fn encode_varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut b = (n & 0x7F) as u8;
        n >>= 7;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
}

fn encode_mqtt_str(s: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn encode_connect_v4(client_id: &str) -> Vec<u8> {
    let mut body = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02];
    body.extend_from_slice(&KEEP_ALIVE_SECS.to_be_bytes());
    encode_mqtt_str(client_id, &mut body);
    let mut pkt = vec![0x10];
    encode_varint(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    pkt
}

fn encode_subscribe_v4(packet_id: u16, filter: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&packet_id.to_be_bytes());
    encode_mqtt_str(filter, &mut body);
    body.push(0x01);
    let mut pkt = vec![0x82];
    encode_varint(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    pkt
}

fn encode_puback_v4(packet_id: u16) -> [u8; 4] {
    let id = packet_id.to_be_bytes();
    [0x40, 0x02, id[0], id[1]]
}

fn encode_publish_qos1_frame(packet_id: u16, payload: &[u8], out: &mut Vec<u8>) {
    out.clear();
    let remaining = 2 + TOPIC.len() + 2 + payload.len();
    out.push(0x32);
    encode_varint(remaining, out);
    encode_mqtt_str(TOPIC, out);
    out.extend_from_slice(&packet_id.to_be_bytes());
    out.extend_from_slice(payload);
}

async fn read_packet<R: AsyncReadExt + Unpin>(reader: &mut R, body: &mut Vec<u8>) -> u8 {
    let first = tokio::time::timeout(IO_TIMEOUT, reader.read_u8())
        .await
        .expect("read packet header timeout")
        .expect("read packet header");
    let mut remaining = 0usize;
    let mut shift = 0u32;
    loop {
        let b = tokio::time::timeout(IO_TIMEOUT, reader.read_u8())
            .await
            .expect("read varint timeout")
            .expect("read varint");
        remaining |= usize::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
        assert!(shift <= 21, "malformed remaining length");
    }
    body.resize(remaining, 0);
    if remaining > 0 {
        tokio::time::timeout(IO_TIMEOUT, reader.read_exact(body))
            .await
            .expect("read body timeout")
            .expect("read body");
    }
    first >> 4
}

async fn connect_client(port: u16, client_id: &str) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect to loopback broker");
    stream.set_nodelay(true).expect("enable TCP_NODELAY");
    stream
        .write_all(&encode_connect_v4(client_id))
        .await
        .expect("send CONNECT");
    let mut body = Vec::new();
    let pkt_type = read_packet(&mut stream, &mut body).await;
    assert_eq!(pkt_type, 2, "expected CONNACK");
    assert_eq!(body.len(), 2, "expected 2-byte CONNACK body");
    assert_eq!(body[1], 0, "expected CONNACK accepted");
    stream
}

fn bench_rate() -> u64 {
    std::env::var("QOS1_BENCH_RATE")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_RATE_MSG_PER_SEC)
}

#[ignore]
#[tokio::test]
async fn qos1_8kb_fixed_rate_p99_bench() {
    let rate = bench_rate();
    let kernel = boot_broker().await;

    let mut sub = connect_client(kernel.mqtt_port, "bench-sub-8kb").await;
    sub.write_all(&encode_subscribe_v4(1, TOPIC))
        .await
        .expect("send SUBSCRIBE");
    let mut sub_body = Vec::with_capacity(PAYLOAD_BYTES + 64);
    let suback_type = read_packet(&mut sub, &mut sub_body).await;
    assert_eq!(suback_type, 9, "expected SUBACK");
    assert_eq!(sub_body.len(), 3, "expected 3-byte SUBACK body");
    assert_eq!(sub_body[2], 1, "expected QoS 1 grant");

    let pub_stream = connect_client(kernel.mqtt_port, "bench-pub-8kb").await;
    let (mut pub_read, mut pub_write) = pub_stream.into_split();

    let epoch = Instant::now();
    let sub_task = tokio::spawn(async move {
        let mut hist = FixedHistogram::new();
        let mut received = 0usize;
        while received < TOTAL_MSGS {
            let pkt_type = read_packet(&mut sub, &mut sub_body).await;
            assert_eq!(pkt_type, 3, "expected PUBLISH");
            assert!(sub_body.len() >= 4 + 8, "truncated PUBLISH");
            let topic_len = usize::from(u16::from_be_bytes([sub_body[0], sub_body[1]]));
            let id_off = 2 + topic_len;
            let payload_off = id_off + 2;
            assert!(
                sub_body.len() >= payload_off + PAYLOAD_BYTES,
                "expected 8 KiB payload"
            );
            let packet_id = u16::from_be_bytes([sub_body[id_off], sub_body[id_off + 1]]);
            let mut ts_bytes = [0u8; 8];
            ts_bytes.copy_from_slice(&sub_body[payload_off..payload_off + 8]);
            let send_ns = u64::from_le_bytes(ts_bytes);
            let now_ns = epoch.elapsed().as_nanos() as u64;
            let puback = encode_puback_v4(packet_id);
            sub.write_all(&puback).await.expect("send PUBACK");
            if received >= WARMUP_MSGS {
                hist.record(now_ns.saturating_sub(send_ns));
            }
            received += 1;
        }
        hist
    });

    let ack_task = tokio::spawn(async move {
        let mut body = Vec::with_capacity(8);
        let mut acks = 0usize;
        while acks < TOTAL_MSGS {
            let pkt_type = read_packet(&mut pub_read, &mut body).await;
            assert_eq!(pkt_type, 4, "expected PUBACK");
            acks += 1;
        }
    });

    let mut payload = vec![0xA5u8; PAYLOAD_BYTES];
    let mut frame = Vec::with_capacity(PAYLOAD_BYTES + 64);
    let pace_start = Instant::now();
    for i in 0..TOTAL_MSGS {
        let target_ns = (i as u128) * 1_000_000_000 / u128::from(rate);
        let target = pace_start + Duration::from_nanos(target_ns as u64);
        let now = Instant::now();
        if target > now {
            tokio::time::sleep(target - now).await;
        }
        let send_ns = epoch.elapsed().as_nanos() as u64;
        payload[..8].copy_from_slice(&send_ns.to_le_bytes());
        let packet_id = (i % 65535) as u16 + 1;
        encode_publish_qos1_frame(packet_id, &payload, &mut frame);
        pub_write.write_all(&frame).await.expect("send PUBLISH");
    }

    let hist = sub_task.await.expect("subscriber task");
    ack_task.await.expect("puback task");
    kernel.finish().await;

    assert_eq!(hist.count as usize, MEASURED_MSGS);
    let avg_ms = hist.avg_ms();
    let p50_ms = hist.percentile_ms(50);
    let p99_ms = hist.percentile_ms(99);
    let max_ms = hist.max_ms();

    println!();
    println!("BENCH qos1_8kb_avg_latency {avg_ms:.3} ms");
    println!("BENCH qos1_8kb_p50_latency {p50_ms:.3} ms");
    println!("BENCH qos1_8kb_p99_latency {p99_ms:.3} ms");
    println!("BENCH qos1_8kb_max_latency {max_ms:.3} ms");
    let _ = std::io::stdout().flush();
}
