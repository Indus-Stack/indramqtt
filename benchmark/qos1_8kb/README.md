# Multi-client QoS 1 Latency Benchmark

This runbook explains how to measure end-to-end and broker-internal tail latency with 500 or more publisher/subscriber pairs.

## Workloads

Run these four QoS 1 cases with at least 500 publishers and 500 subscribers:

| Case | Pairs | Payload | Target Rate | Ramp-up | Steady-state |
|---|---:|---:|---:|---:|---:|
| `8kb_5k` | 500 | 8192 B | 5,000 msg/s (10/pair) | 20 s | 45 s |
| `8kb_10k` | 500 | 8192 B | 10,000 msg/s (20/pair) | 20 s | 45 s |
| `128b_20k` | 500 | 128 B | 20,000 msg/s (40/pair) | 20 s | 45 s |
| `128b_40k` | 500 | 128 B | 40,000 msg/s (80/pair) | 20 s | 45 s |

## Measurement Flow

```mermaid
flowchart LR
    A[Start broker with latency-hist feature] --> B[Start run.sh and ramp up for 20 s]
    B --> C[Send SIGUSR1 to reset histograms]
    C --> D[Measure steady state for 45 s]
    D --> E[Capture ss -ti snapshots]
    D --> F[Send SIGTERM to dump JSON histograms]
    F --> G[Print BENCH summary line]
```

## Prerequisites

1. Build the broker with the optional feature enabled:
   `cargo build --release -p broker-node --features latency-hist`
2. Build the latency probe:
   `cargo build --release --manifest-path benchmark/suite/probe/Cargo.toml`
3. Verify `ss` is available if you want periodic TCP socket statistics.
4. Keep the broker and the probe on separate physical cores when possible.

## Run a Workload

8 KB QoS 1 at 5,000 msg/s (500 publisher/subscriber pairs, 10 msg/s per pair):

```bash
./benchmark/qos1_8kb/run.sh \
  --host 127.0.0.1 \
  --port 1883 \
  --clients 500 \
  --rate 10 \
  --payload-bytes 8192 \
  --ramp 20 \
  --duration 45 \
  --case 8kb_5k \
  --broker-pid "$BROKER_PID" \
  --ss-interval 5 \
  --ss-out /tmp/ss-8kb-5k.log
```

8 KB QoS 1 at 10,000 msg/s:

```bash
./benchmark/qos1_8kb/run.sh \
  --host 127.0.0.1 --port 1883 --clients 500 --rate 20 \
  --payload-bytes 8192 --ramp 20 --duration 45 --case 8kb_10k
```

128 B QoS 1 at 20,000 msg/s and 40,000 msg/s:

```bash
./benchmark/qos1_8kb/run.sh \
  --host 127.0.0.1 --port 1883 --clients 500 --rate 40 \
  --payload-bytes 128 --ramp 20 --duration 45 --case 128b_20k

./benchmark/qos1_8kb/run.sh \
  --host 127.0.0.1 --port 1883 --clients 500 --rate 80 \
  --payload-bytes 128 --ramp 20 --duration 45 --case 128b_40k
```

## Signal Hooks

- `SIGUSR1`: resets all four internal latency histograms after the 20 s ramp-up window.
- `SIGTERM` (or `SIGINT`): writes one JSON object to stderr before shutdown:
  `{"read_to_route":{"total":N,"buckets":[...32 u64...]},"route_to_dequeue":{"total":N,"buckets":[...32 u64...]},"dequeue_to_write":{"total":N,"buckets":[...32 u64...]},"read_to_puback_write":{"total":N,"buckets":[...32 u64...]}}`

When `--broker-pid` is passed to `run.sh`, the script sends `SIGUSR1` after the ramp-up interval and sends `SIGTERM` after the probe completes.

## Periodic Socket Capture

When `--ss-out` is passed, `run.sh` runs `ss -ti` every `--ss-interval` seconds (default `5` seconds) and appends timestamped output to the specified file. Use this output to inspect send queues, receive queues, retransmits, and RTT spikes during slow writes.

## Output Format

Both `benchmark/suite/probe` and `benchmark/qos1_8kb/run.sh` print one summary line:

```text
BENCH: case=8kb_5k delivered_msg_s=4998.4 p50_ms=0.812 p99_ms=4.210 p999_ms=11.450
```

Fields:

- `case`: workload label.
- `delivered_msg_s`: steady-state delivered messages per second.
- `p50_ms`, `p99_ms`, `p999_ms`: end-to-end latency percentiles in milliseconds.
