# 8 KB QoS 1 Tail-Latency Benchmark Results

Measured with `benchmark/suite/probe` (`latency-probe`, 500 publisher/subscriber pairs, 8,192-byte payload, QoS 1, 20 s ramp-up, 45 s steady-state) against `indramqtt` built with `--features latency-hist`. The broker was pinned to 8 cores (`0-7`) and the generator to 8 separate cores (`8-15`) across two isolated Linux containers connected over a virtual bridge.

Kernel TCP sysctls:

- `net.core.rmem_max = 4194304`
- `net.core.wmem_max = 4194304`
- `net.ipv4.tcp_rmem = 4096 131072 33554432`
- `net.ipv4.tcp_wmem = 4096 16384 4194304`

## 1. Local Bridge Baseline (No Netem)

| Tool | Target Rate | Delivered | p50 | p99 | p99.9 | Max | Broker CPU | Broker RSS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `latency-probe` | 5,000 msg/s | `5,019.9 msg/s` (`lost=0`) | `0.417 ms` | `1.095 ms` | `1.452 ms` | `5.807 ms` | `53.8%` | `55.8 MB` |
| `latency-probe` | 10,000 msg/s | `10,023.6 msg/s` (`lost=0`) | `0.819 ms` | `3.133 ms` | `5.699 ms` | `16.223 ms` | `98.5%` | `56.4 MB` |
| second load tool | 5,000 msg/s | `5,000/s` | not recorded | not recorded | not recorded | not recorded | `46.2%` | `55.9 MB` |
| second load tool | 10,000 msg/s | `10,000/s` | not recorded | not recorded | not recorded | not recorded | `78.4%` | `55.8 MB` |

Note: the second load tool's end-to-end latency was not recorded in the initial bridge run, so the tool itself is not ruled out as a contributor in that comparison.

Across ~1.43 million steady-state messages in the four bridge runs, all four broker-internal histograms (`read_to_route`, `route_to_dequeue`, `dequeue_to_write`, `read_to_puback_write`) remained sub-millisecond at p99 (`4–64 µs`).

## 2. Controlled Network-Path Reproduction (`tc netem`, 10,000 msg/s, 8 KB, QoS 1)

Symmetric `tc qdisc netem` rules were applied to both veth interfaces (broker ingress/egress path and generator ingress/egress path) to emulate a 20 ms RTT path (`10 ms` delay on each side) with and without packet loss. After each run, both qdiscs were removed and verified back at `noqueue`.

All three runs used `latency-probe` with 500 pairs, `--rate 20` (10,000 msg/s target), `--payload-bytes 8192`, `--qos 1`, `--ramp 20`, `--duration 45`, and captured `ss -ti` every 5 seconds (10 snapshots × 1,000 established sockets) from the broker network namespace.

### End-to-End Client Latency

| Case | Symmetric `tc netem` rule (each side) | Delivered | Lost | Connect Errors | p50 | p99 | p99.9 | Max | Broker CPU | Broker RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `netem_20ms_0loss_lim20k` | `delay 10ms limit 20000` | `10,017.1 msg/s` | `0` | `0` | `22.511 ms` | `29.087 ms` | `47.711 ms` | `59.583 ms` | `86–91%` | `66–70 MB` |
| `netem_20ms_01loss_lim20k` | `delay 10ms loss 0.05% limit 20000` (~0.1% RTT loss) | `9,993.9 msg/s` | `0` | `0` | `23.583 ms` | `40.607 ms` | `90.239 ms` | `119.423 ms` | `94–97%` | `69–73 MB` |
| `netem_20ms_0loss_lim1000` | `delay 10ms` (default `limit 1000`, tail-drop bursts) | `9,999.0 msg/s` | `0` | `0` | `21.567 ms` | `36.479 ms` | `119.423 ms` | `606.719 ms` | `94–97%` | `66–69 MB` |

Note on `tc` packet-drop counters:
- `netem_20ms_0loss_lim20k`: `dropped 0` on both sides (`5,305,560` and `5,617,758` packets sent).
- `netem_20ms_01loss_lim20k`: `dropped 1,659` (broker-bound) and `dropped 1,778` (generator-bound) out of `5,292,556` and `5,438,923` packets sent (~0.064% combined one-way / ~0.1% effective RTT loss with `0.05%` per side).

### Broker-Internal Histograms (log2-microsecond buckets)

| Case | Samples | `read_to_route` (p50 / p99 / p99.9) | `route_to_dequeue` (p50 / p99 / p99.9) | `dequeue_to_write` (p50 / p99 / p99.9) | `read_to_puback_write` (p50 / p99 / p99.9) |
|---|---:|---|---|---|---|
| `netem_20ms_0loss_lim20k` | `449,583` | `8–15 / 32–63 / 64–127 µs` | `8–15 / 32–63 / 256–511 µs` | `16–31 / 64–127 / 256–511 µs` | `16–31 / 64–127 / 256–511 µs` |
| `netem_20ms_01loss_lim20k` | `448,917` | `8–15 / 32–63 / 256–511 µs` | `8–15 / 64–127 / 512–1023 µs` | `16–31 / 64–127 / 512–1023 µs` | `16–31 / 64–127 / 1024–2047 µs` |
| `netem_20ms_0loss_lim1000` | `448,477` | `8–15 / 32–63 / 128–255 µs` | `8–15 / 64–127 / 256–511 µs` | `16–31 / 64–127 / 256–511 µs` | `16–31 / 64–127 / 256–511 µs` |

In `netem_20ms_0loss_lim1000`, `1` out of `448,477` `dequeue_to_write` samples reached bucket `17` (`131–262 ms`) and `2` `route_to_dequeue` samples reached bucket `16` (`65–131 ms`). All other percentiles across all four stages remained in the microsecond range.

### TCP Socket Diagnostics (`ss -ti`, 10 snapshots × 1,000 sockets)

| Case | `Recv-Q` (p50 / p99 / max) | `Send-Q` (p50 / p99 / max) | `cwnd` (min / p50 / p99 / max) | `rtt` (min / p50 / p99 / max) | `retrans` |
|---|---|---|---|---|---|
| `netem_20ms_0loss_lim20k` | `0 / 0 / 8,232 B` | `4 / 8,232 / 8,232 B` | `10 / 12 / 19 / 26` | `20.035 / 46.921 / 51.334 / 51.518 ms` | `0` |
| `netem_20ms_01loss_lim20k` | `0 / 0 / 8,233 B` | `4 / 8,233 / 12,122 B` | `1 / 10 / 30 / 31` | `20.044 / 37.489 / 51.192 / 51.429 ms` | `5,385` samples (`max_cur=1`, `max_total=18/sock`, `sum_seen=15,730`) |
| `netem_20ms_0loss_lim1000` | `0 / 0 / 8,225 B` | `4 / 8,225 / 68,233 B` | `1 / 10 / 19 / 19` | `20.041 / 28.885 / 51.303 / 51.491 ms` | `2,363` samples (`max_cur=4`, `max_total=147/sock`, `sum_seen=17,815`) |

## 3. Conclusion

The measured broker-internal stages remained below 1 ms at p99 across all runs (`dequeue_to_write` p99 was `64–127 µs`, p99.9 was `256–1,023 µs`), while adding delay, packet loss, or a short queue increased client-side p99.9 and maximum latency:

- On the local bridge (`0 ms` RTT, no drops): `p99 = 3.133 ms`, `p99.9 = 5.699 ms`, `max = 16.223 ms`.
- At `20 ms` RTT, `0%` loss, `limit 20000` (`0` drops, `0` retransmits): `p99 = 29.087 ms`, `p99.9 = 47.711 ms`, `max = 59.583 ms`.
- At `20 ms` RTT, `~0.1%` loss, `limit 20000` (`3,437` drops, TCP retransmits): `p99 = 40.607 ms`, `p99.9 = 90.239 ms`, `max = 119.423 ms`.
- At `20 ms` RTT, default `limit 1000` (tail-drop queue bursts, up to `147` retransmits/socket, `Send-Q` max `68,233 B`): `p99 = 36.479 ms`, `p99.9 = 119.423 ms`, `max = 606.719 ms`.

The `606.719 ms` maximum occurred only with the short queue of 1,000 packets. None of the three network runs reproduced the original **p99** of 100–500 ms at 10,000 msg/s with 8 KB messages (client p99 was `29.087`, `40.607`, and `36.479 ms`). In addition, the second load tool has no recorded latency data from the bridge comparison and is not ruled out.

**Limits of the method:** the broker-internal histograms (`read_to_route`, `route_to_dequeue`, `dequeue_to_write`, `read_to_puback_write`) do not include time that data stays in the kernel socket buffers.

The network path is the **probable cause** of the increased tail latency, but the original 100–500 ms p99 is **not reproduced**. Keep the 8 KB QoS 1 p99 latency item open. No broker data-path change is included in this PR.
