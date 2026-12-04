`indramqtt_inflight_spilled_total` is a counter of QoS 1 downlinks spilled past `session.max_qos1_inflight` into the bounded per-session overflow buffer.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Unlike `indramqtt_inflight_dropped_total`, spilled entries remain tracked for `DUP` redelivery up to `session.max_qos1_spill`.
