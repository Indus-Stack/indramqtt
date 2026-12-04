`indramqtt_inflight_spill_replayed_total` is a counter of spilled QoS 1 entries redelivered with the `DUP` flag set on reconnect replay.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Window replays count through normal delivery; this counter specifically tracks entries replayed from the overflow spill buffer.
