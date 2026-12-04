`indramqtt_inflight_spill_evicted_total` is a counter of live QoS 1 deliveries that exceeded both `session.max_qos1_inflight` and `session.max_qos1_spill` and were left untracked.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Each eviction also increments `indramqtt_inflight_dropped_total`.
