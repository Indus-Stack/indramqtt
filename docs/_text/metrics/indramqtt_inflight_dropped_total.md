`indramqtt_inflight_dropped_total` is a counter of QoS 1 or QoS 2 downlinks delivered live once (or refused by MQTT 5.0 Receive Maximum) without redelivery tracking.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

This counter increments when both `session.max_qos1_inflight` and `session.max_qos1_spill` are full, or when a v5 subscriber's `Receive Maximum` quota is exceeded.
