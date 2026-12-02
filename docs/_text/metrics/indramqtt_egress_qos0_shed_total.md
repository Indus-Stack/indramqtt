`indramqtt_egress_qos0_shed_total` is a counter of QoS 0 frames shed at route time by the per-connection egress bound (`session.max_qos0_backlog`).

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

When a slow or stalled subscriber's QoS 0 egress queue reaches `session.max_qos0_backlog`, the oldest queued QoS 0 frame is shed and this counter increments.
