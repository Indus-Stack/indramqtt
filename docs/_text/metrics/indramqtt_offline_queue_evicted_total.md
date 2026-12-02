`indramqtt_offline_queue_evicted_total` is a counter of offline-queue entries evicted for detached durable sessions.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

When a disconnected durable session's offline queue reaches `session.max_offline_queue`, the oldest queued message is evicted and this counter increments.
