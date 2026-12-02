`indramqtt_messages_forwarded_total` is a counter of total `PublishOut` frames admitted into the shard transport mailbox at `route()` time.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

This counts transport enqueue, not edge arrival. Compare with `indramqtt_transport_sent_total` to observe any transport backlog.
