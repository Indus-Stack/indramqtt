`indramqtt_dead_mailbox_dropped_total` is a counter of frames sent into a dead mailbox whose receiver has already closed.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

This counter tracks internal delivery attempts to a transport mailbox whose consumer task has exited.
