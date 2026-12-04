`indramqtt_unknown_conn_dropped_total` is a counter of frames routed to a `conn_id` that has no registered mailbox in `ConnTable`.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

This counter tracks internal routing races where a connection ID is no longer present in the shard connection table.
