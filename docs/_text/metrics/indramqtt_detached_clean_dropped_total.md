`indramqtt_detached_clean_dropped_total` is a counter of frames dropped for detached clean sessions.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Clean sessions (`clean_start = true` and `session_expiry_interval = 0`) do not queue messages while disconnected. Any delivery routed during a detach window increments this counter.
