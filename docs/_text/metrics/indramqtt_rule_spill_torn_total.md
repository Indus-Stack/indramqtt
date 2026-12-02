`indramqtt_rule_spill_torn_total` is a counter of torn spill tails truncated (plus later segments discarded) during recovery or replay.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

When a spill segment ends with an incomplete or corrupt frame, recovery truncates the file at the last valid frame and increments this counter.
