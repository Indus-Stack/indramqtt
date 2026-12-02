`indramqtt_rule_spill_dropped_total` is a counter of rule-ingress overflow events refused when spilling fails.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Refusals occur when `rules_engine.spill_dir` is unset, an event exceeds the segment limit, the 64 MiB disk cap is reached, or an I/O error occurs.
