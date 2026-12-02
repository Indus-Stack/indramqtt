`indramqtt_rule_spill_recovered_total` is a counter of valid rule-ingress events found on disk when `rules_engine.spill_dir` opens at startup.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Recovered events are queued for ordered replay through the spill driver.
