`indramqtt_rule_spill_spilled_total` is a counter of rule-ingress events appended to the on-disk spill buffer under `rules_engine.spill_dir` instead of erroring.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Spilling occurs when the in-memory rule ingress queue fills under `rules_engine.backpressure_policy = "SpillToDisk"`.
