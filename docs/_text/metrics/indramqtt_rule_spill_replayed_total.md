`indramqtt_rule_spill_replayed_total` is a counter of spilled rule-ingress events replayed in order to the rule consumer.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

The background spill driver replays events from `rules_engine.spill_dir` once burst pressure eases or after startup recovery.
