`indramqtt_rules_executed_total` is a counter of total ingress rules whose `WHERE` filter matched an incoming message.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Each matching rule adds one to this counter when an ingress message triggers rule evaluation.
