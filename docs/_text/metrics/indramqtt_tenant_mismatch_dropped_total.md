`indramqtt_tenant_mismatch_dropped_total` is a counter of fan-out subscription matches excluded by tenant scope.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

A publish in one tenant never delivers to a subscriber in another tenant on the same topic filter. The skipped match increments this counter without returning an error to the publisher.
