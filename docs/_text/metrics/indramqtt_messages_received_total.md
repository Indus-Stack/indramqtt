`indramqtt_messages_received_total` is a counter of total MQTT ingress `PUBLISH` messages accepted over BrokerLink.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

This counter increments once per accepted ingress `PUBLISH` frame before routing or rule evaluation. Compare with `indramqtt_messages_dropped_total` to see ingress drops.
