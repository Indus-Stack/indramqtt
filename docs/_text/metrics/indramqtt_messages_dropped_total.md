`indramqtt_messages_dropped_total` is a counter of total ingress or egress messages dropped by quota, rate policing, or MQTT 5.0 Maximum Packet Size enforcement.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

A subscriber that sets a small MQTT 5.0 `Maximum Packet Size` causes oversized deliveries to increment this counter instead of being written to the wire.
