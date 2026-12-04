`indramqtt_transport_send_failed_total` is a counter of failed transport batch writes toward the edge over BrokerLink.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

This counter increments when writing a batch of outbound frames to the BrokerLink socket fails.
