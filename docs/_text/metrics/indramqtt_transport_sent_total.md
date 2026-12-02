`indramqtt_transport_sent_total` is a counter of frames written toward the edge by successful transport batch writes.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Compare with `indramqtt_messages_forwarded_total` to see whether frames are accumulating in the transport mailbox.
