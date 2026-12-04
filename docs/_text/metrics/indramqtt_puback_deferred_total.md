`indramqtt_puback_deferred_total` is a counter of QoS 1 publishes whose `PUBACK` is deferred (withheld) because offline persistence failed or credit was unavailable.

- Type: `counter`
- Unit: `count`
- Endpoint: `GET /api/v1/metrics`

Withholding `PUBACK` causes the QoS 1 publisher to retry rather than silently losing the message.
