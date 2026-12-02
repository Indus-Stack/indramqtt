`indramqtt_connections_active` is a gauge that reports the number of currently bound edge MQTT connections.

- Type: `gauge`
- Unit: `connections`
- Endpoint: `GET /api/v1/metrics`

The broker increments this gauge when an edge connection binds on `CONNECT` and decrements it when the connection unbinds on `DISCONNECT` or socket close.
