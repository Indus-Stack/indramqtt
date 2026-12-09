`GET /api/v1/clients` lists the identifiers of currently connected MQTT clients.

The identifiers are sorted. Disconnected persistent sessions are omitted. An empty broker returns an empty array `[]`.
