`GET /api/v1/clients/{id}` reads the session detail of one client in the default tenant.

The answer includes `client_id`, `session_id`, `conn_id`, `keepalive_secs`, `clean_start`, `connected`, `queued` offline messages, and sorted `subscriptions`. An unknown client identifier fails with 404.
