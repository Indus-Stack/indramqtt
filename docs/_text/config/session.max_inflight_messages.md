`session.max_inflight_messages` sets the server `Receive-Maximum` advertised in MQTT 5.0 `CONNACK` (bounded `1..=65535`).

The boot path wires this field into the MQTT 5.0 `CONNACK` `Receive-Maximum` property. The per-session QoS 1 egress window stays on `session.max_qos1_inflight`.
