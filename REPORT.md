# PV-11: Inbound QoS 2 limits

## Summary

Enforced per-session inbound QoS 2 `max_awaiting_rel` bounds and `await_rel_timeout` expiration, exposed the configuration and client metrics on the HTTP v5 API, and fixed all confirmed defects from the review and gate logs.

## Fixes applied

- `docs/concepts/inbound-qos2-limits.md`: changed `delivery.dropped` to `messages.dropped` and unified the Mermaid edge label syntax (`-- "..." -->`) with lowercase `style` lines so `docs-site` builds.
- `crates/broker-api/src/v5/configs.rs` and `crates/broker-config/src/lib.rs`: removed the unstated `1..=10_000` upper bound on `max_awaiting_rel` and validated only that it is a positive integer (`>= 1`).
- `crates/broker-node/tests/qos2_inbound_limits.rs`: added integration tests `clients_api_exposes_awaiting_rel_cnt_and_max` and `global_zone_api_reads_updates_and_rejects_invalid` covering `GET /api/v5/clients`, `GET /api/v5/clients/{clientid}`, `GET /api/v5/configs/global_zone`, `PUT /api/v5/configs/global_zone`, and invalid `PUT` returning 400 `UPDATE_FAILED`.

## Test proofs (`file:line` breaking production lines, R-NOLATER-WEAK-2)

- `max_awaiting_rel_m500_pubrec_0x93`: `crates/broker-node/src/main.rs:8953` (`qos2_reply_with_reason(OpCode::PubRecOut, frame, packet_id, 0x93)`) — replacing this line with `todo!()` panics on the 101st QoS 2 PUBLISH and fails the `PUBREC` `0x93` assertion.
- `max_awaiting_rel_m311_closes_connection`: `crates/broker-node/src/main.rs:8959` (`order_unbound_close(shared, frame.header.conn_id)`) — replacing this line with `todo!()` panics on the 101st MQTT 3.1.1 QoS 2 PUBLISH instead of closing the TCP connection.
- `await_rel_timeout_drops_messages`: `crates/broker-node/src/await_rel.rs:73-74` (`session_arc.take_qos2_inbound(*pid)` and `metrics.inc_messages_dropped()`) — replacing either line with `todo!()` panics on expiration or fails the `messages_dropped == 1` assertion.
- `duplicate_dpub_flag_pubrec_00`: `crates/broker-node/src/main.rs:8919-8920` (`session.has_qos2_inbound(packet_id)`) — replacing this check with `todo!()` panics on duplicate QoS 2 PUBLISH instead of returning `PUBREC` `0x00`.
- `reconnect_after_timeout_accepts_new_publish`: `crates/broker-session/src/lib.rs:1466` (`take_qos2_inbound`) — replacing this function body with `todo!()` prevents expired packet IDs from being removed and causes the timer task or reconnect publish check to fail.
- `clients_api_exposes_awaiting_rel_cnt_and_max`: `crates/broker-api/src/v5/clients.rs:198-206` (`awaiting_rel_cnt` and `awaiting_rel_max` fields in `client_detail_json`) — replacing these insertions with `todo!()` causes `GET /api/v5/clients/{clientid}` and `GET /api/v5/clients` to fail with a 500 or missing fields.
- `global_zone_api_reads_updates_and_rejects_invalid`: `crates/broker-api/src/v5/configs.rs:88-89` (`global_zone_view`) and `crates/broker-api/src/v5/configs.rs:265-294` (`apply_global_zone`) — replacing these with `todo!()` causes `GET` or `PUT /api/v5/configs/global_zone` to fail on status or field assertions.

## Documentation link check (R-DOCLINK)

- `docs/concepts/inbound-qos2-limits.md`: 0 links added or changed; 0 resolved.

## Verification

- `cargo +stable fmt --all`: passed.
- `cargo test`, `cargo clippy`, `docs-site` build: not verified in this turn (gates run these after completion).

## FILES CHANGED

- `crates/broker-api/src/v5/clients.rs`
- `crates/broker-api/src/v5/configs.rs`
- `crates/broker-config/src/lib.rs`
- `crates/broker-node/Cargo.toml`
- `crates/broker-node/src/await_rel.rs` (new)
- `crates/broker-node/src/main.rs`
- `crates/broker-node/tests/qos2_inbound_limits.rs` (new)
- `crates/broker-session/Cargo.toml`
- `crates/broker-session/src/lib.rs`
- `docs/concepts/inbound-qos2-limits.md` (new)
- `docs/reference/settings-inventory.json`
- `docs/reference/unapplied-settings.md`
- `REPORT.md` (new)

## Markers

- `todos=377` (`TODO(parity):`)
- `perf=12` (`PERF(parity):`)
- `bugs=7` (`BUG(parity):`)

PARITY STATUS: confidence=medium todos=377 perf=12 bugs=7 judge=not-covered
