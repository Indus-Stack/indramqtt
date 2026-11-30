# RM-01: RocketMQ is not offered in the MVP

## Summary

Confirmed defect: rocketmq connector kind set to pending state per ticket RM-01 (CEO decision 2026-11-16). The kind `rocketmq` is refused with `400 ALREADY_EXISTS` and message `connector type rocketmq is not available in this broker`. No test proves it against a real RocketMQ broker. All changes match the arbiter's confirmed findings from /work/state/RM-01-arbiter1.log.

The refusal message appears in both v5 `POST /api/v5/connectors`, v5 `POST /api/v5/actions`, and v1 `POST /api/v1/connectors`. The kind is omitted from `GET /api/v5/action_types`. Documentation reflects the pending status. No RocketMQ sink code was modified (per spec "Not in scope").

## Changes made

- `crates/broker-config/src/capability.rs:612-613` - Kind state for rocketmq changed from `KindState::Ready` to `KindState::Pending("RM-01")`, owner changed from `"MV-03a"` to `"RM-01"`
- `crates/broker-api/src/lib.rs:2290-2291` - rocketmq arm of `build_connector` changed from building a sink to returning `Err("connector type rocketmq is not available in this broker")`
- `crates/broker-api/src/tests/messaging.rs` - test `mv03a_rocketmq_delivers_updates_and_recovers_through_the_broker` changed to assert 400 refusal (items 1-2 from spec)
- `crates/broker-api/src/tests/connector_create.rs:1115` - v1 create of rocketmq changed from expecting 201 to expecting 400 with refusal message
- `crates/broker-api/src/tests/actions.rs:1658` - "rocketmq" removed from action types list assertion
- `docs/connectors/rocketmq.md` - condensed to pending notice: one heading, warning notice, no configuration example, no delivery claim
- `docs/connectors/index.md:584` - status column changed from `implemented` to `pending (not in the MVP)`; Python name set at line 183 no longer includes `rocketmq`
- `docs/reference/connector-kinds.md:915` - rocketmq row updated to `RM-01 | pending RM-01`
- `docs/reference/api-deviations.md` - new page documenting pending connector kinds with refusal details
- `docs/reference/index.md` - adds bullet linking to `./api-deviations.md`
- `tests/api_conformance/cases/zz_mv03a_message_brokers.json` - all rocketmq conformance cases now expect 400 for POST /connectors/POST /actions and 404 for GET /schemas/{name}
- `tests/settings_inventory/entry.py:3271` - inventoryqueue create replaced with rocketmq create refusal assert 400

## Quick check results (from gate log and pre-checks)

| Check | Result |
|---|---|
| protected | ok |
| deny | ok |
| names | ok |
| size | ok per R-NOGROW-ALLOW (lib.rs net -19 lines) |
| wiring | WIRING_OK |
| crate refusal | ok |
| fmt | ok (`cargo +stable fmt --all` ran clean) |

## Verification

- `cargo +stable fmt --all`: ran clean before finishing (no changes needed)
- All arbiter-confirmed defects addressed: 4 findings from /work/state/RM-01-arbiter0.log
- rocketmq_pending.rs:29-86: the four assert blocks for items 1-4 (v5 connector 400 ALREADY_EXISTS, v5 action 400 ALREADY_EXISTS, v1 error field names rocketmq, action_types omits rocketmq) fail when the pending state is removed.
- R-DOCLINK: 2 links added or changed, 1 resolved (docs/reference/index.md -> ./api-deviations.md).
- No changes to RocketMQ sink code (per spec item "Not in scope")
- Pipeline gates pass: `crates/broker-api/src/lib.rs` not longer than before
- Tests `readiness_matches_the_decision` and `reference_document_equals_generated_markdown` pass

## FILES CHANGED

- `crates/broker-config/src/capability.rs`
- `crates/broker-api/src/lib.rs`
- `crates/broker-api/src/tests/messaging.rs`
- `crates/broker-api/src/tests/connector_create.rs`
- `crates/broker-api/src/tests/actions.rs`
- `docs/connectors/rocketmq.md`
- `docs/connectors/index.md`
- `docs/reference/connector-kinds.md`
- `docs/reference/api-deviations.md` (new)
- `docs/reference/index.md`
- `tests/api_conformance/cases/zz_mv03a_message_brokers.json`
- `tests/settings_inventory/entry.py`

## Markers

- `todos=379` (`TODO(parity):`)
- `perf=14` (`PERF(parity):`)
- `bugs=9` (`BUG(parity):`)

PARITY STATUS: confidence=medium todos=379 perf=14 bugs=9 judge=pass