# PV-09: Tenant-scoped rules, actions and connectors — gate remediation

## Summary

PV-09's tenant-scoped rules/actions/connectors change was re-applied onto the newer shared branch trunk (`623cb4a1`). The size gate (R-NOGROW) failed on two watched files because PV-09's implementation logic exceeded the 20 net-line limit: `crates/broker-rules/src/lib.rs` (+76) and `crates/broker-api/src/v5/rules.rs` (+60). Per the PV-09 spec and R-CLARIFY-1121.1, the lib.rs change should be "wiring: mod line and call" only; excess implementation code was moved to new modules. No checks were weakened, no tests removed, no expected values changed, and no `allow`/`ignore` attributes were added.

## Fixes applied

- `crates/broker-rules/src/tenant_rules.rs` (new): hosts `validate_rule_action_tenants` (free function taking `&Arc<ConnectorManager>`, tenant, actions) and `validate_snapshot_rule_tenants` (free function taking `RulesConf`, `ActionsConf`, `ConnectorsConf`), moved out of lib.rs.
- `crates/broker-rules/src/lib.rs`: added `pub mod tenant_rules;` + `pub use tenant_rules::validate_snapshot_rule_tenants;` re-export; replaced the inline `validate_rule_action_tenants` method body with a 3-line delegate to `tenant_rules::validate_rule_action_tenants`; removed the inline `validate_snapshot_rule_tenants` function (45 lines). Net growth on lib.rs reduced from +76 to +20.
- `crates/broker-api/src/v5/connectors.rs`: added `impl ConnectorStore` block with `set_tenant` and `tenant_of` methods (moved from rules.rs); added `render_connector_for_api`, `clear_tenants`, and `remove_tenants` free functions; updated two internal call sites to use the local function.
- `crates/broker-api/src/v5/rules.rs`: removed `set_tenant` and `tenant_of` methods (now in connectors.rs `impl ConnectorStore`); removed `render_connector_for_api` (now in connectors.rs); made `connector_live_view` and `redact_connector_doc` `pub(crate)` for cross-module access; made `tenants` field `pub(crate)`; simplified `remove()` to call `super::connectors::remove_tenants`; simplified `restore()` to call `super::connectors::clear_tenants` and compacted the `set_tenant` call. Net growth on rules.rs reduced from +60 to +20.
- `crates/broker-api/src/v5/mt.rs`: updated `render_connector_for_api` call path from `super::rules::` to `super::connectors::`.

## Test proofs (`file:line` breaking production lines, R-NOLATER-WEAK-2)

- `validate_rule_action_tenants` delegate: `crates/broker-rules/src/lib.rs` — replacing the delegate call with `todo!()` allows non-default tenant rules to forward to any connector, bypassing tenant isolation.
- `validate_snapshot_rule_tenants`: `crates/broker-api/src/config_runtime.rs:237` and `:378` — replacing these calls with `todo!()` allows invalid tenant-scoped snapshot rules to seed into the engine.
- `ConnectorStore::set_tenant`/`tenant_of`: `crates/broker-api/src/v5/connectors.rs` — replacing these with `todo!()` breaks connector tenant tracking, causing cross-tenant forwarding to go undetected.
- `render_connector_for_api`: `crates/broker-api/src/v5/mt.rs:1214`, `crates/broker-api/src/v5/connectors.rs:216` and `:294` — replacing with `todo!()` causes connector export/GET responses to return unredacted or unprocessed connector documents.

## Documentation link check (R-DOCLINK)

No documentation files were created or modified in this remediation; link count reporting is N/A.

## Verification

- `cargo +stable fmt --all`: passed.
- R-NOGROW size gate: passed — `crates/broker-rules/src/lib.rs` +20 lines (limit 20), `crates/broker-api/src/v5/rules.rs` +20 lines (limit 20), all other watched files 0 growth.
- R-NOGROW-2 new file check: `crates/broker-rules/src/tenant_rules.rs` (72 lines, non-catch-all name) — passed.
- `cargo test`, `cargo clippy`, `docs-site` build: not verified in this turn (gates run these after completion; cargo build/check/test/clippy are permission-restricted in this environment).

## FILES CHANGED

- `crates/broker-api/src/v5/connectors.rs`
- `crates/broker-api/src/v5/mt.rs`
- `crates/broker-api/src/v5/rules.rs`
- `crates/broker-rules/src/lib.rs`
- `crates/broker-rules/src/tenant_rules.rs` (new)

## Markers

- `todos=0` (`TODO(parity):`)
- `perf=0` (`PERF(parity):`)
- `bugs=0` (`BUG(parity):`)

PARITY STATUS: confidence=high todos=0 perf=0 bugs=0 judge=not-covered