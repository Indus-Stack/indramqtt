VERDICT: changes

FILES READ:
- /work/team/migration/RULEBOOK.md
- /work/team/harness/LESSONS.md
- /work/team/parity/REVIEW-BRIEF.md
- /work/team/tickets/TR-027-rust-tests.md
- /work/state/TR-027-arbiter1.log
- /work/state/TR-027-reviewB1.log
- /work/team/tickets/rows/TR-027.tsv
- crates/broker-api/tests/rust_equivalents/main.rs
- crates/broker-api/tests/rust_equivalents/tr_027.rs
- TR-027-report.md
- crates/broker-api/src/v5/mfa.rs
- crates/broker-api/src/v5/delayed.rs
- crates/broker-api/src/v5/license.rs
- crates/broker-api/src/api_auth.rs
- crates/broker-api/src/v5/mod.rs
- crates/broker-api/src/lib.rs
- crates/broker-api/src/tests/licensing.rs
- crates/broker-api/src/tests/users.rs
- crates/broker-api/tests/rust_equivalents/tr_003.rs
- crates/broker-api/tests/rust_equivalents/tr_026.rs
- crates/broker-api/tests/rust_equivalents/tr_025.rs
- /work/state/TR-027.pre.log

REACHABILITY:
- broker_delayed::DelayedScheduler (state.delayed): writer crates/broker-delayed/src/lib.rs (persist_and_schedule, remove_by_topic, list_entries, config methods)
- LicenseStore (state.license): writer crates/broker-api/src/v5/license.rs (license_document, update_license, set_setting, get_setting)
- AdminUserStore (state.admin_users): writer crates/broker-api/src/admin_users.rs (create, mfa_admin_enrol, mfa_disable, mfa_status)
- ApiKeyStore (state.api_keys): writer crates/broker-api/src/v5/api_keys.rs (create)
- RuleEngine: writer crates/broker-rules/src/lib.rs (RuleEngine::new)

PROOF:
- Row 5 (kept): Existing test tr_003.rs:128-136 proves viewer DELETE /users/{username}/mfa → 403 FORBIDDEN via HTTP API. Production entry: require_api_auth middleware at api_auth.rs:471-498 (scope check for DELETE on /users/_,/mfa). Change to break: api_auth.rs:284 return None for mfa_management scope.
- Row 6 (added): Test tr_027_delete_delayed_message_unreachable_node proves DELETE /delayed/messages/unknown-node/{id} → 400 INVALID_NODE via HTTP API. Production entry: delayed.rs:263-264 is_local_node check in delete_delayed_message. Change to break: delayed.rs:215 is_local_node return true for unknown node.
- Row 7 (added): Test tr_027_delete_delayed_messages_via_topic proves DELETE /delayed/messages/{topic} → 204 via HTTP API. Production entry: delayed.rs:328 remove_by_topic in delete_delayed_by_topic. Change to break: delayed.rs:328 return 0.
- Row 8 (added): Test tr_027_large_payload_renders_marker proves GET /delayed/messages with >2048 byte payload → PAYLOAD_TO_LARGE via HTTP API. Production entry: delayed.rs:167-168 message_json payload size check. Change to break: delayed.rs:167 remove size check.
- Row 9 (added): Test tr_027_list_delayed_messages_returns_data_and_meta proves GET /delayed/messages → 200 with data array and meta object via HTTP API. Production entry: delayed.rs:207 meta_page in list_delayed_messages. Change to break: delayed.rs:207 remove meta from response.
- Row 11 (added): Test tr_027_delayed_config_read_write proves GET/PUT /delayed → 200 with config via HTTP API. Production entry: delayed.rs:99 set_enable in put_delayed_config. Change to break: delayed.rs:99 not persist enable=false.
- Row 12 (kept): Existing test licensing.rs:10-13 proves GET /license → 200 open-source document via HTTP API. Production entry: license.rs:60-72 license_document fields. Change to break: license.rs:59 return different document.
- Row 13 (kept): Existing test licensing.rs:23-41 proves GET/PUT /license/setting → 200 via HTTP API. Production entry: license.rs:369 set_setting persistence. Change to break: license.rs:369 not persist.
- Row 17 (kept): Existing test licensing.rs:19-21 proves POST /license with invalid JSON → 400 BAD_REQUEST via HTTP API. Production entry: license.rs:83-89 JSON validation in update_license. Change to break: license.rs:83 accept non-JSON.
- Row 19 (kept): Existing test licensing.rs:14-18 proves POST /license with "default" key → 200 document via HTTP API. Production entry: license.rs:82-91 key acceptance in update_license. Change to break: license.rs:82 reject "default" key.

SLOP:
- TR-027-report.md:5: Row 5 outcome "added" should be "kept" (existing integration test tr_003.rs:128-136 covers DELETE /users/{username}/mfa with viewer token through HTTP API) [R-ENTRY, L-007]
- TR-027-report.md:35: Row 12 outcome "added" should be "kept" (existing integration test licensing.rs:10-13 covers GET /license through HTTP API) [R-ENTRY, L-007]
- TR-027-report.md:36: Row 13 outcome "added" should be "kept" (existing integration test licensing.rs:23-41 covers GET/PUT /license/setting through HTTP API) [R-ENTRY, L-007]
- TR-027-report.md:40: Row 17 outcome "added" should be "kept" (existing integration test licensing.rs:19-21 covers POST /license invalid JSON through HTTP API) [R-ENTRY, L-007]
- TR-027-report.md:42: Row 19 outcome "added" should be "kept" (existing integration test licensing.rs:14-18 covers POST /license default key through HTTP API) [R-ENTRY, L-007]

CLASSES: SPEC-MISS