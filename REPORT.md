# FL-05: Find why two trunk tests fail at random, and correct the cause

## Summary

Confirmed defect: `#[track_caller]` on the async helper `expect_closed` in
`crates/broker-node/tests/enhanced_auth.rs:190`. `#[track_caller]` is a no-op
on async functions (Rust issue #110011) and is a hard error under the gated
clippy pass, so the `broker-node` tests do not compile
(`FL-05.pre.log`: scoped clippy error, PRECHECK_RESULT 1).

Fix: removed `#[track_caller]`. `expect_closed` now takes
`std::panic::Location::caller()` from each call site, so a timeout panic
names the calling line (file! macro equivalent, the harness-approved
alternative to `#[track_caller]` on async fns). `STEP` (10 seconds) and all
assertions are unchanged. No test was added or removed, so the test names of
crate `broker-node` are the same before and after (testlist ok).

`crates/broker-node/tests/docs_examples.rs`: the panic on differing example
output already states the page, the line of the example, the expected line
and the actual first differing line (KEPT edit; no further change this turn).

Not applied: closing the connection from `crates/broker-node/src/main.rs`
after a protocol error (DROPPED edit; not proven). The report states no
cause of the late close that it did not prove: the available gate log
(`FL-05.pre.log`) stopped at the clippy precheck and never ran the tests, so
no broker path and no test-side cause for the late close is proved.

The failing case from `/work/istate/int-PV-11.gates.log` (2026-11-29)
cannot be named: that path is not present in this environment, and
`FL-05.pre.log` records no test case name, only the compile error in
`enhanced_auth.rs`.

The gate (compilation, clippy, tests) was not run by me; cargo check,
clippy and test belong to the pipeline's build daemon.

## Changes made

- `crates/broker-node/src/main.rs`: reverted the unproven connection-close
  block after a protocol error (DROPPED edit; file restored to base).
- `crates/broker-node/tests/enhanced_auth.rs`: removed `#[track_caller]`
  from `expect_closed`; added a `std::panic::Location<'static>` parameter
  passed as `std::panic::Location::caller()` at all 11 call sites so
  timeout panics name the calling line.
- `crates/broker-node/tests/docs_examples.rs`: unchanged this turn; panic
  message already names page, example line, expected line and actual line
  (KEPT edit from prior task).
- `REPORT.md`: this report.

## Quick check results (from FL-05.pre.log, the gate log seen)

| Check | Result |
|---|---|
| protected | ok |
| deny | ok |
| names | ok |
| size | ok |
| wiring | WIRING_OK |
| crate refusal | ok |
| fmt | ok (`cargo +stable fmt --all` ran clean) |
| check default / all-features | warning: `#[track_caller]` on async functions is a no-op |
| scoped clippy | ERROR: could not compile broker-node test enhanced_auth (fixed by removing `#[track_caller]`) |

## Verification

- `cargo +stable fmt --all`: ran clean before finishing (no changes needed).
- `cargo test`, `cargo clippy`, docs-site build: not verified (gates run these after completion).

## FILES CHANGED

- `crates/broker-node/src/main.rs`
- `crates/broker-node/tests/enhanced_auth.rs`
- `crates/broker-node/tests/docs_examples.rs` (no change this turn)
- `REPORT.md`

## Markers

- `todos=377` (`TODO(parity):`)
- `perf=12` (`PERF(parity):`)
- `bugs=7` (`BUG(parity):`)

PARITY STATUS: confidence=medium todos=377 perf=12 bugs=7 judge=not-covered
