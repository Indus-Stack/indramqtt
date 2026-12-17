//! Coverage report for ticket TC-036 (20 rows).
//! Rows 1-4 kept: licence state, request and install are exercised by the
//! existing test at crates/broker-node/src/indra.rs:4596.
//! Rows 5-10 not built: the clients stats dump command does not exist in
//! the indra CLI (ClientsCommand has List, Show, Kick only).
//! Rows 11-14 not built: the log outputs command does not exist in the
//! indra CLI (CtlCommand has no Log or LogOutputs variant).
//! Row 15 not built: no CLI command or HTTP endpoint exposes the retained
//! message count; sync_retained_stat at crates/broker-node/src/main.rs:6120
//! updates the stats store internally but no production entry reads it.
//! Rows 16-21 kept: QoS 0 congestion behaviour is covered by the existing
//! test at crates/broker-node/src/tests/delivery.rs:1250.
//! No new tests are added: every testable row is already covered, and every
//! uncovered row needs a feature that does not exist yet.
