#!/usr/bin/env python3
"""Unit tests for scripts/check_broker_test_start.py."""

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_broker_test_start as guard


class CheckBrokerTestStartTests(unittest.TestCase):
    def test_allowlist_does_not_leak_to_following_function(self) -> None:
        source = """
#[test]
fn df18_broker_refuses_unapplied_config_knobs_and_invalid_observability_on_boot() {
    let _out = Command::new(kernel_binary()).arg("--config-dir").output();
}

#[tokio::test]
async fn unrelated_broker_start() {
    let _child = Command::new(kernel_binary()).spawn().unwrap();
}
"""
        path = pathlib.Path("crates/broker-node/tests/invalid_config_startup.rs")
        violations = guard.check_source(path, source)
        self.assertEqual(len(violations), 1, f"expected 1 violation, got: {violations}")
        self.assertIn("direct indramqtt spawn", violations[0])
        self.assertIn(":9:", violations[0])

    def test_flags_port_zero_returning_helper_with_named_var(self) -> None:
        source = """
fn free_loopback_port() -> u16 {
    let sock = TcpListener::bind("127.0.0.1:0").expect("bind");
    sock.local_addr().expect("addr").port()
}
"""
        path = pathlib.Path("crates/broker-node/tests/invalid_config_startup.rs")
        violations = guard.check_source(path, source)
        self.assertEqual(len(violations), 1, f"expected 1 violation, got: {violations}")
        self.assertIn("port-0 returning helper function forbidden", violations[0])

    def test_allows_held_blocker_socket_in_test_function(self) -> None:
        source = """
#[tokio::test]
async fn bind_failure_keeps_blocker_open() {
    let blocker = TcpListener::bind("127.0.0.1:0").expect("bind");
    let _port = blocker.local_addr().expect("addr").port();
}
"""
        path = pathlib.Path("crates/broker-node/tests/rust_equivalents/tc_028.rs")
        self.assertEqual(guard.check_source(path, source), [])

    def test_allows_explicitly_allowlisted_port_probe_helper(self) -> None:
        source = """
fn free_loopback_port() -> u16 {
    let sock = TcpListener::bind("127.0.0.1:0").expect("bind");
    sock.local_addr().expect("addr").port()
}
"""
        path = pathlib.Path("crates/broker-node/tests/e2e_broker_start.rs")
        self.assertEqual(guard.check_source(path, source), [])


if __name__ == "__main__":
    unittest.main()
