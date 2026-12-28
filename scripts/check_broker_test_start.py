#!/usr/bin/env python3
"""Fail if broker-node integration tests spawn `indramqtt` directly or
allocate ephemeral ports using open-and-close `TcpListener::bind(...:0)`.

Every broker integration test must use `crates/broker-node/tests/common/mod.rs`
(`BrokerBuilder` / `TestBroker`), which allocates isolated `TempDir` folders,
binds port `0`, and reads the real bound addresses from broker output.

One-shot CLI invocations (`--help`, `--check-config`, `--licence-request-out`,
`repair-state-acl`, `--version`) are permitted.
"""

from __future__ import annotations

import pathlib
import re
import sys

TESTS_ROOT = pathlib.Path("crates/broker-node/tests")
COMMON_DIR = TESTS_ROOT / "common"

ONE_SHOT_FLAGS = (
    "--help",
    "--check-config",
    "--licence-request-out",
    "repair-state-acl",
    "--version",
)

# Narrow allowlist of (path_suffix, func_name) for direct spawns that are NOT
# long-lived broker daemons:
# - conformance/support.rs::run_boot_expect_failure: expects boot failure with piped output
# - df41_empty_listeners_and_reserved_tenant.rs::df41_zero_listeners_refuses_boot_before_the_control_planes:
#   intentional boot-failure test that keeps MQTT/API/CoAP sockets open while the broker exits 1
# - invalid_config_startup.rs::{test_broker_startup_with_conflicting_path_parents_exits_one,
#   df18_broker_refuses_unapplied_config_knobs_and_invalid_observability_on_boot}:
#   intentional boot-failure tests validating non-zero exit on invalid config
# - node_sites_recovery.rs::test_invalid_args_with_closed_stdout_exits_four:
#   one-shot CLI test invoking `--invalid-flag-that-does-not-exist` with closed stdout
ALLOWED_DIRECT_SPAWN_ENTRIES = (
    ("conformance/support.rs", "run_boot_expect_failure"),
    ("df41_empty_listeners_and_reserved_tenant.rs", "df41_zero_listeners_refuses_boot_before_the_control_planes"),
    ("invalid_config_startup.rs", "test_broker_startup_with_conflicting_path_parents_exits_one"),
    ("invalid_config_startup.rs", "df18_broker_refuses_unapplied_config_knobs_and_invalid_observability_on_boot"),
    ("node_sites_recovery.rs", "test_invalid_args_with_closed_stdout_exits_four"),
)

# Narrow allowlist of (path_suffix, func_name) for open-and-close port probes
# required by external wrapper scripts that do not accept port 0:
# - e2e_broker_start.rs::free_loopback_port: tests tools/e2e_broker/start.sh,
#   which requires explicit E2E_MQTT_BIND / E2E_API_BIND values.
ALLOWED_PORT_PROBE_ENTRIES = (
    ("e2e_broker_start.rs", "free_loopback_port"),
)

BAD_PORT_HELPER_RE = re.compile(
    r"\bfn\s+(?:free_port|ephemeral_port|ephemeral_tcp_port|distinct_ports|distinct_port_vec|collect_distinct_ports)\s*\("
)
TCP_BIND_ZERO_RE = re.compile(r"TcpListener::bind\s*\(\s*\"[^\"]*:0\"")
COMMAND_NEW_SPAWN_RE = re.compile(
    r"Command::new\s*\(\s*(?:kernel_binary\s*\(\s*\)|common::kernel_binary\s*\(\s*\)|&?bin|\"[^\"]*indramqtt[^\"]*\")"
)
STDIO_NULL_SPAWN_RE = re.compile(r"Stdio::null\s*\(\s*\)")


def strip_comments(source: str) -> str:
    """Replace line and block comments with spaces while keeping newlines."""
    out: list[str] = []
    i = 0
    n = len(source)
    in_str = False
    while i < n:
        ch = source[i]
        if in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(source[i + 1])
                i += 2
                continue
            if ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            while i < n and source[i] != "\n":
                out.append(" ")
                i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            out.append("  ")
            i += 2
            while i < n and not (source[i] == "*" and i + 1 < n and source[i + 1] == "/"):
                out.append("\n" if source[i] == "\n" else " ")
                i += 1
            if i < n:
                out.append("  ")
                i += 2
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def check_file(path: pathlib.Path) -> list[str]:
    violations: list[str] = []
    raw = path.read_text(encoding="utf-8")
    clean = strip_comments(raw)
    lines = clean.splitlines()
    raw_lines = raw.splitlines()

    for idx, line in enumerate(lines):
        lineno = idx + 1
        window = "\n".join(lines[idx : min(idx + 12, len(lines))])
        prev_window = "\n".join(lines[max(0, idx - 120) : idx + 1])

        if BAD_PORT_HELPER_RE.search(line):
            violations.append(
                f"{path}:{lineno}: open-and-close port helper forbidden: {raw_lines[idx].strip()}"
            )

        if TCP_BIND_ZERO_RE.search(line):
            short_window = "\n".join(lines[idx : min(idx + 6, len(lines))])
            # Catch inline open-and-close: TcpListener::bind("127.0.0.1:0")...local_addr()...port()
            if ".local_addr()" in short_window and ".port()" in short_window:
                # Allow explicitly exempted wrapper-script test helper.
                if any(
                    path.as_posix().endswith(suffix) and f"fn {fn}" in prev_window
                    for suffix, fn in ALLOWED_PORT_PROBE_ENTRIES
                ):
                    continue
                # Permit when bound to a named variable kept open (e.g. `let blocker = TcpListener::bind(...)`)
                if not re.match(r"^\s*let\s+(?:mut\s+)?[A-Za-z_]\w*\s*=\s*(?:.*::)?TcpListener::bind", line):
                    violations.append(
                        f"{path}:{lineno}: open-and-close TcpListener::bind(...:0) forbidden: {raw_lines[idx].strip()}"
                    )

        if COMMAND_NEW_SPAWN_RE.search(line):
            # Allow one-shot CLI invocations.
            if any(flag in window for flag in ONE_SHOT_FLAGS):
                continue
            # Allow explicitly exempted boot-failure and one-shot CLI helpers.
            if any(
                path.as_posix().endswith(suffix) and f"fn {fn}" in prev_window
                for suffix, fn in ALLOWED_DIRECT_SPAWN_ENTRIES
            ):
                continue
            # Allow raw `bin` only when clearly derived from CARGO_BIN_EXE_indramqtt and one-shot.
            if "Command::new(bin)" in line or "Command::new(&bin)" in line:
                file_has_one_shot = any(flag in clean for flag in ONE_SHOT_FLAGS)
                if file_has_one_shot and ".output()" in window:
                    continue
            violations.append(
                f"{path}:{lineno}: direct indramqtt spawn outside tests/common/: {raw_lines[idx].strip()}"
            )

    return violations


def main() -> int:
    if not TESTS_ROOT.is_dir():
        print(f"error: {TESTS_ROOT} not found", file=sys.stderr)
        return 1

    all_violations: list[str] = []
    for path in sorted(TESTS_ROOT.rglob("*.rs")):
        if COMMON_DIR in path.parents:
            continue
        all_violations.extend(check_file(path))

    if all_violations:
        print("check_broker_test_start.py failed:", file=sys.stderr)
        for v in all_violations:
            print(f"  {v}", file=sys.stderr)
        return 1

    print("check_broker_test_start.py: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
