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
FN_DECL_RE = re.compile(r"\bfn\s+([A-Za-z_]\w*)\b")
FN_RETURNS_PORT_RE = re.compile(r"->\s*(?:Option<|Result<)?\s*u16\b")
TCP_BIND_ZERO_RE = re.compile(r"TcpListener::bind\s*\(\s*\"[^\"]*:0\"")
COMMAND_NEW_SPAWN_RE = re.compile(
    r"Command::new\s*\(\s*(?:kernel_binary\s*\(\s*\)|common::kernel_binary\s*\(\s*\)|&?bin|\"[^\"]*indramqtt[^\"]*\")"
)


def strip_comments_and_strings(source: str, keep_strings: bool = True) -> str:
    """Replace line and block comments (and optionally string contents) with
    spaces while preserving newlines and character offsets."""
    out: list[str] = []
    i = 0
    n = len(source)
    while i < n:
        ch = source[i]
        # Raw string literal: r#"..."# or r"..."
        if ch == "r" and i + 1 < n and (source[i + 1] == "#" or source[i + 1] == '"'):
            j = i + 1
            while j < n and source[j] == "#":
                j += 1
            if j < n and source[j] == '"':
                hashes = j - (i + 1)
                end_delim = '"' + ("#" * hashes)
                out.append(source[i : j + 1])
                i = j + 1
                while i < n and not source.startswith(end_delim, i):
                    c = source[i]
                    if keep_strings or c == "\n":
                        out.append(c)
                    else:
                        out.append(" ")
                    i += 1
                if i < n:
                    out.append(end_delim)
                    i += len(end_delim)
                continue
        if ch == '"':
            out.append('"')
            i += 1
            while i < n:
                c = source[i]
                if c == "\\" and i + 1 < n:
                    out.append(c if keep_strings else " ")
                    nxt = source[i + 1]
                    out.append(nxt if keep_strings or nxt == "\n" else " ")
                    i += 2
                    continue
                if c == '"':
                    out.append('"')
                    i += 1
                    break
                out.append(c if keep_strings or c == "\n" else " ")
                i += 1
            continue
        # Char literal like '{' or '}' so it does not skew brace depth
        if not keep_strings and ch == "'":
            if i + 2 < n and source[i + 1] != "\\" and source[i + 2] == "'":
                out.append("' '")
                i += 3
                continue
            if i + 3 < n and source[i + 1] == "\\" and source[i + 3] == "'":
                out.append("'  '")
                i += 4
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


def find_enclosing_functions(clean_no_strings: str) -> tuple[list[str | None], dict[str, tuple[int, int, str]]]:
    """Return:
    - per-line enclosing function name (0-indexed lines), or None if outside any fn body
    - mapping fn_name -> (start_line_0idx, end_line_0idx, header_text) for each function body
      (when the same name appears multiple times in a file, keep the last for header lookup
      and track exact line scopes in the per-line array).
    """
    lines = clean_no_strings.splitlines()
    per_line: list[str | None] = [None] * len(lines)
    spans: list[tuple[str, int, int, str]] = []

    depth = 0
    fn_stack: list[tuple[str, int, int, str]] = []  # (name, open_depth, start_line, header)
    pending_fn: tuple[str, int, str] | None = None  # (name, decl_line, header_accum)

    for idx, line in enumerate(lines):
        # Record active enclosing fn before scanning braces on this line
        if fn_stack:
            per_line[idx] = fn_stack[-1][0]

        i = 0
        # If there is no pending fn on this line, check for a new fn declaration
        m = FN_DECL_RE.search(line)
        if m and pending_fn is None:
            # Make sure it's not a trait/extern fn signature ending in ';' before '{'
            pending_fn = (m.group(1), idx, line[m.start() :])
        elif pending_fn is not None:
            pending_fn = (pending_fn[0], pending_fn[1], pending_fn[2] + " " + line)

        while i < len(line):
            ch = line[i]
            if ch == ";" and pending_fn is not None and depth <= (fn_stack[-1][1] if fn_stack else 0):
                # Function declaration without a body (e.g. trait method or extern).
                pending_fn = None
            elif ch == "{":
                depth += 1
                if pending_fn is not None:
                    name, start_line, header = pending_fn
                    if per_line[idx] is None:
                        per_line[idx] = name
                    fn_stack.append((name, depth, start_line, header))
                    pending_fn = None
            elif ch == "}":
                if fn_stack and depth == fn_stack[-1][1]:
                    name, _, start_line, header = fn_stack.pop()
                    spans.append((name, start_line, idx, header))
                if depth > 0:
                    depth -= 1
            i += 1

    # Also build unique span lookup keyed by (name, start_line) via returning list in dict-like form
    fn_bodies = {f"{name}@{start}": (start, end, header) for name, start, end, header in spans}
    return per_line, fn_bodies


def _is_allowed(path: pathlib.Path, fn_name: str | None, allowlist: tuple[tuple[str, str], ...]) -> bool:
    if fn_name is None:
        return False
    posix = path.as_posix()
    return any(posix.endswith(suffix) and fn_name == allowed_fn for suffix, allowed_fn in allowlist)


def check_source(path: pathlib.Path, raw: str) -> list[str]:
    violations: list[str] = []
    clean = strip_comments_and_strings(raw, keep_strings=True)
    clean_no_strings = strip_comments_and_strings(raw, keep_strings=False)
    lines = clean.splitlines()
    raw_lines = raw.splitlines()
    per_line_fn, fn_bodies = find_enclosing_functions(clean_no_strings)

    # Flag helper functions that bind TcpListener::bind(...:0) and return only a port number.
    flagged_port_helper_lines: set[int] = set()
    for key, (start_idx, end_idx, header) in fn_bodies.items():
        fn_name = key.split("@", 1)[0]
        if _is_allowed(path, fn_name, ALLOWED_PORT_PROBE_ENTRIES):
            continue
        body_text = "\n".join(lines[start_idx : end_idx + 1])
        if (
            TCP_BIND_ZERO_RE.search(body_text)
            and ".port()" in body_text
            and FN_RETURNS_PORT_RE.search(header)
        ):
            lineno = start_idx + 1
            flagged_port_helper_lines.add(start_idx)
            violations.append(
                f"{path}:{lineno}: port-0 returning helper function forbidden: {raw_lines[start_idx].strip()}"
            )

    for idx, line in enumerate(lines):
        lineno = idx + 1
        enclosing_fn = per_line_fn[idx]
        window = "\n".join(lines[idx : min(idx + 12, len(lines))])

        if BAD_PORT_HELPER_RE.search(line) and idx not in flagged_port_helper_lines:
            if not _is_allowed(path, enclosing_fn, ALLOWED_PORT_PROBE_ENTRIES):
                violations.append(
                    f"{path}:{lineno}: open-and-close port helper forbidden: {raw_lines[idx].strip()}"
                )

        if TCP_BIND_ZERO_RE.search(line):
            short_window = "\n".join(lines[idx : min(idx + 6, len(lines))])
            # Catch inline open-and-close: TcpListener::bind("127.0.0.1:0")...local_addr()...port()
            if ".local_addr()" in short_window and ".port()" in short_window:
                if _is_allowed(path, enclosing_fn, ALLOWED_PORT_PROBE_ENTRIES):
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
            # Allow explicitly exempted boot-failure and one-shot CLI helpers ONLY in that exact function.
            if _is_allowed(path, enclosing_fn, ALLOWED_DIRECT_SPAWN_ENTRIES):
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


def check_file(path: pathlib.Path) -> list[str]:
    return check_source(path, path.read_text(encoding="utf-8"))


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
