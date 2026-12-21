#!/usr/bin/env python3
"""Build the product inventories from the code (DX-01).

Read the sources. Write JSON. Keep the two in sync.
Run from the workspace root:
  python3 docs/_tools/inventory.py --write   # rewrite the files
  python3 docs/_tools/inventory.py --check   # fail when a file drifts

One generator owns all seven files in docs/_inventory/:
  cli.json, config.json, api.json, mcp.json,
  rules.json, connectors.json, metrics.json.
A drift test fails when a committed file differs.
Standard library only. No network.
"""
import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "_inventory"
TOOLS = ROOT / "tools"

sys.path.insert(0, str(TOOLS))
import gen_reference_docs as gen  # noqa: E402


def write_json(name, payload):
    """Write one inventory file with stable key order."""
    path = OUT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    path.write_text(text, encoding="utf-8")


def read_json(name):
    """Read one committed inventory file."""
    return json.loads((OUT / name).read_text(encoding="utf-8"))


def build_cli():
    """List every binary, command and flag from the code."""
    # The tables are the canonical list. The check below
    # proves each row against the command definitions.
    gen.check_cli_against_sources()
    flags = [
        {
            "flag": flag,
            "kind": kind,
            "default": default,
            "setting": home,
            "effect": effect,
        }
        for flag, kind, default, home, effect in gen.INDRA_MQTT_FLAGS
    ]
    commands = [
        {"command": "indra " + name, "effect": effect}
        for name, effect in gen.CTL_COMMANDS
    ]
    # Run each --help when the binaries exist. The gates build
    # first, so the check sees live help there. A missing binary
    # keeps the source parse as the inventory with a clear state.
    # The live --help run depends on a built binary in ./target, which
    # exists on some machines and not on others. Run it only on request
    # (INVENTORY_LIVE_HELP=1), so the committed inventory is the same
    # everywhere and the drift check does not depend on the machine.
    if os.environ.get("INVENTORY_LIVE_HELP") == "1":
        live = try_live_help()
    else:
        live = {"binaries": {}, "checked": False, "state": "not-run"}
    return {
        "binaries": [
            {"name": "indramqtt", "flags": flags},
            {"name": "indra", "commands": commands},
        ],
        "live_help": live,
    }


def try_live_help():
    """Run --help on each binary when one exists. No build here."""
    state = {"checked": False, "binaries": {}}
    cands = [
        ROOT / "target" / "debug" / "indramqtt",
        ROOT / "target" / "ci-check" / "debug" / "indramqtt",
    ]
    kernel = next((p for p in cands if p.is_file()), None)
    ctl = next(
        (
            p
            for p in (
                ROOT / "target" / "debug" / "indra",
                ROOT / "target" / "ci-check" / "debug" / "indra",
            )
            if p.is_file()
        ),
        None,
    )
    if kernel is None and ctl is None:
        state["state"] = "binary-missing"
        return state
    state["checked"] = True
    state["state"] = "checked"
    if kernel is not None:
        state["binaries"]["indramqtt"] = run_help([str(kernel)])
    if ctl is not None:
        state["binaries"]["indra"] = run_help([str(ctl), "ctl", "--help"])
        # TODO(parity): which ctl subgroup help lines form the full
        # command list when a group gains a nested level? The rulebook
        # does not decide the depth. Current choice records top help.
    return state


def run_help(argv):
    """Run one --help. Return its flags and exit code."""
    try:
        proc = subprocess.run(
            argv + ["--help"] if argv[-1] != "--help" else argv,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc)[:120]}
    text = proc.stdout + proc.stderr
    flags = sorted({m for m in re.findall(r"--[a-z][a-z0-9-]*", text)})
    return {"ok": proc.returncode == 0, "flags": flags}


def build_config():
    """List every setting of the configuration schema."""
    fields = gen.load_fields()
    return {
        "settings": [
            {
                "path": f["path"],
                "type": f["type"],
                "default": f["default"],
                "range": f["range"],
                "doc": f["doc"],
            }
            for f in fields
        ]
    }


def build_api():
    """List every operation of the served OpenAPI document."""
    spec = gen.load_openapi()
    ops = []
    for path in sorted(spec.get("paths", {})):
        item = spec["paths"][path]
        if not isinstance(item, dict):
            continue
        for method in sorted(item):
            op = item[method]
            if not isinstance(op, dict):
                continue
            tags = op.get("tags", [])
            ops.append(
                {
                    "method": method,
                    "path": path,
                    "operation_id": op.get("operationId", ""),
                    "tags": tags if isinstance(tags, list) else [],
                    "summary": op.get("summary", ""),
                }
            )
    return {"operations": ops}


MCP_ROUTE_METHODS = ("get", "post", "put", "delete", "patch", "head", "options")


def _skip_rust_trivia(src, i):
    """Advance past whitespace and Rust line/block comments."""
    n = len(src)
    while i < n:
        if src[i].isspace():
            i += 1
        elif src.startswith("//", i):
            nl = src.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
        elif src.startswith("/*", i):
            i += 2
            depth = 1
            while i < n and depth > 0:
                if src.startswith("/*", i):
                    depth += 1
                    i += 2
                elif src.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
        else:
            break
    return i


def _read_rust_string(src, i):
    """Read a Rust string literal starting at src[i] == '"'."""
    i += 1
    out = []
    n = len(src)
    while i < n:
        c = src[i]
        if c == "\\" and i + 1 < n:
            nxt = src[i + 1]
            if nxt == "n":
                out.append("\n")
            elif nxt == "t":
                out.append("\t")
            else:
                out.append(nxt)
            i += 2
        elif c == '"':
            i += 1
            break
        else:
            out.append(c)
            i += 1
    return "".join(out), i


def _read_rust_ident(src, i):
    """Read an ASCII identifier starting at i."""
    n = len(src)
    start = i
    while i < n and (src[i].isascii() and (src[i].isalnum() or src[i] == "_")):
        i += 1
    return src[start:i], i


def scan_axum_routes(source, prefix):
    """Scan axum .route(...) registrations matching route_scan.rs."""
    out = []
    i = 0
    n = len(source)
    while i < n:
        i = _skip_rust_trivia(source, i)
        if i >= n:
            break
        if source[i] == '"':
            _, i = _read_rust_string(source, i)
        elif source.startswith(".route", i):
            j = i + len(".route")
            while j < n and source[j].isspace():
                j += 1
            if j < n and source[j] == "(":
                i = j + 1
                depth = 1
                path = None
                methods = []
                while i < n and depth > 0:
                    c = source[i]
                    if c == '"':
                        lit, i = _read_rust_string(source, i)
                        if depth == 1 and path is None:
                            path = lit
                        continue
                    if source.startswith("//", i):
                        nl = source.find("\n", i + 2)
                        i = n if nl == -1 else nl + 1
                        continue
                    if source.startswith("/*", i):
                        i += 2
                        nested = 1
                        while i < n and nested > 0:
                            if source.startswith("/*", i):
                                nested += 1
                                i += 2
                            elif source.startswith("*/", i):
                                nested -= 1
                                i += 2
                            else:
                                i += 1
                        continue
                    if c == "(":
                        depth += 1
                        i += 1
                        continue
                    if c == ")":
                        depth -= 1
                        i += 1
                        continue
                    if depth == 1 and c.isascii() and (c.isalpha() or c == "_"):
                        ident, i = _read_rust_ident(source, i)
                        k = i
                        while k < n and source[k].isspace():
                            k += 1
                        if k < n and source[k] == "(" and ident in MCP_ROUTE_METHODS:
                            methods.append(ident.upper())
                        continue
                    i += 1
                if path is not None:
                    full_path = prefix + path
                    for method in methods:
                        out.append((method, full_path))
            else:
                i += 1
        else:
            i += 1
    seen = set()
    unique = []
    for method, path in sorted(out, key=lambda pair: (pair[1], pair[0])):
        if (method, path) not in seen:
            seen.add((method, path))
            unique.append((method, path))
    return unique


def _clean_mcp_segment(segment):
    """Mirror clean_segment() from crates/broker-api/src/mcp/route_scan.rs."""
    out = []
    gap = True
    for c in segment:
        if c.isascii() and c.isalnum():
            out.append(c.lower())
            gap = False
        elif not gap:
            out.append("_")
            gap = True
    return "".join(out).strip("_")


def mcp_tool_name_for(method, path):
    """Mirror tool_name_for() from crates/broker-api/src/mcp/route_scan.rs."""
    parts = [method.lower()]
    for segment in path.split("/"):
        if not segment:
            continue
        if segment.startswith(":"):
            parts.append("by_" + _clean_mcp_segment(segment[1:]))
        elif segment.startswith("*"):
            parts.append("all_" + _clean_mcp_segment(segment[1:]))
        else:
            parts.append(_clean_mcp_segment(segment))
    name = "_".join(parts)
    while "__" in name:
        name = name.replace("__", "_")
    return name.strip("_")


def mcp_exclusions():
    """Read (method, path) exclusions from crates/broker-api/src/mcp/catalog.rs."""
    src = (
        ROOT / "crates" / "broker-api" / "src" / "mcp" / "catalog.rs"
    ).read_text(encoding="utf-8")
    match = re.search(
        r"pub const EXCLUSIONS\b.*?=\s*&\[(.*?)\];",
        src,
        re.DOTALL,
    )
    if match is None:
        return set()
    exclusions = set()
    for block in re.findall(r"Exclusion\s*\{(.*?)\}", match.group(1), re.DOTALL):
        m_method = re.search(r'method:\s*"([^"]+)"', block)
        m_path = re.search(r'path:\s*"([^"]+)"', block)
        if m_method and m_path:
            exclusions.add((m_method.group(1), m_path.group(1)))
    return exclusions


def build_mcp():
    """List every live MCP tool from the router and catalog definitions."""
    api = ROOT / "crates" / "broker-api" / "src"
    v1_routes = []
    for name in ("mod.rs", "access.rs", "mqtt.rs", "integration.rs", "ops.rs"):
        v1_routes.extend(
            scan_axum_routes(
                (api / "v1" / name).read_text(encoding="utf-8"), "/api/v1"
            )
        )
    lib_routes = scan_axum_routes(
        (api / "lib.rs").read_text(encoding="utf-8"), ""
    )
    exclusions = mcp_exclusions()
    tools = [
        {"method": "GET", "name": "broker_status", "path": "/api/v1/status"},
        {"method": "POST", "name": "list_toolsets", "path": "/mcp"},
        {"method": "POST", "name": "subscribe_collect", "path": "/mcp"},
    ]
    seen_routes = set()
    for method, path in v1_routes + lib_routes:
        if (method, path) in exclusions or (method, path) in seen_routes:
            continue
        seen_routes.add((method, path))
        tools.append(
            {
                "method": method,
                "name": mcp_tool_name_for(method, path),
                "path": path,
            }
        )
    tools.sort(key=lambda row: row["name"])
    return {"endpoint": "POST /mcp", "tools": tools}


def rust_string_list(src, const_name):
    """Read one &[&str] constant body from Rust source."""
    match = re.search(
        const_name + r"\s*:\s*&\[[^\]]*?\]?\s*=\s*&\[(.*?)\];",
        src,
        re.DOTALL,
    )
    if match is None:
        return []
    return re.findall(r'"([^"]+)"', match.group(1))


def test_only_connector_kinds():
    """Read KindState::TestOnly names from crates/broker-config/src/capability.rs."""
    src = (
        ROOT / "crates" / "broker-config" / "src" / "capability.rs"
    ).read_text(encoding="utf-8")
    kinds = set()
    for block in re.findall(r"KindRow\s*\{(.*?)\}", src, re.DOTALL):
        if "KindState::TestOnly" not in block:
            continue
        name = re.search(r'name:\s*"([^"]+)"', block)
        if name:
            kinds.add(name.group(1))
        aliases = re.search(r"aliases:\s*&\[(.*?)\]", block, re.DOTALL)
        if aliases:
            kinds.update(re.findall(r'"([^"]+)"', aliases.group(1)))
    return kinds


def build_rules():
    """List SQL clauses, operators, functions, actions and events."""
    rules = ROOT / "crates" / "broker-rules" / "src"
    stdlib = (rules / "stdlib.rs").read_text(encoding="utf-8")
    # Broker UDF names registered in stdlib.rs. Each registration
    # names the function once. Sorted for a stable file.
    udfs = sorted(set(re.findall(r'add\("([a-zA-Z_][a-zA-Z0-9_]*)"', stdlib)))
    events_src = (rules / "events.rs").read_text(encoding="utf-8")
    producers = re.search(
        r"const EVENT_PRODUCERS\b.*?=\s*\[(.*?)\];",
        events_src,
        re.DOTALL,
    )
    events = (
        sorted(set(re.findall(r'event:\s*"([^"]+)"', producers.group(1))))
        if producers is not None
        else []
    )
    std_sql = (rules / "std_sql.rs").read_text(encoding="utf-8")
    clauses = sorted(
        set(re.findall(r"\b(SELECT|FROM|WHERE|GROUP BY|HAVING|ORDER BY|LIMIT)\b", std_sql))
    )
    operators = sorted(
        set(
            re.findall(
                r"\b(AND|OR|NOT|LIKE|IN|BETWEEN|IS NULL|IS NOT NULL)\b", std_sql
            )
        )
    )
    connectors = build_connectors()
    excluded = test_only_connector_kinds()
    actions = sorted(
        {c["kind"] for c in connectors["connectors"] if c["kind"] not in excluded}
    )
    return {
        "clauses": clauses,
        "operators": operators,
        # TODO(parity): which builtin names does the SQL engine crate
        # export at runtime beyond these tree UDFs? The rulebook does
        # not decide the static source. Current choice lists tree UDFs.
        "functions": [{"name": name} for name in udfs],
        "builtin_source": "rekuiper_sql::builtin_function_metadata",
        "actions": actions,
        "events": events,
    }

def build_connectors():
    """List every connector kind and its tier from the code."""
    lib = (ROOT / "crates" / "broker-config" / "src" / "lib.rs").read_text(
        encoding="utf-8"
    )
    known = rust_string_list(lib, "KNOWN_CONNECTOR_TYPES")
    actions = rust_string_list(lib, "KNOWN_ACTION_TYPES")
    conn_lib = (ROOT / "crates" / "broker-connectors" / "src" / "lib.rs").read_text(
        encoding="utf-8"
    )
    tiers = dict(re.findall(r'"([a-z0-9_]+)"\s*=>\s*"(community|enterprise)"', conn_lib))
    kinds = sorted(set(known) | set(actions))
    return {
        "connectors": [
            {"kind": k, "tier": tiers.get(k, "community")} for k in kinds
        ]
    }


def build_metrics():
    """List every metric name from the live metrics endpoint code."""
    src = (ROOT / "crates" / "broker-observability" / "src" / "lib.rs").read_text(
        encoding="utf-8"
    )
    names = sorted(set(re.findall(r"indramqtt_[a-z0-9_]+", src)))
    return {"metrics": [{"name": n} for n in names]}


BUILDERS = {
    "cli.json": build_cli,
    "config.json": build_config,
    "api.json": build_api,
    "mcp.json": build_mcp,
    "rules.json": build_rules,
    "connectors.json": build_connectors,
    "metrics.json": build_metrics,
}


def build_all():
    """Build every inventory payload. Return name to payload."""
    return {name: fn() for name, fn in BUILDERS.items()}


def main(argv):
    """Run the generator. --write stores. --check diffs."""
    parser = argparse.ArgumentParser(description="Build product inventories.")
    parser.add_argument("--write", action="store_true", help="rewrite the files")
    parser.add_argument("--check", action="store_true", help="fail on drift")
    args = parser.parse_args(argv)
    fresh = build_all()
    if args.write:
        for name, payload in fresh.items():
            write_json(name, payload)
        print(f"wrote {len(fresh)} inventories to {OUT}")
        return 0
    if args.check:
        bad = 0
        for name, payload in fresh.items():
            want = json.dumps(payload, indent=2, sort_keys=True) + "\n"
            try:
                have = (OUT / name).read_text(encoding="utf-8")
            except OSError:
                print(f"drift: {name} is missing: run --write")
                bad += 1
                continue
            if have != want:
                print(f"drift: {name} differs: run --write")
                bad += 1
        if bad:
            return 1
        print(f"inventories match: {len(fresh)} files")
        return 0
    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
