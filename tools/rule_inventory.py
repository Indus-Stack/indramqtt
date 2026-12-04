#!/usr/bin/env python3
"""Generate the rule inventory and report drift.

Reads the rule parser, function catalogue, actions, and event producers
from `crates/broker-rules`. Writes `tests/e2e/rules/inventory.json` and
`tests/e2e/rules/INVENTORY.md`.

Run with `--write` to update the committed files. Run with `--check` to
fail when the committed files differ from the generated output.
"""

import argparse
import difflib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RULES_SRC = ROOT / "crates" / "broker-rules" / "src"
FUNCTIONS_MD = ROOT / "crates" / "broker-rules" / "FUNCTIONS.md"
OUT_DIR = ROOT / "tests" / "e2e" / "rules"
JSON_FILE = OUT_DIR / "inventory.json"
MARKDOWN_FILE = OUT_DIR / "INVENTORY.md"


def extract_clauses(std_sql_text: str) -> list[dict]:
    """Extract supported SQL clauses from std_sql.rs."""
    clauses = []

    def add(name: str, syntax: str, present: bool, note: str = ""):
        if present:
            clauses.append({"name": name, "syntax": syntax, "note": note})

    add("select", "SELECT <fields>", 'expect_word("SELECT")' in std_sql_text, "Project fields or expressions")
    add("select_wildcard", "SELECT *", "Tok::Star" in std_sql_text and "has_wildcard" in std_sql_text, "Project all payload fields")
    add("alias", "<expr> AS <alias>", "parse_optional_alias" in std_sql_text, "Rename output field")
    add("from", "FROM <source>[, ...]", 'expect_word("FROM")' in std_sql_text, "Topic filter, event source, or stream")
    add("where", "WHERE <cond>", 'peek_word_is("WHERE")' in std_sql_text, "Filter rows before projection")
    add("foreach", "FOREACH <array>", 'expect_word("FOREACH")' in std_sql_text, "Expand array into one row per element")
    add("do", "DO <fields>", 'peek_word_is("DO")' in std_sql_text, "Project fields per FOREACH element")
    add("incase", "INCASE <cond>", 'peek_word_is("INCASE")' in std_sql_text, "Filter per FOREACH element")
    add("case_when", "CASE [expr] WHEN <cond> THEN <res> [ELSE <res>] END", "fn parse_case(" in std_sql_text, "Conditional expression")
    add("group_by", "GROUP BY <expr>[, ...]", 'peek_word_is("GROUP")' in std_sql_text, "Group rows or attach window")
    add("having", "HAVING <cond>", 'peek_word_is("HAVING")' in std_sql_text, "Filter grouped rows")

    for w in ("tumblingwindow", "hoppingwindow", "slidingwindow", "countwindow", "sessionwindow", "statewindow"):
        if f'"{w}"' in std_sql_text:
            clauses.append({
                "name": w,
                "syntax": f"GROUP BY {w.upper()}(...)",
                "note": "Streaming window clause",
            })
    return clauses


def extract_operators(std_sql_text: str) -> list[dict]:
    """Extract supported SQL operators from std_sql.rs."""
    ops = []

    def add(name: str, symbol: str, category: str, present: bool):
        if present:
            ops.append({"name": name, "symbol": symbol, "category": category})

    # Arithmetic
    add("add", "+", "arithmetic", "BinaryOperator::Add" in std_sql_text)
    add("sub", "-", "arithmetic", "BinaryOperator::Sub" in std_sql_text)
    add("mul", "*", "arithmetic", "BinaryOperator::Mul" in std_sql_text)
    add("div", "/", "arithmetic", "BinaryOperator::Div" in std_sql_text)
    add("mod", "%", "arithmetic", "BinaryOperator::Mod" in std_sql_text)
    add("unary_neg", "-x", "arithmetic", "UnaryOperator::Neg" in std_sql_text)
    add("unary_pos", "+x", "arithmetic", "Tok::Plus" in std_sql_text and "fn parse_unary" in std_sql_text)

    # Comparison
    add("eq", "=", "comparison", "BinaryOperator::Eq" in std_sql_text)
    add("neq", "!= / <>", "comparison", "BinaryOperator::Neq" in std_sql_text)
    add("lt", "<", "comparison", "BinaryOperator::Lt" in std_sql_text)
    add("lte", "<=", "comparison", "BinaryOperator::Lte" in std_sql_text)
    add("gt", ">", "comparison", "BinaryOperator::Gt" in std_sql_text)
    add("gte", ">=", "comparison", "BinaryOperator::Gte" in std_sql_text)
    add("topic_match", "=~", "comparison", "Tok::Match" in std_sql_text)
    add("like", "LIKE", "comparison", 'peek_word_is("LIKE")' in std_sql_text)
    add("not_like", "NOT LIKE", "comparison", 'peek_word_is("NOT")' in std_sql_text and 'peek_word_is("LIKE")' in std_sql_text)
    add("between", "BETWEEN ... AND ...", "comparison", 'peek_word_is("BETWEEN")' in std_sql_text)
    add("not_between", "NOT BETWEEN ... AND ...", "comparison", 'peek_word_is("BETWEEN")' in std_sql_text and "negated: true" in std_sql_text)
    add("in", "IN (...)", "comparison", 'peek_word_is("IN")' in std_sql_text)
    add("not_in", "NOT IN (...)", "comparison", 'peek_word_is("IN")' in std_sql_text and "negated: true" in std_sql_text)
    add("is_null", "IS NULL", "comparison", 'peek_word_is("IS")' in std_sql_text and 'expect_word("NULL")' in std_sql_text)
    add("is_not_null", "IS NOT NULL", "comparison", 'peek_word_is("IS")' in std_sql_text and 'eat_word("NOT")' in std_sql_text)

    # Logical
    add("and", "AND", "logical", "BinaryOperator::And" in std_sql_text)
    add("or", "OR", "logical", "BinaryOperator::Or" in std_sql_text)
    add("not", "NOT", "logical", "UnaryOperator::Not" in std_sql_text)

    # Accessors
    add("field_access", ".", "accessor", "Tok::Dot" in std_sql_text)
    add("array_index", "[N]", "accessor", "Tok::LBracket" in std_sql_text)
    return ops


def _infer_arg_types(arg_str: str) -> list[str]:
    """Infer argument type hints from parameter names in FUNCTIONS.md."""
    arg_str = arg_str.strip()
    if not arg_str:
        return []
    if arg_str == "...":
        return ["any..."]
    parts = [p.strip() for p in arg_str.split(",") if p.strip()]
    out = []
    for p in parts:
        pl = p.lower()
        if pl == "...":
            out.append("any...")
        elif pl in ("n", "x", "y", "i", "min", "max", "idx", "index", "start", "len", "length", "width", "epoch", "ts", "precision", "digits"):
            out.append("number")
        elif pl in ("b", "bytes", "bin"):
            out.append("bytes|string")
        elif pl in ("s", "str", "sep", "delim", "pattern", "pat", "repl", "fmt", "tz", "offset", "unit", "topic", "path", "name", "prefix", "suffix", "alg", "algo", "pad_str", "query", "k", "key", "o1", "o2"):
            out.append("string")
        elif pl in ("arr", "list", "filters"):
            out.append("array")
        elif pl in ("m", "map", "obj"):
            out.append("map")
        elif pl in ("qos",):
            out.append("integer")
        else:
            out.append("any")
    return out


def extract_functions(functions_md_text: str, stdlib_text: str) -> list[dict]:
    """Extract built-in functions from FUNCTIONS.md and stdlib.rs."""
    registered = set(re.findall(r'add\("([^"]+)"', stdlib_text))
    functions = []
    section = ""
    seen_sigs = set()
    for line in functions_md_text.splitlines():
        if line.startswith("## "):
            section = line[3:].strip()
            continue
        if not line.startswith("| `"):
            continue
        cols = [c.strip() for c in line.strip("|").split("|")]
        if len(cols) < 3:
            continue
        sig_col, served, notes = cols[0], cols[1], re.sub(r"\s*TODO\(parity\):.*", "", cols[2]).strip()
        # Handle multiple signatures in one cell separated by `/`
        for sig in [s.strip().strip("`") for s in sig_col.split("/")]:
            m = re.match(r'^([a-zA-Z0-9_]+)\(([^)]*)\)$', sig)
            if not m:
                continue
            name, raw_args = m.group(1), m.group(2)
            if sig in seen_sigs:
                continue
            seen_sigs.add(sig)
            functions.append({
                "name": name,
                "signature": sig,
                "arg_types": _infer_arg_types(raw_args),
                "served": served,
                "registered_in_stdlib": name in registered,
                "category": section,
                "notes": notes,
            })
    # Include any functions registered in stdlib.rs not listed in FUNCTIONS.md (excluding internal std_* aliases)
    listed_names = {f["name"] for f in functions}
    for name in sorted(registered):
        if name.startswith("std_") or name in listed_names:
            continue
        functions.append({
            "name": name,
            "signature": f"{name}(...)",
            "arg_types": ["any..."],
            "served": "new",
            "registered_in_stdlib": True,
            "category": "stdlib",
            "notes": "Registered in stdlib.rs",
        })
    return functions


def extract_actions(lib_text: str, functions_text: str) -> list[dict]:
    """Extract rule actions from RuleAction enum in lib.rs and functions.rs."""
    m = re.search(r'pub enum RuleAction \{(.*?)\n\}', lib_text, re.S)
    if not m:
        raise RuntimeError("Could not find pub enum RuleAction in lib.rs")
    body = m.group(1)
    actions = []
    # Match top-level variants in RuleAction
    for vm in re.finditer(r'^\s{4}([A-Z]\w+)(?:\s*\{|\s*,)', body, re.M):
        variant = vm.group(1)
        if variant == "Republish":
            actions.append({"name": "republish_v1", "variant": variant, "api_surface": "/api/v1/rules", "note": "Native republish action"})
        elif variant == "Log":
            actions.append({"name": "log", "variant": variant, "api_surface": "/api/v1/rules", "note": "Structured log line action"})
        elif variant == "ForwardConnector":
            actions.append({"name": "forward_connector", "variant": variant, "api_surface": "/api/v1/rules,/api/v5/rules", "note": "Forward to stored action or connector"})
        elif variant == "RepublishFn":
            actions.append({"name": "republish", "variant": variant, "api_surface": "/api/v5/rules", "note": "Built-in republish function action"})
        elif variant == "Console":
            actions.append({"name": "console", "variant": variant, "api_surface": "/api/v5/rules", "note": "Built-in console function action"})
        else:
            actions.append({"name": variant.lower(), "variant": variant, "api_surface": "unknown", "note": ""})
    # Verify functions.rs matches console & republish
    assert '"console"' in functions_text and '"republish"' in functions_text
    return actions


def extract_events(events_text: str) -> list[dict]:
    """Extract $events/... topics from events.rs."""
    events = []
    pattern = re.compile(
        r'RuleEventInfo\s*\{\s*event:\s*"(\$events/[^"]+)",\s*description:\s*(?:"([^"]+)"|\n\s*"([^"]+)")',
        re.S,
    )
    for m in pattern.finditer(events_text):
        ev = m.group(1)
        desc = (m.group(2) or m.group(3) or "").strip()
        events.append({"event": ev, "description": desc})
    return events


def build_inventory() -> dict:
    std_sql_text = (RULES_SRC / "std_sql.rs").read_text(encoding="utf-8")
    stdlib_text = (RULES_SRC / "stdlib.rs").read_text(encoding="utf-8")
    lib_text = (RULES_SRC / "lib.rs").read_text(encoding="utf-8")
    functions_text = (RULES_SRC / "functions.rs").read_text(encoding="utf-8")
    events_text = (RULES_SRC / "events.rs").read_text(encoding="utf-8")
    functions_md_text = FUNCTIONS_MD.read_text(encoding="utf-8")

    clauses = extract_clauses(std_sql_text)
    operators = extract_operators(std_sql_text)
    functions = extract_functions(functions_md_text, stdlib_text)
    actions = extract_actions(lib_text, functions_text)
    events = extract_events(events_text)

    return {
        "schema_version": 1,
        "summary": {
            "clauses": len(clauses),
            "operators": len(operators),
            "functions": len(functions),
            "actions": len(actions),
            "events": len(events),
        },
        "clauses": clauses,
        "operators": operators,
        "functions": functions,
        "actions": actions,
        "events": events,
    }


def render_markdown(inv: dict) -> str:
    s = inv["summary"]
    lines = [
        "# Rule Engine End-to-End Inventory",
        "",
        "Generated from `crates/broker-rules` by `tools/rule_inventory.py`. Do not edit by hand.",
        "",
        f"- Clauses: {s['clauses']}",
        f"- Operators: {s['operators']}",
        f"- Functions: {s['functions']}",
        f"- Actions: {s['actions']}",
        f"- Events: {s['events']}",
        "",
        "## Clauses",
        "",
        "| Name | Syntax | Notes |",
        "|---|---|---|",
    ]
    for c in inv["clauses"]:
        lines.append(f"| `{c['name']}` | `{c['syntax']}` | {c['note']} |")

    lines.extend([
        "",
        "## Operators",
        "",
        "| Name | Symbol | Category |",
        "|---|---|---|",
    ])
    for o in inv["operators"]:
        lines.append(f"| `{o['name']}` | `{o['symbol']}` | {o['category']} |")

    lines.extend([
        "",
        "## Actions",
        "",
        "| Name | Variant | API Surface | Notes |",
        "|---|---|---|---|",
    ])
    for a in inv["actions"]:
        lines.append(f"| `{a['name']}` | `{a['variant']}` | `{a['api_surface']}` | {a['note']} |")

    lines.extend([
        "",
        "## Events",
        "",
        "| Event Topic | Description |",
        "|---|---|",
    ])
    for e in inv["events"]:
        lines.append(f"| `{e['event']}` | {e['description']} |")

    lines.extend([
        "",
        "## Built-in Functions",
        "",
        "| Signature | Arg Types | Served | Category |",
        "|---|---|---|---|",
    ])
    for f in inv["functions"]:
        args_str = ", ".join(f["arg_types"]) if f["arg_types"] else "none"
        lines.append(f"| `{f['signature']}` | `{args_str}` | {f['served']} | {f['category']} |")

    lines.append("")
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="Write inventory.json and INVENTORY.md")
    mode.add_argument("--check", action="store_true", help="Fail if committed files differ from generated output")
    args = ap.parse_args()

    inv = build_inventory()
    json_out = json.dumps(inv, indent=2, ensure_ascii=False) + "\n"
    md_out = render_markdown(inv)

    if args.write:
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        JSON_FILE.write_text(json_out, encoding="utf-8")
        MARKDOWN_FILE.write_text(md_out, encoding="utf-8")
        print(f"Wrote {JSON_FILE} and {MARKDOWN_FILE} ({inv['summary']})")
        return 0

    ok = True
    for path, expected in ((JSON_FILE, json_out), (MARKDOWN_FILE, md_out)):
        if not path.exists():
            print(f"MISSING: {path}")
            ok = False
            continue
        actual = path.read_text(encoding="utf-8")
        if actual != expected:
            diff = "".join(difflib.unified_diff(
                actual.splitlines(keepends=True),
                expected.splitlines(keepends=True),
                fromfile=str(path),
                tofile="generated",
            ))
            print(diff[:4000])
            ok = False
    if ok:
        print(f"OK: {JSON_FILE.name} and {MARKDOWN_FILE.name} match source ({inv['summary']})")
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
