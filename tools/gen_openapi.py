#!/usr/bin/env python3
"""Deterministic OpenAPI 3.1.0 generator for the IndraMQTT Management API."""
from __future__ import annotations
import argparse, importlib, json, re, sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

OUT_PATH = ROOT / "docs" / "_inventory" / "openapi.json"
SHARDS = ("core_mqtt", "access_mt", "integration", "native_ops", "config_observability")
CANONICAL_TAGS = [
    {"name": "Cluster & Nodes", "description": "Cluster topology, node health, and run-queues"},
    {"name": "Clients & Sessions", "description": "Connected MQTT 3.1.1 / 5.0 client sessions"},
    {"name": "Observability", "description": "Live throughput, latency, and Prometheus metrics"},
    {"name": "Rule Engine", "description": "Streaming SQL rules and analytical functions"},
    {"name": "Data Connectors", "description": "External data sinks (Kafka, Postgres, Redis, MySQL, S3)"},
    {"name": "Authentication & ACL", "description": "User credential management and topic ACL rules"},
    {"name": "Configuration", "description": "Configuration validation, reload, history and setting lookup"},
    {"name": "Licence", "description": "Commercial licence request, install and status"},
]
TAG_NAMES = {t["name"] for t in CANONICAL_TAGS}
PARAM_RE = re.compile(r"\{([^}]+)\}")
_ERR_REF = {"$ref": "#/components/schemas/ApiError"}
_ERR_MSGS = {
    "400": "Invalid request parameter or payload", "401": "Missing or invalid credentials",
    "403": "Insufficient permissions or password change required", "404": "Requested resource was not found",
    "409": "Resource conflict or duplicate entry", "413": "Request payload exceeds allowed limit",
    "500": "Internal broker error", "503": "Broker delivery or dependency unavailable",
}

def path_param(name: str, description: str, schema: dict[str, Any] | None = None) -> dict[str, Any]:
    if not description or not description.strip():
        raise ValueError(f"path parameter {name!r} requires a non-empty description")
    return {"name": name, "in": "path", "required": True, "description": description, "schema": schema or {"type": "string"}}

def query_param(name: str, description: str, schema: dict[str, Any] | None = None, required: bool = False) -> dict[str, Any]:
    return {"name": name, "in": "query", "required": required, "description": description, "schema": schema or {"type": "string"}}

def page_params() -> list[dict[str, Any]]:
    return [
        query_param("page", "1-based page number", {"type": "integer", "minimum": 1, "default": 1}),
        query_param("limit", "Maximum items per page", {"type": "integer", "minimum": 1, "maximum": 1000, "default": 100}),
    ]

def json_body(schema: dict[str, Any], required: bool = True, description: str = "Request payload") -> dict[str, Any]:
    return {"required": required, "description": description, "content": {"application/json": {"schema": schema}}}

def json_resp(description: str, schema: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"description": description} if schema is None else {"description": description, "content": {"application/json": {"schema": schema}}}

def error_responses(*codes: str, tenant_scoped: bool = False) -> dict[str, Any]:
    return {c: json_resp("Invalid tenant or request parameter" if tenant_scoped and c == "400" else _ERR_MSGS[c], _ERR_REF) for c in codes}

def op(
    tag: str, operation_id: str, summary: str, *,
    params: list[dict[str, Any]] | None = None, body: dict[str, Any] | None = None,
    responses: dict[str, Any] | None = None, public: bool = False,
) -> dict[str, Any]:
    if tag not in TAG_NAMES:
        raise ValueError(f"invalid tag {tag!r}; expected one of {sorted(TAG_NAMES)}")
    resps = dict(responses or {"200": json_resp("Successful operation")})
    if not public:
        for code in ("401", "403"):
            resps.setdefault(code, json_resp(_ERR_MSGS[code], _ERR_REF))
    spec: dict[str, Any] = {"tags": [tag], "summary": summary, "operationId": operation_id, "responses": resps}
    if params:
        spec["parameters"] = params
    if body is not None:
        spec["requestBody"] = body
    if public:
        spec["security"] = []
    return spec

def register_routes(paths: dict[str, Any], routes: list[tuple[str, str, dict[str, Any]]]) -> None:
    for path, method, operation in routes:
        m = method.lower()
        present = {p["name"]: p for p in operation.get("parameters", []) if p.get("in") == "path"}
        for name in PARAM_RE.findall(path):
            if name not in present or not str(present[name].get("description", "")).strip():
                raise ValueError(f"{method.upper()} {path} missing description for path parameter {{{name}}}")
        paths.setdefault(path, {})
        if m in paths[path]:
            raise ValueError(f"duplicate operation {method.upper()} {path}")
        paths[path][m] = operation

def build_openapi_document() -> dict[str, Any]:
    paths: dict[str, Any] = {}
    for name in SHARDS:
        mod_name = f"tools.openapi.{name}"
        try:
            importlib.import_module(mod_name).register_paths(paths)
        except ModuleNotFoundError as exc:
            if exc.name != mod_name:
                raise
    return {
        "openapi": "3.1.0",
        "info": {
            "title": "IndraMQTT Management API",
            "description": "Management API of the broker. Use it to read and change broker state. This document lists the /api/v1 management operations and /healthz.",
            "version": "1.0.0",
            "contact": {"name": "IndraMQTT Engineering", "url": "https://github.com/ankur-paan/indramqtt"},
            "license": {"name": "MIT OR Apache-2.0"},
        },
        "servers": [{"url": "http://localhost:8081", "description": "Local IndraMQTT Node"}],
        "tags": CANONICAL_TAGS,
        "security": [{"bearerAuth": []}, {"basicAuth": []}],
        "paths": paths,
        "components": {
            "securitySchemes": {
                "bearerAuth": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"},
                "basicAuth": {"type": "http", "scheme": "basic"},
            },
            "schemas": {
                "ApiError": {"type": "object", "required": ["code", "message"], "properties": {"code": {"type": "string"}, "message": {"type": "string"}}},
                "PageMeta": {"type": "object", "required": ["page", "limit", "count"], "properties": {"page": {"type": "integer", "minimum": 1}, "limit": {"type": "integer", "minimum": 1}, "count": {"type": "integer", "minimum": 0}, "hasnext": {"type": "boolean"}}},
            },
        },
    }

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate or check IndraMQTT OpenAPI 3.1.0 spec.")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="Write docs/_inventory/openapi.json")
    mode.add_argument("--check", action="store_true", help="Exit 1 if docs/_inventory/openapi.json drifts")
    args = parser.parse_args(argv)
    rendered = json.dumps(build_openapi_document(), indent=2, sort_keys=True) + "\n"
    if args.write:
        OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUT_PATH.write_text(rendered, encoding="utf-8")
        return 0
    if not OUT_PATH.exists() or OUT_PATH.read_text(encoding="utf-8") != rendered:
        print(f"drift detected in {OUT_PATH}", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
