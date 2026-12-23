"""Unit tests for the OpenAPI 3.1.0 generator and core_mqtt shard."""
from __future__ import annotations

import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tools import gen_openapi
from tools.openapi import access_mt, config_observability, core_mqtt, integration, native_ops


class TestGenOpenApi(unittest.TestCase):
    def test_document_header_and_no_legacy_v5_paths(self) -> None:
        doc = gen_openapi.build_openapi_document()
        self.assertEqual(doc["openapi"], "3.1.0")
        self.assertEqual(doc["info"]["title"], "IndraMQTT Management API")
        self.assertEqual(len(doc["tags"]), 8)
        self.assertIn("bearerAuth", doc["components"]["securitySchemes"])
        self.assertIn("basicAuth", doc["components"]["securitySchemes"])
        self.assertIn("ApiError", doc["components"]["schemas"])
        self.assertIn("PageMeta", doc["components"]["schemas"])
        legacy_prefix = "/api/" + "v5"
        for path in doc["paths"]:
            self.assertFalse(path.startswith(legacy_prefix), f"unexpected legacy path {path}")

    def test_core_mqtt_42_paths_and_invariants(self) -> None:
        paths: dict = {}
        core_mqtt.register_paths(paths)
        self.assertEqual(len(paths), 42)
        for required_path in (
            "/api/v1/nodes/{node}/clients/{clientid}",
            "/api/v1/sessions_count",
            "/api/v1/mqtt/auto_subscribe",
        ):
            self.assertIn(required_path, paths)

        op_ids: set[str] = set()
        param_re = re.compile(r"\{([^}]+)\}")
        for path, methods in paths.items():
            for method, operation in methods.items():
                op_id = operation["operationId"]
                self.assertNotIn(op_id, op_ids, f"duplicate operationId {op_id}")
                op_ids.add(op_id)

                tags = operation["tags"]
                self.assertEqual(len(tags), 1)
                self.assertIn(tags[0], gen_openapi.TAG_NAMES)
                if path.startswith("/api/v1/listeners"):
                    self.assertEqual(tags[0], "Configuration")
                else:
                    self.assertEqual(tags[0], "Clients & Sessions")

                if operation.get("security") != []:
                    self.assertIn("401", operation["responses"], f"missing 401 on {method} {path}")
                    self.assertIn("403", operation["responses"], f"missing 403 on {method} {path}")

                path_params = {
                    p["name"]: p for p in operation.get("parameters", []) if p.get("in") == "path"
                }
                for name in param_re.findall(path):
                    self.assertIn(name, path_params, f"missing path param {name} on {method} {path}")
                    self.assertTrue(
                        path_params[name].get("description", "").strip(),
                        f"empty description for {{{name}}} on {method} {path}",
                    )

    def test_retainer_messages_topic_query_and_listener_df20(self) -> None:
        doc = gen_openapi.build_openapi_document()
        retainer_get = doc["paths"]["/api/v1/mqtt/retainer/messages"]["get"]
        query_names = {p["name"] for p in retainer_get.get("parameters", []) if p.get("in") == "query"}
        self.assertIn("topic", query_names)

        self.assertIn("400", doc["paths"]["/api/v1/listeners"]["post"]["responses"])
        self.assertIn("400", doc["paths"]["/api/v1/listeners/{id}"]["post"]["responses"])
        self.assertIn("202", doc["paths"]["/api/v1/publish"]["post"]["responses"])


    def test_access_mt_74_paths_and_hygiene(self) -> None:
        paths: dict = {}
        access_mt.register_paths(paths)
        self.assertEqual(len(paths), 74)
        for path in paths:
            self.assertTrue(path.startswith("/api/v1/"), f"unexpected prefix on {path}")
            self.assertFalse(path.startswith("/api/v1/tenants"), f"invented /tenants path {path}")
            self.assertFalse(path.startswith("/api/v1/api_keys"), f"invented /api_keys path {path}")

        self.assertEqual(paths["/api/v1/users"]["get"]["operationId"], "listDashboardUsers")
        self.assertEqual(paths["/api/v1/users"]["post"]["operationId"], "createDashboardUser")
        self.assertEqual(paths["/api/v1/users/{username}"]["delete"]["operationId"], "deleteDashboardUser")
        self.assertIn("403", paths["/api/v1/login"]["post"]["responses"])
        self.assertIn("put", paths["/api/v1/users/{username}/change_pwd"])
        self.assertIn("post", paths["/api/v1/users/{username}/change_pwd"])
        self.assertIn("/api/v1/certs/ns/{namespace}/list", paths)

        op_ids: set[str] = set()
        public_paths: set[str] = set()
        param_re = re.compile(r"\{([^}]+)\}")
        for path, methods in paths.items():
            for method, operation in methods.items():
                op_id = operation["operationId"]
                self.assertNotIn(op_id, op_ids, f"duplicate operationId {op_id}")
                self.assertNotIn(op_id, {"listUsers", "createUser", "deleteUser"})
                op_ids.add(op_id)
                self.assertEqual(operation["tags"], ["Authentication & ACL"])
                if operation.get("security") == []:
                    public_paths.add(path)
                else:
                    self.assertIn("401", operation["responses"], f"missing 401 on {method} {path}")
                    self.assertIn("403", operation["responses"], f"missing 403 on {method} {path}")
                path_params = {p["name"]: p for p in operation.get("parameters", []) if p.get("in") == "path"}
                for name in param_re.findall(path):
                    self.assertIn(name, path_params, f"missing path param {name} on {method} {path}")
                    self.assertTrue(path_params[name].get("description", "").strip())
        self.assertEqual(len(public_paths), 9)

    def test_mt_ns_create_df41_responses(self) -> None:
        doc = gen_openapi.build_openapi_document()
        create_ns = doc["paths"]["/api/v1/mt/ns/{ns}"]["post"]["responses"]
        self.assertIn("400", create_ns)
        self.assertIn("409", create_ns)
        desc_400 = create_ns["400"]["description"]
        for reserved in ("global", "undefined", "null", "none", "default"):
            self.assertIn(reserved, desc_400)

    def test_cli_write_and_check(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "openapi.json"
            with mock.patch.object(gen_openapi, "OUT_PATH", out):
                self.assertEqual(gen_openapi.main(["--check"]), 1)
                self.assertEqual(gen_openapi.main(["--write"]), 0)
                self.assertEqual(gen_openapi.main(["--check"]), 0)
                parsed = json.loads(out.read_text(encoding="utf-8"))
                self.assertEqual(parsed["openapi"], "3.1.0")
                out.write_text("{}\n", encoding="utf-8")
                self.assertEqual(gen_openapi.main(["--check"]), 1)

    def test_validation_rejects_bad_tag_or_missing_param_desc(self) -> None:
        with self.assertRaises(ValueError):
            gen_openapi.op("UnknownTag", "badOp", "Bad tag")
        with self.assertRaises(ValueError):
            gen_openapi.register_routes({}, [("/api/v1/items/{id}", "get", gen_openapi.op("Configuration", "getItem", "Get item"))])


    def test_integration_68_paths_tags_and_ready_enums(self) -> None:
        paths: dict = {}
        integration.register_paths(paths)
        self.assertEqual(len(paths), 68)

        op_ids: set[str] = set()
        param_re = re.compile(r"\{([^}]+)\}")
        for path, methods in paths.items():
            self.assertTrue(path.startswith("/api/v1/"), f"unexpected prefix on {path}")
            for method, operation in methods.items():
                op_id = operation["operationId"]
                self.assertNotIn(op_id, op_ids, f"duplicate operationId {op_id}")
                op_ids.add(op_id)
                tags = operation["tags"]
                self.assertEqual(len(tags), 1)
                if path.startswith(("/api/v1/rule_", "/api/v1/rules")):
                    self.assertEqual(tags[0], "Rule Engine")
                elif any(s in path for s in ("/connectors", "/actions", "/action_types", "/sources", "/source_types")):
                    self.assertEqual(tags[0], "Data Connectors")
                else:
                    self.assertEqual(tags[0], "Configuration")
                self.assertIn("401", operation["responses"], f"missing 401 on {method} {path}")
                self.assertIn("403", operation["responses"], f"missing 403 on {method} {path}")
                path_params = {p["name"]: p for p in operation.get("parameters", []) if p.get("in") == "path"}
                for name in param_re.findall(path):
                    self.assertIn(name, path_params, f"missing path param {name} on {method} {path}")
                    self.assertTrue(path_params[name].get("description", "").strip())

        self.assertEqual(paths["/api/v1/connectors"]["get"]["operationId"], "listConnectors")
        for m in ("get", "delete"):
            rule_params = {p["name"]: p for p in paths["/api/v1/rules/{id}"][m]["parameters"]}
            self.assertTrue(rule_params["id"]["description"].strip())

        conn_schema = paths["/api/v1/connectors"]["post"]["requestBody"]["content"]["application/json"]["schema"]
        ready_enum = set(conn_schema["properties"]["type"]["enum"])
        for refused in ("snowflake_aggregated", "s3_tables", "databricks", "gcp_iot", "azure_event_grid", "test", "aws_iot"):
            self.assertNotIn(refused, ready_enum)
        for required in ("tablestore", "pulsar", "rabbitmq", "s3", "azure_blob"):
            self.assertIn(required, ready_enum)
        self.assertIn("authentication", conn_schema["properties"])
        self.assertIn("pool_size", conn_schema["properties"])
        self.assertIn("deny_loopback", paths["/api/v1/connectors"]["post"]["summary"])

        doc = gen_openapi.build_openapi_document()
        all_ops = [op["operationId"] for m in doc["paths"].values() for op in m.values()]
        self.assertEqual(len(all_ops), len(set(all_ops)), "duplicate operationId across shards")


    def test_native_ops_config_observability_and_269_paths(self) -> None:
        np_paths: dict = {}
        native_ops.register_paths(np_paths)
        self.assertEqual(len(np_paths), 23)

        co_paths: dict = {}
        config_observability.register_paths(co_paths)
        self.assertEqual(len(co_paths), 62)

        doc = gen_openapi.build_openapi_document()
        paths = doc["paths"]
        self.assertEqual(len(paths), 269)
        self.assertEqual(sum(1 for k in paths if k.startswith("/api/v1/")), 268)
        self.assertIn("/healthz", paths)
        self.assertEqual([k for k in paths if "/api/" + "v5" in k], [])

        op_ids: list[str] = []
        for path, methods in paths.items():
            for method, operation in methods.items():
                op_ids.append(operation["operationId"])
                self.assertEqual(len(operation["tags"]), 1)
                self.assertIn(operation["tags"][0], gen_openapi.TAG_NAMES, f"bad tag on {method} {path}")
        self.assertEqual(len(op_ids), len(set(op_ids)), "duplicate operationId")

        self.assertEqual(paths["/healthz"]["get"]["operationId"], "healthCheck")
        self.assertEqual(paths["/healthz"]["get"]["security"], [])
        self.assertEqual(paths["/api/v1/nodes"]["get"]["operationId"], "getNodes")
        self.assertEqual(paths["/api/v1/metrics"]["get"]["operationId"], "getMetrics")
        self.assertEqual(paths["/api/v1/auth/users"]["get"]["operationId"], "listUsers")
        self.assertEqual(paths["/api/v1/auth/users"]["post"]["operationId"], "createUser")
        self.assertEqual(paths["/api/v1/auth/users/{username}"]["delete"]["operationId"], "deleteUser")
        self.assertEqual(paths["/api/v1/direct/connectors"]["get"]["operationId"], "listDirectConnectors")
        self.assertEqual(paths["/api/v1/direct/connectors"]["post"]["operationId"], "createDirectConnector")
        self.assertEqual(paths["/api/v1/direct/rules"]["get"]["operationId"], "listDirectRules")
        self.assertEqual(paths["/api/v1/direct/rules"]["post"]["operationId"], "createDirectRule")
        self.assertEqual(paths["/api/v1/direct/rules/{id}"]["get"]["operationId"], "getDirectRule")
        self.assertEqual(paths["/api/v1/direct/rules/{id}"]["delete"]["operationId"], "deleteDirectRule")
        self.assertEqual(paths["/api/v1/status"]["get"]["security"], [])
        self.assertEqual(paths["/api/v1/load_rebalance/availability_check"]["get"]["security"], [])
        self.assertIn("text/plain; version=0.0.4", paths["/api/v1/prometheus/node"]["get"]["responses"]["200"]["content"])

        restore_resps = paths["/api/v1/config/history/{id}/restore"]["post"]["responses"]
        self.assertIn("400", restore_resps)
        self.assertIn("500", restore_resps)
        test_op = paths["/api/v1/rules/test"]["post"]
        self.assertIn("400", test_op["responses"])
        req_schema = test_op["requestBody"]["content"]["application/json"]["schema"]
        self.assertEqual(req_schema["required"], ["topic", "payload"])
        self.assertIn("topic_filter", req_schema["properties"])
        for path, method in (
            ("/api/v1/auth/users", "get"), ("/api/v1/auth/users", "post"),
            ("/api/v1/auth/acls", "get"), ("/api/v1/auth/acls", "post"),
            ("/api/v1/auth/users/{username}", "delete"), ("/api/v1/auth/acls/{id}", "delete"),
        ):
            self.assertIn("tenant", paths[path][method]["responses"]["400"]["description"].lower())


if __name__ == "__main__":
    unittest.main()
