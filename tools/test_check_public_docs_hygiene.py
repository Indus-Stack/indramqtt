#!/usr/bin/env python3
"""Tests for tools/check_public_docs_hygiene.py.

Run: python3 tools/test_check_public_docs_hygiene.py -v
"""
import contextlib
import hashlib
import io
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_public_docs_hygiene as hygiene  # noqa: E402


def write(root, relative, text):
    path = os.path.join(root, relative)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


def rule_names(violations):
    return [rule for _, _, rule, _ in violations]


class CheckPublicDocsHygiene(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.docs = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def _seed_clean_cloud(self, root=None):
        target = root or self.docs
        write(
            target,
            "cloud/index.md",
            "---\ntitle: Cloud\n---\n\n# Cloud\n\n"
            "![Architecture](./arch.svg)\n\n"
            "Connect your broker to the cloud console. "
            "Every example uses 192.0.2.10 or 127.0.0.1 safely.\n",
        )
        write(
            target,
            "cloud/byoc/setup.md",
            "# BYOC Setup\n\nStatus: Experimental.\n\n"
            "Run the agent with a short token. "
            "Use 198.51.100.4 or 203.0.113.8 for documentation examples.\n",
        )
        write(
            target,
            "cloud/account/usage-and-billing.md",
            "# Usage and Billing\n\nPlans are managed in Clerk.\n\n"
            "Track your message volume in the dashboard. Bind locally to 0.0.0.0 if needed.\n",
        )

    def test_clean_docs_tree_passes(self):
        write(self.docs, "index.md", "# Docs\n\nWelcome to the public docs.\n")
        self._seed_clean_cloud()
        files, cloud_files, violations, overflows = hygiene.check(self.docs)
        self.assertEqual(files, 4)
        self.assertEqual(cloud_files, 3)
        self.assertEqual(violations, [])
        self.assertEqual(overflows, [])

    def test_internal_underscore_dirs_are_skipped_under_docs_root(self):
        docs_root = os.path.join(self.docs, "docs")
        write(
            docs_root,
            "_internal/notes.md",
            "sk_live_abc PR2A-1 100.64.0.1 tunnel-setup.md foo.cfargotunnel.com\n",
        )
        write(
            docs_root,
            "_inventory/api.json",
            '{"secret": "sk_test_123456"}\n',
        )
        write(docs_root, "index.md", "# Public\n\nClean page.\n")
        files, _, violations, overflows = hygiene.check(docs_root)
        self.assertEqual(files, 1)
        self.assertEqual(violations, [])
        self.assertEqual(overflows, [])

    def test_skipped_build_dirs_and_self_scan_skip(self):
        tools_root = os.path.join(self.docs, "tools")
        write(tools_root, "check_public_docs_hygiene.py", "sk_live_fake_regex\n")
        write(tools_root, "test_check_public_docs_hygiene.py", "sk_test_fake_fixture\n")
        write(tools_root, "__pycache__/mod.py", "sk_live_cached\n")
        write(tools_root, "helper.py", "# Clean helper\n")

        for skip_dir in ("node_modules", "dist", ".astro", ".git"):
            write(tools_root, f"{skip_dir}/ignored.py", "sk_live_ignored\n")

        files, _, violations, _ = hygiene.check(tools_root)
        self.assertEqual(files, 1)
        self.assertEqual(violations, [])

        # Also skipped when walking a parent directory containing tools/.
        files, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(files, 1)
        self.assertEqual(violations, [])

    def test_docs_site_generated_dirs_are_skipped(self):
        site_root = os.path.join(self.docs, "docs-site")
        write(site_root, "src/content/docs/stale.md", "sk_live_stale\n")
        write(site_root, "src/data/stale.json", '{"key": "whsec_stale"}\n')
        write(site_root, "astro.config.mjs", "export default {};\n")
        files, _, violations, _ = hygiene.check(site_root)
        self.assertEqual(files, 1)
        self.assertEqual(violations, [])

    def test_new_extensions_are_scanned(self):
        exts = (
            ".md",
            ".mdx",
            ".svg",
            ".json",
            ".mjs",
            ".ts",
            ".astro",
            ".css",
            ".yml",
            ".yaml",
            ".py",
            ".toml",
            ".sh",
        )
        for ext in exts:
            with self.subTest(ext=ext):
                sub = tempfile.TemporaryDirectory()
                try:
                    write(sub.name, f"sample{ext}", "sk_test_EXAMPLE\n")
                    files, _, violations, _ = hygiene.check(sub.name)
                    self.assertEqual(files, 1)
                    self.assertIn("secret-prefix", rule_names(violations))
                finally:
                    sub.cleanup()

    def test_legacy_rfc1918_and_internal_host_allowed_outside_cloud(self):
        write(
            self.docs,
            "concepts/ssrf.md",
            "Blocked targets include 10.0.0.1, 172.16.5.4, 192.168.1.10, and blocked.internal.\n",
        )
        write(
            self.docs,
            "connectors/webhook.md",
            "Example private broker: 192.168.10.20 on svc.internal.\n",
        )
        _, _, violations, overflows = hygiene.check(self.docs)
        self.assertEqual(violations, [])
        self.assertEqual(overflows, [])

    def test_alibaba_metadata_allowed_other_tailscale_ips_blocked(self):
        write(
            self.docs,
            "reference/mcp-tools.md",
            "Blocked metadata IP: 100.100.100.200.\n",
        )
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for bad_ip in ("100.64.0.1", "100.64.0.2", "100.127.255.254"):
            with self.subTest(ip=bad_ip):
                write(self.docs, "concepts/net.md", f"Host IP {bad_ip}.\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("tailscale-ip", rule_names(violations))

    def test_public_ipv4_blocked_and_section_refs_and_multicast_allowed(self):
        write(
            self.docs,
            "conformance.sh",
            'echo "MQTT 3.1.1 \u00a73.3.1.3 and \\u00a73.1.2.4 and 224.0.0.0/4"\n',
        )
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        write(self.docs, "concepts/ssrf.md", "Bad example http://1.2.3.4/x\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("public-ip", rule_names(violations))

    def test_df_prefix_blocked_everywhere(self):
        for rel in ("reference/api/clients-sessions.md", "concepts/overview.md"):
            with self.subTest(rel=rel):
                sub = tempfile.TemporaryDirectory()
                try:
                    write(sub.name, rel, "See DF-02 for details.\n")
                    _, _, violations, _ = hygiene.check(sub.name)
                    self.assertIn("internal-prefix", rule_names(violations))
                finally:
                    sub.cleanup()

    def test_secret_prefixes_are_blocked_globally(self):
        for prefix in (
            "sk_live_",
            "pk_live_",
            "sk_test_",
            "whsec_",
            "byoc_tok_live_",
            "ghp_",
            "AKIA",
        ):
            with self.subTest(prefix=prefix):
                write(self.docs, "guide.md", f"token = {prefix}EXAMPLE123\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("secret-prefix", rule_names(violations))

    def test_jwt_and_pem_private_key_are_blocked(self):
        jwt_sample = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.c2ln"
        write(self.docs, "jwt.md", f"Authorization: Bearer {jwt_sample}\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("jwt-token", rule_names(violations))

        write(self.docs, "key.md", "Example: -----BEGIN PRIVATE KEY-----\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("pem-private-key", rule_names(violations))

        write(self.docs, "rsa.md", "-----BEGIN RSA PRIVATE KEY-----\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("pem-private-key", rule_names(violations))

    def test_internal_domains_and_personal_emails(self):
        for host in ("node1.nicesrv.de", "box.ts.net"):
            with self.subTest(host=host):
                write(self.docs, "net.md", f"Connect to {host}.\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("internal-domain", rule_names(violations))
                os.remove(os.path.join(self.docs, "net.md"))

        write(
            self.docs,
            "emails.md",
            "Allowed: ops@example.com, a@sub.example.org, b@example.net, c@svc.cluster.local.\n",
        )
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        write(self.docs, "emails.md", "Contact: alice@private-company.io\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("personal-email", rule_names(violations))

    def test_image_alt_text_is_scanned(self):
        write(
            self.docs,
            "guide.md",
            "![Architecture sk_test_altleak](./diagram.svg)\n",
        )
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("secret-prefix", rule_names(violations))

    def test_hashed_term_matching_and_compound_split(self):
        comp_hash = hashlib.sha256(b"synthcomp").hexdigest()
        infra_hash = hashlib.sha256(b"synthinfra").hexdigest()
        repo_hash = hashlib.sha256(b"synthrepo").hexdigest()
        groups = (
            ("competitor-name", frozenset((comp_hash,))),
            ("internal-infra", frozenset((infra_hash,))),
            ("private-repo", frozenset((repo_hash,))),
        )
        with mock.patch.object(hygiene, "HASH_RULE_GROUPS", groups):
            write(self.docs, "terms.md", "Compare SynthComp and node@my-SynthInfra_01 in synthrepo.\n")
            _, _, violations, _ = hygiene.check(self.docs)
            names = rule_names(violations)
            self.assertIn("competitor-name", names)
            self.assertIn("internal-infra", names)
            self.assertIn("private-repo", names)

    def test_npm_integrity_hash_ignored_by_hashed_term_scan(self):
        # Simulate a random 3-char token inside an npm integrity base64 string.
        tok = "i0g"
        tok_hash = hashlib.sha256(tok.encode("utf-8")).hexdigest()
        groups = (("internal-infra", frozenset((tok_hash,))),)
        with mock.patch.object(hygiene, "HASH_RULE_GROUPS", groups):
            write(
                self.docs,
                "package-lock.json",
                '{"integrity": "sha512-abc/i0g+xyz=="}\n',
            )
            _, _, violations, _ = hygiene.check(self.docs)
            self.assertEqual(violations, [])

    def test_cloudflare_hostnames_are_blocked_globally(self):
        for host in ("abc123.cfargotunnel.com", "demo.workers.dev"):
            with self.subTest(host=host):
                write(self.docs, "guide.md", f"endpoint: https://{host}/hook\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("cf-tunnel-host", rule_names(violations))

    def test_cloudflare_tunnel_uuid_context_and_optional_hash(self):
        sample_uuid = "12345678-1234-4123-8123-123456789abc"
        write(self.docs, "guide.md", f"Generic request id {sample_uuid}.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for line in (f"tunnel: {sample_uuid}", f"cloudflared run {sample_uuid}"):
            with self.subTest(line=line):
                write(self.docs, "guide.md", line + "\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("cf-tunnel-uuid", rule_names(violations))

        uuid_hash = hashlib.sha256(sample_uuid.lower().encode("utf-8")).hexdigest()
        with mock.patch.object(hygiene, "CF_TUNNEL_ID_HASHES", frozenset((uuid_hash,))):
            write(self.docs, "guide.md", f"No context {sample_uuid}.\n")
            _, _, violations, _ = hygiene.check(self.docs)
            self.assertIn("cf-tunnel-uuid", rule_names(violations))

    def test_cloudflare_account_id_context_and_optional_hash(self):
        hex32 = "0123456789abcdef0123456789abcdef"
        write(self.docs, "guide.md", f"Checksum: {hex32}\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for line in (
            f"https://dash.cloudflare.com/{hex32}/workers",
            f'account_id = "{hex32}"',
            f"cloudflare id {hex32}",
        ):
            with self.subTest(line=line):
                write(self.docs, "guide.md", line + "\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("cf-account-id", rule_names(violations))

        hex_hash = hashlib.sha256(hex32.lower().encode("utf-8")).hexdigest()
        with mock.patch.object(hygiene, "CF_ACCOUNT_ID_HASHES", frozenset((hex_hash,))):
            write(self.docs, "guide.md", f"No context {hex32}.\n")
            _, _, violations, _ = hygiene.check(self.docs)
            self.assertIn("cf-account-id", rule_names(violations))

    def test_internal_prefixes_blocked_without_false_positives(self):
        write(self.docs, "guide.md", "Uses jwt-auth and SHA1 checksums cleanly.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for token in ("PR2A-01", "PR2B-02", "PR2C-03", "SH1", "SH1C-01", "TC-99", "wt-docs", "DF-15"):
            with self.subTest(token=token):
                write(self.docs, "guide.md", f"Ref {token}.\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("internal-prefix", rule_names(violations))

    def test_runbook_filenames_and_mentions_are_blocked_by_hash(self):
        for name in ("tunnel-setup.md", "mode-a-production-deploy.md"):
            with self.subTest(file=name):
                write(self.docs, f"ops/{name}", "# Private\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("runbook-file", rule_names(violations))
                os.remove(os.path.join(self.docs, "ops", name))

            with self.subTest(mention=name):
                write(self.docs, "guide.md", f"See {name.upper()} for steps.\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("runbook-ref", rule_names(violations))

    def test_cloud_blocks_internal_hosts_and_rfc1918(self):
        for line, expected in (
            ("Reach db.internal over TLS.\n", "cloud-internal-host"),
            ("Connect to 10.20.30.40.\n", "cloud-rfc1918"),
            ("Connect to 172.16.0.10.\n", "cloud-rfc1918"),
            ("Connect to 192.168.1.5.\n", "cloud-rfc1918"),
        ):
            with self.subTest(line=line.strip()):
                write(self.docs, "cloud/page.md", line)
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn(expected, rule_names(violations))

    def test_cloud_content_rules_skipped_for_single_page(self):
        long_sentence = " ".join(["word"] * 30) + "."
        write(self.docs, "cloud/index.md", long_sentence + "\n")
        _, cloud_files, violations, _ = hygiene.check(self.docs)
        self.assertEqual(cloud_files, 1)
        self.assertEqual(violations, [])

    def test_cloud_svg_ratio_rule(self):
        for i in range(6):
            write(self.docs, f"cloud/page-{i}.md", "# Page\n\nShort sentence.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("cloud-svg-ratio", rule_names(violations))

        write(self.docs, "cloud/page-0.md", "# Page\n\n![Diagram](./a.svg)\n")
        write(self.docs, "cloud/page-1.md", "# Page\n\n<svg></svg>\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertNotIn("cloud-svg-ratio", rule_names(violations))

    def test_cloud_byoc_and_billing_labels(self):
        self._seed_clean_cloud()
        write(self.docs, "cloud/byoc/setup.md", "# BYOC\n\nDeploy the agent.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("cloud-byoc-label", rule_names(violations))

        self._seed_clean_cloud()
        write(self.docs, "cloud/account/usage-and-billing.md", "# Billing\n\nFree tier only.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("cloud-billing-label", rule_names(violations))

    def test_cloud_ste_sentence_limit_and_stripping(self):
        self._seed_clean_cloud()
        write(
            self.docs,
            "cloud/index.md",
            "---\n"
            + "summary: " + " ".join(["meta"] * 30) + "\n"
            + "---\n\n"
            + "# " + " ".join(["heading"] * 30) + "\n\n"
            + "```text\n" + " ".join(["code"] * 30) + "\n```\n\n"
            + "~~~text\n" + " ".join(["tilde"] * 30) + "\n~~~\n\n"
            + "| " + " | ".join(["col"] * 30) + " |\n\n"
            + "![alt text here](./diagram.svg)\n\n"
            + "- Read the [Cloud guide](https://example.com/very/long/url) and check `inline code token` "
            + "<span>now</span>.\n",
        )
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertNotIn("cloud-ste-sentence", rule_names(violations))

        write(self.docs, "cloud/index.md", "![d](./d.svg)\n\n" + " ".join(["word"] * 26) + ".\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("cloud-ste-sentence", rule_names(violations))

    def test_bound_overflows_return_overflow_messages(self):
        write(self.docs, "a.md", "# A\n")
        write(self.docs, "b.md", "# B\n")
        _, _, _, overflows = hygiene.check(self.docs, max_files=1)
        self.assertTrue(any("MAX_FILES" in msg for msg in overflows))

        _, _, _, overflows = hygiene.check(self.docs, max_file_bytes=2)
        self.assertTrue(any("MAX_FILE_BYTES" in msg for msg in overflows))

        write(self.docs, "a.md", "sk_live_1\nsk_live_2\nsk_live_3\n")
        _, _, violations, overflows = hygiene.check(self.docs, max_violations=2)
        self.assertEqual(len(violations), 2)
        self.assertTrue(any("MAX_VIOLATIONS" in msg for msg in overflows))

    def test_main_multi_directory_and_exit_codes(self):
        docs_dir = os.path.join(self.docs, "docs")
        tools_dir = os.path.join(self.docs, "tools")
        self._seed_clean_cloud(docs_dir)
        write(tools_dir, "ok.py", "# clean tool\n")

        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(hygiene.main([docs_dir, tools_dir]), 0)
        self.assertIn("files: 4", out.getvalue())
        self.assertIn("cloud_files: 3", out.getvalue())

        write(tools_dir, "leak.sh", "echo whsec_secret\n")
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(hygiene.main([docs_dir, tools_dir]), 1)
        self.assertIn("secret-prefix", out.getvalue())
        self.assertIn("tools/leak.sh", out.getvalue())

        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(hygiene.main([docs_dir, os.path.join(self.docs, "missing")]), 2)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(hygiene.main([]), 2)


if __name__ == "__main__":
    unittest.main()
