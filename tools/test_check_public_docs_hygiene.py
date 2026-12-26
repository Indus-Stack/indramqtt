#!/usr/bin/env python3
"""Tests for tools/check_public_docs_hygiene.py.

Run: python3 tools/test_check_public_docs_hygiene.py -v
"""
import contextlib
import io
import os
import sys
import tempfile
import unittest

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

    def _seed_clean_cloud(self):
        write(
            self.docs,
            "cloud/index.md",
            "---\ntitle: Cloud\n---\n\n# Cloud\n\n"
            "![Architecture](./arch.svg)\n\n"
            "Connect your broker to the cloud console. "
            "Every example uses 192.0.2.10 or 127.0.0.1 safely.\n",
        )
        write(
            self.docs,
            "cloud/byoc/setup.md",
            "# BYOC Setup\n\nStatus: Experimental.\n\n"
            "Run the agent with a short token. "
            "Use 198.51.100.4 or 203.0.113.8 for documentation examples.\n",
        )
        write(
            self.docs,
            "cloud/account/usage-and-billing.md",
            "# Usage and Billing\n\nPaid plans: coming soon.\n\n"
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

    def test_internal_underscore_dirs_are_skipped(self):
        write(
            self.docs,
            "_internal/notes.md",
            "sk_live_abc PR2A-1 100.64.0.1 tunnel-setup.md foo.cfargotunnel.com\n",
        )
        write(self.docs, "index.md", "# Public\n\nClean page.\n")
        files, _, violations, overflows = hygiene.check(self.docs)
        self.assertEqual(files, 1)
        self.assertEqual(violations, [])
        self.assertEqual(overflows, [])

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

        for bad_ip in ("100.64.0.1", "100.104.51.36", "100.127.255.254"):
            with self.subTest(ip=bad_ip):
                write(self.docs, "concepts/net.md", f"Host IP {bad_ip}.\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("tailscale-ip", rule_names(violations))

    def test_df_prefix_allowed_only_in_reference_api(self):
        write(
            self.docs,
            "reference/api/clients-sessions.md",
            "Generated note referencing DF-01 stays allowed here.\n",
        )
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        write(self.docs, "concepts/overview.md", "See DF-02 for details.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertIn("internal-prefix", rule_names(violations))

    def test_secret_prefixes_are_blocked_globally(self):
        for prefix in ("sk_live_", "pk_live_", "byoc_tok_live_", "ghp_", "AKIA"):
            with self.subTest(prefix=prefix):
                write(self.docs, "guide.md", f"token = {prefix}EXAMPLE123\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("secret-prefix", rule_names(violations))

    def test_cloudflare_hostnames_are_blocked_globally(self):
        for host in ("abc123.cfargotunnel.com", "demo.workers.dev"):
            with self.subTest(host=host):
                write(self.docs, "guide.md", f"endpoint: https://{host}/hook\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("cf-tunnel-host", rule_names(violations))

    def test_cloudflare_tunnel_uuid_requires_context(self):
        sample_uuid = "12345678-1234-4123-8123-123456789abc"
        write(self.docs, "guide.md", f"Generic request id {sample_uuid}.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for line in (f"tunnel: {sample_uuid}", f"cloudflared run {sample_uuid}"):
            with self.subTest(line=line):
                write(self.docs, "guide.md", line + "\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("cf-tunnel-uuid", rule_names(violations))

    def test_cloudflare_account_id_requires_context(self):
        hex32 = "0123456789abcdef0123456789abcdef"
        write(self.docs, "guide.md", f"Checksum: {hex32}\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for line in (
            f"https://dash.cloudflare.com/{hex32}/workers",
            f"account_id = \"{hex32}\"",
        ):
            with self.subTest(line=line):
                write(self.docs, "guide.md", line + "\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("cf-account-id", rule_names(violations))

    def test_internal_prefixes_blocked_without_false_positives(self):
        write(self.docs, "guide.md", "Uses jwt-auth and SHA1 checksums cleanly.\n")
        _, _, violations, _ = hygiene.check(self.docs)
        self.assertEqual(violations, [])

        for token in ("PR2A-01", "PR2B-02", "PR2C-03", "SH1", "SH1C-01", "TC-99", "wt-docs"):
            with self.subTest(token=token):
                write(self.docs, "guide.md", f"Ref {token}.\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("internal-prefix", rule_names(violations))

    def test_runbook_filenames_and_mentions_are_blocked(self):
        for name in ("tunnel-setup.md", "mode-a-production-deploy.md"):
            with self.subTest(file=name):
                write(self.docs, f"ops/{name}", "# Private\n")
                _, _, violations, _ = hygiene.check(self.docs)
                self.assertIn("runbook-file", rule_names(violations))
                os.remove(os.path.join(self.docs, "ops", name))

            with self.subTest(mention=name):
                write(self.docs, "guide.md", f"See {name} for steps.\n")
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
        # Stripped non-prose constructs should not push a short sentence over 25 words.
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

        # A 26-word prose sentence must fail.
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

    def test_main_exit_codes(self):
        self._seed_clean_cloud()
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(hygiene.main([self.docs]), 0)

        write(self.docs, "leak.md", "sk_live_secret\n")
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(hygiene.main([self.docs]), 1)
        self.assertIn("secret-prefix", out.getvalue())

        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(hygiene.main([os.path.join(self.docs, "missing")]), 2)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(hygiene.main([]), 2)


if __name__ == "__main__":
    unittest.main()
