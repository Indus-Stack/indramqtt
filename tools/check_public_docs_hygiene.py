#!/usr/bin/env python3
"""Scan published Markdown documentation under docs/ for hygiene violations.

Usage:
  python3 tools/check_public_docs_hygiene.py docs

Skips internal top-level directories matching docs/_*.
Exit code: 0 when clean, 1 on any violation or bound overflow,
2 on an invalid directory argument.
"""
import ipaddress
import os
import re
import sys

# R-BOUND defaults: stop runaway scans on oversized trees or files.
MAX_FILES = 5000
MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_VIOLATIONS = 200

# Minimum fraction of docs/cloud/ Markdown pages that reference an SVG diagram.
MIN_CLOUD_SVG_NUMERATOR = 1
MIN_CLOUD_SVG_DENOMINATOR = 5

# ASD-STE100 maximum words allowed per prose sentence under docs/cloud/.
MAX_SENTENCE_WORDS = 25

# Global secret token prefixes (never allowed in published docs).
SECRET_PREFIX_RE = re.compile(
    r"(?<![A-Za-z0-9_])(sk_live_|pk_live_|byoc_tok_live_|ghp_|AKIA)"
)

# Cloudflare tunnel hostnames (global).
CF_HOSTNAME_RE = re.compile(
    r"(?:[a-z0-9-]+|\*)\.(?:cfargotunnel\.com|workers\.dev)\b",
    re.IGNORECASE,
)

# Cloudflare tunnel UUID context and pattern (global).
CF_TUNNEL_CONTEXT_RE = re.compile(r"(?:tunnel:|cloudflared)", re.IGNORECASE)
UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.IGNORECASE,
)

# Cloudflare 32-hex account ID context and pattern (global).
CF_ACCOUNT_CONTEXT_RE = re.compile(
    r"(?:dash\.cloudflare\.com|account_id)",
    re.IGNORECASE,
)
HEX32_RE = re.compile(r"\b[0-9a-f]{32}\b")

# IPv4 candidate matcher validated with ipaddress.IPv4Address.
IPV4_RE = re.compile(
    r"(?<![0-9.])(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})(?![0-9]|\.[0-9])"
)

# Tailscale CGNAT range; Alibaba Cloud SSRF metadata IP is explicitly allowed.
TAILSCALE_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")
ALIBABA_METADATA_IP = ipaddress.IPv4Address("100.100.100.200")

# Internal ticket and worktree prefixes matched at token boundaries.
INTERNAL_PREFIX_GLOBAL_RE = re.compile(
    r"(?<![A-Za-z0-9_])(PR2A-|PR2B-|PR2C-|SH1(?![0-9])|TC-|wt-)"
)
INTERNAL_PREFIX_DF_RE = re.compile(r"(?<![A-Za-z0-9_])(DF-)")

# Private operator runbooks that must not be published or referenced.
RUNBOOK_FILENAMES = frozenset((
    "tunnel-setup.md",
    "mode-a-production-deploy.md",
))
RUNBOOK_MENTION_RE = re.compile(
    r"\b(tunnel-setup\.md|mode-a-production-deploy\.md)\b",
    re.IGNORECASE,
)

# docs/cloud/-scoped internal hostnames and RFC 1918 networks.
INTERNAL_HOSTNAME_RE = re.compile(
    r"(?:[a-z0-9-]+|\*)\.internal\b",
    re.IGNORECASE,
)
RFC1918_NETWORKS = (
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.168.0.0/16"),
)
EXCLUDED_DOC_NETWORKS = (
    ipaddress.IPv4Network("192.0.2.0/24"),
    ipaddress.IPv4Network("198.51.100.0/24"),
    ipaddress.IPv4Network("203.0.113.0/24"),
)
EXCLUDED_DOC_IPS = frozenset((
    ipaddress.IPv4Address("127.0.0.1"),
    ipaddress.IPv4Address("0.0.0.0"),
))

# Content rule markers under docs/cloud/.
SVG_REF_RE = re.compile(r"\.svg\b|<svg\b", re.IGNORECASE)
BYOC_REQUIRED_LABEL = "Experimental"
BILLING_PAGE_REL = "cloud/account/usage-and-billing.md"
BILLING_REQUIRED_TEXT = "Paid plans: coming soon"

# Prose stripping regexes for ASD-STE100 sentence length checks.
FRONTMATTER_RE = re.compile(r"\A---[ \t]*\r?\n.*?\r?\n---[ \t]*(?:\r?\n|\Z)", re.DOTALL)
FENCE_BACKTICK_RE = re.compile(r"```.*?```", re.DOTALL)
FENCE_TILDE_RE = re.compile(r"~~~.*?~~~", re.DOTALL)
INLINE_CODE_RE = re.compile(r"`[^`\n]*`")
MD_IMAGE_RE = re.compile(r"!\[[^\]]*\]\([^)]*\)")
MD_LINK_RE = re.compile(r"\[([^\]]+)\]\([^)]*\)")
RAW_URL_RE = re.compile(r"https?://\S+")
HTML_TAG_RE = re.compile(r"<[^>]+>")
LIST_BLOCKQUOTE_RE = re.compile(r"^\s*(?:[-*+]|\d+\.|>)\s+")
SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])(?:\s+|$)")
PARAGRAPH_SPLIT_RE = re.compile(r"\r?\n[ \t]*\r?\n+")


def _parse_ipv4(text):
    try:
        return ipaddress.IPv4Address(text)
    except ValueError:
        return None


def _is_cloud_page(rel_path):
    return rel_path.startswith("cloud/")


def _is_generated_api_page(rel_path):
    return rel_path.startswith("reference/api/")


def _strip_for_prose(content):
    """Strip non-prose Markdown constructs before counting sentence words."""
    text = FRONTMATTER_RE.sub("", content)
    text = FENCE_BACKTICK_RE.sub("", text)
    text = FENCE_TILDE_RE.sub("", text)

    kept_lines = []
    for line in text.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("|") or stripped.startswith("#"):
            kept_lines.append("")
            continue
        kept_lines.append(LIST_BLOCKQUOTE_RE.sub("", line))

    text = "\n".join(kept_lines)
    text = INLINE_CODE_RE.sub("", text)
    text = MD_IMAGE_RE.sub("", text)
    text = MD_LINK_RE.sub(r"\1", text)
    text = RAW_URL_RE.sub("", text)
    text = HTML_TAG_RE.sub("", text)
    return text


def _find_long_sentences(content, max_words=MAX_SENTENCE_WORDS):
    """Return list of (word_count, excerpt) for prose sentences over max_words."""
    prose = _strip_for_prose(content)
    offenders = []
    for paragraph in PARAGRAPH_SPLIT_RE.split(prose):
        flat = " ".join(paragraph.split())
        if not flat:
            continue
        for sentence in SENTENCE_SPLIT_RE.split(flat):
            words = sentence.split()
            if len(words) > max_words:
                excerpt = " ".join(words[:10]) + " ..."
                offenders.append((len(words), excerpt))
    return offenders


def _scan_line(rel_path, line_no, line, is_cloud, is_api, add_violation):
    for match in SECRET_PREFIX_RE.finditer(line):
        if not add_violation(rel_path, line_no, "secret-prefix", match.group(1)):
            return False

    for match in CF_HOSTNAME_RE.finditer(line):
        if not add_violation(rel_path, line_no, "cf-tunnel-host", match.group(0)):
            return False

    if CF_TUNNEL_CONTEXT_RE.search(line):
        for match in UUID_RE.finditer(line):
            if not add_violation(rel_path, line_no, "cf-tunnel-uuid", match.group(0)):
                return False

    if CF_ACCOUNT_CONTEXT_RE.search(line):
        for match in HEX32_RE.finditer(line):
            if not add_violation(rel_path, line_no, "cf-account-id", match.group(0)):
                return False

    for match in INTERNAL_PREFIX_GLOBAL_RE.finditer(line):
        if not add_violation(rel_path, line_no, "internal-prefix", match.group(1)):
            return False

    if not is_api:
        for match in INTERNAL_PREFIX_DF_RE.finditer(line):
            if not add_violation(rel_path, line_no, "internal-prefix", match.group(1)):
                return False

    for match in RUNBOOK_MENTION_RE.finditer(line):
        if not add_violation(rel_path, line_no, "runbook-ref", match.group(1)):
            return False

    for match in IPV4_RE.finditer(line):
        addr = _parse_ipv4(match.group(1))
        if addr is None:
            continue
        if addr in TAILSCALE_CGNAT_NET and addr != ALIBABA_METADATA_IP:
            if not add_violation(rel_path, line_no, "tailscale-ip", str(addr)):
                return False
        if is_cloud:
            if (
                addr not in EXCLUDED_DOC_IPS
                and not any(addr in net for net in EXCLUDED_DOC_NETWORKS)
                and any(addr in net for net in RFC1918_NETWORKS)
            ):
                if not add_violation(rel_path, line_no, "cloud-rfc1918", str(addr)):
                    return False

    if is_cloud:
        for match in INTERNAL_HOSTNAME_RE.finditer(line):
            if not add_violation(rel_path, line_no, "cloud-internal-host", match.group(0)):
                return False

    return True


def _collect_markdown_files(docs_dir, max_files):
    """Collect (rel_path, full_path) for published .md files, skipping docs/_*."""
    collected = []
    overflow = False
    for root, dirs, files in os.walk(docs_dir):
        if os.path.abspath(root) == docs_dir:
            dirs[:] = sorted(d for d in dirs if not d.startswith("_"))
        else:
            dirs.sort()
        for name in sorted(files):
            if not name.endswith(".md"):
                continue
            full_path = os.path.join(root, name)
            rel_path = os.path.relpath(full_path, docs_dir).replace(os.sep, "/")
            if len(collected) >= max_files:
                overflow = True
                return collected, overflow
            collected.append((rel_path, full_path))
    return collected, overflow


def check(
    docs_dir,
    max_files=MAX_FILES,
    max_file_bytes=MAX_FILE_BYTES,
    max_violations=MAX_VIOLATIONS,
):
    """Scan docs_dir and return (files_scanned, cloud_files, violations, overflows)."""
    docs_dir = os.path.abspath(docs_dir)
    violations = []
    overflows = []

    def add_violation(rel_path, line_no, rule, detail):
        if len(violations) >= max_violations:
            msg = f"R-BOUND overflow: reached MAX_VIOLATIONS ({max_violations}); output truncated"
            if msg not in overflows:
                overflows.append(msg)
            return False
        violations.append((rel_path, line_no, rule, detail))
        return True

    files, file_overflow = _collect_markdown_files(docs_dir, max_files)
    if file_overflow:
        overflows.append(
            f"R-BOUND overflow: file count exceeded MAX_FILES ({max_files}); scan truncated"
        )

    cloud_pages = []
    for rel_path, full_path in files:
        size = os.path.getsize(full_path)
        if size > max_file_bytes:
            overflows.append(
                f"R-BOUND overflow: {rel_path} is {size} bytes, exceeding MAX_FILE_BYTES ({max_file_bytes})"
            )
            continue

        if os.path.basename(rel_path).lower() in RUNBOOK_FILENAMES:
            if not add_violation(rel_path, 0, "runbook-file", os.path.basename(rel_path)):
                break

        with open(full_path, "rb") as raw:
            data = raw.read(max_file_bytes + 1)
        if len(data) > max_file_bytes:
            overflows.append(
                f"R-BOUND overflow: {rel_path} exceeded MAX_FILE_BYTES ({max_file_bytes}) while reading"
            )
            continue
        content = data.decode("utf-8", errors="replace")

        is_cloud = _is_cloud_page(rel_path)
        is_api = _is_generated_api_page(rel_path)
        if is_cloud:
            cloud_pages.append((rel_path, content))

        keep_going = True
        for line_no, line in enumerate(content.splitlines(), start=1):
            if not _scan_line(rel_path, line_no, line, is_cloud, is_api, add_violation):
                keep_going = False
                break
        if not keep_going:
            break

    # Cloud content rules apply when docs/cloud/ has more than one Markdown page.
    if len(cloud_pages) > 1 and len(violations) < max_violations:
        svg_pages = sum(1 for _, text in cloud_pages if SVG_REF_RE.search(text))
        if svg_pages * MIN_CLOUD_SVG_DENOMINATOR < len(cloud_pages) * MIN_CLOUD_SVG_NUMERATOR:
            add_violation(
                "cloud/",
                0,
                "cloud-svg-ratio",
                f"{svg_pages}/{len(cloud_pages)} pages reference an SVG (minimum 20%)",
            )

        for rel_path, text in cloud_pages:
            if rel_path.startswith("cloud/byoc/") and BYOC_REQUIRED_LABEL not in text:
                if not add_violation(
                    rel_path, 0, "cloud-byoc-label", f'missing "{BYOC_REQUIRED_LABEL}"'
                ):
                    break

            if rel_path == BILLING_PAGE_REL and BILLING_REQUIRED_TEXT not in text:
                if not add_violation(
                    rel_path,
                    0,
                    "cloud-billing-label",
                    f'missing "{BILLING_REQUIRED_TEXT}"',
                ):
                    break

            for word_count, excerpt in _find_long_sentences(text):
                if not add_violation(
                    rel_path,
                    0,
                    "cloud-ste-sentence",
                    f"{word_count} words (max {MAX_SENTENCE_WORDS}): {excerpt}",
                ):
                    break
            if len(violations) >= max_violations:
                break

    return len(files), len(cloud_pages), violations, overflows


def main(argv):
    if len(argv) != 1:
        print(__doc__)
        return 2
    if not os.path.isdir(argv[0]):
        print("not a directory: " + argv[0])
        return 2

    files_scanned, cloud_count, violations, overflows = check(argv[0])
    print(f"files: {files_scanned}   cloud_files: {cloud_count}   violations: {len(violations)}")
    for rel_path, line_no, rule, detail in violations:
        loc = f"{rel_path}:{line_no}" if line_no else rel_path
        print(f"  {loc}  [{rule}]  {detail}")
    for msg in overflows:
        print(msg, file=sys.stderr)
    return 1 if (violations or overflows) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
