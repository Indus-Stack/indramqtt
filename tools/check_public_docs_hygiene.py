#!/usr/bin/env python3
"""Scan published documentation, site files, and tools for hygiene violations.

Usage:
  python3 tools/check_public_docs_hygiene.py <dir> [<dir> ...]

Skips top-level _* directories directly under a scanned docs/ root, skips
docs-site/src/content/docs and docs-site/src/data (gitignored generated
directories listed in docs-site/.gitignore), skips node_modules, dist,
.astro, __pycache__, and .git anywhere, and skips the checker and its unit
test file under tools/.

_scan_hashed_terms strips "integrity": "sha..." fields via NPM_INTEGRITY_RE
before tokenizing to prevent base64 collisions in docs-site/package-lock.json;
secret, JWT, and PEM rules still scan the full line.
Exit code: 0 when clean, 1 on any violation or bound overflow,
2 on an invalid directory argument.
"""
import hashlib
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

# File extensions scanned across passed root directories.
SCANNED_EXTENSIONS = frozenset((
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
))

# Directory names skipped anywhere under a scanned root.
SKIPPED_DIRS = frozenset((
    "node_modules",
    "dist",
    ".astro",
    "__pycache__",
    ".git",
))

# Self-scan skip suffixes (normalized with forward slashes).
SELF_SKIP_BASENAMES = frozenset((
    "check_public_docs_hygiene.py",
    "test_check_public_docs_hygiene.py",
))

# Global secret token prefixes (never allowed in published files).
SECRET_PREFIX_RE = re.compile(
    r"(?<![A-Za-z0-9_])(sk_live_|pk_live_|sk_test_|whsec_|byoc_tok_live_|ghp_|AKIA)"
)

# JWT tokens (three base64url segments starting with eyJ).
JWT_RE = re.compile(
    r"(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
)

# PEM private key header lines.
PEM_PRIVATE_KEY_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")

# Cloudflare tunnel hostnames (global).
CF_HOSTNAME_RE = re.compile(
    r"(?:[a-z0-9-]+|\*)\.(?:cfargotunnel\.com|workers\.dev)\b",
    re.IGNORECASE,
)

# Cloudflare tunnel UUID context, pattern, and optional SHA-256 digest blocklist.
CF_TUNNEL_CONTEXT_RE = re.compile(r"(?:tunnel:|cloudflared)", re.IGNORECASE)
UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.IGNORECASE,
)
CF_TUNNEL_ID_HASHES = frozenset()

# Cloudflare 32-hex account ID context, pattern, and optional SHA-256 digest blocklist.
CF_ACCOUNT_CONTEXT_RE = re.compile(
    r"(?:dash\.cloudflare\.com|account_id|cloudflare)",
    re.IGNORECASE,
)
HEX32_RE = re.compile(r"\b[0-9a-f]{32}\b", re.IGNORECASE)
CF_ACCOUNT_ID_HASHES = frozenset()

# Internal domains (global).
INTERNAL_DOMAIN_RE = re.compile(
    r"(?:[a-z0-9-]+|\*)\.(?:nicesrv\.de|ts\.net)\b",
    re.IGNORECASE,
)

# Personal email addresses (excluding synthetic documentation domains).
EMAIL_RE = re.compile(
    r"\b[A-Za-z0-9._%+-]+@([A-Za-z0-9.-]+\.[A-Za-z]{2,})\b"
)
ALLOWED_EMAIL_DOMAINS = (
    "example.com",
    "example.org",
    "example.net",
    "cluster.local",
)

# IPv4 candidate matcher validated with ipaddress.IPv4Address.
IPV4_RE = re.compile(
    r"(?<![0-9.])(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})(?![0-9]|\.[0-9])"
)

# Tailscale CGNAT range; Alibaba Cloud SSRF metadata IP is explicitly allowed.
TAILSCALE_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")
ALIBABA_METADATA_IP = ipaddress.IPv4Address("100.100.100.200")

# Internal ticket and worktree prefixes matched at token boundaries (global).
INTERNAL_PREFIX_GLOBAL_RE = re.compile(
    r"(?<![A-Za-z0-9_])(PR2A-|PR2B-|PR2C-|SH1(?![0-9])|TC-|wt-|DF-)"
)

# SHA-256 digests of lowercased private operator runbook filenames.
RUNBOOK_FILENAME_HASHES = frozenset((
    "174538220d1f1dc8a2d0713c3d06947e0a8cfa7ec87b377129cbcb4a48262583",
    "7e149888b52bb7d61c662a439429386ef44058bbac57f2cb2105aa3bf0956bee",
))
RUNBOOK_TOKEN_RE = re.compile(r"\b[a-z0-9._-]+\.md\b", re.IGNORECASE)

# SHA-256 digests of lowercased forbidden terms.
TERM_TOKEN_RE = re.compile(r"[a-z0-9][a-z0-9_-]*")
NPM_INTEGRITY_RE = re.compile(
    r'"integrity"\s*:\s*"sha(?:1|256|384|512)-[A-Za-z0-9+/=_-]+"'
)
SUB_TOKEN_SPLIT_RE = re.compile(r"[-_]+")
COMPETITOR_NAME_HASHES = frozenset((
    "fe56917863d5980019f4b6405239aa2d8e8a967b68c30987dc65f60eaf56cec3",
    "d60c5b494152a9b606cda18badf6bce698d402f6304e761c9c44da32f746dd98",
))
INTERNAL_INFRA_HASHES = frozenset((
    "d20dbd6a870c25193970ab56921ac6c12c60f19b53ca5cf7d8d30e89adf83cda",
    "d063b11832b5b742a479ce7d5d0bbd210ef25bccb1f90112f7bd26830796351e",
    "104df0eb58eab13b468cb4a81a1e09a3513ff69efd5d75dfbcd1ca5cd2223689",
    "96621e6291fb55c69d280e0dfbcb8632121cfdd7946eac279b017dad7a4abfd1",
    "c9f3c0558d6f09853451bc596d01a54680edd8418563232e4d911e99bff6472a",
))
PRIVATE_REPO_HASHES = frozenset((
    "f83a66bfaa62a705689a745678722844d6fae0708eb74e209f84f167bee60994",
))
HASH_RULE_GROUPS = (
    ("competitor-name", COMPETITOR_NAME_HASHES),
    ("internal-infra", INTERNAL_INFRA_HASHES),
    ("private-repo", PRIVATE_REPO_HASHES),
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


def _sha256_lower(text):
    return hashlib.sha256(text.lower().encode("utf-8")).hexdigest()


def _parse_ipv4(text):
    try:
        return ipaddress.IPv4Address(text)
    except ValueError:
        return None


def _is_section_ref(line, start_idx):
    prefix = line[:start_idx]
    if prefix.endswith("\u00a7") or prefix.endswith("\\u00a7"):
        return True
    # Literal "\u00a73.3.1.3" causes IPV4_RE to match "73.3.1.3" starting at the "7".
    return prefix.endswith("\\u00a") and line[start_idx : start_idx + 1] == "7"


def _is_allowed_email_domain(domain):
    lower = domain.lower().rstrip(".")
    for allowed in ALLOWED_EMAIL_DOMAINS:
        if lower == allowed or lower.endswith("." + allowed):
            return True
    return False


def _is_self_skip(root_basename, rel_path):
    norm_rel = rel_path.replace(os.sep, "/")
    parts = norm_rel.split("/")
    if parts[-1] not in SELF_SKIP_BASENAMES:
        return False
    if root_basename == "tools" and len(parts) == 1:
        return True
    return len(parts) >= 2 and parts[-2] == "tools"


def _is_cloud_page(root_basename, rel_path):
    norm_rel = rel_path.replace(os.sep, "/")
    if root_basename == "docs":
        return norm_rel.startswith("cloud/")
    if root_basename in ("docs-site", "tools"):
        return False
    return norm_rel.startswith("cloud/") or norm_rel.startswith("docs/cloud/")


def _cloud_subpath(rel_path):
    norm_rel = rel_path.replace(os.sep, "/")
    if norm_rel.startswith("docs/cloud/"):
        return norm_rel[len("docs/"):]
    return norm_rel


def _is_public_ipv4(addr):
    if addr in EXCLUDED_DOC_IPS or addr == ALIBABA_METADATA_IP:
        return False
    if addr in TAILSCALE_CGNAT_NET:
        return False
    if any(addr in net for net in EXCLUDED_DOC_NETWORKS):
        return False
    if any(addr in net for net in RFC1918_NETWORKS):
        return False
    if (
        addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_unspecified
        or addr.is_reserved
    ):
        return False
    return addr.is_global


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


def _scan_hashed_terms(display_path, line_no, line, add_violation):
    cleaned = NPM_INTEGRITY_RE.sub("", line)
    lower_line = cleaned.lower()
    seen_hits = set()
    for token in TERM_TOKEN_RE.findall(lower_line):
        digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
        matched_full = False
        for rule, digests in HASH_RULE_GROUPS:
            if digest in digests:
                matched_full = True
                key = (rule, digest)
                if key not in seen_hits:
                    seen_hits.add(key)
                    if not add_violation(display_path, line_no, rule, f"sha256:{digest[:12]}"):
                        return False
        if not matched_full and ("-" in token or "_" in token):
            for sub in SUB_TOKEN_SPLIT_RE.split(token):
                if not sub:
                    continue
                sub_digest = hashlib.sha256(sub.encode("utf-8")).hexdigest()
                for rule, digests in HASH_RULE_GROUPS:
                    if sub_digest in digests:
                        key = (rule, sub_digest)
                        if key not in seen_hits:
                            seen_hits.add(key)
                            if not add_violation(
                                display_path, line_no, rule, f"sha256:{sub_digest[:12]}"
                            ):
                                return False
    return True


def _scan_line(display_path, line_no, line, is_cloud, add_violation):
    for match in SECRET_PREFIX_RE.finditer(line):
        if not add_violation(display_path, line_no, "secret-prefix", match.group(1)):
            return False

    for match in JWT_RE.finditer(line):
        if not add_violation(display_path, line_no, "jwt-token", "eyJ...<redacted>"):
            return False

    for match in PEM_PRIVATE_KEY_RE.finditer(line):
        if not add_violation(display_path, line_no, "pem-private-key", match.group(0)):
            return False

    for match in CF_HOSTNAME_RE.finditer(line):
        if not add_violation(display_path, line_no, "cf-tunnel-host", match.group(0)):
            return False

    for match in INTERNAL_DOMAIN_RE.finditer(line):
        if not add_violation(display_path, line_no, "internal-domain", match.group(0)):
            return False

    has_tunnel_ctx = bool(CF_TUNNEL_CONTEXT_RE.search(line))
    for match in UUID_RE.finditer(line):
        uuid_val = match.group(0)
        if has_tunnel_ctx or (
            CF_TUNNEL_ID_HASHES and _sha256_lower(uuid_val) in CF_TUNNEL_ID_HASHES
        ):
            if not add_violation(display_path, line_no, "cf-tunnel-uuid", uuid_val):
                return False

    has_account_ctx = bool(CF_ACCOUNT_CONTEXT_RE.search(line))
    for match in HEX32_RE.finditer(line):
        hex_val = match.group(0)
        if has_account_ctx or (
            CF_ACCOUNT_ID_HASHES and _sha256_lower(hex_val) in CF_ACCOUNT_ID_HASHES
        ):
            if not add_violation(display_path, line_no, "cf-account-id", hex_val):
                return False

    for match in EMAIL_RE.finditer(line):
        if not _is_allowed_email_domain(match.group(1)):
            if not add_violation(display_path, line_no, "personal-email", match.group(0)):
                return False

    for match in INTERNAL_PREFIX_GLOBAL_RE.finditer(line):
        if not add_violation(display_path, line_no, "internal-prefix", match.group(1)):
            return False

    for match in RUNBOOK_TOKEN_RE.finditer(line):
        token = match.group(0)
        digest = _sha256_lower(token)
        if digest in RUNBOOK_FILENAME_HASHES:
            if not add_violation(display_path, line_no, "runbook-ref", f"sha256:{digest[:12]}"):
                return False

    if not _scan_hashed_terms(display_path, line_no, line, add_violation):
        return False

    for match in IPV4_RE.finditer(line):
        if _is_section_ref(line, match.start(1)):
            continue
        addr = _parse_ipv4(match.group(1))
        if addr is None:
            continue
        if addr in TAILSCALE_CGNAT_NET and addr != ALIBABA_METADATA_IP:
            if not add_violation(display_path, line_no, "tailscale-ip", str(addr)):
                return False
        elif _is_public_ipv4(addr):
            if not add_violation(display_path, line_no, "public-ip", str(addr)):
                return False
        if is_cloud:
            if (
                addr not in EXCLUDED_DOC_IPS
                and not any(addr in net for net in EXCLUDED_DOC_NETWORKS)
                and any(addr in net for net in RFC1918_NETWORKS)
            ):
                if not add_violation(display_path, line_no, "cloud-rfc1918", str(addr)):
                    return False

    if is_cloud:
        for match in INTERNAL_HOSTNAME_RE.finditer(line):
            if not add_violation(display_path, line_no, "cloud-internal-host", match.group(0)):
                return False

    return True


def _collect_files(scan_dirs, max_files):
    """Collect (root_basename, rel_path, full_path) across scan_dirs."""
    collected = []
    overflow = False
    for raw_dir in scan_dirs:
        root_dir = os.path.abspath(raw_dir)
        root_basename = os.path.basename(root_dir)
        for root, dirs, files in os.walk(root_dir):
            is_top = os.path.abspath(root) == root_dir
            rel_dir = os.path.relpath(root, root_dir).replace(os.sep, "/")
            next_dirs = []
            for d in dirs:
                if d in SKIPPED_DIRS:
                    continue
                if is_top and root_basename == "docs" and d.startswith("_"):
                    continue
                if root_basename == "docs-site":
                    child_rel = d if rel_dir == "." else f"{rel_dir}/{d}"
                    if child_rel in ("src/content/docs", "src/data"):
                        continue
                next_dirs.append(d)
            dirs[:] = sorted(next_dirs)
            for name in sorted(files):
                _, ext = os.path.splitext(name)
                if ext.lower() not in SCANNED_EXTENSIONS:
                    continue
                full_path = os.path.join(root, name)
                rel_path = os.path.relpath(full_path, root_dir).replace(os.sep, "/")
                if _is_self_skip(root_basename, rel_path):
                    continue
                if len(collected) >= max_files:
                    overflow = True
                    return collected, overflow
                collected.append((root_basename, rel_path, full_path))
    return collected, overflow


def check(
    docs_dirs,
    max_files=MAX_FILES,
    max_file_bytes=MAX_FILE_BYTES,
    max_violations=MAX_VIOLATIONS,
):
    """Scan one or more directories and return (files_scanned, cloud_files, violations, overflows)."""
    if isinstance(docs_dirs, (str, os.PathLike)):
        scan_dirs = [os.fspath(docs_dirs)]
    else:
        scan_dirs = [os.fspath(d) for d in docs_dirs]

    multi_root = len(scan_dirs) > 1
    violations = []
    overflows = []

    def add_violation(display_path, line_no, rule, detail):
        if len(violations) >= max_violations:
            msg = f"R-BOUND overflow: reached MAX_VIOLATIONS ({max_violations}); output truncated"
            if msg not in overflows:
                overflows.append(msg)
            return False
        violations.append((display_path, line_no, rule, detail))
        return True

    files, file_overflow = _collect_files(scan_dirs, max_files)
    if file_overflow:
        overflows.append(
            f"R-BOUND overflow: file count exceeded MAX_FILES ({max_files}); scan truncated"
        )

    cloud_pages = []
    for root_basename, rel_path, full_path in files:
        display_path = f"{root_basename}/{rel_path}" if multi_root else rel_path
        size = os.path.getsize(full_path)
        if size > max_file_bytes:
            overflows.append(
                f"R-BOUND overflow: {display_path} is {size} bytes, exceeding MAX_FILE_BYTES ({max_file_bytes})"
            )
            continue

        base_name = os.path.basename(rel_path)
        base_digest = _sha256_lower(base_name)
        if base_digest in RUNBOOK_FILENAME_HASHES:
            if not add_violation(display_path, 0, "runbook-file", f"sha256:{base_digest[:12]}"):
                break

        with open(full_path, "rb") as raw:
            data = raw.read(max_file_bytes + 1)
        if len(data) > max_file_bytes:
            overflows.append(
                f"R-BOUND overflow: {display_path} exceeded MAX_FILE_BYTES ({max_file_bytes}) while reading"
            )
            continue
        content = data.decode("utf-8", errors="replace")

        is_cloud = _is_cloud_page(root_basename, rel_path)
        if is_cloud and rel_path.endswith(".md"):
            cloud_pages.append((display_path, _cloud_subpath(rel_path), content))

        keep_going = True
        for line_no, line in enumerate(content.splitlines(), start=1):
            if not _scan_line(display_path, line_no, line, is_cloud, add_violation):
                keep_going = False
                break
        if not keep_going:
            break

    # Cloud content rules apply when docs/cloud/ has more than one Markdown page.
    if len(cloud_pages) > 1 and len(violations) < max_violations:
        svg_pages = sum(1 for _, _, text in cloud_pages if SVG_REF_RE.search(text))
        if svg_pages * MIN_CLOUD_SVG_DENOMINATOR < len(cloud_pages) * MIN_CLOUD_SVG_NUMERATOR:
            add_violation(
                "cloud/",
                0,
                "cloud-svg-ratio",
                f"{svg_pages}/{len(cloud_pages)} pages reference an SVG (minimum 20%)",
            )

        for display_path, cloud_rel, text in cloud_pages:
            if cloud_rel.startswith("cloud/byoc/") and BYOC_REQUIRED_LABEL not in text:
                if not add_violation(
                    display_path, 0, "cloud-byoc-label", f'missing "{BYOC_REQUIRED_LABEL}"'
                ):
                    break

            if cloud_rel == BILLING_PAGE_REL and BILLING_REQUIRED_TEXT not in text:
                if not add_violation(
                    display_path,
                    0,
                    "cloud-billing-label",
                    f'missing "{BILLING_REQUIRED_TEXT}"',
                ):
                    break

            for word_count, excerpt in _find_long_sentences(text):
                if not add_violation(
                    display_path,
                    0,
                    "cloud-ste-sentence",
                    f"{word_count} words (max {MAX_SENTENCE_WORDS}): {excerpt}",
                ):
                    break
            if len(violations) >= max_violations:
                break

    return len(files), len(cloud_pages), violations, overflows


def main(argv):
    if len(argv) < 1:
        print(__doc__)
        return 2
    for target in argv:
        if not os.path.isdir(target):
            print("not a directory: " + target)
            return 2

    files_scanned, cloud_count, violations, overflows = check(argv)
    print(f"files: {files_scanned}   cloud_files: {cloud_count}   violations: {len(violations)}")
    for display_path, line_no, rule, detail in violations:
        loc = f"{display_path}:{line_no}" if line_no else display_path
        print(f"  {loc}  [{rule}]  {detail}")
    for msg in overflows:
        print(msg, file=sys.stderr)
    return 1 if (violations or overflows) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
