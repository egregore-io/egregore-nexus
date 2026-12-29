#!/usr/bin/env python3
"""Check commits, diffs, branch names, and PR metadata for leaked secrets and private data.

Designed for two-tier use:
  1. Public CI (GitHub Actions on pull_request): runs general patterns only
     (secrets, private paths, personal domains, private IPs, Co-Authored-By).
     Zero private word lists live in the public repository.
  2. Local pre-push hook (--local): adds a local-only blocklist file outside
     the repository (default: ~/.config/egregore/hygiene-blocklist.txt) to
     catch private names, agent suffixes, and internal identifiers before push.

Every individual commit in the range is scanned (both its commit message and
its own diff, plus all added/modified/renamed file paths including empty and
binary files) because PR commits remain reachable under refs/pull/* even after
a squash merge.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Sequence

# Generic placeholder usernames allowed in documentation/test examples.
_SAFE_HOME_USERS = frozenset(
    {
        "alice",
        "app",
        "bob",
        "ci",
        "default",
        "demo",
        "dev",
        "example",
        "me",
        "name",
        "node",
        "operator",
        "person",
        "public",
        "runner",
        "runneradmin",
        "sandbox",
        "someone",
        "test",
        "tester",
        "ubuntu",
        "user",
        "users",
        "vscode",
        "workspace",
        "yourname",
    }
)

_SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("aws-key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("github-token", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b")),
    ("github-pat", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b")),
    ("api-secret-key", re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b")),
    ("atlassian-token", re.compile(r"\bATATT[A-Za-z0-9_=-]{10,}\b")),
    ("slack-token", re.compile(r"\bxox[abp]-[A-Za-z0-9-]{10,}\b")),
    ("google-api-key", re.compile(r"\bAIza[0-9A-Za-z_-]{30,}\b")),
    ("private-key-header", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE")),
    ("nexus-invite", re.compile(r"\bnxinvite_[A-Za-z0-9]{12,}\b")),
    ("jwt-token", re.compile(r"\beyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}\.")),
)

_POSIX_HOME_RE = re.compile(r"(?<![A-Za-z0-9_])(?:/home|/Users)/([A-Za-z0-9._-]+)")
_WIN_HOME_RE = re.compile(r"(?<![A-Za-z0-9_])[A-Za-z]:[/\\]{1,2}Users[/\\]{1,2}([A-Za-z0-9._-]+)")

_PRIVATE_ADDRESS_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("atlassian-domain", re.compile(r"atlassian\.net", re.IGNORECASE)),
    ("personal-email", re.compile(r"@gmail\.com\b", re.IGNORECASE)),
    (
        "tailscale-ip",
        re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b"),
    ),
    ("lan-ip", re.compile(r"\b192\.168\.\d{1,3}\.\d{1,3}\b")),
    ("internal-account-id", re.compile(r"\bacc_[0-9a-f]{8,}\b")),
)

_CO_AUTHORED_RE = re.compile(r"(?im)^\s*co-authored-by\s*:")
_HEX_SHA_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")
_TRACKER_REF_RE = re.compile(r"\bT-(\d{2,5})\b")
_TRACKER_SLUG_RE = re.compile(r"(?<![A-Za-z0-9])t-?\d{3,5}(?![A-Za-z0-9])", re.IGNORECASE)
_TEST_FILE_NAME_RE = re.compile(
    r"(?:^test_|\.(?:test|spec)\.[A-Za-z0-9]+$|_test\.[A-Za-z0-9]+$)",
    re.IGNORECASE,
)
_TEST_DIR_SEGMENTS = frozenset({"tests", "__tests__"})


def is_test_path(path_str: str) -> bool:
    if not path_str:
        return False
    parts = PurePosixPath(path_str.replace("\\", "/")).parts
    if not parts:
        return False
    if any(seg.lower() in _TEST_DIR_SEGMENTS for seg in parts[:-1]):
        return True
    return bool(_TEST_FILE_NAME_RE.search(parts[-1]))


def _is_small_synthetic_ref(digits: str) -> bool:
    return not digits.startswith("0") and 1 <= int(digits) <= 99


@dataclass(frozen=True)
class LocalRule:
    index: int
    kind: str  # "word" | "substr" | "regex"
    pattern: re.Pattern[str]
    token_lower: str | None = None


@dataclass(frozen=True)
class Finding:
    category: str
    location: str
    detail: str


def default_blocklist_path() -> Path:
    env_path = os.environ.get("EGREGORE_HYGIENE_BLOCKLIST", "").strip()
    if env_path:
        return Path(env_path).expanduser()
    xdg = os.environ.get("XDG_CONFIG_HOME", "").strip()
    base = Path(xdg).expanduser() if xdg else Path.home() / ".config"
    return base / "egregore" / "hygiene-blocklist.txt"


def _is_within(candidate: Path, root: Path) -> bool:
    try:
        candidate.relative_to(root)
        return True
    except ValueError:
        return False


def _repo_forbidden_roots(repo: Path) -> list[Path]:
    roots: set[Path] = {repo.resolve()}
    for git_arg in ("--show-toplevel", "--git-dir", "--git-common-dir"):
        proc = subprocess.run(
            ["git", "rev-parse", git_arg],
            cwd=str(repo),
            capture_output=True,
            text=True,
            errors="replace",
            check=False,
        )
        if proc.returncode == 0:
            raw = proc.stdout.strip()
            if raw:
                p = Path(raw)
                if not p.is_absolute():
                    p = repo / p
                roots.add(p.resolve())
                roots.add(Path(os.path.abspath(str(p))))
    wt_proc = subprocess.run(
        ["git", "worktree", "list", "--porcelain"],
        cwd=str(repo),
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    if wt_proc.returncode == 0:
        for line in wt_proc.stdout.splitlines():
            if line.startswith("worktree "):
                wt_path = Path(line[len("worktree ") :].strip())
                roots.add(wt_path.resolve())
                roots.add(Path(os.path.abspath(str(wt_path))))
    return sorted(roots)


def validate_external_blocklist_path(path: Path, repo: Path) -> Path:
    expanded = path.expanduser()
    raw_abs = Path(os.path.abspath(str(expanded)))
    if not expanded.exists():
        raise FileNotFoundError(
            f"Local hygiene blocklist not found: {expanded}\n"
            "Create it outside the repository (chmod 600) with one entry per line "
            "(word:<name>, substr:<text>, or regex:<pattern>), or set EGREGORE_HYGIENE_BLOCKLIST."
        )
    resolved = expanded.resolve(strict=True)
    if not resolved.is_file():
        raise ValueError(f"Local hygiene blocklist is not a regular file: {expanded}")
    for root in _repo_forbidden_roots(repo):
        if _is_within(raw_abs, root) or _is_within(resolved, root):
            raise ValueError(
                "Local hygiene blocklist must reside outside the repository worktree and git directory"
            )
    return resolved


def load_blocklist(path: Path, *, repo: Path | None = None) -> list[LocalRule]:
    target = validate_external_blocklist_path(path, repo) if repo is not None else path
    if not target.is_file():
        raise FileNotFoundError(
            f"Local hygiene blocklist not found: {target}\n"
            "Create it outside the repository (chmod 600) with one entry per line "
            "(word:<name>, substr:<text>, or regex:<pattern>), or set EGREGORE_HYGIENE_BLOCKLIST."
        )
    rules: list[LocalRule] = []
    for line_no, raw in enumerate(target.read_text(encoding="utf-8").splitlines(), start=1):
        entry = raw.strip()
        if not entry or entry.startswith("#"):
            continue
        if entry.startswith("regex:"):
            expr = entry[len("regex:") :].strip()
            if not expr:
                continue
            try:
                compiled = re.compile(expr)
            except re.error as exc:
                raise ValueError(f"{target}:{line_no}: invalid regex: {exc}") from exc
            rules.append(LocalRule(index=line_no, kind="regex", pattern=compiled))
        elif entry.startswith("substr:"):
            needle = entry[len("substr:") :].strip()
            if not needle:
                continue
            compiled = re.compile(re.escape(needle), re.IGNORECASE)
            rules.append(
                LocalRule(
                    index=line_no,
                    kind="substr",
                    pattern=compiled,
                    token_lower=needle.lower(),
                )
            )
        else:
            word = entry[len("word:") :].strip() if entry.startswith("word:") else entry
            if not word:
                continue
            compiled = re.compile(rf"\b{re.escape(word)}\b", re.IGNORECASE)
            rules.append(
                LocalRule(
                    index=line_no,
                    kind="word",
                    pattern=compiled,
                    token_lower=word.lower(),
                )
            )
    if not rules:
        raise ValueError(f"Local hygiene blocklist is empty: {target}")
    return rules


def _redact_secret(matched: str) -> str:
    prefix = matched[:4] if len(matched) > 6 else ""
    return f"<REDACTED {prefix}...>" if prefix else "<REDACTED>"


def scan_text(
    text: str,
    location: str,
    *,
    local_rules: Sequence[LocalRule] = (),
    check_co_authored: bool = False,
    split_tokens: bool = False,
    check_tracker_refs: bool = True,
    check_tracker_slug: bool = False,
    allow_small_test_refs: bool = False,
) -> list[Finding]:
    findings: list[Finding] = []
    if not text:
        return findings

    for name, pat in _SECRET_PATTERNS:
        m = pat.search(text)
        if m:
            findings.append(
                Finding(
                    category=f"secret:{name}",
                    location=location,
                    detail=_redact_secret(m.group(0)),
                )
            )

    found_private_path = False
    for pat in (_POSIX_HOME_RE, _WIN_HOME_RE):
        if found_private_path:
            break
        for m in pat.finditer(text):
            username = m.group(1)
            if username.lower() not in _SAFE_HOME_USERS:
                findings.append(
                    Finding(
                        category="private-path",
                        location=location,
                        detail="user-scoped home path matched (<REDACTED>)",
                    )
                )
                found_private_path = True
                break

    for name, pat in _PRIVATE_ADDRESS_PATTERNS:
        if pat.search(text):
            findings.append(
                Finding(
                    category=f"private:{name}",
                    location=location,
                    detail=f"matched {name} pattern",
                )
            )

    if check_co_authored and _CO_AUTHORED_RE.search(text):
        findings.append(
            Finding(
                category="trailer:co-authored-by",
                location=location,
                detail="Co-Authored-By trailer is not allowed",
            )
        )

    matched_tracker_ref = False
    if check_tracker_refs:
        for m in _TRACKER_REF_RE.finditer(text):
            if allow_small_test_refs and _is_small_synthetic_ref(m.group(1)):
                continue
            findings.append(
                Finding(
                    category="tracker-ref",
                    location=location,
                    detail="internal tracker reference is not allowed (<REDACTED>)",
                )
            )
            matched_tracker_ref = True
            break

    if check_tracker_slug and not matched_tracker_ref and _TRACKER_SLUG_RE.search(text):
        findings.append(
            Finding(
                category="tracker-slug",
                location=location,
                detail="internal tracker slug is not allowed in branch or file name (<REDACTED>)",
            )
        )

    if local_rules:
        tokens = (
            {tok for tok in re.split(r"[/\\\-_.\s]+", text.strip().lower()) if tok}
            if split_tokens
            else set()
        )
        for rule in local_rules:
            matched = False
            if split_tokens and rule.kind == "word" and rule.token_lower in tokens:
                matched = True
            elif rule.pattern.search(text):
                matched = True
            if matched:
                findings.append(
                    Finding(
                        category="local-blocklist",
                        location=location,
                        detail=f"matched local rule #{rule.index} (<REDACTED>)",
                    )
                )

    return findings


def _run_git(repo: Path, args: Sequence[str]) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"git {' '.join(args)} failed (exit {proc.returncode}): {proc.stderr.strip()}"
        )
    return proc.stdout


def _run_git_bytes(repo: Path, args: Sequence[str]) -> bytes:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git {' '.join(args)} failed (exit {proc.returncode}): {err}")
    return proc.stdout


def _validate_ref(ref: str, label: str) -> str:
    clean = ref.strip()
    if not clean or clean.startswith("-"):
        raise ValueError(f"Invalid {label}: {ref!r}")
    return clean


def resolve_commits_from_range(repo: Path, base: str, head: str) -> list[str]:
    base_ref = _validate_ref(base, "base")
    head_ref = _validate_ref(head, "head")
    base_sha = _run_git(repo, ["rev-parse", "--verify", f"{base_ref}^{{commit}}"]).strip()
    head_sha = _run_git(repo, ["rev-parse", "--verify", f"{head_ref}^{{commit}}"]).strip()
    out = _run_git(repo, ["rev-list", "--reverse", f"{base_sha}..{head_sha}"])
    return [line.strip() for line in out.splitlines() if line.strip()]


def commit_destination_paths(repo: Path, sha: str) -> list[str]:
    """Return every destination path added, modified, or renamed in ``sha`` (incl. empty & binary files)."""
    raw = _run_git_bytes(
        repo,
        [
            "diff-tree",
            "--root",
            "-r",
            "--no-commit-id",
            "--name-status",
            "-z",
            "-m",
            "--first-parent",
            sha,
        ],
    )
    if not raw:
        return []
    fields = raw.split(b"\x00")
    paths: list[str] = []
    seen: set[str] = set()
    i = 0
    while i < len(fields):
        status_bytes = fields[i]
        i += 1
        if not status_bytes:
            continue
        status = status_bytes.decode("utf-8", errors="replace")
        if status.startswith(("R", "C")):
            if i + 1 >= len(fields):
                break
            dest = fields[i + 1].decode("utf-8", errors="surrogateescape")
            i += 2
            if dest and dest not in seen:
                seen.add(dest)
                paths.append(dest)
        else:
            if i >= len(fields):
                break
            path_str = fields[i].decode("utf-8", errors="surrogateescape")
            i += 1
            if status.startswith("D"):
                continue
            if path_str and path_str not in seen:
                seen.add(path_str)
                paths.append(path_str)
    return paths


def _unquote_diff_path(raw_path: str) -> str:
    if raw_path.startswith('"') and raw_path.endswith('"') and len(raw_path) >= 2:
        inner = raw_path[1:-1]
        raw_path = inner.encode("utf-8", errors="surrogateescape").decode("unicode_escape")
    if raw_path.startswith("b/"):
        return raw_path[2:]
    return raw_path


def scan_commit(
    repo: Path,
    sha: str,
    *,
    local_rules: Sequence[LocalRule] = (),
) -> list[Finding]:
    if not _HEX_SHA_RE.fullmatch(sha):
        raise ValueError(f"Invalid commit SHA: {sha!r}")
    short = sha[:12]
    findings: list[Finding] = []

    msg = _run_git(repo, ["show", "-s", "--format=%B", sha, "--"])
    findings.extend(
        scan_text(
            msg,
            f"commit {short} message",
            local_rules=local_rules,
            check_co_authored=True,
        )
    )

    # Scan all destination paths independently via NUL-delimited Git output so empty
    # and binary file additions (which emit no `+++ ` hunk header) are never missed.
    redacted_paths: set[str] = set()
    for dest_path in commit_destination_paths(repo, sha):
        path_hits = scan_text(
            dest_path,
            f"commit {short} <REDACTED path>",
            local_rules=local_rules,
            split_tokens=True,
            check_tracker_slug=True,
        )
        if path_hits:
            redacted_paths.add(dest_path)
            findings.extend(path_hits)

    def safe_path_label(path_str: str) -> str:
        if path_str in redacted_paths:
            return "<REDACTED path>"
        if scan_text(
            path_str,
            f"commit {short} <REDACTED path>",
            local_rules=local_rules,
            split_tokens=True,
            check_tracker_slug=True,
        ):
            redacted_paths.add(path_str)
            return "<REDACTED path>"
        return path_str

    diff = _run_git(
        repo,
        [
            "diff-tree",
            "--root",
            "-r",
            "--no-commit-id",
            "-p",
            "-U0",
            "-m",
            "--first-parent",
            "--no-ext-diff",
            "--no-textconv",
            sha,
        ],
    )
    hunk_re = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
    current_dest = ""
    current_label = "<unknown>"
    file_line = 0
    old_rem = 0
    new_rem = 0
    for line in diff.splitlines():
        if old_rem > 0 or new_rem > 0:
            if line.startswith("+"):
                new_rem = max(0, new_rem - 1)
                added_text = line[1:]
                loc = (
                    f"commit {short} {current_label}:{file_line}"
                    if file_line
                    else f"commit {short} {current_label}"
                )
                findings.extend(
                    scan_text(
                        added_text,
                        loc,
                        local_rules=local_rules,
                        allow_small_test_refs=is_test_path(current_dest),
                    )
                )
                if file_line:
                    file_line += 1
            elif line.startswith("-"):
                old_rem = max(0, old_rem - 1)
            elif line.startswith(" "):
                old_rem = max(0, old_rem - 1)
                new_rem = max(0, new_rem - 1)
                if file_line:
                    file_line += 1
            elif line.startswith("\\"):
                # "\ No newline at end of file" does not consume hunk line counts.
                continue
            continue

        if line.startswith("diff --git "):
            current_dest = ""
            current_label = "<unknown>"
            file_line = 0
            old_rem = 0
            new_rem = 0
            continue
        if line.startswith("+++ "):
            raw_path = line[4:]
            dest = _unquote_diff_path(raw_path)
            if dest == "/dev/null":
                current_dest = ""
                current_label = "<unknown>"
            else:
                current_dest = dest
                current_label = safe_path_label(dest)
            continue
        m = hunk_re.match(line)
        if m:
            old_rem = int(m.group(2)) if m.group(2) is not None else 1
            file_line = int(m.group(3))
            new_rem = int(m.group(4)) if m.group(4) is not None else 1
            continue

    return findings


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Check commits, diffs, branch names, and PR metadata for secrets and private data.",
        allow_abbrev=False,
    )
    parser.add_argument("--repo", default=".", help="Git repository path (default: .)")
    parser.add_argument("--base", help="Base ref/SHA for commit range (base..head)")
    parser.add_argument("--head", help="Head ref/SHA for commit range (base..head)")
    parser.add_argument(
        "--commits-file",
        help="File containing one commit SHA per line to scan (use '-' for stdin)",
    )
    parser.add_argument("--branch", help="Branch name to validate")
    parser.add_argument("--branch-env", help="Environment variable holding branch name")
    parser.add_argument("--pr-title-env", help="Environment variable holding PR title")
    parser.add_argument("--pr-body-env", help="Environment variable holding PR body")
    parser.add_argument(
        "--local",
        action="store_true",
        help="Require and apply the local-only private blocklist file",
    )
    parser.add_argument(
        "--blocklist-file",
        help="Explicit path to a local blocklist file (implies local checks)",
    )
    args = parser.parse_args(argv)

    repo = Path(args.repo).resolve()
    local_rules: list[LocalRule] = []
    if args.local or args.blocklist_file:
        blocklist = (
            Path(args.blocklist_file).expanduser()
            if args.blocklist_file
            else default_blocklist_path()
        )
        try:
            local_rules = load_blocklist(blocklist, repo=repo)
        except (OSError, ValueError) as exc:
            print(f"pr-hygiene: ERROR: {exc}", file=sys.stderr)
            return 2

    findings: list[Finding] = []

    branch = args.branch
    if not branch and args.branch_env:
        branch = os.environ.get(args.branch_env, "")
    if branch:
        findings.extend(
            scan_text(
                branch,
                "branch name",
                local_rules=local_rules,
                split_tokens=True,
                check_tracker_slug=True,
            )
        )

    if args.pr_title_env:
        pr_title = os.environ.get(args.pr_title_env, "")
        findings.extend(
            scan_text(
                pr_title,
                "PR title",
                local_rules=local_rules,
                check_co_authored=True,
            )
        )

    if args.pr_body_env:
        pr_body = os.environ.get(args.pr_body_env, "")
        findings.extend(
            scan_text(
                pr_body,
                "PR body",
                local_rules=local_rules,
                check_co_authored=True,
            )
        )

    commits: list[str] = []
    if args.commits_file:
        if args.commits_file == "-":
            raw_commits = sys.stdin.read()
        else:
            raw_commits = Path(args.commits_file).read_text(encoding="utf-8")
        commits.extend(line.strip() for line in raw_commits.splitlines() if line.strip())
    elif args.base and args.head:
        try:
            commits = resolve_commits_from_range(repo, args.base, args.head)
        except (RuntimeError, ValueError) as exc:
            print(f"pr-hygiene: ERROR: {exc}", file=sys.stderr)
            return 2
    elif args.base or args.head:
        print("pr-hygiene: ERROR: --base and --head must be passed together", file=sys.stderr)
        return 2

    for sha in commits:
        try:
            findings.extend(scan_commit(repo, sha, local_rules=local_rules))
        except (RuntimeError, ValueError) as exc:
            print(f"pr-hygiene: ERROR: {exc}", file=sys.stderr)
            return 2

    if findings:
        print(
            f"pr-hygiene: FAIL ({len(findings)} finding(s) across {len(commits)} commit(s)):",
            file=sys.stderr,
        )
        for item in findings[:60]:
            print(f"  [{item.category}] {item.location}: {item.detail}", file=sys.stderr)
        if len(findings) > 60:
            print(f"  ... and {len(findings) - 60} more finding(s)", file=sys.stderr)
        return 1

    mode = "local+general" if local_rules else "general"
    print(f"pr-hygiene: PASS ({mode}, {len(commits)} commit(s) checked)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
