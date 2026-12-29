#!/usr/bin/env python3
"""Unit and integration tests for scripts/check-pr-hygiene.py."""
from __future__ import annotations

import importlib.util
import io
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent / "check-pr-hygiene.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("check_pr_hygiene", SCRIPT_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


HYGIENE = _load_module()


def _git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Example Maintainer",
        "GIT_AUTHOR_EMAIL": "maintainer@example.com",
        "GIT_COMMITTER_NAME": "Example Maintainer",
        "GIT_COMMITTER_EMAIL": "maintainer@example.com",
    }
    proc = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _run_cli(argv: list[str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = HYGIENE.main(argv)
    return rc, out.getvalue(), err.getvalue()


class CheckPrHygieneTests(unittest.TestCase):
    def test_catches_and_redacts_secrets(self) -> None:
        fake_key = "AKIA" + "0123456789ABCDEF"
        findings = HYGIENE.scan_text(f"token = '{fake_key}'", "file.py:1")
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].category, "secret:aws-key")
        self.assertNotIn(fake_key, findings[0].detail)

    def test_catches_private_paths_but_allows_placeholders(self) -> None:
        ok = HYGIENE.scan_text(
            "Example paths: /home/user/project /Users/alice/app C:\\Users\\runner\\work",
            "docs.md:1",
        )
        self.assertEqual(ok, [])

        bad_posix_path = "/" + "home" + "/jdoe/private"
        bad_posix = HYGIENE.scan_text(f"path = {bad_posix_path}", "cfg.py:2")
        self.assertEqual([f.category for f in bad_posix], ["private-path"])
        self.assertNotIn("jdoe", bad_posix[0].detail)

        bad_win_path = "C:\\" + "Users\\jdoe\\AppData"
        bad_win = HYGIENE.scan_text(bad_win_path, "cfg.py:3")
        self.assertEqual([f.category for f in bad_win], ["private-path"])

        bad_win_fwd = "C:/" + "Users/jdoe/AppData"
        bad_win2 = HYGIENE.scan_text(bad_win_fwd, "cfg.py:4")
        self.assertEqual([f.category for f in bad_win2], ["private-path"])

    def test_catches_co_authored_by_and_private_addresses(self) -> None:
        trailer = "Co-" + "Authored-By: Bot <bot@example.com>"
        msg = f"feat: add helper\n\n{trailer}\n"
        findings = HYGIENE.scan_text(msg, "commit message", check_co_authored=True)
        self.assertEqual([f.category for f in findings], ["trailer:co-authored-by"])

        ts_ip = "100." + "101.102.103"
        gmail = "foo@" + "gmail.com"
        net = HYGIENE.scan_text(f"ssh {ts_ip} and {gmail}", "notes.md:1")
        self.assertEqual(
            sorted(f.category for f in net),
            ["private:personal-email", "private:tailscale-ip"],
        )

    def test_local_blocklist_catches_branch_suffix_and_diff_without_echoing_word(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            bl = Path(td) / "blocklist.txt"
            bl.write_text("# local only\nword:agentalpha\nsubstr:internal-codename\n", encoding="utf-8")
            rules = HYGIENE.load_blocklist(bl)

            br = HYGIENE.scan_text(
                "fix/clean-slug-agentalpha",
                "branch name",
                local_rules=rules,
                split_tokens=True,
            )
            self.assertEqual(len(br), 1)
            self.assertEqual(br[0].category, "local-blocklist")
            self.assertNotIn("agentalpha", br[0].detail)

            diff_hit = HYGIENE.scan_text(
                "url = https://internal-codename.local", "a.ts:9", local_rules=rules
            )
            self.assertEqual(len(diff_hit), 1)
            self.assertNotIn("internal-codename", diff_hit[0].detail)

    def test_scans_each_individual_commit_even_if_later_commit_deletes_leak(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            _git(repo, "init", "-b", "main")
            (repo / "app.txt").write_text("clean\n", encoding="utf-8")
            _git(repo, "add", "app.txt")
            _git(repo, "commit", "-m", "initial commit")
            base = _git(repo, "rev-parse", "HEAD")

            # Commit 1 introduces a secret; commit 2 removes it so the squashed diff is clean.
            fake_pat = "ghp_" + "A" * 36
            (repo / "app.txt").write_text(f"clean\nsecret={fake_pat}\n", encoding="utf-8")
            _git(repo, "add", "app.txt")
            _git(repo, "commit", "-m", "add temp value")

            (repo / "app.txt").write_text("clean\n", encoding="utf-8")
            _git(repo, "add", "app.txt")
            _git(repo, "commit", "-m", "remove temp value")
            head = _git(repo, "rev-parse", "HEAD")

            rc, _out, err = _run_cli(
                ["--repo", str(repo), "--base", base, "--head", head, "--branch", "fix/clean-branch"]
            )
            self.assertEqual(rc, 1)
            self.assertNotIn(fake_pat, err)

    def test_catches_empty_and_binary_file_additions_with_blocked_paths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "repo"
            repo.mkdir()
            bl = root / "blocklist.txt"
            bl.write_text("word:agentalpha\nsubstr:secretproj\n", encoding="utf-8")

            _git(repo, "init", "-b", "main")
            (repo / "readme.txt").write_text("init\n", encoding="utf-8")
            _git(repo, "add", "readme.txt")
            _git(repo, "commit", "-m", "initial")
            base = _git(repo, "rev-parse", "HEAD")

            # Empty file with blocked token in filename (emits no +++ hunk header).
            (repo / "notes-agentalpha.txt").write_bytes(b"")
            # Binary file with blocked substring in filename (emits Binary files differ, no +++ header).
            (repo / "secretproj-blob.bin").write_bytes(b"\x00\x01\x02\x03\xff\xfe\x00binary")
            _git(repo, "add", "notes-agentalpha.txt", "secretproj-blob.bin")
            _git(repo, "commit", "-m", "add empty and binary files")
            head = _git(repo, "rev-parse", "HEAD")

            rc, out, err = _run_cli(
                [
                    "--repo",
                    str(repo),
                    "--base",
                    base,
                    "--head",
                    head,
                    "--branch",
                    "fix/clean-branch",
                    "--blocklist-file",
                    str(bl),
                ]
            )
            self.assertEqual(rc, 1)
            self.assertIn("2 finding(s)", err)
            self.assertNotIn("agentalpha", out + err)
            self.assertNotIn("secretproj", out + err)

    def test_cli_stderr_redacts_blocked_branch_and_path_including_content_finding(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "repo"
            repo.mkdir()
            bl = root / "blocklist.txt"
            bl.write_text("word:agentalpha\nsubstr:secretproj\n", encoding="utf-8")

            _git(repo, "init", "-b", "main")
            (repo / "readme.txt").write_text("init\n", encoding="utf-8")
            _git(repo, "add", "readme.txt")
            _git(repo, "commit", "-m", "initial")
            base = _git(repo, "rev-parse", "HEAD")

            # File whose own path is blocked AND whose content triggers a general secret finding.
            fake_key = "AKIA" + "0123456789ABCDEF"
            blocked_file = repo / "secretproj-config.txt"
            blocked_file.write_text(f"key={fake_key}\n", encoding="utf-8")
            _git(repo, "add", "secretproj-config.txt")
            _git(repo, "commit", "-m", "add config")
            head = _git(repo, "rev-parse", "HEAD")

            rc, out, err = _run_cli(
                [
                    "--repo",
                    str(repo),
                    "--base",
                    base,
                    "--head",
                    head,
                    "--branch",
                    "fix/something-agentalpha",
                    "--blocklist-file",
                    str(bl),
                ]
            )
            self.assertEqual(rc, 1)
            combined = out + err
            self.assertIn("[local-blocklist] branch name:", combined)
            self.assertIn("[secret:aws-key]", combined)
            self.assertIn("<REDACTED path>:1", combined)
            self.assertNotIn("agentalpha", combined)
            self.assertNotIn("secretproj", combined)
            self.assertNotIn(fake_key, combined)

    def test_rejects_in_repo_blocklist_and_symlink_into_repo(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "repo"
            repo.mkdir()
            _git(repo, "init", "-b", "main")

            in_repo_bl = repo / "blocklist.txt"
            in_repo_bl.write_text("word:agentalpha\n", encoding="utf-8")

            # 1. Direct in-repo path rejected.
            rc1, _o1, err1 = _run_cli(
                ["--repo", str(repo), "--blocklist-file", str(in_repo_bl), "--branch", "fix/ok"]
            )
            self.assertEqual(rc1, 2)
            self.assertIn("outside the repository", err1)

            # 2. External symlink pointing to an in-repo file rejected.
            ext_link = root / "ext-link.txt"
            ext_link.symlink_to(in_repo_bl)
            rc2, _o2, err2 = _run_cli(
                ["--repo", str(repo), "--blocklist-file", str(ext_link), "--branch", "fix/ok"]
            )
            self.assertEqual(rc2, 2)
            self.assertIn("outside the repository", err2)

            # 3. In-repo symlink pointing to an external file rejected.
            ext_bl = root / "external.txt"
            ext_bl.write_text("word:agentalpha\n", encoding="utf-8")
            in_repo_link = repo / "link.txt"
            in_repo_link.symlink_to(ext_bl)
            rc3, _o3, err3 = _run_cli(
                ["--repo", str(repo), "--blocklist-file", str(in_repo_link), "--branch", "fix/ok"]
            )
            self.assertEqual(rc3, 2)
            self.assertIn("outside the repository", err3)

            # 4. File inside .git directory rejected.
            git_dir_bl = repo / ".git" / "blocklist.txt"
            git_dir_bl.write_text("word:agentalpha\n", encoding="utf-8")
            rc4, _o4, err4 = _run_cli(
                ["--repo", str(repo), "--blocklist-file", str(git_dir_bl), "--branch", "fix/ok"]
            )
            self.assertEqual(rc4, 2)
            self.assertIn("outside the repository", err4)

    def test_plus_plus_content_line_inside_hunk_is_scanned_and_preserves_location(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            _git(repo, "init", "-b", "main")
            (repo / "notes.txt").write_text("header\n", encoding="utf-8")
            _git(repo, "add", "notes.txt")
            _git(repo, "commit", "-m", "initial")
            base = _git(repo, "rev-parse", "HEAD")

            fake_key = "AKIA" + "0123456789ABCDEF"
            gmail = "person@" + "gmail.com"
            # Line 2 begins with "++ ", which renders as "+++ " in unified diff output.
            (repo / "notes.txt").write_text(
                f"header\n++ {fake_key}\n++ harmless\ncontact={gmail}\n",
                encoding="utf-8",
            )
            _git(repo, "add", "notes.txt")
            _git(repo, "commit", "-m", "add notes")
            head = _git(repo, "rev-parse", "HEAD")

            rc, _out, err = _run_cli(
                ["--repo", str(repo), "--base", base, "--head", head, "--branch", "fix/clean"]
            )
            self.assertEqual(rc, 1)
            self.assertIn("2 finding(s)", err)
            self.assertIn("notes.txt:2:", err)
            self.assertIn("notes.txt:4:", err)
            self.assertNotIn(fake_key, err)

    def test_cli_fails_closed_when_local_blocklist_missing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            missing = Path(td) / "does-not-exist.txt"
            rc, _out, _err = _run_cli(["--local", "--blocklist-file", str(missing), "--branch", "fix/ok"])
            self.assertEqual(rc, 2)

    def test_cli_passes_clean_commit_and_pr_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            _git(repo, "init", "-b", "main")
            (repo / "a.txt").write_text("hello\n", encoding="utf-8")
            _git(repo, "add", "a.txt")
            _git(repo, "commit", "-m", "initial")
            base = _git(repo, "rev-parse", "HEAD")

            (repo / "a.txt").write_text("hello\nworld\n", encoding="utf-8")
            _git(repo, "add", "a.txt")
            _git(repo, "commit", "-m", "feat: greet world")
            head = _git(repo, "rev-parse", "HEAD")

            prev_title = os.environ.get("TEST_PR_TITLE")
            prev_body = os.environ.get("TEST_PR_BODY")
            os.environ["TEST_PR_TITLE"] = "feat: greet world"
            os.environ["TEST_PR_BODY"] = "Adds a clean greeting line."
            try:
                rc, _out, _err = _run_cli(
                    [
                        "--repo",
                        str(repo),
                        "--base",
                        base,
                        "--head",
                        head,
                        "--branch",
                        "feat/greet-world",
                        "--pr-title-env",
                        "TEST_PR_TITLE",
                        "--pr-body-env",
                        "TEST_PR_BODY",
                    ]
                )
            finally:
                if prev_title is None:
                    os.environ.pop("TEST_PR_TITLE", None)
                else:
                    os.environ["TEST_PR_TITLE"] = prev_title
                if prev_body is None:
                    os.environ.pop("TEST_PR_BODY", None)
                else:
                    os.environ["TEST_PR_BODY"] = prev_body
            self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
