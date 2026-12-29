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

    def test_catches_tracker_refs_in_code_commits_and_pr_metadata(self) -> None:
        ref_small = "T" + "-42"
        ref_large = "T" + "-2345"

        # Non-test source, commit message, PR title, and PR body all reject both 2-digit and 4-digit IDs.
        for sample in (ref_small, ref_large):
            hits = HYGIENE.scan_text(f"// see {sample} for context", "src/app.ts:10")
            self.assertEqual([h.category for h in hits], ["tracker-ref"])
            self.assertNotIn(sample, hits[0].detail)

        # In test files, synthetic 1..99 IDs are permitted, while >=100 and leading-zero IDs are rejected.
        self.assertEqual(
            HYGIENE.scan_text(f"const chip = '{ref_small}';", "src/chips.test.ts:5", allow_small_test_refs=True),
            [],
        )
        zero_padded = "T" + "-04"
        for bad in (ref_large, zero_padded, "T" + "-100", f"{ref_small} and {ref_large}"):
            hits = HYGIENE.scan_text(f"const x = '{bad}';", "src/chips.test.ts:6", allow_small_test_refs=True)
            self.assertEqual([h.category for h in hits], ["tracker-ref"], msg=f"expected fail for {bad}")

    def test_catches_tracker_slugs_in_branch_and_file_names_and_redacts_stderr(self) -> None:
        slug_lower = "t" + "1940"
        slug_dash = "t-" + "2345"
        ref_small = "T" + "-42"
        ref_large = "T" + "-1940"

        # Benign names pass.
        for ok_name in ("feat/composer-typing", "src/utf8.ts", "src/port8080.ts", "tests/test1234.ts"):
            self.assertEqual(
                HYGIENE.scan_text(ok_name, "branch name", split_tokens=True, check_tracker_slug=True),
                [],
                msg=f"unexpected failure for {ok_name}",
            )

        # Tracker slugs and refs in branch/file names are caught.
        for bad_name in (f"fix/{slug_lower}-typing", f"feat/{slug_dash}-flow", f"fix/{ref_small}-old"):
            hits = HYGIENE.scan_text(bad_name, "branch name", split_tokens=True, check_tracker_slug=True)
            self.assertEqual(len(hits), 1, msg=f"expected 1 hit for {bad_name}")

        # End-to-end CLI check: test file allows small synthetic ref, rejects >=100, and rejects slug in filename/branch.
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            _git(repo, "init", "-b", "main")
            (repo / "readme.txt").write_text("init\n", encoding="utf-8")
            _git(repo, "add", "readme.txt")
            _git(repo, "commit", "-m", "initial")
            base = _git(repo, "rev-parse", "HEAD")

            # Clean test file using synthetic 2-digit chip ref passes.
            (repo / "chips.test.ts").write_text(f"export const sample = '{ref_small}';\n", encoding="utf-8")
            _git(repo, "add", "chips.test.ts")
            _git(repo, "commit", "-m", "test: cover chip rendering")
            good_head = _git(repo, "rev-parse", "HEAD")

            rc_ok, _o, err_ok = _run_cli(
                ["--repo", str(repo), "--base", base, "--head", good_head, "--branch", "test/chip-rendering"]
            )
            self.assertEqual(rc_ok, 0, msg=err_ok)

            # Commit with forbidden filename slug, forbidden PR title/body ref, and forbidden >=100 ref in test.
            bad_fname = f"{slug_lower}_repro.test.ts"
            (repo / bad_fname).write_text(f"const x = '{ref_small} {ref_large}';\n", encoding="utf-8")
            _git(repo, "add", bad_fname)
            _git(repo, "commit", "-m", f"fix: handle {ref_large} edge case")
            bad_head = _git(repo, "rev-parse", "HEAD")

            prev_title = os.environ.get("TEST_PR_TITLE")
            prev_body = os.environ.get("TEST_PR_BODY")
            os.environ["TEST_PR_TITLE"] = f"fix: resolve {ref_small}"
            os.environ["TEST_PR_BODY"] = f"Follow-up for {ref_large}"
            try:
                rc_bad, out_bad, err_bad = _run_cli(
                    [
                        "--repo",
                        str(repo),
                        "--base",
                        good_head,
                        "--head",
                        bad_head,
                        "--branch",
                        f"fix/{slug_lower}-repro",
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

            self.assertEqual(rc_bad, 1)
            combined = out_bad + err_bad
            self.assertIn("[tracker-slug] branch name:", combined)
            self.assertIn("[tracker-ref] PR title:", combined)
            self.assertIn("[tracker-ref] PR body:", combined)
            self.assertIn("<REDACTED path>", combined)
            self.assertNotIn(slug_lower, combined)
            self.assertNotIn(ref_large, combined)

    def test_pre_push_hook_excludes_existing_remote_commits_on_rebased_force_push(self) -> None:
        hook_src = SCRIPT_PATH.parent.parent / ".githooks" / "pre-push"
        if not hook_src.is_file():
            self.skipTest("pre-push hook not present")

        legacy_ref = "T" + "-2277"
        new_bad_ref = "T" + "-9876"
        bad_slug = "t" + "1940"

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bare = root / "remote.git"
            local = root / "local"
            fake_home = root / "home"
            bl_dir = fake_home / ".config" / "egregore"
            bl_dir.mkdir(parents=True)
            bl_file = bl_dir / "hygiene-blocklist.txt"
            bl_file.write_text("# test blocklist\nword:forbiddenword\n", encoding="utf-8")
            os.chmod(bl_file, 0o600)

            subprocess.run(["git", "init", "--bare", "-b", "main", str(bare)], check=True, capture_output=True)
            _git(root, "clone", str(bare), str(local))
            _git(local, "checkout", "-B", "main")

            # Install checker + pre-push hook inside the temp repo.
            (local / "scripts").mkdir(parents=True, exist_ok=True)
            (local / "scripts" / "check-pr-hygiene.py").write_text(
                SCRIPT_PATH.read_text(encoding="utf-8"), encoding="utf-8"
            )
            (local / ".githooks").mkdir(parents=True, exist_ok=True)
            hook_dst = local / ".githooks" / "pre-push"
            hook_dst.write_text(hook_src.read_text(encoding="utf-8"), encoding="utf-8")
            os.chmod(hook_dst, 0o755)
            _git(local, "add", "scripts/check-pr-hygiene.py", ".githooks/pre-push")
            _git(local, "commit", "-m", "chore: initial hygiene setup")
            _git(local, "push", "-u", "origin", "main")

            # Create and push feature branch from initial main.
            _git(local, "checkout", "-b", "feat/rebased-demo")
            (local / "feature.txt").write_text("clean v1\n", encoding="utf-8")
            _git(local, "add", "feature.txt")
            _git(local, "commit", "-m", "feat: add clean feature")
            old_remote_sha = _git(local, "rev-parse", "HEAD")
            _git(local, "push", "-u", "origin", "feat/rebased-demo")

            # Advance origin/main with a pre-existing legacy commit containing a tracker ref.
            _git(local, "checkout", "main")
            (local / "legacy.txt").write_text("legacy\n", encoding="utf-8")
            _git(local, "add", "legacy.txt")
            _git(local, "commit", "-m", f"feat: legacy merge ({legacy_ref})")
            _git(local, "push", "origin", "main")
            _git(local, "fetch", "origin")

            # Rebase feature branch onto updated origin/main (crossing the legacy main commit).
            _git(local, "checkout", "feat/rebased-demo")
            _git(local, "rebase", "origin/main")
            rebased_sha = _git(local, "rev-parse", "HEAD")

            hook_env = {
                **os.environ,
                "HOME": str(fake_home),
                "XDG_CONFIG_HOME": str(fake_home / ".config"),
            }

            # 1) Force-pushing the clean rebased branch must PASS (legacy origin/main commit excluded).
            res_ok = subprocess.run(
                [str(hook_dst), "origin", str(bare)],
                cwd=str(local),
                env=hook_env,
                input=f"refs/heads/feat/rebased-demo {rebased_sha} refs/heads/feat/rebased-demo {old_remote_sha}\n",
                capture_output=True,
                text=True,
            )
            self.assertEqual(res_ok.returncode, 0, msg=res_ok.stdout + res_ok.stderr)

            # 2) Pushing the clean rebased commit under a forbidden branch name must FAIL.
            res_bad_branch = subprocess.run(
                [str(hook_dst), "origin", str(bare)],
                cwd=str(local),
                env=hook_env,
                input=f"refs/heads/feat/rebased-demo {rebased_sha} refs/heads/fix/{bad_slug}-bad {old_remote_sha}\n",
                capture_output=True,
                text=True,
            )
            self.assertEqual(res_bad_branch.returncode, 1, msg=res_bad_branch.stdout + res_bad_branch.stderr)

            # 3) Adding a new commit with a forbidden tracker ref on top of the rebased branch must FAIL.
            (local / "feature.txt").write_text(f"clean v2 {new_bad_ref}\n", encoding="utf-8")
            _git(local, "add", "feature.txt")
            _git(local, "commit", "-m", "feat: add second commit")
            bad_sha = _git(local, "rev-parse", "HEAD")
            res_bad_commit = subprocess.run(
                [str(hook_dst), "origin", str(bare)],
                cwd=str(local),
                env=hook_env,
                input=f"refs/heads/feat/rebased-demo {bad_sha} refs/heads/feat/rebased-demo {old_remote_sha}\n",
                capture_output=True,
                text=True,
            )
            self.assertEqual(res_bad_commit.returncode, 1, msg=res_bad_commit.stdout + res_bad_commit.stderr)
            self.assertNotIn(new_bad_ref, res_bad_commit.stdout + res_bad_commit.stderr)


if __name__ == "__main__":
    unittest.main()
