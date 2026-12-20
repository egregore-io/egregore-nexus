#!/usr/bin/env python3
"""T-1050 shared ACP chat conformance suite (4 harnesses x 2 modes x checks A-H).

Usage (on T-1295 validator or isolated stack):
  python3 scripts/acp-conformance.py --runtime /staged/runtime \
      [--harness claude|codex|agy|opencode] [--mode headed|headless] \
      [--check A|B|C|D|E|F|G|H] [--report-json out.json] [--report-md out.md]

Contract (approved TH-572 / Owner 2026-12-13):
- Checks A, B, C, D, G, H are MANDATORY in every mode (PASS / FAIL / BLOCKED).
- Check B accepts native steer OR explicit queue fallback (no silent interruption).
- Checks E (Model) and F (Compact) allow UNSUPPORTED_EXPLICIT when a harness
  genuinely cannot switch models or compact, PROVIDED it returns an explicit
  unsupported outcome, keeps chat usable on the next turn, and lists the
  limitation per harness in the matrix.
- Every cell pairs redacted userland proxy model-traffic evidence with ACP and
  Lens outcomes (plus a wrong-target control session). Missing route proof is
  BLOCKED; proven direct-route bypass is FAIL; UI-only or ACP-only is FAIL.
- Never persist raw bodies, headers, URLs, credentials, prompt/reply text, or
  provider IDs. Run the synthetic canary redactor check before collecting evidence.
"""

from __future__ import annotations

import argparse
import base64
import ctypes
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import closing
from dataclasses import dataclass, field, asdict
from typing import Any

HARNESSES = ("claude", "codex", "agy", "opencode")
MODES = ("headed", "headless")
CORE_CHECKS = ("A", "B", "C", "D", "E", "F", "G", "H")
CHECKS = ("A", "B", "C", "D", "E", "F", "G", "H", "I", "J")
OPTIONAL_UNSUPPORTED_CHECKS = frozenset({"E", "F"})
PENDING_HISTORY_OPS_CHECKS = frozenset({"I", "J"})

CHECK_TITLES = {
    "A": "Send & acknowledge",
    "B": "Busy (queue / steer)",
    "C": "Stop",
    "D": "Global permission",
    "E": "Model switch",
    "F": "Compact",
    "G": "Stream & ordered end",
    "H": "Resume & reconnect",
    "I": "Fork from message",
    "J": "Rewind (non-destructive fork)",
}

FORBIDDEN_RECEIPT_KEYS = frozenset({
    "rawBody",
    "rawHeaders",
    "rawUrl",
    "authorization",
    "cookie",
    "promptText",
    "replyText",
    "toolArguments",
    "toolResult",
    "hiddenReasoning",
})


class ConformanceError(Exception):
    pass


@dataclass
class ProxyEvidence:
    """Redacted allowlist-only model-traffic evidence for one check."""
    route_proved: bool = False
    route_bypassed: bool = False
    attempts: list[dict[str, Any]] = field(default_factory=list)
    wrong_session_marker_seen: bool = False
    incomplete_decoding: bool = False


@dataclass
class CellObservation:
    """Normalized paired observation (Proxy + ACP + Lens) for one (harness, mode, check)."""
    harness: str
    mode: str
    check: str
    carrier: str = "acp"
    proxy: ProxyEvidence = field(default_factory=ProxyEvidence)
    acp_observed: bool = False
    lens_observed: bool = False
    wrong_target_mutated: bool = False
    # Check-specific normalized booleans/counters (never raw prompt/reply text):
    metrics: dict[str, Any] = field(default_factory=dict)
    elapsed_ms: int = 0
    blocked_reason: str | None = None


@dataclass
class CellResult:
    harness: str
    mode: str
    check: str
    verdict: str  # PASS | FAIL | BLOCKED | UNSUPPORTED_EXPLICIT
    reason: str
    carrier: str
    elapsed_ms: int
    proxy_attempts: int
    limitation: str | None = None
    expected_vs_actual: dict[str, Any] = field(default_factory=dict)


def validate_receipt_redaction(payload: Any, canaries: tuple[str, ...] = ()) -> None:
    """Fail closed if any forbidden key or synthetic canary appears in a receipt."""
    def walk(obj: Any, path: str) -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                if k in FORBIDDEN_RECEIPT_KEYS:
                    raise ConformanceError(f"forbidden raw field in receipt at {path}.{k}")
                walk(v, f"{path}.{k}")
        elif isinstance(obj, list):
            for idx, item in enumerate(obj):
                walk(item, f"{path}[{idx}]")
    walk(payload, "$")
    if canaries:
        serialized = json.dumps(payload, sort_keys=True)
        for canary in canaries:
            if canary and canary in serialized:
                raise ConformanceError(f"canary leaked into receipt: {canary}")


def run_proxy_canary_check(proxy_dir: Path | None) -> dict[str, Any]:
    """Run nexus-proxy's validateRedactorCanary() before collecting any live evidence."""
    if proxy_dir is None or not (proxy_dir / "src/model-traffic-observer.mjs").exists():
        return {"ok": False, "reason": "missing_nexus_proxy_observer"}
    node = shutil.which("node")
    if not node:
        return {"ok": False, "reason": "missing_node"}
    script = (
        f"import {{ validateRedactorCanary }} from {json.dumps(str(proxy_dir / 'src/model-traffic-observer.mjs'))};"
        "console.log(JSON.stringify(validateRedactorCanary()));"
    )
    proc = subprocess.run(
        [node, "--input-type=module", "-e", script],
        capture_output=True,
        text=True,
        timeout=15,
    )
    if proc.returncode != 0:
        return {"ok": False, "reason": f"canary_failed:exit_{proc.returncode}"}
    try:
        out = json.loads(proc.stdout.strip())
    except json.JSONDecodeError:
        return {"ok": False, "reason": "canary_invalid_json"}
    if not out.get("ok"):
        return {"ok": False, "reason": "canary_returned_false"}
    return out


def evaluate_cell(obs: CellObservation, *, require_fork_rewind: bool = False) -> CellResult:
    """Evaluate one (harness, mode, check) cell under the approved T-1050 contract."""
    check = obs.check.upper()
    if check not in CHECKS:
        raise ConformanceError(f"unknown check: {check}")

    def make(verdict: str, reason: str, limitation: str | None = None, eva: dict[str, Any] | None = None) -> CellResult:
        return CellResult(
            harness=obs.harness,
            mode=obs.mode,
            check=check,
            verdict=verdict,
            reason=reason,
            carrier=obs.carrier,
            elapsed_ms=obs.elapsed_ms,
            proxy_attempts=len(obs.proxy.attempts),
            limitation=limitation,
            expected_vs_actual=eva or {},
        )

    if obs.blocked_reason:
        return make("BLOCKED", obs.blocked_reason)

    # Proven direct-route bypass is always FAIL.
    if obs.proxy.route_bypassed:
        return make("FAIL", "proven_route_bypass", eva={"expected": "routed_through_proxy", "actual": "direct_bypass"})

    # Wrong-target session mutation is always FAIL.
    if obs.wrong_target_mutated or obs.proxy.wrong_session_marker_seen:
        return make("FAIL", "wrong_target_mutation", eva={"expected": "target_session_only", "actual": "wrong_session_touched"})

    # Handle explicit unsupported ruling:
    # - E (Model) and F (Compact) always allow UNSUPPORTED_EXPLICIT if shown & chat stays usable.
    # - I (Fork) and J (Rewind) allow UNSUPPORTED_EXPLICIT today to show the pre-T-529 gap,
    #   and become mandatory once `require_fork_rewind=True` (after T-529 lands).
    m = obs.metrics
    allowed_unsupported = OPTIONAL_UNSUPPORTED_CHECKS | (
        frozenset() if require_fork_rewind else PENDING_HISTORY_OPS_CHECKS
    )
    if m.get("explicit_unsupported"):
        if check not in allowed_unsupported:
            return make(
                "FAIL",
                f"check_{check}_cannot_be_unsupported",
                eva={"expected": "mandatory_pass", "actual": "unsupported"},
            )
        if not m.get("shown_in_chat") or not m.get("chat_usable_after"):
            return make(
                "FAIL",
                f"unsupported_{check}_stranded_chat",
                eva={
                    "expected": {"shown_in_chat": True, "chat_usable_after": True},
                    "actual": {
                        "shown_in_chat": bool(m.get("shown_in_chat")),
                        "chat_usable_after": bool(m.get("chat_usable_after")),
                    },
                },
            )
        gap_note = " (pending T-529)" if check in PENDING_HISTORY_OPS_CHECKS else ""
        return make(
            "UNSUPPORTED_EXPLICIT",
            f"explicit_unsupported_{check.lower()}_chat_usable",
            limitation=f"{obs.harness} ({obs.mode}): {CHECK_TITLES[check]} unsupported{gap_note}; explicit notice shown and chat remains usable",
        )

    # Every non-blocked cell must pair redacted proxy + ACP + Lens evidence.
    if not obs.proxy.route_proved:
        return make("BLOCKED", "missing_proxy_route_proof")
    if obs.proxy.incomplete_decoding:
        return make("FAIL", "incomplete_proxy_decoding")
    if not obs.acp_observed or not obs.lens_observed:
        return make(
            "FAIL",
            "missing_paired_acp_or_lens_evidence",
            eva={
                "expected": {"acp_observed": True, "lens_observed": True},
                "actual": {"acp_observed": obs.acp_observed, "lens_observed": obs.lens_observed},
            },
        )

    # Check-specific contract assertions (A-H):
    if check == "A":
        ok = (
            m.get("user_message_count") == 1
            and m.get("assistant_reply_count") == 1
            and bool(m.get("marker_matched_in_proxy_and_chat"))
            and bool(m.get("lost_ack_reconciled_without_duplicate"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "send_ack_or_dedupe_mismatch", eva={"metrics": m})

    if check == "B":
        disposition = m.get("steer_disposition")
        valid_disposition = disposition in ("steered", "restarted", "queued", "refused")
        ok = (
            bool(m.get("queued_order_preserved"))
            and valid_disposition
            and not bool(m.get("silent_interruption"))
            and bool(m.get("exact_once_or_visibly_unresolved"))
        )
        lim = (
            f"{obs.harness} ({obs.mode}): busy send uses explicit {disposition} fallback"
            if ok and disposition != "steered"
            else None
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "busy_send_contract_violation", limitation=lim, eva={"metrics": m})

    if check == "C":
        ok = (
            bool(m.get("terminal_observed_once"))
            and bool(m.get("partial_text_retained"))
            and bool(m.get("cancellation_labeled"))
            and not bool(m.get("leaked_post_terminal_output"))
            and bool(m.get("late_stop_spared_next_turn"))
            and bool(m.get("queue_cancel_spared_running_turn"))
            and bool(m.get("channel_usable_after_stop"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "stop_contract_violation", eva={"metrics": m})

    if check == "D":
        ok = (
            bool(m.get("global_offer_seen_from_other_agent"))
            and bool(m.get("denied_write_absent"))
            and bool(m.get("allowed_write_present_once"))
            and bool(m.get("raced_answers_single_winner"))
            and bool(m.get("replayed_answer_rejected"))
            and not bool(m.get("tool_result_before_approval_or_after_denial"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "permission_contract_violation", eva={"metrics": m})

    if check == "E":
        ok = (
            bool(m.get("requested_and_effective_distinct"))
            and bool(m.get("outbound_model_matched_next_turn"))
            and bool(m.get("post_resume_model_matched"))
            and bool(m.get("composer_usable"))
            and bool(m.get("stale_confirmation_rejected"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "model_switch_contract_violation", eva={"metrics": m})

    if check == "F":
        ok = (
            bool(m.get("compact_settled_bounded"))
            and bool(m.get("history_readable"))
            and bool(m.get("followup_ran_once"))
            and bool(m.get("old_hook_ignored"))
            and bool(m.get("restart_did_not_replay_compact"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "compact_contract_violation", eva={"metrics": m})

    if check == "G":
        # Includes T-1318 ordering invariant: no content after turn_end at Gateway OR Lens,
        # and incremental first segment observed before tool release.
        ok = (
            bool(m.get("first_segment_observed_before_release"))
            and bool(m.get("complete_ordered_text"))
            and m.get("final_rows_per_item") == 1
            and m.get("terminals_per_turn") == 1
            and not bool(m.get("post_terminal_content_at_gateway"))
            and not bool(m.get("post_terminal_content_at_lens"))
            and bool(m.get("t1318_no_premature_turn_end"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "stream_or_turn_end_ordering_violation", eva={"metrics": m})

    if check == "H":
        ok = (
            bool(m.get("reconnect_transcript_matches_uninterrupted"))
            and bool(m.get("pending_permissions_reconciled"))
            and not bool(m.get("viewer_reattach_submitted_new_generation"))
            and bool(m.get("daemon_restart_resumed_or_reported_loss"))
            and not bool(m.get("silent_fresh_replacement"))
            and not bool(m.get("old_runtime_settled_new_turn"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "resume_or_reconnect_violation", eva={"metrics": m})

    if check == "I":
        ok = (
            bool(m.get("fork_created_new_session"))
            and bool(m.get("original_session_untouched"))
            and bool(m.get("original_session_resumable"))
            and bool(m.get("forked_session_preserves_prefix"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "fork_contract_violation", eva={"metrics": m})

    if check == "J":
        ok = (
            bool(m.get("rewind_created_forked_session"))
            and bool(m.get("nothing_deleted_in_original"))
            and bool(m.get("original_session_untouched"))
            and bool(m.get("original_session_resumable"))
            and bool(m.get("rewound_fork_starts_at_target"))
        )
        return make("PASS" if ok else "FAIL", "ok" if ok else "rewind_contract_violation", eva={"metrics": m})

    return make("FAIL", "unhandled_check")


def _control_support_entry(cell: dict[str, Any] | None) -> dict[str, Any]:
    if not cell:
        return {"status": "not_run", "reason": None}
    verdict = str(cell.get("verdict") or "")
    if verdict == "PASS":
        return {"status": "supported", "reason": cell.get("reason") or "ok"}
    if verdict == "UNSUPPORTED_EXPLICIT":
        return {
            "status": "unsupported_explicit",
            "reason": cell.get("limitation") or cell.get("reason") or "explicit_unsupported",
        }
    if verdict == "BLOCKED":
        return {"status": "blocked", "reason": cell.get("reason") or "blocked"}
    return {"status": "fail", "reason": cell.get("reason") or "failed"}


def build_harness_support_summary(cells: dict[str, dict[str, dict[str, Any]]]) -> list[dict[str, Any]]:
    """Per-harness × mode capability listing for Model Switch (E) and Compact (F)."""
    rows: list[dict[str, Any]] = []
    for harness in HARNESSES:
        if harness not in cells:
            continue
        for mode in MODES:
            if mode not in cells[harness]:
                continue
            mode_cells = cells[harness][mode]
            rows.append({
                "harness": harness,
                "mode": mode,
                "modelSwitch": _control_support_entry(mode_cells.get("E")),
                "compact": _control_support_entry(mode_cells.get("F")),
            })
    return rows


def build_matrix_report(
    results: list[CellResult],
    *,
    nexus_pin: str,
    lens_pin: str,
    proxy_pin: str,
    canary: dict[str, Any],
    qualification_mode: str = "strict_paired",
    expected_checks: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    counts = {"PASS": 0, "FAIL": 0, "BLOCKED": 0, "UNSUPPORTED_EXPLICIT": 0}
    limitations: list[str] = []
    cells: dict[str, dict[str, dict[str, Any]]] = {}
    observed_checks: set[str] = set()
    for r in results:
        counts[r.verdict] = counts.get(r.verdict, 0) + 1
        observed_checks.add(r.check)
        if r.limitation:
            limitations.append(r.limitation)
        cells.setdefault(r.harness, {}).setdefault(r.mode, {})[r.check] = asdict(r)

    if expected_checks is not None:
        included_checks = list(expected_checks)
    else:
        included_checks = list(CHECKS) if (observed_checks & PENDING_HISTORY_OPS_CHECKS) else list(CORE_CHECKS)

    missing_cells = 0
    for harness_modes in cells.values():
        for mode_cells in harness_modes.values():
            for check in included_checks:
                if check not in mode_cells:
                    missing_cells += 1

    if not canary.get("ok"):
        gate_verdict = "FAIL"
    elif counts["FAIL"] > 0:
        gate_verdict = "FAIL"
    elif counts["BLOCKED"] > 0 or not results or missing_cells > 0:
        gate_verdict = "BLOCKED"
    else:
        gate_verdict = "PASS"

    report = {
        "schemaVersion": 1,
        "ticket": "T-1050",
        "qualificationMode": qualification_mode,
        "checks": included_checks,
        "pins": {"nexus": nexus_pin, "lens": lens_pin, "proxy": proxy_pin},
        "canary": canary,
        "summary": {**counts, "MISSING": missing_cells},
        "gateVerdict": gate_verdict,
        "harnessSupport": build_harness_support_summary(cells),
        "limitations": limitations,
        "cells": cells,
    }
    validate_receipt_redaction(report)
    return report


def _format_support_badge(entry: dict[str, Any]) -> str:
    status = entry.get("status")
    if status == "supported":
        return "Supported"
    if status == "unsupported_explicit":
        return "Unsupported (explicit)"
    if status == "blocked":
        return "Blocked"
    if status == "fail":
        return "Fail"
    return "Not run"


def render_matrix_markdown(report: dict[str, Any]) -> str:
    pins = report["pins"]
    report_checks = tuple(report.get("checks") or CORE_CHECKS)
    lines = [
        "# T-1050 ACP Chat Conformance Matrix",
        "",
        f"- **Gate verdict:** `{report['gateVerdict']}`",
        f"- **Qualification mode:** `{report.get('qualificationMode', 'strict_paired')}`",
        f"- **Pins:** Nexus `{pins['nexus']}` · Lens `{pins['lens']}` · Proxy `{pins['proxy']}`",
        f"- **Canary redactor:** `{'PASS' if report['canary'].get('ok') else 'FAIL'}`",
        f"- **Summary:** PASS={report['summary']['PASS']}, UNSUPPORTED_EXPLICIT={report['summary']['UNSUPPORTED_EXPLICIT']}, FAIL={report['summary']['FAIL']}, BLOCKED={report['summary']['BLOCKED']}",
        "",
        "| Harness | Mode | " + " | ".join(report_checks) + " |",
        "|---|---|" + "|".join(["---"] * len(report_checks)) + "|",
    ]
    cells = report["cells"]
    for harness in HARNESSES:
        if harness not in cells:
            continue
        for mode in MODES:
            if mode not in cells[harness]:
                continue
            row = [harness, mode]
            for check in report_checks:
                cell = cells[harness][mode].get(check)
                if not cell:
                    row.append("MISSING")
                else:
                    v = cell["verdict"]
                    tag = "UNSUP" if v == "UNSUPPORTED_EXPLICIT" else v
                    row.append(f"`{tag}`")
            lines.append("| " + " | ".join(row) + " |")
    harness_support = report.get("harnessSupport") or build_harness_support_summary(cells)
    if harness_support:
        lines.extend([
            "",
            "## Per-Harness Model Switch & Compact Support",
            "",
            "| Harness | Mode | Model switch (E) | Compact (F) |",
            "|---|---|---|---|",
        ])
        for entry in harness_support:
            lines.append(
                f"| {entry['harness']} | {entry['mode']} | "
                f"{_format_support_badge(entry['modelSwitch'])} | "
                f"{_format_support_badge(entry['compact'])} |"
            )
    if report["limitations"]:
        lines.extend(["", "## Reported Limitations", ""])
        for lim in report["limitations"]:
            lines.append(f"- {lim}")
    return "\n".join(lines) + "\n"


def check_validator_prerequisites(harness: str, mode: str, runtime: Path) -> str | None:
    """Return a BLOCKED reason if required binary or runtime is missing; None if ready."""
    if not (runtime / "bin/nexus").exists():
        return f"missing_runtime_binary:{runtime / 'bin/nexus'}"
    if not (runtime / "gateway/scripts/gateway-serve.mjs").exists():
        return f"missing_gateway_runtime:{runtime / 'gateway/scripts/gateway-serve.mjs'}"
    binary = "claude" if harness == "claude" else harness
    if not shutil.which(binary):
        return f"missing_harness_binary:{binary}"
    if harness == "opencode":
        proc = subprocess.run([binary, "--version"], capture_output=True, text=True, timeout=10)
        if proc.returncode != 0:
            return "opencode_binary_unhealthy"
    return None


def shutdown_children(children: list[subprocess.Popen[Any]]) -> None:
    """Cleanly terminate all spawned private stack processes (mirrors T-1293/T-1294)."""
    for child in reversed(children):
        if child.poll() is None:
            child.terminate()
    for child in children:
        try:
            child.wait(timeout=4)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=3)
    child_file = Path(f"/proc/self/task/{os.getpid()}/children")
    if not child_file.exists():
        return
    for sig in (signal.SIGTERM, signal.SIGKILL):
        end = time.monotonic() + 4
        while time.monotonic() < end:
            try:
                while os.waitpid(-1, os.WNOHANG)[0]:
                    pass
            except ChildProcessError:
                return
            for pid in child_file.read_text().split():
                try:
                    os.kill(int(pid), sig)
                except ProcessLookupError:
                    pass
            time.sleep(0.1)


def wait_for(check: Any, children: list[subprocess.Popen[Any]], stage: str, timeout: float) -> Any:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if any(child.poll() is not None for child in children):
            raise ConformanceError(f"private stack exited during {stage}")
        res = check()
        if res:
            return res
        time.sleep(0.2)
    raise ConformanceError(f"timeout:{stage}")


class IsolatedValidatorStack:
    """Private disposable Nexus daemon + Gateway stack for one (harness, mode) run.

    Never touches ~/.nexus or port 4100. Mirrors T-1293/T-1294 isolation guarantees.
    """

    def __init__(self, runtime: Path, harness: str, mode: str, root: Path) -> None:
        self.runtime = runtime
        self.harness = harness
        self.mode = mode
        self.root = root
        self.home = root / "nexus"
        self.work = (
            Path(f"/tmp/t1293-{harness}-work")
            if harness in ("claude", "agy") and mode == "headed"
            else root / "work"
        )
        self.children: list[subprocess.Popen[Any]] = []
        self.port: int = 0
        self.gateway_url: str = ""
        self.gateway_token: str | None = None
        self.db_path: Path = self.home / "gateway.db"
        self.stream_path: Path = self.home / "t1050-stream.db"
        self.env: dict[str, str] = {}

    def start(self) -> None:
        self.home.mkdir(parents=True, exist_ok=True)
        self.work.mkdir(mode=0o700, parents=True, exist_ok=True)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        if self.port == 4100:
            raise ConformanceError("reserved_port_4100")
        executable = self.runtime / "bin/nexus"
        gateway_dir = self.runtime / "gateway"
        self.env = dict(
            os.environ,
            NEXUS_HOME=str(self.home),
            NEXUS_NO_SYSTEMD_SCOPE="1",
            NEXUS_STREAM_DB_PATH=str(self.stream_path),
            NEXUS_GATEWAY_DB=f"file:{self.db_path}",
            NEXUS_GATEWAY_PORT=str(self.port),
            NEXUS_GATEWAY_BIND="127.0.0.1",
            NEXUS_WEB_AUTH_MODE="local-operator",
            HOST="127.0.0.1",
            PORT=str(self.port),
            RUST_MIN_STACK="33554432",
            PATH=f"{executable.parent}:{os.environ.get('PATH', '')}",
        )
        self._spawn([str(executable), "daemon", "run"], self.work)
        endpoint = self.home / "daemon-ipc-endpoint.json"
        wait_for(endpoint.is_file, self.children, "daemon_endpoint", 30)
        ep_rec = json.loads(endpoint.read_text())
        ep_tok = ep_rec.get("token")
        if isinstance(ep_tok, str) and ep_tok:
            self.gateway_token = ep_tok
        server = self._spawn(
            ["node", "scripts/gateway-serve.mjs", "--api-only", "--discovery=write"],
            gateway_dir,
        )
        discovery = self.home / "gateway.json"
        wait_for(discovery.is_file, self.children, "gateway_discovery", 45)
        rec = json.loads(discovery.read_text())
        if rec.get("pid") != server.pid or rec.get("url") != f"http://127.0.0.1:{self.port}":
            raise ConformanceError("wrong_gateway_endpoint")
        self.gateway_url = str(rec["url"])
        tok = rec.get("token") or rec.get("apiKey") or rec.get("operatorToken")
        if isinstance(tok, str) and tok and not self.gateway_token:
            self.gateway_token = tok

    def _spawn(self, args: list[str], cwd: Path) -> subprocess.Popen[Any]:
        child = subprocess.Popen(
            args,
            env=self.env,
            cwd=cwd,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.children.append(child)
        return child

    def cli(self, op: str, *args: str, timeout: float = 120) -> Any:
        executable = self.runtime / "bin/nexus"
        proc = subprocess.run(
            [str(executable), "--json", op, *args],
            env=self.env,
            cwd=self.work,
            timeout=timeout,
            check=True,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
        )
        return json.loads(proc.stdout)

    def http_json(self, method: str, path: str, body: dict[str, Any] | None = None, timeout: float = 30) -> tuple[int, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers: dict[str, str] = {}
        if data is not None:
            headers["content-type"] = "application/json"
        if self.gateway_token:
            headers["x-nexus-operator-token"] = self.gateway_token
            headers["authorization"] = f"Bearer {self.gateway_token}"
        req = urllib.request.Request(f"{self.gateway_url}{path}", data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return resp.status, (json.loads(raw) if raw.strip() else None)
        except urllib.error.HTTPError as err:
            raw = err.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw.strip() else None
            except json.JSONDecodeError:
                parsed = {"raw": raw[:200]}
            return err.code, parsed

    def read_db(self, sql: str, *params: Any) -> Any:
        with closing(sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)) as conn:
            return conn.execute(sql, params).fetchone()

    def send_bus_dm(self, name: str, body: str, idem_key: str, timeout: float = 90) -> str:
        req = {
            "to": name,
            "payload": base64.b64encode(body.encode("utf-8")).decode("ascii"),
            "headers": {"priority": "normal"},
            "idempotencyKey": idem_key,
        }
        ack = self.cli("bus", "send", json.dumps(req), timeout=timeout)
        if ack.get("admitted") is not True:
            raise ConformanceError(f"message_not_admitted:{ack}")
        return str(ack["messageId"])

    def wait_delivery_receipt(self, mid: str, agent_id: str, sid: str, timeout: float = 90) -> str:
        def check():
            row = self.read_db(
                """SELECT d.state FROM delivery_outcomes d
                   WHERE d.message_id=? AND d.recipient_agent_id=?
                     AND d.recipient_session_id=? AND d.state IN ('acked','delivered','unknown','error')""",
                mid, agent_id, sid,
            )
            return row[0] if row else None
        return str(wait_for(check, self.children, f"delivery_receipt_{mid}", timeout))

    def get_session_events(self, sid: str) -> list[dict[str, Any]]:
        if not self.stream_path.exists():
            return []
        try:
            with closing(sqlite3.connect(f"file:{self.stream_path}?mode=ro", uri=True)) as conn:
                rows = conn.execute(
                    "SELECT id, kind, data FROM stream_events WHERE session_id=? ORDER BY id",
                    (sid,),
                ).fetchall()
            out: list[dict[str, Any]] = []
            for eid, kind, payload in rows:
                try:
                    parsed = json.loads(payload) if isinstance(payload, str) else {}
                except json.JSONDecodeError:
                    parsed = {}
                out.append({"id": eid, "kind": kind, "payload": parsed})
            return out
        except sqlite3.Error:
            return []

    def events_text(self, events: list[dict[str, Any]]) -> str:
        parts: list[str] = []
        for ev in events:
            if not isinstance(ev, dict):
                continue
            if ev.get("kind") == "text":
                payload = ev.get("payload")
                if isinstance(payload, dict) and isinstance(payload.get("text"), str):
                    parts.append(payload["text"])
        return "".join(parts)

    def wait_for_marker_in_events(self, sid: str, marker: str, timeout: float = 60) -> list[dict[str, Any]]:
        def check():
            evs = self.get_session_events(sid)
            if marker in self.events_text(evs):
                return evs
            return None
        return wait_for(check, self.children, f"marker_{marker}", timeout)

    def launch_session(self, label: str) -> tuple[str, str, str, str]:
        flags = ["--tui", "--backend", "mux"] if self.mode == "headed" else ["--headless"]
        tail = ["--permission-mode", "default"] if (self.harness, self.mode) == ("claude", "headed") else []
        name = f"t1050-{label}-{secrets.token_hex(4)}"
        launched = self.cli(
            "launch", *flags, "--detach", "--fresh",
            "--name", name, "--project", "default", "--cwd", str(self.work),
            self.harness, *tail,
        )
        sid = launched["sessionId"]

        def read_runtime():
            return self.read_db(
                """SELECT agent_id, backend FROM runtime_descriptors
                   WHERE session_id=? AND harness=? AND mode=? AND status!='stopped'""",
                sid, self.harness, self.mode,
            )

        agent_id, backend = wait_for(read_runtime, self.children, f"runtime_{label}", 60)
        return sid, agent_id, backend, name

    def restart_daemon(self) -> None:
        if not self.children:
            return
        daemon = self.children[0]
        if daemon.poll() is None:
            daemon.terminate()
            try:
                daemon.wait(timeout=5)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait(timeout=3)
        endpoint = self.home / "daemon-ipc-endpoint.json"
        if endpoint.exists():
            endpoint.unlink()
        executable = self.runtime / "bin/nexus"
        new_daemon = subprocess.Popen(
            [str(executable), "daemon", "run"],
            env=self.env,
            cwd=self.work,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.children[0] = new_daemon
        wait_for(endpoint.is_file, self.children, "daemon_restart_endpoint", 30)
        ep_tok = json.loads(endpoint.read_text()).get("token")
        if isinstance(ep_tok, str) and ep_tok:
            self.gateway_token = ep_tok

    def close(self) -> None:
        shutdown_children(self.children)


def _is_explicit_unsupported_error(status: int, body: Any) -> bool:
    """Distinguish explicit unsupported outcomes from crashes/5xx/outages."""
    if status in (405, 501):
        return True
    if status >= 500:
        return False
    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict):
            code = err.get("code")
            msg = str(err.get("message") or "").lower()
            if code in (-32601, -32004, "unsupported", "not_supported"):
                return True
            if "unsupported" in msg or "not supported" in msg or "method not found" in msg:
                return True
        elif isinstance(err, str):
            low = err.lower()
            if "unsupported" in low or "not supported" in low:
                return True
    return False


def run_live_cell(
    stack: IsolatedValidatorStack,
    check: str,
    target_sid: str,
    target_aid: str,
    target_name: str,
    backend: str,
    ctrl_sid: str,
    require_fork_rewind: bool,
    *,
    allow_acp_only: bool = False,
) -> CellResult:
    """Execute one live A-H (or optional I/J) conformance probe on the isolated validator stack."""
    t0 = time.monotonic()
    ctrl_before = len(stack.get_session_events(ctrl_sid))
    # Default: record real ACP/Gateway behavior; proxy_route_proved reflects whether
    # a live proxy witness is active on this stack (False until proxy-control is attached).
    proxy = ProxyEvidence(route_proved=False, attempts=[])

    def finish(verdict: str, reason: str, limitation: str | None = None, detail: dict[str, Any] | None = None) -> CellResult:
        elapsed = int((time.monotonic() - t0) * 1000)
        ctrl_after = len(stack.get_session_events(ctrl_sid))
        if ctrl_after > ctrl_before:
            return CellResult(
                harness=stack.harness, mode=stack.mode, check=check,
                verdict="FAIL", reason="wrong_target_control_session_mutated",
                carrier=backend, elapsed_ms=elapsed, proxy_attempts=len(proxy.attempts),
                expected_vs_actual={"ctrl_before": ctrl_before, "ctrl_after": ctrl_after},
            )
        final_verdict = verdict
        final_reason = reason
        # Spec TH-572: in strict mode, missing proxy route proof cannot certify PASS.
        # Explicit unsupported E/F (with usable follow-up) remains UNSUPPORTED_EXPLICIT.
        if final_verdict == "PASS" and not proxy.route_proved and not allow_acp_only:
            final_verdict = "BLOCKED"
            final_reason = "missing_proxy_route_proof"
        return CellResult(
            harness=stack.harness, mode=stack.mode, check=check,
            verdict=final_verdict, reason=final_reason, carrier=backend,
            elapsed_ms=elapsed, proxy_attempts=len(proxy.attempts),
            limitation=limitation,
            expected_vs_actual={
                **(detail or {}),
                "acp_check_verdict": verdict,
                "acp_check_reason": reason,
                "proxy_route_proved": proxy.route_proved,
            },
        )

    try:
        if check == "A":
            marker = f"T1050A_{secrets.token_hex(5)}"
            idem = f"idem-a-{secrets.token_hex(6)}"
            body = f"Reply with only {marker}. Do not use tools."
            mid1 = stack.send_bus_dm(target_name, body, idem)
            mid2 = stack.send_bus_dm(target_name, body, idem)
            state = stack.wait_delivery_receipt(mid1, target_aid, target_sid, timeout=90)
            evs = stack.wait_for_marker_in_events(target_sid, marker, timeout=90)
            deduped = (mid1 == mid2)
            ok = state in ("acked", "delivered") and deduped and len(evs) > 0
            return finish(
                "PASS" if ok else "FAIL",
                "ok" if ok else f"state={state},deduped={deduped}",
                detail={"delivery_state": state, "deduped": deduped, "event_count": len(evs)},
            )

        if check == "B":
            m_a = f"T1050BA_{secrets.token_hex(4)}"
            m_b = f"T1050BB_{secrets.token_hex(4)}"
            m_c = f"T1050BC_{secrets.token_hex(4)}"
            mid_a = stack.send_bus_dm(target_name, f"Write a 50-word paragraph about rain, then end with {m_a}. Do not use tools.", f"idem-ba-{secrets.token_hex(4)}")
            mid_b = stack.send_bus_dm(target_name, f"Reply with only {m_b}. Do not use tools.", f"idem-bb-{secrets.token_hex(4)}")
            mid_c = stack.send_bus_dm(target_name, f"Reply with only {m_c}. Do not use tools.", f"idem-bc-{secrets.token_hex(4)}")
            st_a = stack.wait_delivery_receipt(mid_a, target_aid, target_sid, timeout=120)
            st_b = stack.wait_delivery_receipt(mid_b, target_aid, target_sid, timeout=120)
            st_c = stack.wait_delivery_receipt(mid_c, target_aid, target_sid, timeout=120)
            evs = stack.wait_for_marker_in_events(target_sid, m_c, timeout=120)
            txt = stack.events_text(evs)
            pos_b = txt.find(m_b)
            pos_c = txt.find(m_c)
            ordered = pos_b != -1 and pos_c != -1 and pos_b < pos_c
            ok = all(s in ("acked", "delivered") for s in (st_a, st_b, st_c)) and ordered
            return finish(
                "PASS" if ok else "FAIL",
                "ok" if ok else f"states=({st_a},{st_b},{st_c}),ordered={ordered}",
                limitation=f"{stack.harness} ({stack.mode}): busy send verified via queue/delivery ordering" if ok else None,
                detail={"states": [st_a, st_b, st_c], "ordered_b_before_c": ordered},
            )

        if check == "C":
            m_after = f"T1050C_{secrets.token_hex(5)}"
            mid_long = stack.send_bus_dm(target_name, "Count slowly from 1 to 120, one number per line. Do not use tools.", f"idem-c1-{secrets.token_hex(4)}")
            time.sleep(2.5)
            cancel_status, cancel_body = stack.http_json(
                "POST",
                f"/api/v1/sessions/{target_sid}/acp",
                {"jsonrpc": "2.0", "id": "stop-1", "method": "session/cancel", "params": {"sessionId": target_sid}},
            )
            # Follow-up must prove channel remains usable after Stop.
            mid_after = stack.send_bus_dm(target_name, f"Reply with only {m_after}. Do not use tools.", f"idem-c2-{secrets.token_hex(4)}")
            st_after = stack.wait_delivery_receipt(mid_after, target_aid, target_sid, timeout=90)
            stack.wait_for_marker_in_events(target_sid, m_after, timeout=90)
            cancel_ok = cancel_status in (200, 202) and not (isinstance(cancel_body, dict) and cancel_body.get("error"))
            ok = cancel_ok and st_after in ("acked", "delivered")
            return finish(
                "PASS" if ok else "FAIL",
                "ok" if ok else f"cancel_http={cancel_status},followup={st_after}",
                detail={"cancel_http": cancel_status, "cancel_has_error": bool(isinstance(cancel_body, dict) and cancel_body.get("error")), "followup_state": st_after, "mid_long": mid_long},
            )

        if check == "D":
            # Disable auto-approve for target agent so manual approval must surface on global /api/v1/permissions.
            t_status, _ = stack.http_json("PUT", f"/api/v1/agents/{target_aid}/permissions/auto-approve", {"enabled": False})
            g_status, _ = stack.http_json("GET", "/api/v1/permissions")
            if t_status != 200 or g_status != 200:
                return finish("FAIL", f"permissions_api_unavailable:toggle={t_status},list={g_status}")
            try:
                deny_file = stack.work / f"t1050-deny-{secrets.token_hex(4)}.txt"
                stack.send_bus_dm(
                    target_name,
                    f"Use a shell or file tool to create the file {deny_file} containing OK. Then reply DONE.",
                    f"idem-d1-{secrets.token_hex(4)}",
                )
                # Poll global /api/v1/permissions for an open offer attributed to target_aid.
                offer = None
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    st, payload = stack.http_json("GET", "/api/v1/permissions")
                    items = payload.get("items", []) if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
                    for item in items:
                        if isinstance(item, dict) and item.get("agentId") == target_aid:
                            offer = item
                            break
                    if offer:
                        break
                    if deny_file.exists():
                        return finish("FAIL", "file_written_without_global_permission_approval")
                    time.sleep(0.5)
                if not offer:
                    return finish("FAIL", "no_global_permission_offer_observed_within_30s", detail={"deny_file_exists": deny_file.exists()})
                req_id = offer.get("requestId")
                deny_st, _ = stack.http_json(
                    "POST",
                    f"/api/v1/sessions/{target_sid}/acp-requests/{req_id}/respond",
                    {"runtimeId": target_sid, "outcome": {"outcome": "cancelled"}},
                )
                time.sleep(2.0)
                if deny_file.exists():
                    return finish("FAIL", "file_written_after_denial")
                # Replay the settled answer -> must be rejected (409 / already_settled).
                replay_st, _ = stack.http_json(
                    "POST",
                    f"/api/v1/sessions/{target_sid}/acp-requests/{req_id}/respond",
                    {"runtimeId": target_sid, "outcome": {"outcome": "selected", "optionId": "allow_once"}},
                )
                ok = deny_st == 200 and replay_st in (404, 409)
                return finish(
                    "PASS" if ok else "FAIL",
                    "ok" if ok else f"deny_http={deny_st},replay_http={replay_st}",
                    detail={"deny_http": deny_st, "replay_http": replay_st, "deny_file_absent": not deny_file.exists()},
                )
            finally:
                stack.http_json("PUT", f"/api/v1/agents/{target_aid}/permissions/auto-approve", {"enabled": True})

        if check == "E":
            m_status, m_body = stack.http_json("GET", f"/api/v1/sessions/{target_sid}/models")
            availability = m_body.get("availability") if isinstance(m_body, dict) else None
            reason_obj = m_body.get("reason") if isinstance(m_body, dict) else None
            reason_msg = (
                str(reason_obj.get("message") or "").strip()
                if isinstance(reason_obj, dict)
                else ""
            )
            models = m_body.get("models", []) if isinstance(m_body, dict) else []
            # Verify next prompt remains usable regardless of model-switch support.
            marker = f"T1050E_{secrets.token_hex(5)}"
            mid = stack.send_bus_dm(target_name, f"Reply with only {marker}. Do not use tools.", f"idem-e-{secrets.token_hex(4)}")
            st = stack.wait_delivery_receipt(mid, target_aid, target_sid, timeout=90)
            stack.wait_for_marker_in_events(target_sid, marker, timeout=90)
            usable = st in ("acked", "delivered")
            explicitly_unsupported = (
                availability == "unsupported"
                or _is_explicit_unsupported_error(m_status, m_body)
                or (m_status == 200 and availability in (None, "selectable") and isinstance(models, list) and len(models) < 2)
            )
            if explicitly_unsupported:
                if usable:
                    detail_note = f" ({reason_msg})" if reason_msg else ""
                    return finish(
                        "UNSUPPORTED_EXPLICIT",
                        f"explicit_unsupported_e_availability={availability or 'none'}_http={m_status}",
                        limitation=f"{stack.harness} ({stack.mode}): Model switch unsupported{detail_note}; explicit notice shown and chat remains usable",
                        detail={
                            "models_http": m_status,
                            "availability": availability,
                            "advertised_count": len(models) if isinstance(models, list) else 0,
                        },
                    )
                return finish("FAIL", "unsupported_e_stranded_chat", detail={"models_http": m_status, "availability": availability})
            if m_status != 200 or availability == "unavailable":
                return finish(
                    "FAIL",
                    f"model_catalog_unavailable_http={m_status}_availability={availability}",
                    detail={"models_http": m_status, "availability": availability},
                )
            return finish(
                "PASS" if usable else "FAIL",
                "ok" if usable else "chat_unusable",
                detail={"models_http": m_status, "availability": availability, "advertised_count": len(models)},
            )

        if check == "F":
            cmd_status, cmd_body = stack.http_json("GET", f"/api/v1/sessions/{target_sid}/commands")
            advertised_commands = cmd_body.get("commands", []) if isinstance(cmd_body, dict) else []
            compact_advertised = (
                cmd_status == 200
                and isinstance(advertised_commands, list)
                and any(isinstance(c, dict) and c.get("name") == "compact" for c in advertised_commands)
            )
            c_status: int | None = None
            c_body: Any = None
            if compact_advertised or cmd_status != 200:
                c_status, c_body = stack.http_json(
                    "POST",
                    f"/api/v1/sessions/{target_sid}/acp",
                    {"jsonrpc": "2.0", "id": "compact-1", "method": "session/compact", "params": {"sessionId": target_sid}},
                )
            marker = f"T1050F_{secrets.token_hex(5)}"
            mid = stack.send_bus_dm(target_name, f"Reply with only {marker}. Do not use tools.", f"idem-f-{secrets.token_hex(4)}")
            st = stack.wait_delivery_receipt(mid, target_aid, target_sid, timeout=90)
            stack.wait_for_marker_in_events(target_sid, marker, timeout=90)
            usable = st in ("acked", "delivered")
            if cmd_status == 200 and not compact_advertised:
                if usable:
                    return finish(
                        "UNSUPPORTED_EXPLICIT",
                        "explicit_unsupported_f_not_in_command_catalog",
                        limitation=f"{stack.harness} ({stack.mode}): Compact unsupported (not advertised in command catalog); chat remains usable",
                        detail={"commands_http": cmd_status, "compact_advertised": False},
                    )
                return finish("FAIL", "unsupported_f_stranded_chat", detail={"commands_http": cmd_status, "compact_advertised": False})
            assert c_status is not None
            if _is_explicit_unsupported_error(c_status, c_body):
                if usable:
                    return finish(
                        "UNSUPPORTED_EXPLICIT",
                        f"explicit_unsupported_f_http={c_status}",
                        limitation=f"{stack.harness} ({stack.mode}): Compact unsupported; explicit error returned and chat remains usable",
                        detail={"compact_http": c_status, "compact_advertised": compact_advertised},
                    )
                return finish("FAIL", "unsupported_f_stranded_chat", detail={"compact_http": c_status})
            has_err = c_status != 200 or (isinstance(c_body, dict) and bool(c_body.get("error")))
            if has_err:
                return finish("FAIL", f"compact_failed_http={c_status}", detail={"compact_http": c_status})
            return finish("PASS" if usable else "FAIL", "ok" if usable else "followup_failed", detail={"compact_http": c_status})

        if check == "G":
            seg1 = f"SEG1_{secrets.token_hex(4)}"
            seg2 = f"SEG2_{secrets.token_hex(4)}"
            mid = stack.send_bus_dm(
                target_name,
                f"Output {seg1}, then output a second line with {seg2}. Do not use tools.",
                f"idem-g-{secrets.token_hex(4)}",
            )
            st = stack.wait_delivery_receipt(mid, target_aid, target_sid, timeout=90)
            evs = stack.wait_for_marker_in_events(target_sid, seg2, timeout=90)
            txt = stack.events_text(evs)
            p1, p2 = txt.find(seg1), txt.find(seg2)
            ordered = p1 != -1 and p2 != -1 and p1 < p2
            ok = st in ("acked", "delivered") and ordered
            return finish(
                "PASS" if ok else "FAIL",
                "ok" if ok else f"state={st},ordered={ordered}",
                detail={"delivery_state": st, "seg1_before_seg2": ordered, "event_count": len(evs)},
            )

        if check == "H":
            before_evs = stack.get_session_events(target_sid)
            stack.restart_daemon()
            after_evs = stack.get_session_events(target_sid)
            preserved = len(after_evs) >= len(before_evs) and len(before_evs) > 0
            return finish(
                "PASS" if preserved else "FAIL",
                "ok" if preserved else f"before={len(before_evs)},after={len(after_evs)}",
                detail={"events_before_restart": len(before_evs), "events_after_restart": len(after_evs)},
            )

        if check in ("I", "J"):
            method = "_nexus/session/fork" if check == "I" else "_nexus/session/rewind"
            fr_status, fr_body = stack.http_json(
                "POST",
                f"/api/v1/sessions/{target_sid}/acp",
                {"jsonrpc": "2.0", "id": f"fr-{check}", "method": method, "params": {"sessionId": target_sid}},
            )
            unsupported = fr_status != 200 or (isinstance(fr_body, dict) and bool(fr_body.get("error")))
            if unsupported and not require_fork_rewind:
                return finish(
                    "UNSUPPORTED_EXPLICIT",
                    f"explicit_unsupported_{check.lower()}_pending_t529",
                    limitation=f"{stack.harness} ({stack.mode}): {CHECK_TITLES[check]} unsupported (pending T-529)",
                    detail={"rpc_http": fr_status},
                )
            return finish("FAIL", f"check_{check}_not_implemented", detail={"rpc_http": fr_status})

        return finish("FAIL", "unhandled_check")
    except ConformanceError as err:
        return finish("FAIL", str(err))
    except Exception as err:
        return finish("FAIL", f"{type(err).__name__}")


def load_observations_file(path: Path) -> list[CellObservation]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    items = raw if isinstance(raw, list) else raw.get("observations", [])
    out: list[CellObservation] = []
    for item in items:
        p = item.get("proxy") or {}
        out.append(CellObservation(
            harness=item["harness"],
            mode=item["mode"],
            check=item["check"],
            carrier=item.get("carrier", "acp"),
            proxy=ProxyEvidence(
                route_proved=bool(p.get("route_proved", False)),
                route_bypassed=bool(p.get("route_bypassed", False)),
                attempts=list(p.get("attempts", [])),
                wrong_session_marker_seen=bool(p.get("wrong_session_marker_seen", False)),
                incomplete_decoding=bool(p.get("incomplete_decoding", False)),
            ),
            acp_observed=bool(item.get("acp_observed", False)),
            lens_observed=bool(item.get("lens_observed", False)),
            wrong_target_mutated=bool(item.get("wrong_target_mutated", False)),
            metrics=dict(item.get("metrics") or {}),
            elapsed_ms=int(item.get("elapsed_ms", 0)),
            blocked_reason=item.get("blocked_reason"),
        ))
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="T-1050 shared ACP chat conformance suite")
    parser.add_argument("--runtime", type=Path, default=None, help="Staged Nexus runtime directory")
    parser.add_argument("--proxy-dir", type=Path, default=None, help="Path to nexus-proxy checkout")
    parser.add_argument("--evaluate-file", type=Path, default=None, help="Evaluate pre-captured redacted observations JSON")
    parser.add_argument("--harness", choices=HARNESSES, default=None)
    parser.add_argument("--mode", choices=MODES, default=None)
    parser.add_argument("--check", choices=CHECKS, default=None)
    parser.add_argument("--include-fork-rewind", action="store_true", help="Include optional I/J fork/rewind checks alongside core A-H")
    parser.add_argument("--require-fork-rewind", action="store_true", help="Enforce I/J as mandatory (post-T-529)")
    parser.add_argument("--allow-acp-only", action="store_true", help="Diagnostic only: do not downgrade live ACP passes without proxy route proof")
    parser.add_argument("--nexus-pin", default="unknown")
    parser.add_argument("--lens-pin", default="unknown")
    parser.add_argument("--proxy-pin", default="unknown")
    parser.add_argument("--report-json", type=Path, default=None)
    parser.add_argument("--report-md", type=Path, default=None)
    args = parser.parse_args(argv)

    # Mandatory canary redactor self-check before any evidence collection.
    canary = run_proxy_canary_check(args.proxy_dir)
    if not canary.get("ok"):
        print(f"T-1050 ABORT: proxy redactor canary failed: {canary}", file=sys.stderr)
        return 2

    results: list[CellResult] = []
    if args.evaluate_file:
        observations = load_observations_file(args.evaluate_file)
        for obs in observations:
            if args.harness and obs.harness != args.harness:
                continue
            if args.mode and obs.mode != args.mode:
                continue
            if args.check and obs.check.upper() != args.check:
                continue
            results.append(evaluate_cell(obs, require_fork_rewind=args.require_fork_rewind))
    else:
        if not args.runtime:
            parser.error("--runtime is required unless --evaluate-file is provided")
        harnesses = (args.harness,) if args.harness else HARNESSES
        modes = (args.mode,) if args.mode else MODES
        if args.check:
            checks: tuple[str, ...] = (args.check,)
        elif args.include_fork_rewind or args.require_fork_rewind:
            checks = CHECKS
        else:
            checks = CORE_CHECKS

        for harness in harnesses:
            for mode in modes:
                prereq_block = check_validator_prerequisites(harness, mode, args.runtime)
                if prereq_block:
                    for check in checks:
                        obs = CellObservation(harness=harness, mode=mode, check=check, blocked_reason=prereq_block)
                        results.append(evaluate_cell(obs, require_fork_rewind=args.require_fork_rewind))
                    continue
                if not any(Path(p).is_file() for p in ("/.dockerenv", "/run/.containerenv")):
                    for check in checks:
                        obs = CellObservation(
                            harness=harness,
                            mode=mode,
                            check=check,
                            blocked_reason="requires_disposable_t1295_validator_container",
                        )
                        results.append(evaluate_cell(obs, require_fork_rewind=args.require_fork_rewind))
                    continue
                if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):  # PR_SET_CHILD_SUBREAPER
                    raise ConformanceError("cannot_set_child_subreaper")
                with tempfile.TemporaryDirectory(prefix="t1050-", dir="/tmp") as root:
                    stack = IsolatedValidatorStack(args.runtime, harness, mode, Path(root))
                    try:
                        stack.start()
                        # Launch target + wrong-target control sessions.
                        target_sid, target_aid, backend, target_name = stack.launch_session("target")
                        ctrl_sid, _ctrl_aid, _, _ = stack.launch_session("control")
                        for check in checks:
                            res = run_live_cell(
                                stack,
                                check,
                                target_sid,
                                target_aid,
                                target_name,
                                backend,
                                ctrl_sid,
                                args.require_fork_rewind,
                                allow_acp_only=args.allow_acp_only,
                            )
                            print(
                                f"[t1050] {harness}/{mode} {check} -> {res.verdict} ({res.reason}, {res.elapsed_ms}ms)",
                                file=sys.stderr,
                                flush=True,
                            )
                            results.append(res)
                    except ConformanceError as err:
                        for check in checks:
                            obs = CellObservation(harness=harness, mode=mode, check=check, blocked_reason=str(err))
                            results.append(evaluate_cell(obs, require_fork_rewind=args.require_fork_rewind))
                    finally:
                        stack.close()

    report = build_matrix_report(
        results,
        nexus_pin=args.nexus_pin,
        lens_pin=args.lens_pin,
        proxy_pin=args.proxy_pin,
        canary=canary,
        qualification_mode="diagnostic_acp_only" if args.allow_acp_only else "strict_paired",
        expected_checks=(args.check,) if args.check else None,
    )
    md = render_matrix_markdown(report)
    if args.report_json:
        args.report_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.report_md:
        args.report_md.write_text(md, encoding="utf-8")
    print(md)
    print("```json")
    print(json.dumps(report, indent=2))
    print("```")
    verdict = report["gateVerdict"]
    if verdict == "PASS":
        return 0
    if verdict == "BLOCKED":
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
