#!/usr/bin/env python3
"""Deterministic fault-injection & contract tests for scripts/t1050-acp-conformance.py."""

import importlib.util
from pathlib import Path
import unittest

SCRIPT_PATH = Path(__file__).with_name("t1050-acp-conformance.py")
SPEC = importlib.util.spec_from_file_location("t1050_conformance", SCRIPT_PATH)
assert SPEC and SPEC.loader
MOD = importlib.util.module_from_spec(SPEC)
import sys
sys.modules["t1050_conformance"] = MOD
SPEC.loader.exec_module(MOD)


def passing_proxy():
    return MOD.ProxyEvidence(route_proved=True, attempts=[{"attemptOrdinal": 1}])


def full_passing_metrics(check: str) -> dict:
    return {
        "A": {
            "user_message_count": 1,
            "assistant_reply_count": 1,
            "marker_matched_in_proxy_and_chat": True,
            "lost_ack_reconciled_without_duplicate": True,
        },
        "B": {
            "queued_order_preserved": True,
            "steer_disposition": "steered",
            "silent_interruption": False,
            "exact_once_or_visibly_unresolved": True,
        },
        "C": {
            "terminal_observed_once": True,
            "partial_text_retained": True,
            "cancellation_labeled": True,
            "leaked_post_terminal_output": False,
            "late_stop_spared_next_turn": True,
            "queue_cancel_spared_running_turn": True,
            "channel_usable_after_stop": True,
        },
        "D": {
            "global_offer_seen_from_other_agent": True,
            "denied_write_absent": True,
            "allowed_write_present_once": True,
            "raced_answers_single_winner": True,
            "replayed_answer_rejected": True,
            "tool_result_before_approval_or_after_denial": False,
        },
        "E": {
            "requested_and_effective_distinct": True,
            "outbound_model_matched_next_turn": True,
            "post_resume_model_matched": True,
            "composer_usable": True,
            "stale_confirmation_rejected": True,
        },
        "F": {
            "compact_settled_bounded": True,
            "history_readable": True,
            "followup_ran_once": True,
            "old_hook_ignored": True,
            "restart_did_not_replay_compact": True,
        },
        "G": {
            "first_segment_observed_before_release": True,
            "complete_ordered_text": True,
            "final_rows_per_item": 1,
            "terminals_per_turn": 1,
            "post_terminal_content_at_gateway": False,
            "post_terminal_content_at_lens": False,
            "t1318_no_premature_turn_end": True,
        },
        "H": {
            "reconnect_transcript_matches_uninterrupted": True,
            "pending_permissions_reconciled": True,
            "viewer_reattach_submitted_new_generation": False,
            "daemon_restart_resumed_or_reported_loss": True,
            "silent_fresh_replacement": False,
            "old_runtime_settled_new_turn": False,
        },
        "I": {
            "fork_created_new_session": True,
            "original_session_untouched": True,
            "original_session_resumable": True,
            "forked_session_preserves_prefix": True,
        },
        "J": {
            "rewind_created_forked_session": True,
            "nothing_deleted_in_original": True,
            "original_session_untouched": True,
            "original_session_resumable": True,
            "rewound_fork_starts_at_target": True,
        },
    }[check]


class T1050ConformanceTests(unittest.TestCase):
    def test_all_eight_checks_pass_with_paired_evidence(self):
        results = []
        for h in MOD.HARNESSES:
            for m in MOD.MODES:
                for c in MOD.CHECKS:
                    obs = MOD.CellObservation(
                        harness=h,
                        mode=m,
                        check=c,
                        proxy=passing_proxy(),
                        acp_observed=True,
                        lens_observed=True,
                        metrics=full_passing_metrics(c),
                    )
                    res = MOD.evaluate_cell(obs)
                    self.assertEqual(res.verdict, "PASS", f"{h}/{m}/{c}: {res}")
                    results.append(res)
        report = MOD.build_matrix_report(
            results, nexus_pin="108021b79", lens_pin="8878c2771", proxy_pin="02725d285", canary={"ok": True}
        )
        self.assertEqual(report["gateVerdict"], "PASS")
        self.assertEqual(report["summary"]["PASS"], 80)

    def test_earl_ruling_explicit_unsupported_allowed_only_for_e_and_f(self):
        # E/F with explicit notice + usable chat -> UNSUPPORTED_EXPLICIT (gate still PASS)
        for check in ("E", "F"):
            obs = MOD.CellObservation(
                harness="opencode",
                mode="headed",
                check=check,
                metrics={"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": True},
            )
            res = MOD.evaluate_cell(obs)
            self.assertEqual(res.verdict, "UNSUPPORTED_EXPLICIT")
            self.assertIsNotNone(res.limitation)

        # E/F stranding chat -> FAIL
        stranded = MOD.evaluate_cell(MOD.CellObservation(
            harness="opencode",
            mode="headed",
            check="F",
            metrics={"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": False},
        ))
        self.assertEqual(stranded.verdict, "FAIL")

        # Mandatory check (e.g. G or C) claiming unsupported -> FAIL
        for mandatory in ("A", "B", "C", "D", "G", "H"):
            res = MOD.evaluate_cell(MOD.CellObservation(
                harness="opencode",
                mode="headed",
                check=mandatory,
                metrics={"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": True},
            ))
            self.assertEqual(res.verdict, "FAIL")

    def test_t1318_premature_turn_end_and_post_terminal_content_fail_check_g(self):
        m = full_passing_metrics("G")
        m["t1318_no_premature_turn_end"] = False
        m["post_terminal_content_at_lens"] = True
        res = MOD.evaluate_cell(MOD.CellObservation(
            harness="claude",
            mode="headed",
            check="G",
            proxy=passing_proxy(),
            acp_observed=True,
            lens_observed=True,
            metrics=m,
        ))
        self.assertEqual(res.verdict, "FAIL")
        self.assertEqual(res.reason, "stream_or_turn_end_ordering_violation")

    def test_route_bypass_is_fail_and_missing_route_is_blocked(self):
        bypass = MOD.evaluate_cell(MOD.CellObservation(
            harness="agy",
            mode="headless",
            check="A",
            proxy=MOD.ProxyEvidence(route_proved=False, route_bypassed=True),
            acp_observed=True,
            lens_observed=True,
            metrics=full_passing_metrics("A"),
        ))
        self.assertEqual(bypass.verdict, "FAIL")
        self.assertEqual(bypass.reason, "proven_route_bypass")

        missing = MOD.evaluate_cell(MOD.CellObservation(
            harness="agy",
            mode="headless",
            check="A",
            proxy=MOD.ProxyEvidence(route_proved=False, route_bypassed=False),
            acp_observed=True,
            lens_observed=True,
            metrics=full_passing_metrics("A"),
        ))
        self.assertEqual(missing.verdict, "BLOCKED")

    def test_ui_only_or_wrong_target_fails(self):
        ui_only = MOD.evaluate_cell(MOD.CellObservation(
            harness="codex",
            mode="headed",
            check="A",
            proxy=passing_proxy(),
            acp_observed=False,
            lens_observed=True,
            metrics=full_passing_metrics("A"),
        ))
        self.assertEqual(ui_only.verdict, "FAIL")

        wrong_target = MOD.evaluate_cell(MOD.CellObservation(
            harness="codex",
            mode="headed",
            check="A",
            proxy=passing_proxy(),
            acp_observed=True,
            lens_observed=True,
            wrong_target_mutated=True,
            metrics=full_passing_metrics("A"),
        ))
        self.assertEqual(wrong_target.verdict, "FAIL")
        self.assertEqual(wrong_target.reason, "wrong_target_mutation")

    def test_checks_i_and_j_show_pre_t529_gap_and_enforce_non_destructive_fork_when_required(self):
        # Today (pre-T-529): I and J report UNSUPPORTED_EXPLICIT when explicitly reported and chat stays usable.
        for check in ("I", "J"):
            obs = MOD.CellObservation(
                harness="claude",
                mode="headed",
                check=check,
                metrics={"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": True},
            )
            res = MOD.evaluate_cell(obs, require_fork_rewind=False)
            self.assertEqual(res.verdict, "UNSUPPORTED_EXPLICIT")
            self.assertIn("pending T-529", res.limitation or "")
            # Once T-529 lands (--require-fork-rewind), unsupported becomes FAIL.
            res_req = MOD.evaluate_cell(obs, require_fork_rewind=True)
            self.assertEqual(res_req.verdict, "FAIL")

        # Destructive rewind (deleting original history) must FAIL check J.
        m = full_passing_metrics("J")
        m["nothing_deleted_in_original"] = False
        res = MOD.evaluate_cell(MOD.CellObservation(
            harness="codex",
            mode="headless",
            check="J",
            proxy=passing_proxy(),
            acp_observed=True,
            lens_observed=True,
            metrics=m,
        ), require_fork_rewind=True)
        self.assertEqual(res.verdict, "FAIL")
        self.assertEqual(res.reason, "rewind_contract_violation")

    def test_receipt_redaction_guard_blocks_forbidden_fields_and_canaries(self):
        with self.assertRaises(MOD.ConformanceError):
            MOD.validate_receipt_redaction({"nested": {"rawBody": "secret"}})
        with self.assertRaises(MOD.ConformanceError):
            MOD.validate_receipt_redaction({"reason": "leaked CANARY_999"}, canaries=("CANARY_999",))

    def test_evaluate_file_roundtrip_and_markdown_rendering(self):
        import json
        import tempfile

        obs_list = []
        for c in MOD.CHECKS:
            if c in ("I", "J"):
                obs_list.append({
                    "harness": "claude",
                    "mode": "headed",
                    "check": c,
                    "metrics": {"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": True},
                })
            else:
                obs_list.append({
                    "harness": "claude",
                    "mode": "headed",
                    "check": c,
                    "proxy": {"route_proved": True, "attempts": [{"attemptOrdinal": 1}]},
                    "acp_observed": True,
                    "lens_observed": True,
                    "metrics": full_passing_metrics(c),
                })
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "obs.json"
            p.write_text(json.dumps(obs_list), encoding="utf-8")
            loaded = MOD.load_observations_file(p)
            self.assertEqual(len(loaded), 10)
            results = [MOD.evaluate_cell(o) for o in loaded]
            report = MOD.build_matrix_report(
                results, nexus_pin="108021b79", lens_pin="8878c2771", proxy_pin="945f451", canary={"ok": True}
            )
            self.assertEqual(report["gateVerdict"], "PASS")
            self.assertEqual(report["summary"]["PASS"], 8)
            self.assertEqual(report["summary"]["UNSUPPORTED_EXPLICIT"], 2)
            md = MOD.render_matrix_markdown(report)
            self.assertIn("| claude | headed | `PASS` | `PASS` | `PASS` | `PASS` | `PASS` | `PASS` | `PASS` | `PASS` | `UNSUP` | `UNSUP` |", md)
            self.assertIn("## Per-Harness Model Switch & Compact Support", md)
            self.assertIn("| claude | headed | Supported | Supported |", md)

    def test_core_ah_matrix_renders_per_harness_model_and_compact_support(self):
        results = []
        for c in MOD.CORE_CHECKS:
            if c in ("E", "F"):
                obs = MOD.CellObservation(
                    harness="opencode",
                    mode="headed",
                    check=c,
                    metrics={"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": True},
                )
            else:
                obs = MOD.CellObservation(
                    harness="opencode",
                    mode="headed",
                    check=c,
                    proxy=passing_proxy(),
                    acp_observed=True,
                    lens_observed=True,
                    metrics=full_passing_metrics(c),
                )
            results.append(MOD.evaluate_cell(obs))
        report = MOD.build_matrix_report(
            results, nexus_pin="5f224d6d1", lens_pin="4a00821dd", proxy_pin="945f451", canary={"ok": True}
        )
        self.assertEqual(report["checks"], list(MOD.CORE_CHECKS))
        self.assertEqual(report["gateVerdict"], "PASS")
        self.assertEqual(report["harnessSupport"], [
            {
                "harness": "opencode",
                "mode": "headed",
                "modelSwitch": {
                    "status": "unsupported_explicit",
                    "reason": "opencode (headed): Model switch unsupported; explicit notice shown and chat remains usable",
                },
                "compact": {
                    "status": "unsupported_explicit",
                    "reason": "opencode (headed): Compact unsupported; explicit notice shown and chat remains usable",
                },
            }
        ])
        md = MOD.render_matrix_markdown(report)
        self.assertIn("| Harness | Mode | A | B | C | D | E | F | G | H |", md)
        self.assertNotIn("MISSING", md)
        self.assertIn("| opencode | headed | Unsupported (explicit) | Unsupported (explicit) |", md)

    def test_run_live_cell_strict_proxy_gate_and_explicit_unsupported_e_f(self):
        class FakeStack:
            harness = "opencode"
            mode = "headed"

            def __init__(self, routes, *, delivery_state="acked", ctrl_events_after=0):
                self.routes = routes
                self.delivery_state = delivery_state
                self.ctrl_events_after = ctrl_events_after
                self.ctrl_reads = 0
                self.last_marker = ""

            def get_session_events(self, sid):
                if sid == "ctrl-1":
                    self.ctrl_reads += 1
                    return [{"id": 1}] * (self.ctrl_events_after if self.ctrl_reads > 1 else 0)
                return [{"id": 1, "kind": "text", "payload": {"text": self.last_marker}}]

            def http_json(self, method, path, body=None, timeout=30):
                return self.routes[(method, path)]

            def send_bus_dm(self, name, body, idem_key, timeout=90):
                for tok in body.split():
                    if tok.startswith("T1050"):
                        self.last_marker = tok.rstrip(".")
                return f"mid-{idem_key}"

            def wait_delivery_receipt(self, mid, aid, sid, timeout=90):
                return self.delivery_state

            def wait_for_marker_in_events(self, sid, marker, timeout=60):
                return [{"id": 1, "kind": "text", "payload": {"text": marker}}]

        # 1. Strict mode blocks Check A when proxy route proof is absent (never silent PASS).
        stack_a = FakeStack({})
        res_strict = MOD.run_live_cell(stack_a, "A", "sid-1", "aid-1", "opencode-1", "acp", "ctrl-1", False)
        self.assertEqual(res_strict.verdict, "BLOCKED")
        self.assertEqual(res_strict.reason, "missing_proxy_route_proof")
        self.assertEqual(res_strict.expected_vs_actual.get("acp_check_verdict"), "PASS")

        # 2. Check E with explicit availability="unsupported" + usable follow-up -> UNSUPPORTED_EXPLICIT.
        stack_e = FakeStack({
            ("GET", "/api/v1/sessions/sid-1/models"): (200, {
                "availability": "unsupported",
                "models": [],
                "reason": {"code": -32601, "message": "Runtime does not expose model switching"},
            }),
        })
        res_e = MOD.run_live_cell(stack_e, "E", "sid-1", "aid-1", "opencode-1", "acp", "ctrl-1", False)
        self.assertEqual(res_e.verdict, "UNSUPPORTED_EXPLICIT")
        self.assertIn("Runtime does not expose model switching", res_e.limitation or "")

        # 3. Check E with HTTP 500 server crash must FAIL (not masquerade as UNSUPPORTED_EXPLICIT).
        stack_e_500 = FakeStack({("GET", "/api/v1/sessions/sid-1/models"): (500, {"error": "boom"})})
        res_e_500 = MOD.run_live_cell(stack_e_500, "E", "sid-1", "aid-1", "opencode-1", "acp", "ctrl-1", False)
        self.assertEqual(res_e_500.verdict, "FAIL")

        # 4. Check F when compact is omitted from /commands catalog + usable follow-up -> UNSUPPORTED_EXPLICIT.
        stack_f = FakeStack({
            ("GET", "/api/v1/sessions/sid-1/commands"): (200, {"commands": [{"name": "status"}]}),
        })
        res_f = MOD.run_live_cell(stack_f, "F", "sid-1", "aid-1", "opencode-1", "acp", "ctrl-1", False)
        self.assertEqual(res_f.verdict, "UNSUPPORTED_EXPLICIT")
        self.assertIn("not advertised in command catalog", res_f.limitation or "")

        # 5. Check F when compact unsupported BUT chat is stranded -> FAIL.
        stack_f_stranded = FakeStack(
            {("GET", "/api/v1/sessions/sid-1/commands"): (200, {"commands": []})},
            delivery_state="error",
        )
        res_f_bad = MOD.run_live_cell(stack_f_stranded, "F", "sid-1", "aid-1", "opencode-1", "acp", "ctrl-1", False)
        self.assertEqual(res_f_bad.verdict, "FAIL")
        self.assertEqual(res_f_bad.reason, "unsupported_f_stranded_chat")

        # 6. Wrong-target control session mutation -> FAIL.
        stack_wrong = FakeStack({}, ctrl_events_after=1)
        res_wrong = MOD.run_live_cell(stack_wrong, "A", "sid-1", "aid-1", "opencode-1", "acp", "ctrl-1", False)
        self.assertEqual(res_wrong.verdict, "FAIL")
        self.assertEqual(res_wrong.reason, "wrong_target_control_session_mutated")

    def test_incomplete_matrix_is_blocked_never_pass(self):
        partial = [
            MOD.evaluate_cell(MOD.CellObservation(
                harness="opencode",
                mode="headed",
                check="E",
                metrics={"explicit_unsupported": True, "shown_in_chat": True, "chat_usable_after": True},
            )),
        ]
        report = MOD.build_matrix_report(
            partial, nexus_pin="5f224d6d1", lens_pin="4a00821dd", proxy_pin="945f451", canary={"ok": True}
        )
        self.assertEqual(report["gateVerdict"], "BLOCKED")
        self.assertEqual(report["summary"]["MISSING"], 7)


if __name__ == "__main__":
    unittest.main()
