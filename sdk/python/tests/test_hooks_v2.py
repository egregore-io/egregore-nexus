import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import secrets
import threading
import pytest

from egregore.nexus.hooks import (
    BLOCK_LEVELS,
    HOOK_LAYERS,
    HOOK_TIERS,
    KNOWN_HARNESSES,
    HookRegistry,
    HookVerdictReceipt,
    ModelTrafficDecision,
    ProxyHookClient,
    UnsupportedHookCombinationError,
    get_capabilities,
    supports_hook,
)

FIXTURE = json.loads(
    (Path(__file__).resolve().parents[2] / "fixtures" / "hooks-v2.v1.json").read_text("utf-8")
)


def test_hooks_v2_capability_table_matches_shared_fixture():
    assert list(HOOK_LAYERS) == FIXTURE["layers"]
    assert list(HOOK_TIERS) == FIXTURE["tiers"]
    assert list(BLOCK_LEVELS) == FIXTURE["blockLevels"]
    assert list(KNOWN_HARNESSES) == FIXTURE["harnesses"]
    assert get_capabilities() == FIXTURE["capabilities"]


def test_hooks_v2_valid_registrations_and_manifest():
    reg = HookRegistry()
    for i, spec in enumerate(FIXTURE["validRegistrations"]):
        assert supports_hook(spec["harness"], spec["layer"], spec["tier"], spec["block"]) is True
        entry = reg.register(
            lambda _ev: ModelTrafficDecision.pass_(),
            layer=spec["layer"],
            tier=spec["tier"],
            block=spec["block"],
            harness=spec["harness"],
            hook_id=f"h_{i}",
        )
        assert entry.requires_approval is (spec["tier"] in ("alter", "block"))
        assert entry.on_failure == ("fail_closed" if spec["tier"] == "block" else "fail_open")
    manifest = reg.export_manifest()
    assert manifest["schemaVersion"] == 1
    assert len(manifest["hooks"]) == len(FIXTURE["validRegistrations"])


def test_hooks_v2_invalid_registrations_fail_closed():
    reg = HookRegistry()
    for spec in FIXTURE["invalidRegistrations"]:
        assert supports_hook(spec["harness"], spec["layer"], spec["tier"], spec["block"]) is False
        with pytest.raises(UnsupportedHookCombinationError):
            reg.register(
                lambda _ev: ModelTrafficDecision.pass_(),
                layer=spec["layer"],
                tier=spec["tier"],
                block=spec["block"],
                harness=spec["harness"],
            )
    assert reg.list() == []


def test_synthetic_block_decision_and_receipt_marked_synthetic():
    synth = ModelTrafficDecision.block_synthetic({"text": "fallback"}, reason_code="policy_denied")
    assert synth.decision == "synthetic"
    assert synth.synthetic is True
    rec = HookVerdictReceipt(
        hook_id="guard",
        layer="model_traffic",
        tier="block",
        block="proxy",
        decision=synth.decision,
        synthetic=synth.synthetic,
        reason_code=synth.reason_code,
    )
    assert rec.to_dict()["synthetic"] is True
    assert rec.to_dict()["block"] == "proxy"


def test_proxy_hook_client_signs_control_v1_hmac():
    key = secrets.token_bytes(32)
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002
            return

        def _handle(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            ts = self.headers["X-Nexus-Control-Timestamp"]
            nonce = self.headers["X-Nexus-Control-Nonce"]
            direction = self.headers["X-Nexus-Control-Direction"]
            sig = self.headers["X-Nexus-Control-Signature"]
            body_hash = hashlib.sha256(raw).hexdigest()
            canonical = f"v1\n{direction}\n{self.command}\n{self.path}\n{ts}\n{nonce}\n{body_hash}".encode("utf-8")
            expected = hmac.new(key, canonical, hashlib.sha256).hexdigest()
            assert sig == expected
            seen.append((self.command, self.path, json.loads(raw.decode("utf-8")) if raw else None))
            body = json.dumps({"ok": True, "state": "applied"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_POST = _handle
        do_GET = _handle

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        client = ProxyHookClient(f"http://127.0.0.1:{port}", key)
        assert "127.0.0.1" in repr(client)
        client.set_turn_boundary(binding_id="b1", runtime_id="r1", incarnation=1, turn_id="t1", phase="start")
        client.queue_turn_injection(edit_id="e1", binding_id="b1", turn_id="t1", content="RAG payload", scope="turn")
        receipt = client.get_edit_receipt(binding_id="b1", turn_id="t1", edit_id="e1")
        assert receipt["state"] == "applied"
        assert len(seen) == 3
        assert seen[1][2]["content"] == "RAG payload"
    finally:
        server.shutdown()
        server.server_close()
