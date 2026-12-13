"""Owner 2026-12-06 SDK hooks model: layers x tiers + explicit blocking hooks.

Layers:
  - "bus": Gateway message & agent lifecycle hooks (before_send, after_receipt, agent.input, agent.output)
  - "tool_calls": Tool admission/interception (native local harness hooks or @egregore/nexus-proxy MCP hub)
  - "model_traffic": Model request/response hooks at @egregore/nexus-proxy (turn-scoped alteration & stripping)

Tiers:
  - "observe": read-only observation (non-blocking, fail-open)
  - "annotate": attach metadata/receipts without mutating payload (fail-open)
  - "alter": transform request/response/arguments/content (requires approval when declared; receipted)
  - "block": hold an action until the hook decides (explicit block="local"|"proxy" required)

Blocking hooks:
  - block=None (omitted): non-blocking
  - block="local": held on the machine (native harness hook e.g. Claude PreToolUse, or Nexus local hold)
  - block="proxy": held at the API boundary by @egregore/nexus-proxy
  - No auto-pick, no silent fallback: unsupported (harness, layer, tier, block) fails at registration.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import hmac
import json
import secrets
import time
from typing import Any, Callable, Mapping
import urllib.request

HOOK_LAYERS: tuple[str, ...] = ("bus", "tool_calls", "model_traffic")
HOOK_TIERS: tuple[str, ...] = ("observe", "annotate", "alter", "block")
BLOCK_LEVELS: tuple[str, ...] = ("local", "proxy")
ON_FAILURE_MODES: tuple[str, ...] = ("fail_open", "fail_closed")
KNOWN_HARNESSES: tuple[str, ...] = ("claude", "codex", "antigravity", "opencode", "hermes", "pi")

CAPABILITY_TABLE: Mapping[str, Mapping[str, Mapping[str, tuple[str, ...]]]] = {
    "claude": {
        "bus": {"tiers": HOOK_TIERS, "block": ("local",)},
        "tool_calls": {"tiers": HOOK_TIERS, "block": ("local", "proxy")},
        "model_traffic": {"tiers": HOOK_TIERS, "block": ("proxy",)},
    },
    "codex": {
        "bus": {"tiers": HOOK_TIERS, "block": ("local",)},
        "tool_calls": {"tiers": HOOK_TIERS, "block": ("proxy",)},
        "model_traffic": {"tiers": HOOK_TIERS, "block": ("proxy",)},
    },
    "antigravity": {
        "bus": {"tiers": HOOK_TIERS, "block": ("local",)},
        "tool_calls": {"tiers": HOOK_TIERS, "block": ("proxy",)},
        "model_traffic": {"tiers": HOOK_TIERS, "block": ("proxy",)},
    },
    "opencode": {
        "bus": {"tiers": HOOK_TIERS, "block": ("local",)},
        "tool_calls": {"tiers": HOOK_TIERS, "block": ("local", "proxy")},
        "model_traffic": {"tiers": HOOK_TIERS, "block": ("proxy",)},
    },
    "hermes": {
        "bus": {"tiers": HOOK_TIERS, "block": ("local",)},
        "tool_calls": {"tiers": HOOK_TIERS, "block": ("local", "proxy")},
        "model_traffic": {"tiers": HOOK_TIERS, "block": ("proxy",)},
    },
    "pi": {
        "bus": {"tiers": HOOK_TIERS, "block": ("local",)},
        "tool_calls": {"tiers": HOOK_TIERS, "block": ("local", "proxy")},
        "model_traffic": {"tiers": HOOK_TIERS, "block": ("proxy",)},
    },
}


class UnsupportedHookCombinationError(ValueError):
    """Raised at registration when (harness, layer, tier, block) is unsupported."""


def get_capabilities(harness: str | None = None) -> dict[str, Any]:
    """Return a JSON-safe copy of the hook capability table (all harnesses or one)."""
    if harness is None:
        return {
            h: {
                layer: {"tiers": list(spec["tiers"]), "block": list(spec["block"])}
                for layer, spec in layers.items()
            }
            for h, layers in CAPABILITY_TABLE.items()
        }
    if not isinstance(harness, str) or harness not in CAPABILITY_TABLE:
        raise UnsupportedHookCombinationError(f"unknown harness: {harness!r}")
    return {
        layer: {"tiers": list(spec["tiers"]), "block": list(spec["block"])}
        for layer, spec in CAPABILITY_TABLE[harness].items()
    }


def validate_hook_spec(
    *,
    layer: str,
    tier: str,
    block: str | None = None,
    harness: str | None = None,
    on_failure: str | None = None,
) -> str:
    """Validate a hook registration; returns effective on_failure policy or raises."""
    if not isinstance(layer, str) or layer not in HOOK_LAYERS:
        raise UnsupportedHookCombinationError(f"unsupported hook layer: {layer!r}")
    if not isinstance(tier, str) or tier not in HOOK_TIERS:
        raise UnsupportedHookCombinationError(f"unsupported hook tier: {tier!r}")
    if block is not None and (not isinstance(block, str) or block not in BLOCK_LEVELS):
        raise UnsupportedHookCombinationError(
            f"invalid block level {block!r}; must be 'local', 'proxy', or omitted (no auto-pick)"
        )
    if tier == "observe" and block is not None:
        raise UnsupportedHookCombinationError("observe tier hooks cannot be blocking")
    if tier == "block" and block is None:
        raise UnsupportedHookCombinationError(
            "block tier requires explicit block='local' or block='proxy' (no auto-pick)"
        )
    if on_failure is not None and on_failure not in ON_FAILURE_MODES:
        raise UnsupportedHookCombinationError(f"invalid on_failure policy: {on_failure!r}")

    effective_failure = on_failure or ("fail_closed" if tier == "block" else "fail_open")

    if harness is not None:
        if not isinstance(harness, str) or harness not in CAPABILITY_TABLE:
            raise UnsupportedHookCombinationError(f"unknown harness: {harness!r}")
        cap = CAPABILITY_TABLE[harness][layer]
        if tier not in cap["tiers"]:
            raise UnsupportedHookCombinationError(
                f"harness {harness!r} does not support tier {tier!r} on layer {layer!r}"
            )
        if block is not None and block not in cap["block"]:
            raise UnsupportedHookCombinationError(
                f"harness {harness!r} does not support block={block!r} on layer {layer!r} "
                f"(supported: {list(cap['block'])})"
            )
    else:
        # Even without a specific harness, reject layer+block combos impossible on every harness.
        any_supports = any(
            block is None or block in CAPABILITY_TABLE[h][layer]["block"]
            for h in KNOWN_HARNESSES
        )
        if not any_supports:
            raise UnsupportedHookCombinationError(
                f"layer {layer!r} does not support block={block!r} on any harness"
            )

    return effective_failure


def supports_hook(
    harness: str,
    layer: str,
    tier: str,
    block: str | None = None,
) -> bool:
    try:
        validate_hook_spec(layer=layer, tier=tier, block=block, harness=harness)
        return True
    except UnsupportedHookCombinationError:
        return False


@dataclass(frozen=True)
class HookVerdictReceipt:
    hook_id: str
    layer: str
    tier: str
    block: str | None
    decision: str
    synthetic: bool = False
    reason_code: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)
    recorded_at_ms: int = field(default_factory=lambda: int(time.time() * 1000))

    def to_dict(self) -> dict[str, Any]:
        return {
            "hookId": self.hook_id,
            "layer": self.layer,
            "tier": self.tier,
            "block": self.block,
            "decision": self.decision,
            "synthetic": self.synthetic,
            "reasonCode": self.reason_code,
            "metadata": dict(self.metadata),
            "recordedAtMs": self.recorded_at_ms,
        }


@dataclass(frozen=True)
class ModelTrafficDecision:
    decision: str
    edits: tuple[dict[str, Any], ...] = ()
    strip_markers: tuple[str, ...] = ()
    metadata: Mapping[str, Any] = field(default_factory=dict)
    reason_code: str | None = None
    message: str | None = None
    synthetic: bool = False
    synthetic_body: Any = None

    @classmethod
    def pass_(cls) -> "ModelTrafficDecision":
        return cls(decision="pass")

    @classmethod
    def annotate(cls, metadata: Mapping[str, Any]) -> "ModelTrafficDecision":
        return cls(decision="annotate", metadata=dict(metadata))

    @classmethod
    def alter_request(
        cls,
        edits: list[dict[str, Any]],
        *,
        strip_markers: list[str] | None = None,
    ) -> "ModelTrafficDecision":
        return cls(
            decision="edit",
            edits=tuple(dict(e) for e in edits),
            strip_markers=tuple(strip_markers or ()),
        )

    @classmethod
    def block_api(cls, reason_code: str, message: str = "blocked by hook") -> "ModelTrafficDecision":
        return cls(decision="deny", reason_code=reason_code, message=message, synthetic=False)

    @classmethod
    def block_synthetic(cls, body: Any, reason_code: str = "synthetic_block") -> "ModelTrafficDecision":
        return cls(decision="synthetic", reason_code=reason_code, synthetic=True, synthetic_body=body)


@dataclass(frozen=True)
class HookRegistration:
    hook_id: str
    layer: str
    tier: str
    block: str | None
    harness: str | None
    on_failure: str
    callback: Callable[..., Any]
    requires_approval: bool

    def to_manifest_entry(self) -> dict[str, Any]:
        return {
            "hookId": self.hook_id,
            "layer": self.layer,
            "tier": self.tier,
            "block": self.block,
            "harness": self.harness,
            "onFailure": self.on_failure,
            "requiresApproval": self.requires_approval,
        }


class HookRegistry:
    """In-process registry for declarative SDK hooks (layers x tiers x block)."""

    def __init__(self) -> None:
        self._hooks: list[HookRegistration] = []

    def register(
        self,
        callback: Callable[..., Any],
        *,
        layer: str,
        tier: str,
        block: str | None = None,
        harness: str | None = None,
        on_failure: str | None = None,
        hook_id: str | None = None,
    ) -> HookRegistration:
        if not callable(callback):
            raise TypeError("hook callback must be callable")
        effective_failure = validate_hook_spec(
            layer=layer, tier=tier, block=block, harness=harness, on_failure=on_failure
        )
        hid = (hook_id or getattr(callback, "__name__", None) or f"hook_{len(self._hooks) + 1}").strip()
        if any(h.hook_id == hid for h in self._hooks):
            raise ValueError(f"duplicate hook_id: {hid!r}")
        reg = HookRegistration(
            hook_id=hid,
            layer=layer,
            tier=tier,
            block=block,
            harness=harness,
            on_failure=effective_failure,
            callback=callback,
            requires_approval=tier in ("alter", "block"),
        )
        self._hooks.append(reg)
        return reg

    def list(self, *, layer: str | None = None) -> list[HookRegistration]:
        if layer is None:
            return list(self._hooks)
        return [h for h in self._hooks if h.layer == layer]

    def clear(self) -> None:
        self._hooks.clear()

    def export_manifest(self) -> dict[str, Any]:
        return {
            "schemaVersion": 1,
            "hooks": [h.to_manifest_entry() for h in self._hooks],
            "capabilities": get_capabilities(),
        }


_default_registry = HookRegistry()


def hook(
    *,
    layer: str,
    tier: str,
    block: str | None = None,
    harness: str | None = None,
    on_failure: str | None = None,
    hook_id: str | None = None,
    registry: HookRegistry | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Register a declarative SDK hook for (layer, tier, block)."""
    target = registry if registry is not None else _default_registry
    # Fail fast at decorator creation even before wrapping.
    validate_hook_spec(layer=layer, tier=tier, block=block, harness=harness, on_failure=on_failure)

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        target.register(
            fn,
            layer=layer,
            tier=tier,
            block=block,
            harness=harness,
            on_failure=on_failure,
            hook_id=hook_id,
        )
        return fn

    return decorator


def bus_hook(*, tier: str = "observe", block: str | None = None, harness: str | None = None, on_failure: str | None = None, hook_id: str | None = None, registry: HookRegistry | None = None):
    return hook(layer="bus", tier=tier, block=block, harness=harness, on_failure=on_failure, hook_id=hook_id, registry=registry)


def tool_hook(*, tier: str = "observe", block: str | None = None, harness: str | None = None, on_failure: str | None = None, hook_id: str | None = None, registry: HookRegistry | None = None):
    return hook(layer="tool_calls", tier=tier, block=block, harness=harness, on_failure=on_failure, hook_id=hook_id, registry=registry)


def model_hook(*, tier: str = "observe", block: str | None = None, harness: str | None = None, on_failure: str | None = None, hook_id: str | None = None, registry: HookRegistry | None = None):
    return hook(layer="model_traffic", tier=tier, block=block, harness=harness, on_failure=on_failure, hook_id=hook_id, registry=registry)


def export_hook_manifest(registry: HookRegistry | None = None) -> dict[str, Any]:
    return (registry if registry is not None else _default_registry).export_manifest()


class ProxyHookClient:
    """Authenticated Control v1 client for @egregore/nexus-proxy model-traffic hooks.

    Uses HMAC-SHA256 Control v1 signing (X-Nexus-Control-Timestamp / Nonce / Direction / Signature)
    so SDK hooks can queue turn-scoped ephemeral injections (e.g. passive RAG), signal turn
    boundaries, and read applied/refused edit receipts without touching native transcripts.
    """

    def __init__(self, control_url: str, control_key: bytes, *, timeout_s: float = 10.0):
        if not isinstance(control_url, str) or not control_url.startswith(("http://127.0.0.1:", "http://localhost:")):
            raise ValueError("control_url must be a loopback http:// URL")
        if not isinstance(control_key, (bytes, bytearray)) or len(control_key) != 32:
            raise ValueError("control_key must be exactly 32 raw bytes")
        self._base = control_url.rstrip("/")
        self._key = bytes(control_key)
        self._timeout_s = float(timeout_s)

    def __repr__(self) -> str:
        return f"<ProxyHookClient base={self._base!r}>"

    def _signed_request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        raw = b"" if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
        ts = str(int(time.time() * 1000))
        nonce = secrets.token_hex(16)
        direction = "core-to-plugin"
        body_hash = hashlib.sha256(raw).hexdigest()
        canonical = f"v1\n{direction}\n{method}\n{path}\n{ts}\n{nonce}\n{body_hash}".encode("utf-8")
        sig = hmac.new(self._key, canonical, hashlib.sha256).hexdigest()
        req = urllib.request.Request(
            f"{self._base}{path}",
            data=raw if method != "GET" else None,
            method=method,
            headers={
                "Content-Type": "application/json",
                "X-Nexus-Control-Version": "1",
                "X-Nexus-Control-Direction": direction,
                "X-Nexus-Control-Timestamp": ts,
                "X-Nexus-Control-Nonce": nonce,
                "X-Nexus-Control-Signature": sig,
            },
        )
        with urllib.request.urlopen(req, timeout=self._timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def set_turn_boundary(
        self,
        *,
        binding_id: str,
        runtime_id: str,
        incarnation: int,
        turn_id: str,
        phase: str,
    ) -> dict[str, Any]:
        if phase not in ("start", "end"):
            raise ValueError("phase must be 'start' or 'end'")
        return self._signed_request(
            "POST",
            "/v1/turn-boundary",
            {
                "bindingId": binding_id,
                "runtimeId": runtime_id,
                "incarnation": int(incarnation),
                "turnId": turn_id,
                "phase": phase,
            },
        )

    def queue_turn_injection(
        self,
        *,
        edit_id: str,
        binding_id: str,
        turn_id: str,
        content: str,
        scope: str = "turn",
        expires_at_ms: int | None = None,
    ) -> dict[str, Any]:
        if scope not in ("turn", "once"):
            raise ValueError("scope must be 'turn' or 'once'")
        payload: dict[str, Any] = {
            "editId": edit_id,
            "bindingId": binding_id,
            "turnId": turn_id,
            "content": content,
            "scope": scope,
        }
        if expires_at_ms is not None:
            payload["expiresAtMs"] = int(expires_at_ms)
        return self._signed_request("POST", "/v1/injections", payload)

    def get_edit_receipt(self, *, binding_id: str, turn_id: str, edit_id: str) -> dict[str, Any]:
        return self._signed_request(
            "GET",
            f"/v1/receipts/{binding_id}/{turn_id}/{edit_id}",
        )


__all__ = [
    "BLOCK_LEVELS",
    "CAPABILITY_TABLE",
    "HOOK_LAYERS",
    "HOOK_TIERS",
    "KNOWN_HARNESSES",
    "ON_FAILURE_MODES",
    "HookRegistration",
    "HookRegistry",
    "HookVerdictReceipt",
    "ModelTrafficDecision",
    "ProxyHookClient",
    "UnsupportedHookCombinationError",
    "bus_hook",
    "export_hook_manifest",
    "get_capabilities",
    "hook",
    "model_hook",
    "supports_hook",
    "tool_hook",
    "validate_hook_spec",
]
