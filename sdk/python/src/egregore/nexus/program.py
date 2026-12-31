"""Verified OS-minted program identity and desktop operator proof client for Python.

Pure Python standard library (zero external dependencies; passes ``test_boundary.py``).
Mirrors ``sdk/javascript/src/program.mjs`` for ``local.system.mint``,
``local.system.gatewayToken``, and local operator signer proofs.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass, field
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import socket
import struct
import threading
import time
from typing import Any, Callable
from urllib.parse import urlsplit
import uuid

StatusReader = Callable[[dict[str, Any], int], dict[str, Any]]

DAEMON_IPC_PROTOCOL_VERSION = 1
MAX_IPC_FRAME_BYTES = 16 * 1024 * 1024
MAX_SIGNER_LINE_BYTES = 64 * 1024
DEFAULT_TIMEOUT_MS = 3000
GATEWAY_TOKEN_REFRESH_MARGIN_MS = 60_000
ENDPOINT_FILENAME = "daemon-ipc-endpoint.json"
SIGNER_SOCK_ENV = "NEXUS_OPERATOR_SIGNER_SOCK"
_ALLOWED_LENS_STORE_METHODS = frozenset({
    "lens.store.read",
    "lens.store.batch",
    "lens.store.receipt",
    "lens.store.changes",
})


class ProgramIdentityError(RuntimeError):
    """Error raised when program identity minting or token exchange fails."""

    def __init__(self, code: str = "unavailable", message: str | None = None) -> None:
        super().__init__(message or code)
        self.code = code
        self.reason = code


class OperatorSessionLockedError(ProgramIdentityError):
    """Raised when the operator login key is not unlocked in this session."""

    def __init__(self, message: str = "operator key not unlocked in this login session") -> None:
        super().__init__("operator_session_locked", message)


_cache_lock = threading.Lock()
_cache_generation = 0
_mint_cache: dict[tuple[str, str, str, str], ProgramIdentity] = {}
_token_cache: dict[tuple[str, str, str, str, str], GatewayToken] = {}
_inflight_locks: dict[tuple[Any, ...], threading.Lock] = {}


def clear_program_cache() -> None:
    """Clear all cached program mints and Gateway bootstrap tokens."""
    global _cache_generation
    with _cache_lock:
        _cache_generation += 1
        _mint_cache.clear()
        _token_cache.clear()


def _key_lock(key: tuple[Any, ...]) -> threading.Lock:
    with _cache_lock:
        lock = _inflight_locks.get(key)
        if lock is None:
            lock = threading.Lock()
            _inflight_locks[key] = lock
        return lock


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and len(value) > 0 and value.strip() == value


def _resolve_nexus_home(nexus_home: str | os.PathLike[str] | None) -> str:
    raw = str(nexus_home) if nexus_home is not None else os.environ.get("NEXUS_HOME") or str(Path.home() / ".nexus")
    return os.path.abspath(raw)


def _read_endpoint(home: str) -> dict[str, Any]:
    file_path = os.path.join(home, ENDPOINT_FILENAME)
    try:
        raw = Path(file_path).read_text(encoding="utf-8")
    except OSError as exc:
        raise ProgramIdentityError("unavailable", f"cannot read daemon IPC endpoint at {file_path}: {exc}") from exc
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise ProgramIdentityError("invalid_response", f"invalid endpoint JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ProgramIdentityError("invalid_response", "endpoint JSON is not an object")
    for field in ("path", "token", "daemonBootId"):
        if not _nonempty_str(data.get(field)):
            raise ProgramIdentityError("invalid_response", "endpoint JSON missing required fields")
    return data


def _normalize_origin(origin: str) -> str:
    if not isinstance(origin, str) or not origin or any(ch.isspace() for ch in origin) or "\\" in origin:
        raise ProgramIdentityError("invalid_response", "invalid origin")
    try:
        parsed = urlsplit(origin)
        port = parsed.port
    except ValueError as exc:
        raise ProgramIdentityError("invalid_response", f"invalid origin: {origin}") from exc
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ProgramIdentityError("invalid_response", f"invalid origin: {origin}")
    host = parsed.hostname
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    default_port = 80 if parsed.scheme == "http" else 443
    netloc = host if (port is None or port == default_port) else f"{host}:{port}"
    canonical = f"{parsed.scheme}://{netloc}"
    if origin != canonical and origin != f"{canonical}/":
        raise ProgramIdentityError("invalid_response", f"invalid origin: {origin}")
    return canonical


def _classify_daemon_error(err_obj: dict[str, Any]) -> ProgramIdentityError:
    msg = str(err_obj.get("message") or "").strip()
    lower = msg.lower()
    if "revoked" in lower:
        return ProgramIdentityError("revoked", msg or "revoked")
    if "client key is not registered" in lower:
        return ProgramIdentityError("wrong_boot", msg or "session_rotated")
    if "not registered" in lower:
        return ProgramIdentityError("not_registered", msg or "not_registered")
    if "operator key not unlocked" in lower or "operator_session_locked" in lower:
        return OperatorSessionLockedError(msg or "operator key not unlocked in this login session")
    if "wrong_boot" in lower or ("boot" in lower and "mismatch" in lower):
        return ProgramIdentityError("wrong_boot", msg or "wrong_boot")
    if "delegation" in lower:
        return ProgramIdentityError("delegation_missing", msg or "delegation_missing")
    if err_obj.get("code") == -32004:
        return ProgramIdentityError("delegation_missing", msg or "forbidden")
    return ProgramIdentityError("unavailable", msg or "daemon IPC error")


class DaemonIpcStructuredError(RuntimeError):
    """Structured JSON-RPC error preserved when ``structured_errors=True``."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.data = data


def _recv_exact(sock: socket.socket, count: int) -> bytes:
    chunks: list[bytes] = []
    remaining = count
    while remaining > 0:
        part = sock.recv(remaining)
        if not part:
            raise ProgramIdentityError("unavailable", "daemon IPC connection closed unexpectedly")
        chunks.append(part)
        remaining -= len(part)
    return b"".join(chunks)


def _daemon_ipc_query(
    endpoint: dict[str, Any],
    method: str,
    params: dict[str, Any],
    *,
    structured_errors: bool = False,
    caller: dict[str, Any] | None = None,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> dict[str, Any]:
    if not hasattr(socket, "AF_UNIX"):
        raise ProgramIdentityError("unavailable", "Unix domain sockets are unavailable on this platform")
    frame: dict[str, Any] = {
        "version": DAEMON_IPC_PROTOCOL_VERSION,
        "token": endpoint["token"],
        "requestId": f"sdk-prog-{uuid.uuid4().hex}",
        "call": {"mode": "query", "method": method, "params": params},
    }
    if caller is not None:
        frame["caller"] = caller
    payload = json.dumps(frame, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(payload) > MAX_IPC_FRAME_BYTES:
        raise ProgramIdentityError("invalid_response", "IPC request exceeds maximum frame size")
    packet = struct.pack(">I", len(payload)) + payload
    timeout_s = max(0.001, float(timeout_ms) / 1000.0)

    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(timeout_s)
            sock.connect(endpoint["path"])
            sock.sendall(packet)
            header = _recv_exact(sock, 4)
            (resp_len,) = struct.unpack(">I", header)
            if resp_len == 0 or resp_len > MAX_IPC_FRAME_BYTES:
                raise ProgramIdentityError("invalid_response", "invalid IPC response length")
            body = _recv_exact(sock, resp_len).decode("utf-8")
    except ProgramIdentityError:
        raise
    except TimeoutError as exc:
        raise ProgramIdentityError("unavailable", "daemon IPC request timed out") from exc
    except UnicodeDecodeError as exc:
        raise ProgramIdentityError("invalid_response", f"invalid IPC response UTF-8: {exc}") from exc
    except OSError as exc:
        raise ProgramIdentityError("unavailable", f"daemon IPC socket error: {exc}") from exc

    try:
        resp = json.loads(body)
    except ValueError as exc:
        raise ProgramIdentityError("invalid_response", f"invalid IPC response JSON: {exc}") from exc
    if not isinstance(resp, dict):
        raise ProgramIdentityError("invalid_response", "IPC response is not an object")
    if resp.get("error"):
        err_obj = resp["error"]
        if (
            structured_errors
            and isinstance(err_obj, dict)
            and type(err_obj.get("code")) is int
            and isinstance(err_obj.get("message"), str)
        ):
            raise DaemonIpcStructuredError(err_obj["code"], err_obj["message"], err_obj.get("data"))
        raise _classify_daemon_error(err_obj if isinstance(err_obj, dict) else {})
    result = resp.get("result")
    if not isinstance(result, dict):
        raise ProgramIdentityError("invalid_response", "IPC result is not an object")
    return result


def _normalize_canonical_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, str, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ProgramIdentityError("invalid_response", "non-finite number is not valid canonical JSON")
        return int(value) if value.is_integer() else value
    if isinstance(value, (list, tuple)):
        return [_normalize_canonical_value(item) for item in value]
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise ProgramIdentityError("invalid_response", "canonical JSON object keys must be strings")
            out[k] = _normalize_canonical_value(v)
        return out
    raise ProgramIdentityError("invalid_response", f"unsupported canonical JSON value type: {type(value).__name__}")


def _canonical_json(value: Any) -> str:
    return json.dumps(
        _normalize_canonical_value(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def canonical_target_digest(target: Any) -> str:
    """Return the SHA-256 hex digest of a canonical JSON target descriptor."""
    return hashlib.sha256(_canonical_json(target).encode("utf-8")).hexdigest()


def encode_operator_proof(proof: dict[str, Any]) -> str:
    """Encode a signed operator proof object as unpadded base64url canonical JSON."""
    raw = _canonical_json(proof).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


@dataclass(frozen=True)
class GatewayToken:
    """Short-lived program Gateway bearer token returned by ``local.system.gatewayToken``."""

    token: str = field(repr=False)
    origin: str | None
    name: str
    agent_id: str
    session_id: str
    kind: str
    tier: str
    daemon_boot_id: str
    delegation_scope: str | None
    operator_session_unlocked: bool
    operator_login_epoch: str | None
    enforce_operator_login_proof: bool
    content_changed: bool
    expires_at: int


@dataclass(frozen=True)
class ProgramIdentity:
    """OS-verified system identity minted by ``local.system.mint``."""

    agent_id: str
    name: str
    kind: str
    tier: str
    session_id: str
    mint_id: str
    mint_hash: str
    client_key: str = field(repr=False)
    daemon_boot_id: str
    credential: str | None = field(repr=False)
    delegation_scope: str | None
    delegated_from: str | None
    delegation_chain: tuple[str, ...]
    parent_name: str | None
    registered_by: str | None
    delegation_drop_reason: str | None
    status: str
    operator_session_unlocked: bool
    operator_login_epoch: str | None
    enforce_operator_login_proof: bool
    content_changed: bool
    registration_mode: str
    project: str
    nexus_home: str

    def daemon_ipc_caller(self, project: str | None = None) -> dict[str, Any]:
        """Return the ``caller`` envelope for authenticated daemon IPC calls."""
        return {
            "name": self.name,
            "project": project or self.project or "default",
            "agentId": self.agent_id,
            "sessionId": self.session_id,
            "runtimeId": self.session_id,
            "kind": "system",
            "tier": "system",
            "locality": "local",
            "clientKey": self.client_key,
        }

    def lens_store_query_sync(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        """Execute an authenticated ``lens.store.*`` query bound to this daemon boot."""
        if method not in _ALLOWED_LENS_STORE_METHODS:
            raise ProgramIdentityError("invalid_request", "unknown Lens store method")
        endpoint = _read_endpoint(self.nexus_home)
        if endpoint["daemonBootId"] != self.daemon_boot_id:
            raise ProgramIdentityError("wrong_boot", "daemon restarted since program mint")
        timeout_ms = 30_000 if method == "lens.store.changes" else DEFAULT_TIMEOUT_MS
        answer = _daemon_ipc_query(
            endpoint,
            method,
            params,
            caller=self.daemon_ipc_caller(),
            structured_errors=True,
            timeout_ms=timeout_ms,
        )
        if _read_endpoint(self.nexus_home)["daemonBootId"] != self.daemon_boot_id:
            raise ProgramIdentityError("wrong_boot", "daemon restarted during Lens store request")
        return answer

    async def lens_store_query(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        """Async wrapper around :meth:`lens_store_query_sync`."""
        return await asyncio.to_thread(self.lens_store_query_sync, method, params)

    def gateway_token_sync(
        self,
        origin: str | None = None,
        *,
        force_refresh: bool = False,
        ttl_ms: int | None = None,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        status_reader: StatusReader | None = None,
    ) -> GatewayToken:
        """Obtain (or reuse cached) ``local.system.gatewayToken`` bearer for this mint."""
        normalized_origin = _normalize_origin(origin) if origin is not None else None
        cache_key = (
            self.nexus_home,
            self.agent_id,
            self.session_id,
            self.daemon_boot_id,
            normalized_origin or "",
        )
        lock = _key_lock(("token", cache_key))
        with lock:
            now_ms = int(time.time() * 1000)
            endpoint = _read_endpoint(self.nexus_home)
            if endpoint["daemonBootId"] != self.daemon_boot_id:
                raise ProgramIdentityError("wrong_boot", "daemon restarted since program mint")
            if not _cached_mint_matches_live_state(self, endpoint, self.daemon_boot_id, timeout_ms, status_reader):
                with _cache_lock:
                    stale = [k for k in _token_cache if k[2] == self.session_id]
                    for k in stale:
                        _token_cache.pop(k, None)
                raise ProgramIdentityError("wrong_boot", "operator login epoch changed; reconnect program identity")
            if not force_refresh:
                with _cache_lock:
                    cached = _token_cache.get(cache_key)
                if cached is not None and cached.expires_at - GATEWAY_TOKEN_REFRESH_MARGIN_MS > now_ms:
                    return cached

            with _cache_lock:
                gen = _cache_generation
            params: dict[str, Any] = {}
            if normalized_origin is not None:
                params["origin"] = normalized_origin
            if ttl_ms is not None:
                params["ttlMs"] = int(ttl_ms)
            result = _daemon_ipc_query(
                endpoint,
                "local.system.gatewayToken",
                params,
                caller=self.daemon_ipc_caller(),
                timeout_ms=timeout_ms,
            )
            for field in ("token", "agentId", "name", "kind", "tier", "sessionId", "daemonBootId"):
                if not _nonempty_str(result.get(field)):
                    raise ProgramIdentityError("invalid_response", f"gatewayToken missing {field}")
            expires_at = result.get("expiresAt")
            if type(expires_at) is not int:
                raise ProgramIdentityError("invalid_response", "gatewayToken missing integer expiresAt")
            if result["daemonBootId"] != self.daemon_boot_id:
                raise ProgramIdentityError("wrong_boot", "gatewayToken boot mismatch")
            if normalized_origin is not None and result.get("origin") != normalized_origin:
                raise ProgramIdentityError("invalid_response", "gatewayToken origin mismatch")

            token_obj = GatewayToken(
                token=result["token"],
                origin=result["origin"] if isinstance(result.get("origin"), str) else None,
                name=result["name"],
                agent_id=result["agentId"],
                session_id=result["sessionId"],
                kind=result["kind"],
                tier=result["tier"],
                daemon_boot_id=result["daemonBootId"],
                delegation_scope=result["delegationScope"] if isinstance(result.get("delegationScope"), str) else None,
                operator_session_unlocked=bool(result.get("operatorSessionUnlocked")),
                operator_login_epoch=(
                    result["operatorLoginEpoch"] if isinstance(result.get("operatorLoginEpoch"), str) else None
                ),
                enforce_operator_login_proof=bool(result.get("enforceOperatorLoginProof")),
                content_changed=bool(result.get("contentChanged")),
                expires_at=expires_at,
            )
            with _cache_lock:
                if _cache_generation == gen:
                    _token_cache[cache_key] = token_obj
            return token_obj

    async def gateway_token(
        self,
        origin: str | None = None,
        *,
        force_refresh: bool = False,
        ttl_ms: int | None = None,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        status_reader: StatusReader | None = None,
    ) -> GatewayToken:
        """Async wrapper around :meth:`gateway_token_sync`."""
        return await asyncio.to_thread(
            self.gateway_token_sync,
            origin=origin,
            force_refresh=force_refresh,
            ttl_ms=ttl_ms,
            timeout_ms=timeout_ms,
            status_reader=status_reader,
        )


def _read_live_login_epoch(
    endpoint: dict[str, Any], timeout_ms: int, status_reader: StatusReader | None,
) -> dict[str, Any] | None:
    if status_reader is None:
        try:
            res = _daemon_ipc_query(endpoint, "local.operator.session.status", {}, timeout_ms=timeout_ms)
        except ProgramIdentityError:
            return None
    else:
        # An enrolled desktop must never retry unsigned or treat a failed
        # signed read as permission to reuse a cached mint or token.
        res = status_reader(dict(endpoint), timeout_ms)
        if (not isinstance(res, dict)
                or not isinstance(res.get("unlocked"), bool)
                or not isinstance(res.get("enforceOperatorLoginProof"), bool)
                or "operatorLoginEpoch" not in res
                or not isinstance(res["operatorLoginEpoch"], (str, type(None)))):
            raise ProgramIdentityError("invalid_response", "invalid signed login status")
    if not isinstance(res.get("unlocked"), bool):
        return None
    return {
        "unlocked": res["unlocked"],
        "epoch": res["operatorLoginEpoch"] if isinstance(res.get("operatorLoginEpoch"), str) else None,
        "enforceLoginProof": bool(res.get("enforceOperatorLoginProof")),
    }


def _cached_mint_matches_live_state(
    cached: ProgramIdentity,
    endpoint: dict[str, Any],
    boot_id: str,
    timeout_ms: int,
    status_reader: StatusReader | None,
) -> bool:
    if cached.daemon_boot_id != boot_id:
        return False
    live = _read_live_login_epoch(endpoint, timeout_ms, status_reader)
    if live is None:
        return True
    return (
        cached.operator_session_unlocked == live["unlocked"]
        and cached.operator_login_epoch == live["epoch"]
        and bool(cached.enforce_operator_login_proof) == live["enforceLoginProof"]
    )


def connect_program_sync(
    name: str | None = None,
    *,
    child: str | None = None,
    nexus_home: str | os.PathLike[str] | None = None,
    project: str = "default",
    force_refresh: bool = False,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
    status_reader: StatusReader | None = None,
) -> ProgramIdentity:
    """Mint (or reuse cached) OS-verified system identity via ``local.system.mint``.

    Enrolled callers pass status_reader(endpoint, timeout_ms) here and to
    gateway_token_sync. It returns the signed local.operator.session.status
    query result or raises. Neither cache retains the callback.
    """
    home = _resolve_nexus_home(nexus_home)
    cache_key = (home, name or "", child or "", project)
    lock = _key_lock(("mint", cache_key))
    with lock:
        endpoint = _read_endpoint(home)
        boot_id = endpoint["daemonBootId"]
        if not force_refresh:
            with _cache_lock:
                cached = _mint_cache.get(cache_key)
            if cached is not None and _cached_mint_matches_live_state(cached, endpoint, boot_id, timeout_ms, status_reader):
                return cached

        with _cache_lock:
            gen = _cache_generation
        params: dict[str, Any] = {"project": project}
        if name is not None:
            params["name"] = name
        if child is not None:
            params["child"] = child
        result = _daemon_ipc_query(endpoint, "local.system.mint", params, timeout_ms=timeout_ms)
        for field in ("agentId", "name", "kind", "tier", "sessionId", "mintId", "mintHash", "clientKey", "daemonBootId"):
            if not _nonempty_str(result.get(field)):
                raise ProgramIdentityError("invalid_response", f"mint response missing {field}")
        if result["kind"] != "system" or result["tier"] != "system":
            raise ProgramIdentityError("invalid_response", "mint response must be kind=system, tier=system")
        if result["daemonBootId"] != boot_id:
            raise ProgramIdentityError("wrong_boot", "mint daemonBootId mismatch")

        delegation_scope = result["delegationScope"] if isinstance(result.get("delegationScope"), str) else None
        raw_chain = result.get("delegationChain")
        delegation_chain = tuple(item for item in raw_chain if isinstance(item, str)) if isinstance(raw_chain, list) else ()
        identity = ProgramIdentity(
            agent_id=result["agentId"],
            name=result["name"],
            kind=result["kind"],
            tier=result["tier"],
            session_id=result["sessionId"],
            mint_id=result["mintId"],
            mint_hash=result["mintHash"],
            client_key=result["clientKey"],
            daemon_boot_id=result["daemonBootId"],
            credential=result["credential"] if _nonempty_str(result.get("credential")) else None,
            delegation_scope=delegation_scope,
            delegated_from=result["delegatedFrom"] if isinstance(result.get("delegatedFrom"), str) else None,
            delegation_chain=delegation_chain,
            parent_name=result["parentName"] if isinstance(result.get("parentName"), str) else None,
            registered_by=result["registeredBy"] if isinstance(result.get("registeredBy"), str) else None,
            delegation_drop_reason=(
                result["delegationDropReason"] if isinstance(result.get("delegationDropReason"), str) else None
            ),
            status=result["status"] if isinstance(result.get("status"), str) else ("registered" if delegation_scope else "plain"),
            operator_session_unlocked=bool(result.get("operatorSessionUnlocked")),
            operator_login_epoch=(
                result["operatorLoginEpoch"] if isinstance(result.get("operatorLoginEpoch"), str) else None
            ),
            enforce_operator_login_proof=bool(result.get("enforceOperatorLoginProof")),
            content_changed=bool(result.get("contentChanged")),
            registration_mode=result["registrationMode"] if isinstance(result.get("registrationMode"), str) else "auto",
            project=project,
            nexus_home=home,
        )
        with _cache_lock:
            if _cache_generation == gen:
                prev = _mint_cache.get(cache_key)
                _mint_cache[cache_key] = identity
                if prev is not None and prev.session_id != identity.session_id:
                    stale = [k for k in _token_cache if k[2] == prev.session_id]
                    for k in stale:
                        _token_cache.pop(k, None)
        return identity


async def connect_program(
    name: str | None = None,
    *,
    child: str | None = None,
    nexus_home: str | os.PathLike[str] | None = None,
    project: str = "default",
    force_refresh: bool = False,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
    status_reader: StatusReader | None = None,
) -> ProgramIdentity:
    """Async wrapper around :func:`connect_program_sync`."""
    return await asyncio.to_thread(
        connect_program_sync,
        name=name,
        child=child,
        nexus_home=nexus_home,
        project=project,
        force_refresh=force_refresh,
        timeout_ms=timeout_ms,
        status_reader=status_reader,
    )


def discover_operator_signer_socket(signer_socket: str | os.PathLike[str] | None = None) -> str | None:
    """Locate the active per-login operator signer Unix socket, or ``None``."""
    if signer_socket is not None:
        path_str = str(signer_socket)
        return path_str if os.path.exists(path_str) else None
    env_sock = os.environ.get(SIGNER_SOCK_ENV)
    if env_sock:
        return env_sock if os.path.exists(env_sock) else None
    uid = os.getuid() if hasattr(os, "getuid") else 0
    root_sock = f"/run/nexus-operator-signer/{uid}.sock"
    if os.path.exists(root_sock):
        return root_sock
    xdg = os.environ.get("XDG_RUNTIME_DIR")
    if xdg:
        user_sock = os.path.join(xdg, "nexus-operator-signer.sock")
        if os.path.exists(user_sock):
            return user_sock
    fallback = f"/run/user/{uid}/nexus-operator-signer.sock"
    if os.path.exists(fallback):
        return fallback
    return None


def sign_operator_action_proof_sync(
    *,
    action: str,
    daemon_boot_id: str,
    carrier_agent_id: str,
    target_digest: str,
    body_sha256: str,
    signer_socket: str | os.PathLike[str] | None = None,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> dict[str, Any]:
    """Request a signed desktop operator action proof over the local signer socket."""
    for label, val in (
        ("action", action),
        ("daemon_boot_id", daemon_boot_id),
        ("carrier_agent_id", carrier_agent_id),
        ("target_digest", target_digest),
        ("body_sha256", body_sha256),
    ):
        if not _nonempty_str(val):
            raise ProgramIdentityError("invalid_response", f"{label} must be a non-empty string")
    if not hasattr(socket, "AF_UNIX"):
        raise OperatorSessionLockedError()
    sock_path = discover_operator_signer_socket(signer_socket)
    if not sock_path:
        raise OperatorSessionLockedError()

    nonce = secrets.token_hex(16)
    line = (
        json.dumps(
            {
                "version": 1,
                "action": action,
                "daemonBootId": daemon_boot_id,
                "carrierAgentId": carrier_agent_id,
                "targetDigest": target_digest,
                "bodySha256": body_sha256,
                "nonce": nonce,
            },
            separators=(",", ":"),
            ensure_ascii=False,
        )
        + "\n"
    ).encode("utf-8")

    timeout_s = max(0.001, float(timeout_ms) / 1000.0)
    buf = bytearray()
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(timeout_s)
            sock.connect(sock_path)
            sock.sendall(line)
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_SIGNER_LINE_BYTES:
                    raise ProgramIdentityError("invalid_response", "signer response exceeded limit")
                if b"\n" in chunk:
                    break
    except ProgramIdentityError:
        raise
    except (OSError, TimeoutError) as exc:
        raise OperatorSessionLockedError() from exc

    raw_line = bytes(buf).split(b"\n", 1)[0].strip()
    if not raw_line:
        raise OperatorSessionLockedError()
    try:
        resp = json.loads(raw_line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProgramIdentityError("invalid_response", f"invalid signer response: {exc}") from exc
    if not isinstance(resp, dict) or resp.get("ok") is not True:
        code = str((resp or {}).get("code") or "").lower() if isinstance(resp, dict) else ""
        err_msg = str((resp or {}).get("error") or (resp or {}).get("message") or "") if isinstance(resp, dict) else ""
        if "locked" in code or "locked" in err_msg.lower() or "unavailable" in code:
            raise OperatorSessionLockedError(err_msg or "operator key not unlocked in this login session")
        raise ProgramIdentityError(code or "invalid_response", err_msg or "signer refused request")
    proof = resp.get("proof")
    if not isinstance(proof, dict):
        raise ProgramIdentityError("invalid_response", "signer response missing proof object")
    expected = {
        "daemonBootId": daemon_boot_id,
        "action": action,
        "carrierAgentId": carrier_agent_id,
        "targetDigest": target_digest,
        "bodySha256": body_sha256,
        "nonce": nonce,
    }
    for field, expected_val in expected.items():
        if proof.get(field) != expected_val:
            raise ProgramIdentityError("invalid_response", f"signer proof field '{field}' mismatch")
    return proof


def sign_operator_action_sync(
    *,
    action: str,
    daemon_boot_id: str,
    carrier_agent_id: str,
    target_digest: str,
    body_sha256: str,
    signer_socket: str | os.PathLike[str] | None = None,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> str:
    """Sign an operator action proof and return its base64url header encoding."""
    proof = sign_operator_action_proof_sync(
        action=action,
        daemon_boot_id=daemon_boot_id,
        carrier_agent_id=carrier_agent_id,
        target_digest=target_digest,
        body_sha256=body_sha256,
        signer_socket=signer_socket,
        timeout_ms=timeout_ms,
    )
    return encode_operator_proof(proof)


async def sign_operator_action_proof(
    *,
    action: str,
    daemon_boot_id: str,
    carrier_agent_id: str,
    target_digest: str,
    body_sha256: str,
    signer_socket: str | os.PathLike[str] | None = None,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> dict[str, Any]:
    """Async wrapper around :func:`sign_operator_action_proof_sync`."""
    return await asyncio.to_thread(
        sign_operator_action_proof_sync,
        action=action,
        daemon_boot_id=daemon_boot_id,
        carrier_agent_id=carrier_agent_id,
        target_digest=target_digest,
        body_sha256=body_sha256,
        signer_socket=signer_socket,
        timeout_ms=timeout_ms,
    )


async def sign_operator_action(
    *,
    action: str,
    daemon_boot_id: str,
    carrier_agent_id: str,
    target_digest: str,
    body_sha256: str,
    signer_socket: str | os.PathLike[str] | None = None,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> str:
    """Async wrapper around :func:`sign_operator_action_sync`."""
    return await asyncio.to_thread(
        sign_operator_action_sync,
        action=action,
        daemon_boot_id=daemon_boot_id,
        carrier_agent_id=carrier_agent_id,
        target_digest=target_digest,
        body_sha256=body_sha256,
        signer_socket=signer_socket,
        timeout_ms=timeout_ms,
    )


__all__ = [
    "DaemonIpcStructuredError",
    "GatewayToken",
    "OperatorSessionLockedError",
    "ProgramIdentity",
    "ProgramIdentityError",
    "canonical_target_digest",
    "clear_program_cache",
    "connect_program",
    "connect_program_sync",
    "discover_operator_signer_socket",
    "encode_operator_proof",
    "sign_operator_action",
    "sign_operator_action_proof",
    "sign_operator_action_proof_sync",
    "sign_operator_action_sync",
]
