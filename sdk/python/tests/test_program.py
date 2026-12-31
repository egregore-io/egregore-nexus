import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import tempfile
import threading
import time
import unittest

from egregore.nexus.program import (
    DaemonIpcStructuredError,
    OperatorSessionLockedError,
    ProgramIdentityError,
    canonical_target_digest,
    clear_program_cache,
    connect_program,
    connect_program_sync,
    discover_operator_signer_socket,
    encode_operator_proof,
    sign_operator_action_proof_sync,
    sign_operator_action_sync,
)


def _recv_exact(conn: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        part = conn.recv(n - len(buf))
        if not part:
            raise ConnectionError("eof")
        buf.extend(part)
    return bytes(buf)


class _MockDaemon:
    def __init__(self, tmpdir: str, handler):
        self.path = os.path.join(tmpdir, "ipc.sock")
        self.endpoint_path = os.path.join(tmpdir, "daemon-ipc-endpoint.json")
        self.handler = handler
        self.requests = []
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.bind(self.path)
        self._sock.listen(16)
        self._sock.settimeout(0.1)
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def write_endpoint(self, boot_id: str, token: str = "tok_ep"):
        Path(self.endpoint_path).write_text(
            json.dumps({"path": self.path, "token": token, "daemonBootId": boot_id}),
            encoding="utf-8",
        )

    def start(self):
        self._thread.start()

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self._sock.close()

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with conn:
                try:
                    (length,) = struct.unpack(">I", _recv_exact(conn, 4))
                    frame = json.loads(_recv_exact(conn, length).decode("utf-8"))
                    self.requests.append(frame)
                    reply = self.handler(frame)
                    raw = json.dumps(reply).encode("utf-8")
                    conn.sendall(struct.pack(">I", len(raw)) + raw)
                except Exception:
                    continue


class _MockSigner:
    def __init__(self, tmpdir: str, handler):
        self.path = os.path.join(tmpdir, "signer.sock")
        self.handler = handler
        self.requests = []
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.bind(self.path)
        self._sock.listen(8)
        self._sock.settimeout(0.1)
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def start(self):
        self._thread.start()

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self._sock.close()

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with conn:
                try:
                    buf = bytearray()
                    while b"\n" not in buf:
                        chunk = conn.recv(4096)
                        if not chunk:
                            break
                        buf.extend(chunk)
                    req = json.loads(bytes(buf).split(b"\n", 1)[0].decode("utf-8"))
                    self.requests.append(req)
                    reply = self.handler(req)
                    conn.sendall((json.dumps(reply) + "\n").encode("utf-8"))
                except Exception:
                    continue


class ProgramIdentityTests(unittest.TestCase):
    def setUp(self):
        clear_program_cache()

    def tearDown(self):
        clear_program_cache()

    def test_mint_cache_epoch_invalidation_and_gateway_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = {"boot": "boot-1", "unlocked": False, "epoch": None, "session": "s_sys_1", "mints": 0, "tokens": 0}

            def handle(frame):
                method = frame["call"]["method"]
                params = frame["call"]["params"]
                if method == "local.system.mint":
                    state["mints"] += 1
                    time.sleep(0.02)
                    return {
                        "result": {
                            "agentId": "a_prog_1",
                            "name": params.get("name", "sample"),
                            "kind": "system",
                            "tier": "system",
                            "sessionId": state["session"],
                            "mintId": "mint_1",
                            "mintHash": "hash_1",
                            "clientKey": "ck_1",
                            "credential": "cred_secret",
                            "delegationScope": "full_operator",
                            "delegatedFrom": "local-operator",
                            "delegationChain": ["local-operator", "sample"],
                            "operatorSessionUnlocked": state["unlocked"],
                            "operatorLoginEpoch": state["epoch"],
                            "enforceOperatorLoginProof": False,
                            "contentChanged": False,
                            "registrationMode": "manual",
                            "daemonBootId": state["boot"],
                        }
                    }
                if method == "local.operator.session.status":
                    return {
                        "result": {
                            "unlocked": state["unlocked"],
                            "operatorLoginEpoch": state["epoch"],
                            "enforceOperatorLoginProof": False,
                        }
                    }
                if method == "local.system.gatewayToken":
                    state["tokens"] += 1
                    return {
                        "result": {
                            "token": f"nx_sys_{state['tokens']}",
                            "origin": params.get("origin"),
                            "agentId": "a_prog_1",
                            "name": "sample",
                            "kind": "system",
                            "tier": "system",
                            "sessionId": state["session"],
                            "delegationScope": "full_operator",
                            "operatorSessionUnlocked": state["unlocked"],
                            "operatorLoginEpoch": state["epoch"],
                            "enforceOperatorLoginProof": False,
                            "contentChanged": False,
                            "daemonBootId": state["boot"],
                            "expiresAt": int(time.time() * 1000) + 900_000,
                        }
                    }
                if method == "lens.store.read":
                    return {"result": {"ok": True}}
                return {"error": {"code": -32601, "message": "unknown"}}

            daemon = _MockDaemon(tmp, handle)
            daemon.write_endpoint("boot-1")
            daemon.start()
            try:
                # Concurrent mint calls coalesce into a single IPC request.
                results = []
                threads = [
                    threading.Thread(
                        target=lambda: results.append(connect_program_sync(name="sample", nexus_home=tmp))
                    )
                    for _ in range(4)
                ]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=5)
                self.assertEqual(len(results), 4)
                self.assertEqual(state["mints"], 1)
                ident = results[0]
                self.assertEqual(ident.agent_id, "a_prog_1")
                self.assertEqual(ident.credential, "cred_secret")
                self.assertEqual(ident.delegation_scope, "full_operator")
                self.assertEqual(ident.delegation_chain, ("local-operator", "sample"))
                # Secrets must be redacted from default dataclass repr.
                self.assertNotIn("cred_secret", repr(ident))
                self.assertNotIn("ck_1", repr(ident))

                # Cached gateway token is reused for the same origin (positional and keyword).
                t1 = ident.gateway_token_sync("http://127.0.0.1:4100/")
                t2 = ident.gateway_token_sync(origin="http://127.0.0.1:4100")
                self.assertEqual(t1.token, t2.token)
                self.assertEqual(t1.origin, "http://127.0.0.1:4100")
                self.assertEqual(state["tokens"], 1)
                self.assertNotIn(t1.token, repr(t1))

                checks = []

                def read_status(endpoint, timeout_ms):
                    checks.append((endpoint["daemonBootId"], timeout_ms))
                    return {"unlocked": state["unlocked"], "operatorLoginEpoch": state["epoch"],
                            "enforceOperatorLoginProof": False}

                before = len(daemon.requests)
                desktop = asyncio.run(connect_program("sample", nexus_home=tmp, timeout_ms=500,
                                                      status_reader=read_status))
                token = asyncio.run(desktop.gateway_token(t1.origin, timeout_ms=501, status_reader=read_status))
                self.assertEqual(token.token, t1.token)
                self.assertEqual(checks, [("boot-1", 500), ("boot-1", 501)])
                with self.assertRaises(ProgramIdentityError):
                    desktop.gateway_token_sync(t1.origin, status_reader=lambda *_: {})
                self.assertEqual(len(daemon.requests), before)

                # Invalid origin rejected before IPC.
                with self.assertRaises(ProgramIdentityError):
                    ident.gateway_token_sync(origin="http://127.0.0.1:4100/path")
                with self.assertRaises(ProgramIdentityError):
                    ident.gateway_token_sync(origin="http://user:pw@127.0.0.1:4100")

                # Same-boot login epoch change rejects stale token reuse on retained identity.
                state["unlocked"] = True
                state["epoch"] = "epoch-2"
                state["session"] = "s_sys_2"
                with self.assertRaises(ProgramIdentityError) as ctx:
                    ident.gateway_token_sync("http://127.0.0.1:4100")
                self.assertEqual(ctx.exception.code, "wrong_boot")
                self.assertEqual(state["tokens"], 1)

                ident2 = connect_program_sync("sample", nexus_home=tmp)
                self.assertEqual(state["mints"], 2)
                self.assertEqual(ident2.session_id, "s_sys_2")
                self.assertTrue(ident2.operator_session_unlocked)
                t3 = ident2.gateway_token_sync(origin="http://127.0.0.1:4100")
                self.assertNotEqual(t3.token, t1.token)

                # clear_program_cache during an in-flight mint must not let it repopulate the cache.
                entered = threading.Event()
                orig_mints = state["mints"]
                orig_handle = daemon.handler

                def slow_mint(frame):
                    if frame["call"]["method"] == "local.system.mint":
                        entered.set()
                        time.sleep(0.05)
                    return orig_handle(frame)

                daemon.handler = slow_mint
                holder = []
                t = threading.Thread(
                    target=lambda: holder.append(
                        connect_program_sync("sample", nexus_home=tmp, force_refresh=True)
                    )
                )
                t.start()
                self.assertTrue(entered.wait(timeout=2))
                clear_program_cache()
                t.join(timeout=5)
                self.assertEqual(len(holder), 1)
                self.assertEqual(state["mints"], orig_mints + 1)
                daemon.handler = orig_handle
                connect_program_sync("sample", nexus_home=tmp)
                self.assertEqual(state["mints"], orig_mints + 2)

                # Boot change fails closed on old mint object.
                daemon.write_endpoint("boot-2")
                with self.assertRaises(ProgramIdentityError) as ctx:
                    ident2.gateway_token_sync(origin="http://127.0.0.1:4100")
                self.assertEqual(ctx.exception.code, "wrong_boot")
                with self.assertRaises(ProgramIdentityError):
                    ident2.lens_store_query_sync("lens.store.read", {})

                # Async wrapper works against the new boot.
                state["boot"] = "boot-2"
                ident3 = asyncio.run(connect_program(name="sample", nexus_home=tmp))
                self.assertEqual(ident3.daemon_boot_id, "boot-2")
            finally:
                daemon.close()

    def test_error_classification_and_structured_store_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            mode = {"kind": "revoked"}

            def handle(frame):
                method = frame["call"]["method"]
                if method == "lens.store.read":
                    return {"error": {"code": -32099, "message": "conflict", "data": {"rev": 3}}}
                if method == "local.system.mint" and mode["kind"] == "ok":
                    return {
                        "result": {
                            "agentId": "a_1",
                            "name": "sample",
                            "kind": "system",
                            "tier": "system",
                            "sessionId": "s_1",
                            "mintId": "m_1",
                            "mintHash": "h_1",
                            "clientKey": "ck_1",
                            "daemonBootId": "boot-1",
                        }
                    }
                if mode["kind"] == "revoked":
                    return {"error": {"code": -32001, "message": "program identity revoked"}}
                if mode["kind"] == "forbidden":
                    return {"error": {"code": -32004, "message": "denied"}}
                if mode["kind"] == "bad_kind":
                    return {
                        "result": {
                            "agentId": "a_1",
                            "name": "sample",
                            "kind": "human",
                            "tier": "admin",
                            "sessionId": "s_1",
                            "mintId": "m_1",
                            "mintHash": "h_1",
                            "clientKey": "ck_1",
                            "daemonBootId": "boot-1",
                        }
                    }
                return {"error": {"code": -32000, "message": "other"}}

            daemon = _MockDaemon(tmp, handle)
            daemon.write_endpoint("boot-1")
            daemon.start()
            try:
                with self.assertRaises(ProgramIdentityError) as ctx:
                    connect_program_sync(name="sample", nexus_home=tmp)
                self.assertEqual(ctx.exception.code, "revoked")

                mode["kind"] = "forbidden"
                with self.assertRaises(ProgramIdentityError) as ctx:
                    connect_program_sync(name="sample", nexus_home=tmp, force_refresh=True)
                self.assertEqual(ctx.exception.code, "delegation_missing")

                mode["kind"] = "bad_kind"
                with self.assertRaises(ProgramIdentityError) as ctx:
                    connect_program_sync(name="sample", nexus_home=tmp, force_refresh=True)
                self.assertEqual(ctx.exception.code, "invalid_response")

                mode["kind"] = "ok"
                ident = connect_program_sync(name="sample", nexus_home=tmp, force_refresh=True)
                with self.assertRaises(DaemonIpcStructuredError) as ctx:
                    ident.lens_store_query_sync("lens.store.read", {})
                self.assertEqual(ctx.exception.code, -32099)
                self.assertEqual(ctx.exception.data, {"rev": 3})
            finally:
                daemon.close()

    def test_operator_signer_and_canonical_digest(self):
        # Matches JS canonicalJson key-sort without spaces and integral float parity.
        expected = hashlib.sha256(b'{"a":1,"b":"x"}').hexdigest()
        self.assertEqual(canonical_target_digest({"b": "x", "a": 1}), expected)
        self.assertEqual(canonical_target_digest({"b": "x", "a": 1.0}), expected)
        with self.assertRaises(ProgramIdentityError):
            canonical_target_digest({"bad": float("nan")})
        with self.assertRaises(ProgramIdentityError):
            canonical_target_digest({"bad": float("inf")})

        with tempfile.TemporaryDirectory() as tmp:
            missing = os.path.join(tmp, "nope.sock")
            self.assertIsNone(discover_operator_signer_socket(missing))
            with self.assertRaises(OperatorSessionLockedError):
                sign_operator_action_proof_sync(
                    action="human_send",
                    daemon_boot_id="boot-1",
                    carrier_agent_id="a_1",
                    target_digest=expected,
                    body_sha256="deadbeef",
                    signer_socket=missing,
                )

            mode = {"kind": "ok"}

            def handle(req):
                if mode["kind"] == "locked":
                    return {"ok": False, "code": "operator_session_locked", "error": "locked"}
                return {
                    "ok": True,
                    "proof": {
                        "daemonBootId": req["daemonBootId"],
                        "action": "bad" if mode["kind"] == "mismatch" else req["action"],
                        "carrierAgentId": req["carrierAgentId"],
                        "targetDigest": req["targetDigest"],
                        "bodySha256": req["bodySha256"],
                        "nonce": req["nonce"],
                        "signature": "sig_1",
                    },
                }

            signer = _MockSigner(tmp, handle)
            signer.start()
            try:
                encoded = sign_operator_action_sync(
                    action="human_send",
                    daemon_boot_id="boot-1",
                    carrier_agent_id="a_1",
                    target_digest=expected,
                    body_sha256="deadbeef",
                    signer_socket=signer.path,
                )
                decoded = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode("utf-8"))
                self.assertEqual(decoded["signature"], "sig_1")
                self.assertEqual(decoded["nonce"], signer.requests[0]["nonce"])

                mode["kind"] = "mismatch"
                with self.assertRaises(ProgramIdentityError) as ctx:
                    sign_operator_action_proof_sync(
                        action="human_send",
                        daemon_boot_id="boot-1",
                        carrier_agent_id="a_1",
                        target_digest=expected,
                        body_sha256="deadbeef",
                        signer_socket=signer.path,
                    )
                self.assertEqual(ctx.exception.code, "invalid_response")

                mode["kind"] = "locked"
                with self.assertRaises(OperatorSessionLockedError):
                    sign_operator_action_proof_sync(
                        action="human_send",
                        daemon_boot_id="boot-1",
                        carrier_agent_id="a_1",
                        target_digest=expected,
                        body_sha256="deadbeef",
                        signer_socket=signer.path,
                    )
                self.assertEqual(encode_operator_proof({"b": 2, "a": 1}), base64.urlsafe_b64encode(b'{"a":1,"b":2}').rstrip(b"=").decode("ascii"))
            finally:
                signer.close()


if __name__ == "__main__":
    unittest.main()
