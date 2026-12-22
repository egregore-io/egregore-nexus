"""4-function IM adapter SDK helper speaking Nexus Gateway transport protocol v2.

Adapters run as Gateway-supervised child processes speaking newline-delimited JSON
over stdin/stdout (64 KiB max frame). Developers provide up to four callbacks:
  - connect(ctx): connect to the external IM service and emit inbound messages via ctx.emit_message(...)
  - send(delivery, ctx): deliver an outbound Nexus message and return receipt/retry/uncertain/reject
  - rooms(ctx): list external rooms
  - members(room, ctx): list members of an external room
  - ensure_room(thread_name, ctx): optional room creation for mirrored threads

Credentials arrive only in memory via init.credentials (resolved from the operator's
env or 0600 file, never stored in gateway.db) and are never logged or shown in repr.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import inspect
import json
import sys
from typing import Any, Callable, Mapping

TRANSPORT_PROTOCOL_VERSION = 2
TRANSPORT_MAX_FRAME_BYTES = 64 * 1024


@dataclass(frozen=True)
class DeliveryOutcome:
    kind: str
    external_message_id: str | None = None
    reason: str | None = None
    retry_after_ms: int | None = None


def receipt(external_message_id: str) -> DeliveryOutcome:
    if not isinstance(external_message_id, str) or not external_message_id.strip():
        raise TypeError("external_message_id must be a non-empty string")
    return DeliveryOutcome(kind="receipt", external_message_id=external_message_id.strip())


def retry(reason: str, retry_after_ms: int | None = None) -> DeliveryOutcome:
    if not isinstance(reason, str) or not reason.strip():
        raise TypeError("reason must be a non-empty string")
    if retry_after_ms is not None:
        if isinstance(retry_after_ms, bool) or not isinstance(retry_after_ms, int) or retry_after_ms < 0:
            raise TypeError("retry_after_ms must be a non-negative integer")
    return DeliveryOutcome(kind="retry", reason=reason.strip(), retry_after_ms=retry_after_ms)


def uncertain(reason: str) -> DeliveryOutcome:
    if not isinstance(reason, str) or not reason.strip():
        raise TypeError("reason must be a non-empty string")
    return DeliveryOutcome(kind="uncertain", reason=reason.strip())


def reject(reason: str) -> DeliveryOutcome:
    if not isinstance(reason, str) or not reason.strip():
        raise TypeError("reason must be a non-empty string")
    return DeliveryOutcome(kind="reject", reason=reason.strip())


class _RedactedCredentials(Mapping[str, str]):
    def __init__(self, data: dict[str, str]):
        self._data = dict(data)

    def __getitem__(self, key: str) -> str:
        return self._data[key]

    def __iter__(self):
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __repr__(self) -> str:
        return f"<ImCredentials keys={sorted(self._data.keys())!r}>"


class ImAdapterContext:
    def __init__(
        self,
        *,
        account: dict[str, Any] | None,
        config: dict[str, Any],
        credentials: dict[str, str],
        since: int,
        generation: int | None,
        write_frame: Callable[[dict[str, Any]], None],
    ):
        self.account = dict(account) if isinstance(account, dict) else None
        self.config = dict(config)
        self.credentials: Mapping[str, str] = _RedactedCredentials(credentials)
        self.since = since
        self.generation = generation
        self._write_frame = write_frame

    def set_health(self, state: str, *, reason: str | None = None, self_info: dict[str, Any] | None = None) -> None:
        frame: dict[str, Any] = {"t": "transport/health", "state": str(state)}
        if reason:
            frame["reason"] = str(reason)
        if self_info:
            frame["self"] = dict(self_info)
        self._write_frame(frame)

    def emit_message(
        self,
        *,
        ingress_id: str,
        external_user_id: str,
        chat_id: str,
        text: str,
        display_name: str | None = None,
        room_kind: str | None = None,
        thread_ref: str | None = None,
        sent_at: int | None = None,
        mentions_self: bool | None = None,
    ) -> None:
        if not isinstance(ingress_id, str) or not ingress_id:
            raise TypeError("ingress_id must be a non-empty string")
        if not isinstance(external_user_id, str) or not external_user_id:
            raise TypeError("external_user_id must be a non-empty string")
        if not isinstance(chat_id, str) or not chat_id:
            raise TypeError("chat_id must be a non-empty string")
        if not isinstance(text, str):
            raise TypeError("text must be a string")
        external: dict[str, Any] = {"userId": external_user_id}
        if display_name:
            external["displayName"] = str(display_name)
        frame: dict[str, Any] = {
            "t": "transport/ingress",
            "ingressId": ingress_id,
            "external": external,
            "chatId": chat_id,
            "text": text,
        }
        if room_kind:
            frame["roomKind"] = str(room_kind)
        if thread_ref:
            frame["threadRef"] = str(thread_ref)
        if sent_at is not None:
            frame["sentAt"] = int(sent_at)
        if mentions_self is not None:
            frame["mentionsSelf"] = bool(mentions_self)
        self._write_frame(frame)

    def log(self, level: str, message: str) -> None:
        self._write_frame({"t": "transport/log", "level": str(level), "message": str(message)})


async def _maybe_await(val: Any) -> Any:
    if inspect.isawaitable(val):
        return await val
    return val


def _normalize_outcome(result: Any) -> DeliveryOutcome:
    if isinstance(result, str) and result.strip():
        return receipt(result)
    if isinstance(result, DeliveryOutcome):
        return result
    return uncertain("invalid_adapter_result")


class ImAdapter:
    """Gateway-hosted IM adapter speaking transport protocol v2."""

    def __init__(
        self,
        *,
        connect: Callable[[ImAdapterContext], Any] | None = None,
        send: Callable[[dict[str, Any], ImAdapterContext], Any] | None = None,
        rooms: Callable[[ImAdapterContext], Any] | None = None,
        members: Callable[[str, ImAdapterContext], Any] | None = None,
        ensure_room: Callable[[str, ImAdapterContext], Any] | None = None,
        input_stream: Any = None,
        output_stream: Any = None,
    ):
        for name, fn in (
            ("connect", connect),
            ("send", send),
            ("rooms", rooms),
            ("members", members),
            ("ensure_room", ensure_room),
        ):
            if fn is not None and not callable(fn):
                raise TypeError(f"{name} must be callable")
        self._connect = connect
        self._send = send
        self._rooms = rooms
        self._members = members
        self._ensure_room = ensure_room
        self._input = input_stream if input_stream is not None else sys.stdin
        self._output = output_stream if output_stream is not None else sys.stdout
        self._initialized = False
        self._stopped = False
        self._ctx: ImAdapterContext | None = None
        self._disconnect: Callable[[], Any] | None = None

    def _write_frame(self, frame: dict[str, Any]) -> None:
        if self._stopped:
            return
        line = json.dumps(frame, separators=(",", ":"), ensure_ascii=False) + "\n"
        if len(line.encode("utf-8")) > TRANSPORT_MAX_FRAME_BYTES:
            raise ValueError(f"transport frame exceeds {TRANSPORT_MAX_FRAME_BYTES} bytes")
        self._output.write(line)
        self._output.flush()

    async def handle_frame(self, frame: dict[str, Any]) -> None:
        if not isinstance(frame, dict) or not isinstance(frame.get("t"), str):
            return
        kind = frame["t"]
        if kind == "transport/init":
            if self._initialized:
                return
            self._initialized = True
            raw_creds = frame.get("credentials")
            creds = {
                str(k): str(v)
                for k, v in (raw_creds.items() if isinstance(raw_creds, dict) else ())
                if isinstance(k, str) and isinstance(v, str)
            }
            raw_cfg = frame.get("config")
            cfg = dict(raw_cfg) if isinstance(raw_cfg, dict) else {}
            since = int(frame["since"]) if isinstance(frame.get("since"), (int, float)) else 0
            self._ctx = ImAdapterContext(
                account=frame.get("account") if isinstance(frame.get("account"), dict) else None,
                config=cfg,
                credentials=creds,
                since=since,
                generation=frame.get("generation"),
                write_frame=self._write_frame,
            )
            self._ctx.set_health("connecting")
            if self._connect is not None:
                try:
                    res = await _maybe_await(self._connect(self._ctx))
                    if callable(res):
                        self._disconnect = res
                    elif hasattr(res, "close") and callable(res.close):
                        self._disconnect = res.close
                    if not self._stopped:
                        self_info = res.get("self") if isinstance(res, dict) else None
                        self._ctx.set_health("ready", self_info=self_info if isinstance(self_info, dict) else None)
                except Exception:
                    self._ctx.set_health("degraded", reason="connect_failed")
            else:
                self._ctx.set_health("ready")
            return

        if not self._initialized or self._ctx is None:
            return
        if kind == "transport/ping":
            return
        if kind == "transport/shutdown":
            await self.stop()
            return
        if kind == "transport/deliver":
            obligation_id = str(frame.get("obligationId") or "")
            if self._send is None:
                self._write_frame({"t": "transport/reject", "obligationId": obligation_id, "reason": "send_not_implemented"})
                return
            delivery = {
                "obligationId": obligation_id,
                "externalChatId": str(frame.get("externalChatId") or ""),
                "lane": frame.get("lane"),
                "text": str(frame.get("text") or ""),
                "idempotencyKey": frame.get("idempotencyKey"),
                "as": frame.get("as"),
                "threadRef": frame.get("threadRef"),
            }
            try:
                outcome = _normalize_outcome(await _maybe_await(self._send(delivery, self._ctx)))
                if outcome.kind == "receipt" and outcome.external_message_id:
                    self._write_frame({
                        "t": "transport/receipt",
                        "obligationId": obligation_id,
                        "externalMessageId": outcome.external_message_id,
                    })
                elif outcome.kind == "retry":
                    out: dict[str, Any] = {
                        "t": "transport/retry",
                        "obligationId": obligation_id,
                        "reason": outcome.reason or "retry",
                    }
                    if outcome.retry_after_ms is not None:
                        out["retryAfterMs"] = outcome.retry_after_ms
                    self._write_frame(out)
                elif outcome.kind == "reject":
                    self._write_frame({
                        "t": "transport/reject",
                        "obligationId": obligation_id,
                        "reason": outcome.reason or "rejected",
                    })
                else:
                    self._write_frame({
                        "t": "transport/uncertain",
                        "obligationId": obligation_id,
                        "reason": outcome.reason or "uncertain",
                    })
            except Exception:
                self._write_frame({"t": "transport/uncertain", "obligationId": obligation_id, "reason": "send_threw"})
            return

        if kind == "transport/query":
            qid = str(frame.get("id") or "")
            op = frame.get("op")
            try:
                if op == "rooms":
                    if self._rooms is None:
                        self._write_frame({"t": "transport/result", "id": qid, "ok": False, "error": "rooms_not_implemented"})
                        return
                    rows = await _maybe_await(self._rooms(self._ctx))
                    self._write_frame({"t": "transport/result", "id": qid, "ok": True, "rows": list(rows) if rows is not None else []})
                    return
                if op == "members":
                    if self._members is None:
                        self._write_frame({"t": "transport/result", "id": qid, "ok": False, "error": "members_not_implemented"})
                        return
                    rows = await _maybe_await(self._members(str(frame.get("room") or ""), self._ctx))
                    self._write_frame({"t": "transport/result", "id": qid, "ok": True, "rows": list(rows) if rows is not None else []})
                    return
                if op == "ensureRoom":
                    if self._ensure_room is None:
                        self._write_frame({"t": "transport/result", "id": qid, "ok": False, "error": "ensure_room_not_implemented"})
                        return
                    room_id = await _maybe_await(self._ensure_room(str(frame.get("threadName") or ""), self._ctx))
                    self._write_frame({"t": "transport/result", "id": qid, "ok": True, "roomId": str(room_id)})
                    return
                self._write_frame({"t": "transport/result", "id": qid, "ok": False, "error": "unsupported_query"})
            except Exception:
                self._write_frame({"t": "transport/result", "id": qid, "ok": False, "error": "query_failed"})

    async def run(self) -> None:
        self._write_frame({"t": "transport/hello", "protocolVersion": TRANSPORT_PROTOCOL_VERSION})
        loop = asyncio.get_running_loop()
        try:
            while not self._stopped:
                line = await loop.run_in_executor(None, self._input.readline)
                if not line:
                    break
                trimmed = line.strip()
                if not trimmed:
                    continue
                try:
                    frame = json.loads(trimmed)
                except json.JSONDecodeError:
                    continue
                await self.handle_frame(frame)
        finally:
            await self.stop()

    async def stop(self) -> None:
        if self._stopped:
            return
        disconnect = self._disconnect
        self._disconnect = None
        if disconnect is not None:
            try:
                await _maybe_await(disconnect())
            except Exception:
                pass
        try:
            self._write_frame({"t": "transport/health", "state": "stopped"})
        except Exception:
            pass
        self._stopped = True


__all__ = [
    "TRANSPORT_MAX_FRAME_BYTES",
    "TRANSPORT_PROTOCOL_VERSION",
    "DeliveryOutcome",
    "ImAdapter",
    "ImAdapterContext",
    "receipt",
    "reject",
    "retry",
    "uncertain",
]
