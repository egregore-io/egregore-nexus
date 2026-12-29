"""Targeted notifications and notification feed over ``/api/v1/notifications*``.

Uses the Gateway's authenticated ``notification.send`` command path so automated
jobs send as their declared ``source`` and respect per-agent mute controls.
Calls are never retried automatically; pass a stable ``idempotency_key`` when
retrying a failed send.
"""
from __future__ import annotations

from typing import Any

from ._rest import _Rest, _name
from .reader import ProtocolError

_TARGET_FIELDS = {
    "auto": "value",
    "agent": "agentId",
    "name": "name",
    "group": "group",
    "thread": "thread",
}
_FEED_KINDS = frozenset({"notification", "delivery_failure"})


def _positive_int(value: Any, what: str) -> str:
    if type(value) is not int or value < 1:
        raise ValueError(f"{what} must be a positive integer")
    return str(value)


def _cursor(value: Any, what: str) -> str:
    if type(value) is not int or value < 0:
        raise ValueError(f"{what} must be a nonnegative integer")
    return str(value)


def _normalize_target(target: Any) -> dict[str, str]:
    if type(target) is not dict:
        raise ValueError("target must be a dict with kind auto, agent, name, group, or thread")
    kind = target.get("kind")
    field = _TARGET_FIELDS.get(kind) if type(kind) is str else None
    if field is None:
        raise ValueError("target.kind must be one of: auto, agent, name, group, thread")
    return {"kind": kind, field: _name(target.get(field), f"target.{field}")}


class Notifications(_Rest):
    """Notification delivery, listing, feed queries, and read acknowledgement."""

    async def send(
        self,
        target: dict[str, str],
        body: str,
        *,
        source: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Send one targeted notification via ``POST /api/v1/notifications``.

        Returns ``{'messageId': ...}`` on delivery, or the Gateway's muted/empty
        acknowledgement object when the recipient has muted the source.
        """
        norm_target = _normalize_target(target)
        if type(body) is not str or not body.strip():
            raise ValueError("body must be a nonempty string")
        payload: dict[str, Any] = {"target": norm_target, "body": body}
        if source is not None:
            payload["source"] = _name(source, "source")
        if idempotency_key is not None:
            payload["idempotencyKey"] = _name(idempotency_key, "idempotency_key")
        return self._object(await self._request("POST", "/notifications", body=payload))

    async def list(self, *, limit: int | None = None, before: int | None = None) -> list[dict[str, Any]]:
        """List recent notifications via ``GET /api/v1/notifications``."""
        params: dict[str, str] = {}
        if limit is not None:
            params["limit"] = _positive_int(limit, "limit")
        if before is not None:
            params["before"] = _cursor(before, "before")
        return self._list(await self._request("GET", "/notifications", params=params or None))

    async def feed(
        self,
        *,
        limit: int | None = None,
        before: int | None = None,
        agent_id: str | None = None,
        source: str | None = None,
        kind: str | None = None,
        needs_attention: bool | None = None,
    ) -> dict[str, Any]:
        """Query the notification and delivery-failure feed via ``GET /api/v1/notifications/feed``."""
        params: dict[str, str] = {}
        if limit is not None:
            params["limit"] = _positive_int(limit, "limit")
        if before is not None:
            params["before"] = _cursor(before, "before")
        if agent_id is not None:
            params["agentId"] = _name(agent_id, "agent_id")
        if source is not None:
            params["source"] = _name(source, "source")
        if kind is not None:
            if type(kind) is not str or kind not in _FEED_KINDS:
                raise ValueError("kind must be 'notification' or 'delivery_failure'")
            params["kind"] = kind
        if needs_attention is not None:
            if type(needs_attention) is not bool:
                raise ValueError("needs_attention must be a bool")
            params["needsAttention"] = "true" if needs_attention else "false"
        res = self._object(await self._request("GET", "/notifications/feed", params=params or None))
        if type(res.get("items")) is not list or type(res.get("hasMore")) is not bool or type(res.get("counts")) is not dict:
            raise ProtocolError("unexpected Gateway response shape")
        return res

    async def mark_read(self, ids: list[str] | tuple[str, ...]) -> dict[str, Any]:
        """Mark 1..200 notification feed entries read via ``POST /api/v1/notifications/read``."""
        if type(ids) not in (list, tuple) or not (1 <= len(ids) <= 200):
            raise ValueError("ids must be a list or tuple of 1 to 200 nonempty strings")
        normalized: list[str] = []
        for item in ids:
            value = _name(item, "id").strip()
            if not value or len(value) > 256:
                raise ValueError("each id must be 1 to 256 characters")
            normalized.append(value)
        return self._object(await self._request("POST", "/notifications/read", body={"ids": normalized}))
