"""Gateway consumer bus. Sends accept bytes; returned envelopes retain wire base64."""
from __future__ import annotations

from base64 import b64encode

from ._rest import _Rest, _name


def _ids(ids):
    if type(ids) is not list or not ids:
        raise ValueError("ids must be a nonempty list of delivery IDs")
    return [_name(item, "delivery ID") for item in ids]


class Bus(_Rest):
    """One request per operation. Send success is admission, not a consumer ACK."""

    async def _call(self, operation, **fields):
        body = {k: v for k, v in fields.items() if v is not None}
        for k in ("ttlMs", "leaseMs", "limit", "cursor"):
            if k in body and (type(body[k]) is not int or not (0 if k == "cursor" else 1) <= body[k] < 2**53):
                raise ValueError(f"invalid {k}")
        for k in ("name", "to", "channel", "key", "idempotencyKey", "contentType", "group"):
            if k in body:
                _name(body[k], k)
        return self._object(await self._request("POST", "/bus/" + operation, body=body))

    async def register(self, name: str, *, ttl_ms: int | None = None) -> dict:
        return await self._call("register", name=_name(name, "name"), ttlMs=ttl_ms)

    async def create(self, channel: str, channel_type: str) -> dict:
        if channel_type not in ("normal", "ephemeral"):
            raise ValueError("channel_type must be normal or ephemeral")
        return await self._call("create", channel=_name(channel, "channel"), channelType=channel_type)

    async def subscribe(self, name: str, channel: str, *, group: str | None = None) -> dict:
        return await self._call("subscribe", name=_name(name, "name"), channel=_name(channel, "channel"),
                                group=group)

    async def _send(self, destination, payload, *, headers=None, content_type=None, ttl_ms=None,
                    idempotency_key=None, key=None):
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            raise ValueError("payload must be bytes")
        if headers is not None and type(headers) is not dict:
            raise ValueError("headers must be a dictionary")
        return await self._call("send", **destination, payload=b64encode(payload).decode("ascii"),
                                headers=headers, contentType=content_type, ttlMs=ttl_ms,
                                idempotencyKey=idempotency_key, key=key)

    async def send(self, to: str, payload: bytes, **options) -> dict:
        """Options: headers, content_type, ttl_ms and idempotency_key."""
        return await self._send({"to": _name(to, "to")}, payload, **options)

    async def publish(self, channel: str, payload: bytes, **options) -> dict:
        """Send to a channel, with the same options as send plus a latest-value key."""
        return await self._send({"channel": _name(channel, "channel")}, payload, **options)

    async def receive(self, name: str | None = None, *, channel: str | None = None,
                      lease_ms: int | None = None, limit: int | None = None, cursor: int | None = None) -> dict:
        if name is None and channel is None:
            raise ValueError("a consumer name or channel is required")
        page = await self._call("receive", name=name, channel=channel, leaseMs=lease_ms,
                                limit=limit, cursor=cursor)
        self._list(page.get("deliveries"))
        return page

    async def ack(self, name: str, ids: list[str] | None = None, *, cursor: int | None = None) -> dict:
        if (ids is None) == (cursor is None):
            raise ValueError("choose ids or cursor")
        return await self._call("ack", name=_name(name, "name"),
                                ids=_ids(ids) if ids is not None else None, cursor=cursor)

    async def nack(self, name: str, ids: list[str]) -> dict:
        return await self._call("nack", name=_name(name, "name"), ids=_ids(ids))

    async def dlq(self, name: str, action: str, *, ids: list[str] | None = None, all: bool = False,
                  limit: int | None = None, cursor: int | None = None) -> dict:
        if action not in ("list", "peek", "requeue", "discard", "expire") or type(all) is not bool:
            raise ValueError("invalid dead-letter action or all flag")
        selected = _ids(ids) if ids is not None else None
        if action == "list":
            if selected or all:
                raise ValueError("list takes only cursor and limit")
        elif (all == bool(selected) or (action == "peek" and (all or len(selected) != 1))
              or limit is not None or cursor is not None):
            raise ValueError("select a delivery for peek, or explicit ids or all=True for mutations")
        return await self._call("dlq", name=_name(name, "name"), action=action, ids=selected,
                                all=True if all else None, limit=limit, cursor=cursor)
