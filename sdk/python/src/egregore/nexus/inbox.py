"""Caller inbox consume and acknowledgement helpers over ``/api/v1/inbox/*``.

Each call issues one HTTP request with the caller's bearer token and never retries.
"""
from __future__ import annotations

from typing import Any

from ._rest import _Rest, _name


class Inbox(_Rest):
    """Consume queued deliveries and acknowledge messages for the authenticated caller."""

    async def consume(
        self,
        *,
        timeout_ms: int | None = None,
        max_messages: int | None = None,
    ) -> dict[str, Any]:
        """Consume up to ``max_messages`` inbox entries via ``POST /api/v1/inbox/consume``."""
        body: dict[str, Any] = {}
        if timeout_ms is not None:
            if type(timeout_ms) is not int or timeout_ms < 0:
                raise ValueError("timeout_ms must be a nonnegative integer")
            body["timeoutMs"] = timeout_ms
        if max_messages is not None:
            if type(max_messages) is not int or max_messages < 1:
                raise ValueError("max_messages must be a positive integer")
            body["max"] = max_messages
        return self._object(await self._request("POST", "/inbox/consume", body=body))

    async def ack(self, message_id: str) -> dict[str, Any]:
        """Acknowledge one message via ``POST /api/v1/inbox/ack``."""
        return self._object(
            await self._request("POST", "/inbox/ack", body={"messageId": _name(message_id, "message_id")})
        )

    async def ack_threads(self, message_ids: list[str] | tuple[str, ...]) -> dict[str, Any]:
        """Acknowledge thread messages via ``POST /api/v1/inbox/ack-threads``."""
        if type(message_ids) not in (list, tuple):
            raise ValueError("message_ids must be a list or tuple of message IDs")
        ids = [_name(item, "message_id") for item in message_ids]
        return self._object(await self._request("POST", "/inbox/ack-threads", body={"messageIds": ids}))
