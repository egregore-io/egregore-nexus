"""The SDK entry point: one Gateway address plus one bearer token.

``Nexus`` is lazy. Constructing it, or importing the module-level ``nexus``
default, reads nothing and opens nothing; the Gateway URL and token are resolved
on first use. The SDK talks only to the Gateway.
"""
from __future__ import annotations

import os

from .errors import NexusError

GATEWAY_URL_ENV = 'NEXUS_GATEWAY_URL'
TOKEN_ENV = 'NEXUS_REST_TOKEN'


class NexusConfigError(NexusError):
    """No Gateway URL or token was given and the environment does not supply one."""


class Nexus:
    """A Gateway-only Nexus client.

    ``Nexus(url=..., token=...)`` is explicit. An omitted value falls back to
    ``NEXUS_GATEWAY_URL`` / ``NEXUS_REST_TOKEN`` at first use, never at
    construction. The token is never included in ``repr``.
    """

    def __init__(self, url: str | None = None, token: str | None = None):
        if url is not None and (type(url) is not str or not url):
            raise ValueError('url must be a nonempty string when given')
        if token is not None and (type(token) is not str or not token):
            raise ValueError('token must be a nonempty string when given')
        self._url, self._token = url, token
        self._client = None
        self._mcp = None
        self._identity_calls = None

    def __repr__(self):
        return f'Nexus(url={self._url!r})' if self._url is not None else 'Nexus()'

    def _resolve(self, explicit, env, what):
        value = explicit if explicit is not None else os.environ.get(env)
        if not value:
            raise NexusConfigError(f'no Gateway {what}: pass {what}=... to Nexus() or set {env}')
        return value

    @property
    def url(self) -> str:
        return self._resolve(self._url, GATEWAY_URL_ENV, 'url')

    @property
    def client(self):
        """The shared Gateway HTTP client, created on first access and owned by this object."""
        if self._client is None:
            from .reader import Client
            self._client = Client(self.url, self._resolve(self._token, TOKEN_ENV, 'token'))
        return self._client

    @property
    def bus(self):
        """Opaque consumer deliveries and typed channels; resolved on first call."""
        from .bus import Bus
        return Bus(lambda: self.client)

    @property
    def messaging(self):
        """Typed bus calls (post, DM, history, threads, membership, presence).

        Reading the attribute resolves nothing; configuration is resolved on the first call.
        """
        from .messaging import Messaging
        return Messaging(lambda: self.client)

    @property
    def agents(self):
        """The harness side: agent and runtime reads, launch, stop/restart/resume with
        lifecycle status, and ACP to one exact session (``acp()``, ``config()``).

        Reading the attribute resolves nothing; configuration is resolved on the first call.
        """
        from .agents import Agents
        return Agents(lambda: self.client)

    @property
    def notifications(self):
        """Targeted notifications, feed queries, and read acknowledgement.

        Reading the attribute resolves nothing; configuration is resolved on the first call.
        """
        from .notifications import Notifications
        return Notifications(lambda: self.client)

    @property
    def inbox(self):
        """Caller inbox consume and acknowledgement helpers.

        Reading the attribute resolves nothing; configuration is resolved on the first call.
        """
        from .inbox import Inbox
        return Inbox(lambda: self.client)

    def _bound(self):
        from .identities import bind_identities
        from .messaging import Messaging
        if self._identity_calls is None:
            rest = Messaging(lambda: self.client)

            async def request(method, path, *, query=None, body=None):
                return await rest._request(method, path, params=query, body=body)

            self._identity_calls = bind_identities(request)
        return self._identity_calls

    @property
    def identities(self):
        """Who exists, which identity a name means, who the caller and the operator are.

        Reading the attribute resolves nothing; configuration is resolved on the first call.
        """
        return self._bound().identities

    async def send(self, route: dict, text: str, *, metadata: dict | None = None,
                   idempotency_key: str | None = None) -> dict:
        """Send to exactly the identity a route leads to. Returns the normal receipt."""
        return await self._bound().send(route, text, metadata=metadata, idempotency_key=idempotency_key)

    async def send_command(self, route: dict, *, for_agent: dict | None = None) -> dict:
        """The command an agent runs later to send its own message to a route."""
        return await self._bound().send_command(route, for_agent=for_agent)

    @property
    def mcp(self):
        """MCP through the Gateway: ``tools()`` and ``call()``, and ``@nexus.mcp.tool`` with
        ``await nexus.mcp.serve(provider_id)`` to provide tools.

        One ``Mcp`` per ``Nexus``, so declared tools persist across attribute reads. Reading the
        attribute resolves nothing; configuration is resolved on the first call.
        """
        if self._mcp is None:
            from .mcp import Mcp
            self._mcp = Mcp(lambda: self.client)
        return self._mcp

    async def close(self) -> None:
        """Close what this object opened. Safe to call when nothing was opened; reusable after."""
        client, self._client = self._client, None
        if client is not None:
            await client.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        await self.close()


#: Lazy default client configured from the environment: ``from egregore.nexus import nexus``.
nexus = Nexus()
