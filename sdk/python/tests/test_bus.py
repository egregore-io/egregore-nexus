import json
import unittest

import httpx

from egregore.nexus import Bus, Client, Nexus, ProtocolError


class BusTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.calls = []
        self.reply = {}

        async def handle(request):
            self.assertEqual(request.method, "POST")
            self.assertEqual(request.headers["Authorization"], "Bearer demo")
            self.calls.append((request.url.path, json.loads(request.content)))
            return httpx.Response(200, json=self.reply)

        client = Client("http://gateway.test", "demo", transport=httpx.MockTransport(handle))
        self.addAsyncCleanup(client.close)
        self.bus = Bus(client)

    async def test_opaque_send_and_lease(self):
        self.assertIsInstance(Nexus().bus, Bus)
        await self.bus.register("worker", ttl_ms=8000)
        await self.bus.send("worker@east", b"\xff\x00", ttl_ms=50, headers={"a_b": "c"},
                            idempotency_key="send-1")
        self.reply = {"deliveries": [{"payload": "/wA="}]}
        self.assertEqual(await self.bus.receive("worker", lease_ms=1000), self.reply)
        self.assertEqual(self.calls, [
            ("/api/v1/bus/register", {"name": "worker", "ttlMs": 8000}),
            ("/api/v1/bus/send", {"to": "worker@east", "payload": "/wA=", "ttlMs": 50,
                                  "headers": {"a_b": "c"}, "idempotencyKey": "send-1"}),
            ("/api/v1/bus/receive", {"name": "worker", "leaseMs": 1000}),
        ])

    async def test_channels_settlement_and_dead_letters(self):
        await self.bus.create("ticks", "ephemeral")
        await self.bus.subscribe("worker", "ticks")
        await self.bus.publish("ticks", b"x", key="sensor")
        await self.bus.ack("worker", cursor=3)
        await self.bus.nack("worker", ["d4"])
        await self.bus.dlq("worker", "list", limit=5)
        await self.bus.dlq("worker", "expire", all=True)
        self.assertEqual([p.rsplit("/", 1)[1] for p, _ in self.calls],
                         ["create", "subscribe", "send", "ack", "nack", "dlq", "dlq"])
        self.assertEqual(self.calls[2][1], {"channel": "ticks", "key": "sensor", "payload": "eA=="})
        self.assertEqual(self.calls[-1][1], {"name": "worker", "action": "expire", "all": True})

    async def test_no_implicit_destructive_default(self):
        with self.assertRaises(ValueError):
            await self.bus.dlq("worker", "discard")
        with self.assertRaises(ValueError):
            await self.bus.ack("worker", ["id"], cursor=1)
        self.assertEqual(self.calls, [])
        with self.assertRaises(ProtocolError):
            await self.bus.receive("worker")
