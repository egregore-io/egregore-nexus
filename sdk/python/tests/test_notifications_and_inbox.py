import asyncio
import unittest

from egregore.nexus import Nexus
from egregore.nexus.inbox import Inbox
from egregore.nexus.notifications import Notifications


class _RecordingNotifications(Notifications):
    def __init__(self, responder):
        self.calls = []
        self._responder = responder

    async def _request(self, method, path, *, params=None, body=None, headers=None):
        self.calls.append((method, path, params, body))
        return self._responder(method, path, params, body)


class _RecordingInbox(Inbox):
    def __init__(self, responder):
        self.calls = []
        self._responder = responder

    async def _request(self, method, path, *, params=None, body=None, headers=None):
        self.calls.append((method, path, params, body))
        return self._responder(method, path, params, body)


class NotificationsAndInboxTests(unittest.TestCase):
    def test_lazy_nexus_properties_do_not_require_config(self):
        client = Nexus()
        self.assertIsInstance(client.notifications, Notifications)
        self.assertIsInstance(client.inbox, Inbox)

    def test_notifications_send_list_feed_and_mark_read(self):
        def respond(method, path, params, body):
            if path == "/notifications" and method == "POST":
                if body["target"].get("agentId") == "a_muted":
                    return {"delivered": False, "status": "muted_for_agent", "source": "watch", "agentId": "a_muted"}
                return {"messageId": "m_1"}
            if path == "/notifications" and method == "GET":
                return [{"id": "n_0"}]
            if path == "/notifications/feed":
                return {
                    "items": [{"id": "n_1", "kind": "delivery_failure", "seen": False}],
                    "nextBefore": 1700000000000,
                    "hasMore": True,
                    "counts": {"unread": 1, "needsAttention": 1, "byKind": {"notification": 0, "delivery_failure": 1}},
                }
            if path == "/notifications/read":
                return {"ok": True, "readAt": 1700000000005, "markedIds": body["ids"]}
            raise AssertionError(f"unexpected {method} {path}")

        svc = _RecordingNotifications(respond)

        async def run():
            for target in (
                {"kind": "auto", "value": "ops"},
                {"kind": "agent", "agentId": "a_1"},
                {"kind": "name", "name": "operator-one"},
                {"kind": "group", "group": "maintainers"},
                {"kind": "thread", "thread": "builds"},
            ):
                ack = await svc.send(target, "Update", source="watch", idempotency_key=f"k:{target['kind']}")
                self.assertEqual(ack["messageId"], "m_1")

            muted = await svc.send({"kind": "agent", "agentId": "a_muted"}, "Update", source="watch")
            self.assertEqual(muted["status"], "muted_for_agent")

            rows = await svc.list(limit=25, before=1700000000001)
            self.assertEqual(len(rows), 1)
            self.assertEqual(svc.calls[-1][2], {"limit": "25", "before": "1700000000001"})

            feed = await svc.feed(
                limit=10,
                before=1700000000002,
                agent_id="a_1",
                source="watch",
                kind="delivery_failure",
                needs_attention=True,
            )
            self.assertEqual(feed["counts"]["needsAttention"], 1)
            self.assertEqual(
                svc.calls[-1][2],
                {
                    "limit": "10",
                    "before": "1700000000002",
                    "agentId": "a_1",
                    "source": "watch",
                    "kind": "delivery_failure",
                    "needsAttention": "true",
                },
            )

            marked = await svc.mark_read([" n_1 "])
            self.assertEqual(marked, {"ok": True, "readAt": 1700000000005, "markedIds": ["n_1"]})

            for bad in (
                lambda: svc.send({"kind": "bogus", "value": "x"}, "hi"),
                lambda: svc.send({"kind": "agent", "agentId": ""}, "hi"),
                lambda: svc.send({"kind": "agent", "agentId": "a_1"}, "   "),
                lambda: svc.list(limit=0),
                lambda: svc.feed(kind="other"),
                lambda: svc.feed(needs_attention="yes"),
                lambda: svc.mark_read([]),
                lambda: svc.mark_read(["   "]),
            ):
                with self.assertRaises(ValueError):
                    await bad()

        asyncio.run(run())

    def test_inbox_consume_ack_and_ack_threads(self):
        def respond(method, path, params, body):
            if path == "/inbox/consume":
                return {"messages": [{"messageId": "m_1"}]}
            if path == "/inbox/ack":
                return {"ok": True}
            if path == "/inbox/ack-threads":
                return {"ok": True, "count": len(body["messageIds"])}
            raise AssertionError(f"unexpected {method} {path}")

        inbox = _RecordingInbox(respond)

        async def run():
            batch = await inbox.consume(timeout_ms=4000, max_messages=20)
            self.assertEqual(batch["messages"][0]["messageId"], "m_1")
            self.assertEqual(inbox.calls[-1], ("POST", "/inbox/consume", None, {"timeoutMs": 4000, "max": 20}))

            await inbox.ack("m_1")
            self.assertEqual(inbox.calls[-1], ("POST", "/inbox/ack", None, {"messageId": "m_1"}))

            res = await inbox.ack_threads(["m_2", "m_3"])
            self.assertEqual(res["count"], 2)
            self.assertEqual(inbox.calls[-1], ("POST", "/inbox/ack-threads", None, {"messageIds": ["m_2", "m_3"]}))

            for bad in (
                lambda: inbox.consume(timeout_ms=-1),
                lambda: inbox.consume(max_messages=0),
                lambda: inbox.ack(""),
                lambda: inbox.ack_threads("m_1"),
            ):
                with self.assertRaises(ValueError):
                    await bad()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
