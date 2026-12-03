import asyncio
import base64
import json
from pathlib import Path
import unittest

import httpx
import egregore_nexus as sdk


BOOT = "boot-test"
SESSION = "s/exact"
AGENT = "a-stable"
HEADERS = {"content-type": "text/event-stream", "x-nexus-agent-id": AGENT,
           "x-nexus-session-id": SESSION}


def cursor(number, boot=BOOT):
    return base64.urlsafe_b64encode(json.dumps({"v": 1, "daemonBootId": boot,
                                               "id": number}).encode()).decode().rstrip("=")


def source(boot=BOOT, session=SESSION):
    return {"type": "CUSTOM", "name": "nexus.recording.source", "value": {
        "version": 1, "mode": "retained-agent", "sessionId": session, "daemonBootId": boot}}


def durable_cursor(number, stream_id="capture-stable"):
    return base64.urlsafe_b64encode(json.dumps({"v": 2, "streamId": stream_id,
                                               "id": number}).encode()).decode().rstrip("=")


def durable_source(boot=BOOT, stream_id="capture-stable"):
    return {"type": "CUSTOM", "name": "nexus.recording.source", "value": {
        "version": 2, "mode": "durable-agent", "sessionId": SESSION,
        "streamId": stream_id, "daemonBootId": boot}}


def durable_event(number, text="equal", stream_id="capture-stable"):
    value = event(number, text)
    value.update(cursor=durable_cursor(number, stream_id), epoch=stream_id)
    return value


def event(number, text="equal", kind="text", boot=BOOT):
    return {"cursor": cursor(number, boot), "epoch": boot, "event": {
        "type": "agent.update", "sessionId": SESSION, "kind": kind,
        "data": {"streamEventId": number, "text": text, "nested": {"unknown": [None, 4]}}}}


def frame(value):
    return ("data: " + json.dumps(value, ensure_ascii=False) + "\n\n").encode()


class Bytes(httpx.AsyncByteStream):
    def __init__(self, chunks, block=False, error=None):
        self.chunks = chunks
        self.block = block
        self.error = error
        self.closed = False
        self.waiting = asyncio.Event()

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk
        if self.error:
            raise self.error
        if self.block:
            self.waiting.set()
            await asyncio.Event().wait()

    async def aclose(self):
        self.closed = True


class ReaderTests(unittest.IsolatedAsyncioTestCase):
    def make_client(self, responses, **kwargs):
        self.requests = []
        async def handle(request):
            self.requests.append(request)
            item = responses.pop(0)
            if callable(item):
                return await item(request)
            return item
        client = sdk.Client("https://gateway.example", "secret-token",
                            transport=httpx.MockTransport(handle), **kwargs)
        self.addAsyncCleanup(client.close)
        return client

    def response(self, *values, headers=None, status=200, block=False, error=None):
        self.bytes = Bytes([frame(value) for value in values], block, error)
        return httpx.Response(status, headers=HEADERS if headers is None else headers,
                              stream=self.bytes)

    def stream(self, client, **kwargs):
        return client.sessions.bind(AGENT, SESSION).events.open(**kwargs)

    async def test_public_api_exists(self):
        self.assertTrue(hasattr(sdk, "Client"), "session reader Client missing")

    async def test_durable_source_reconnects_across_boot_with_exact_ack_anchor(self):
        client = self.make_client([
            self.response(durable_source(), durable_event(11), durable_event(25)),
            self.response(durable_source("new-boot"), durable_event(25), durable_event(40))],
            retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            first = await anext(stream)
            pending = await anext(stream)
            first.ack()
            replay = await anext(stream)
            self.assertEqual(replay.envelope, pending.envelope)
            self.assertEqual(replay.source.daemon_boot_id, "new-boot")
            self.assertEqual(replay.source.stream_id, "capture-stable")
            self.assertEqual(replay.epoch, "capture-stable")
            replay.ack()
            self.assertEqual(stream.confirmed_cursor, durable_cursor(25))
            last = await anext(stream)
            last.ack()
            self.assertEqual(stream.confirmed_cursor, durable_cursor(40))
        self.assertEqual(self.requests[1].url.params["after"], durable_cursor(11))
        self.assertEqual(len(self.requests), 2)

    async def test_durable_identity_is_not_legacy_boot_or_transport_boot(self):
        cases = [
            (durable_source(), event(1)),
            (source("capture-stable"), durable_event(1)),
            (durable_source(), {**durable_event(1), "epoch": BOOT}),
        ]
        for descriptor, update in cases:
            with self.subTest(descriptor=descriptor, update=update):
                client = self.make_client([self.response(descriptor, update)])
                with self.assertRaises(sdk.ProtocolError):
                    await anext(self.stream(client))
                self.assertEqual(len(self.requests), 1)

    async def test_durable_descriptor_and_cursor_types_are_strict(self):
        descriptors = []
        for field in ("streamId", "daemonBootId", "sessionId"):
            for invalid in (None, "", 1, [], {}):
                value = durable_source()
                value["value"][field] = invalid
                descriptors.append(value)
        for invalid in (True, 2.0, 3):
            value = durable_source()
            value["value"]["version"] = invalid
            descriptors.append(value)
        for descriptor in descriptors:
            with self.subTest(descriptor=descriptor):
                client = self.make_client([self.response(descriptor, durable_event(1))])
                with self.assertRaises(sdk.ProtocolError):
                    await anext(self.stream(client))
                self.assertEqual(len(self.requests), 1)
        for field, invalid in (("v", True), ("v", 2.0), ("streamId", None),
                               ("streamId", ""), ("id", True), ("id", 1.0)):
            value = {"v": 2, "streamId": "capture-stable", "id": 1, field: invalid}
            encoded = base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
            client = self.make_client([])
            with self.assertRaises(sdk.ProtocolError):
                self.stream(client, after=encoded)
            self.assertEqual(self.requests, [])

    async def test_real_http_connection_restart_keeps_same_script_and_anchor(self):
        # A real TCP transport exercises restart reconnect, not a mock transport.
        # This wire fixture is not a claim that Core capture has shipped.
        release = asyncio.Event()
        requests = []
        writers = []
        handler_tasks = set()

        async def serve(reader, writer):
            handler_tasks.add(asyncio.current_task())
            writers.append(writer)
            try:
                request = await reader.readuntil(b"\r\n\r\n")
                requests.append(request)
                second = len(requests) > 1
                boot = "new-boot" if second else BOOT
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                             + f"X-Nexus-Agent-Id: {AGENT}\r\nX-Nexus-Session-Id: {SESSION}\r\n".encode()
                             + b"Connection: close\r\n\r\n"
                             + frame(durable_source(boot))
                             + frame(durable_event(25 if second else 11)))
                await writer.drain()
                if not second:
                    await release.wait()
            finally:
                writer.close()
                await writer.wait_closed()
                handler_tasks.discard(asyncio.current_task())

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            async with sdk.Client(f"http://127.0.0.1:{port}", "fixture-token",
                                  retry_policy=sdk.RetryPolicy(delay=0.01)) as client:
                async with self.stream(client) as stream:
                    first = await asyncio.wait_for(anext(stream), 2)
                    first.ack()
                    server.close()
                    release.set()
                    await asyncio.wait_for(server.wait_closed(), 2)
                    pending = asyncio.create_task(anext(stream))
                    await asyncio.sleep(0.05)  # Real refused connection before successor.
                    self.assertFalse(pending.done())
                    server = await asyncio.start_server(serve, "127.0.0.1", port)
                    second = await asyncio.wait_for(pending, 2)
                    self.assertEqual(second.source.daemon_boot_id, "new-boot")
                    second.ack()
                    self.assertEqual(stream.confirmed_cursor, durable_cursor(25))
            self.assertEqual(len(requests), 2)
            self.assertIn(("after=" + durable_cursor(11)).encode(), requests[1])
            self.assertIn(b"Authorization: Bearer fixture-token", requests[1])
        finally:
            release.set()
            server.close()
            await server.wait_closed()
            for writer in writers:
                writer.close()
            await asyncio.gather(*handler_tasks, return_exceptions=True)

    async def test_durable_generation_change_is_fatal_without_tail_adoption(self):
        client = self.make_client([
            self.response(durable_source(), durable_event(1)),
            self.response(durable_source("new-boot", "other-stream"),
                          durable_event(2, stream_id="other-stream"))],
            retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            first = await anext(stream)
            first.ack()
            with self.assertRaises(sdk.ProtocolError):
                await anext(stream)
            self.assertEqual(stream.confirmed_cursor, first.cursor)
        self.assertEqual(len(self.requests), 2)

    async def test_durable_anchor_version_and_generation_are_proved(self):
        after = durable_cursor(10)
        client = self.make_client([self.response(durable_source("new-boot"), durable_event(30))])
        async with self.stream(client, after=after) as stream:
            self.assertEqual((await anext(stream)).cursor, durable_cursor(30))
        self.assertEqual(self.requests[0].url.params["after"], after)
        for descriptor in (source("capture-stable"), durable_source(stream_id="other-stream")):
            client = self.make_client([self.response(descriptor)])
            with self.assertRaises(sdk.ProtocolError):
                await anext(self.stream(client, after=after))

    async def test_durable_replay_changed_payload_is_not_hidden_by_new_boot(self):
        client = self.make_client([
            self.response(durable_source(), durable_event(4)),
            self.response(durable_source("new-boot"), durable_event(4, "changed"))],
            retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            await anext(stream)
            with self.assertRaisesRegex(sdk.ProtocolError, "changed canonical payload"):
                await anext(stream)
            self.assertIsNone(stream.confirmed_cursor)

    async def test_durable_real_gap_preserves_fact_and_never_retries(self):
        gap = {"cursor": durable_cursor(12, "new-stream"), "epoch": "new-stream",
               "event": {"type": "resync", "reason": "legacy_source_discontinuity"}}
        client = self.make_client([self.response(gap)])
        with self.assertRaises(sdk.StreamGap) as caught:
            await anext(self.stream(client, after=cursor(7)))
        self.assertEqual(caught.exception.envelope, gap)
        self.assertEqual(len(self.requests), 1)

    async def test_default_subscription_survives_many_transport_outages(self):
        delays = []
        async def sleep(delay):
            delays.append(delay)
        failures = [httpx.ConnectError("offline") for _ in range(10)]
        async def offline(request):
            raise failures.pop()
        client = self.make_client([offline] * 10 + [self.response(source(), event(1))], sleep=sleep)
        async with self.stream(client) as stream:
            self.assertEqual((await anext(stream)).cursor, cursor(1))
        self.assertEqual(len(delays), 10)
        self.assertEqual(delays[:3], [0.25, 0.5, 1.0])
        self.assertLessEqual(max(delays), 30)
        self.assertEqual(len(self.requests), 11)

    async def test_tiny_initial_delay_still_grows_to_bounded_outage_delay(self):
        delays = []
        async def sleep(delay):
            delays.append(delay)
        async def offline(request):
            raise httpx.ConnectError("offline")
        client = self.make_client([offline] * 30 + [self.response(source(), event(1))],
                                 sleep=sleep, retry_policy=sdk.RetryPolicy(delay=0.000001))
        async with self.stream(client) as stream:
            await anext(stream)
        self.assertEqual(delays[0], 0.000001)
        self.assertEqual(delays[-1], 30)
        self.assertLessEqual(max(delays), 30)

    async def test_retryable_http_availability_does_not_close_subscription(self):
        for status in (408, 429, 502, 503, 504):
            with self.subTest(status=status):
                unavailable = self.response(status=status)
                body = self.bytes
                client = self.make_client([unavailable, self.response(source(), event(1))],
                                         retry_policy=sdk.RetryPolicy(delay=0))
                async with self.stream(client) as stream:
                    self.assertEqual((await anext(stream)).cursor, cursor(1))
                self.assertTrue(body.closed)
                self.assertEqual(len(self.requests), 2)

    async def test_retry_backoff_resets_only_on_canonical_progress(self):
        delays = []
        async def sleep(delay):
            delays.append(delay)
        client = self.make_client([
            self.response(source()), self.response(source()),
            self.response(source(), event(1)), self.response(source()),
            self.response(source(), event(2))], sleep=sleep)
        async with self.stream(client) as stream:
            first = await anext(stream)
            first.ack()
            self.assertEqual((await anext(stream)).cursor, cursor(2))
        self.assertEqual(delays, [0.25, 0.5, 0.25, 0.5])

    async def test_checkpoint_cannot_be_advanced_by_public_assignment(self):
        client = self.make_client([])
        stream = self.stream(client)
        with self.assertRaises(AttributeError):
            stream.confirmed_cursor = cursor(123)

    async def test_shared_wire_fixture_is_preserved(self):
        fixture = json.loads((Path(__file__).parents[2] / "fixtures" / "session-events.v1.json").read_text())
        values = [fixture["source"], *fixture["events"]]
        client = self.make_client([self.response(*values, headers={"content-type": "text/event-stream", **fixture["headers"]})])
        binding = fixture["binding"]
        async with client.sessions.bind(binding["agentId"], binding["sessionId"]).events.open() as stream:
            for expected in fixture["events"]:
                delivery = await anext(stream)
                self.assertEqual(delivery.envelope, expected)
                delivery.ack()
            self.assertEqual(stream.confirmed_cursor, fixture["events"][-1]["cursor"])

    async def test_malformed_field_types_are_protocol_errors(self):
        values = []
        for kind in ([], {}, None, 2):
            value = event(1)
            value["event"]["kind"] = kind
            values.append(value)
        for number in (0, -1, True, 1.0, 2**53, "1"):
            value = event(1)
            value["event"]["data"]["streamEventId"] = number
            values.append(value)
        for value in values:
            with self.subTest(value=value):
                client = self.make_client([self.response(source(), value)])
                with self.assertRaises(sdk.ProtocolError):
                    async with self.stream(client) as stream:
                        await anext(stream)

    async def test_crlf_counts_all_frame_bytes(self):
        update = frame(event(1)).replace(b"\n", b"\r\n")
        payload = frame(source()) + update
        client = self.make_client([httpx.Response(200, headers=HEADERS, stream=Bytes([payload]))],
                                 limits=sdk.StreamLimits(max_frame_bytes=len(update) - 1))
        with self.assertRaises(sdk.ProtocolError):
            async with self.stream(client) as stream:
                await anext(stream)

    async def test_transport_exception_reconnects_with_confirmed_cursor(self):
        client = self.make_client([self.response(source(), event(1), error=httpx.ReadError("lost")),
                                   self.response(source(), event(2))],
                                 retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            first = await anext(stream)
            first.ack()
            self.assertEqual((await anext(stream)).cursor, cursor(2))
        self.assertEqual(self.requests[1].url.params["after"], cursor(1))

    async def test_external_cancellation_releases_read_response(self):
        response = self.response(source(), block=True)
        body = self.bytes
        client = self.make_client([response])
        stream = self.stream(client)
        pending = asyncio.create_task(anext(stream))
        await body.waiting.wait()
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertTrue(body.closed)
        with self.assertRaises(StopAsyncIteration):
            await anext(stream)

    async def test_opaque_after_is_sent_unchanged_and_boot_proved(self):
        after = cursor(42)
        client = self.make_client([self.response(source(), event(43))])
        async with self.stream(client, after=after) as stream:
            self.assertEqual((await anext(stream)).cursor, cursor(43))
            self.assertEqual(stream.confirmed_cursor, after)
        self.assertEqual(self.requests[0].url.params["after"], after)
        client = self.make_client([self.response(source("wrong"))])
        with self.assertRaises(sdk.ProtocolError):
            async with self.stream(client, after=after) as stream:
                await anext(stream)

    async def test_invalid_cursor_fails_before_any_http(self):
        client = self.make_client([])
        for after in ("", "opaque-unknown", "http://user:pass@somewhere", cursor(-1)):
            with self.assertRaises(sdk.ProtocolError):
                self.stream(client, after=after)
        self.assertEqual(self.requests, [])

    async def test_redirect_never_reaches_foreign_origin_even_injected_client(self):
        requests = []
        async def handler(request):
            requests.append(request)
            return httpx.Response(307, headers={"location": "https://foreign.example/events"})
        http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True)
        self.addAsyncCleanup(http_client.aclose)
        client = sdk.Client("https://gateway.example", "secret-token", http_client=http_client)
        self.addAsyncCleanup(client.close)
        with self.assertRaises(sdk.GatewayError):
            async with self.stream(client) as stream:
                await anext(stream)
        self.assertEqual(len(requests), 1)

    async def test_closed_client_and_stream_do_not_read_again(self):
        client = self.make_client([self.response(source(), event(1))])
        stream = self.stream(client)
        await stream.close()
        await stream.close()
        with self.assertRaises(StopAsyncIteration):
            await anext(stream)
        await client.close()
        with self.assertRaises(RuntimeError):
            self.stream(client)
        self.assertEqual(self.requests, [])

    async def test_config_is_explicitly_bounded(self):
        for count in (-1, True, 101):
            with self.assertRaises(ValueError):
                sdk.RetryPolicy(max_attempts=count)
        for delay in (-1, float("nan"), 61, True):
            with self.assertRaises(ValueError):
                sdk.RetryPolicy(delay=delay)
        for name in ("max_frame_bytes", "max_unacked_items", "max_unacked_bytes"):
            with self.assertRaises(ValueError):
                sdk.StreamLimits(**{name: 0})

    async def test_binding_bearer_source_and_lossless_delivery(self):
        value = event(1, "héllo")
        client = self.make_client([self.response(source(), value)])
        async with self.stream(client) as stream:
            delivered = await anext(stream)
            self.assertEqual(delivered.event, value["event"])
            self.assertEqual(delivered.source.daemon_boot_id, BOOT)
            self.assertEqual(delivered.envelope, value)
            self.assertIsNone(stream.confirmed_cursor)
            delivered.ack()
            self.assertEqual(stream.confirmed_cursor, cursor(1))
            self.assertIsInstance(stream.source, sdk.StreamSource)
        request = self.requests[0]
        self.assertEqual(request.method, "GET")
        self.assertEqual(request.url.raw_path.split(b"?")[0], b"/api/v1/agent-sessions/s%2Fexact/events")
        self.assertEqual(dict(request.url.params), {"view": "nexus", "replay": "retained",
            "agentId": AGENT, "expectedSessionId": SESSION})
        self.assertEqual(request.headers["authorization"], "Bearer secret-token")
        self.assertNotIn("secret-token", str(request.url))
        self.assertTrue(self.bytes.closed)

    async def test_equal_text_distinct_occurrences_and_ack_prefix(self):
        client = self.make_client([self.response(source(), event(1), event(2), event(3))])
        async with self.stream(client) as stream:
            first, second, third = [await anext(stream) for _ in range(3)]
            second.ack()
            third.ack()
            self.assertIsNone(stream.confirmed_cursor)
            first.ack()
            first.ack()
            self.assertEqual(stream.confirmed_cursor, cursor(3))

    async def test_reconnect_uses_only_ack_prefix_redelivers_unacked(self):
        sleeps = []
        async def sleep(delay):
            sleeps.append(delay)
        client = self.make_client([self.response(source(), event(1), event(2)),
            self.response(source(), event(2), event(3))], sleep=sleep)
        async with self.stream(client) as stream:
            first = await anext(stream)
            unacked = await anext(stream)
            first.ack()
            again = await anext(stream)
            self.assertEqual(again.cursor, unacked.cursor)
            self.assertEqual(self.requests[1].url.params["after"], first.cursor)
            again.ack()
            self.assertEqual(stream.confirmed_cursor, unacked.cursor)
            self.assertEqual((await anext(stream)).event["data"]["streamEventId"], 3)
        self.assertEqual(len(sleeps), 1)

    async def test_unacked_duplicate_redelivered_conflict_rejected(self):
        client = self.make_client([self.response(source(), event(1), event(1), event(1, "changed"))])
        async with self.stream(client) as stream:
            self.assertEqual((await anext(stream)).cursor, (await anext(stream)).cursor)
            with self.assertRaises(sdk.ProtocolError):
                await anext(stream)

    async def test_ack_prefix_advances_during_replay_proven_confirmed_occurrence_is_suppressed(self):
        for after in (None, cursor(0)):
            with self.subTest(after=after):
                client = self.make_client([self.response(source(), event(1), event(2)),
                                           self.response(source(), event(1), event(2), event(3))],
                                         retry_policy=sdk.RetryPolicy(delay=0))
                async with self.stream(client, after=after) as stream:
                    first = await anext(stream)
                    second = await anext(stream)
                    second.ack()
                    replayed_first = await anext(stream)
                    self.assertEqual(replayed_first.cursor, first.cursor)
                    replayed_first.ack()
                    self.assertEqual(stream.confirmed_cursor, second.cursor)
                    third = await anext(stream)
                    self.assertEqual(third.cursor, cursor(3))
                self.assertEqual(self.requests[1].url.params.get("after"), after)

    async def test_newly_confirmed_inflight_replay_conflict_is_not_suppressed(self):
        client = self.make_client([self.response(source(), event(1), event(2)),
                                   self.response(source(), event(1), event(2, "changed"))],
                                 retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            await anext(stream)
            second = await anext(stream)
            second.ack()
            replayed_first = await anext(stream)
            replayed_first.ack()
            with self.assertRaisesRegex(sdk.ProtocolError, "changed canonical payload"):
                await anext(stream)

    async def test_unconfirmed_replay_payload_conflict_remains_fatal(self):
        client = self.make_client([self.response(source(), event(1), event(2)),
                                   self.response(source(), event(1, "changed"))],
                                 retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            await anext(stream)
            second = await anext(stream)
            second.ack()
            with self.assertRaisesRegex(sdk.ProtocolError, "changed canonical payload"):
                await anext(stream)
            self.assertIsNone(stream.confirmed_cursor)

    async def test_mismatch_and_unsupported_schemas_are_fatal(self):
        cases = []
        for field in ("x-nexus-agent-id", "x-nexus-session-id"):
            headers = dict(HEADERS)
            headers[field] = "wrong"
            cases.append((headers, source(), event(1)))
        cases.append(({}, source(), event(1)))
        cases.append((HEADERS, source(session="wrong"), event(1)))
        changed = source()
        changed["value"]["version"] = 2
        cases.append((HEADERS, changed, event(1)))
        changed = event(1)
        changed["epoch"] = "wrong"
        cases.append((HEADERS, source(), changed))
        changed = event(1)
        changed["event"]["sessionId"] = "wrong"
        cases.append((HEADERS, source(), changed))
        changed = event(1)
        changed["cursor"] = cursor(2)
        cases.append((HEADERS, source(), changed))
        cases.append((HEADERS, source(), event(1, kind="future-kind")))
        for headers, descriptor, update in cases:
            with self.subTest(headers=headers, descriptor=descriptor, update=update):
                client = self.make_client([self.response(descriptor, update, headers=headers)])
                with self.assertRaises(sdk.ProtocolError):
                    async with self.stream(client) as stream:
                        await anext(stream)
                self.assertEqual(len(self.requests), 1)

    async def test_event_before_source_rejected(self):
        client = self.make_client([self.response(event(1))])
        with self.assertRaises(sdk.ProtocolError):
            async with self.stream(client) as stream:
                await anext(stream)

    async def test_gap_before_or_after_source_is_typed_and_never_retries(self):
        for reason in ("missing-anchor", "daemon-boot-mismatch"):
            for prefixed in (False, True):
                gap = {"cursor": cursor(1), "epoch": BOOT,
                       "event": {"type": "resync", "reason": reason}}
                values = [source(), gap] if prefixed else [gap]
                client = self.make_client([self.response(*values)])
                with self.assertRaises(sdk.StreamGap) as caught:
                    async with self.stream(client, after=cursor(1)) as stream:
                        await anext(stream)
                self.assertEqual(caught.exception.reason, reason)
                self.assertEqual(len(self.requests), 1)

    async def test_malformed_gap_cursor_epoch_are_protocol_errors_before_source(self):
        valid = {"cursor": cursor(0), "epoch": BOOT,
                 "event": {"type": "resync", "reason": "source_cursor_missing"}}
        cases = []
        for field in ("cursor", "epoch"):
            malformed = dict(valid)
            malformed.pop(field)
            cases.append(malformed)
            for bad in (None, "", 7, [], {}):
                cases.append({**valid, field: bad})
        cases.extend(({**valid, "cursor": "not-a-v1-cursor"},
                      {**valid, "cursor": "!!!!"},
                      {**valid, "cursor": cursor(-1)},
                      {**valid, "epoch": "inconsistent-boot"}))
        for gap in cases:
            with self.subTest(gap=gap):
                client = self.make_client([self.response(gap)])
                with self.assertRaises(sdk.ProtocolError):
                    async with self.stream(client) as stream:
                        await anext(stream)
                self.assertEqual(len(self.requests), 1)

    async def test_valid_pre_source_boot_gap_is_not_compared_to_old_checkpoint(self):
        gap = {"cursor": cursor(0, "new-boot"), "epoch": "new-boot",
               "event": {"type": "resync", "reason": "boot_mismatch"},
               "extra": {"preserved": [None, "raw"]}}
        client = self.make_client([self.response(gap)])
        with self.assertRaises(sdk.StreamGap) as caught:
            async with self.stream(client, after=cursor(42)) as stream:
                await anext(stream)
        self.assertEqual(caught.exception.envelope, gap)
        self.assertEqual(caught.exception.epoch, "new-boot")
        self.assertEqual(caught.exception.cursor, gap["cursor"])
        self.assertEqual(len(self.requests), 1)

    async def test_boot_change_after_reconnect_fails(self):
        client = self.make_client([self.response(source(), event(1)), self.response(source("new-boot"), event(2, boot="new-boot"))],
                                 retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            await anext(stream)
            with self.assertRaises(sdk.ProtocolError):
                await anext(stream)

    async def test_stream_error_is_explicit_fatal(self):
        client = self.make_client([self.response({"type": "stream.error", "message": "unavailable"})])
        with self.assertRaises(sdk.StreamRemoteError):
            async with self.stream(client) as stream:
                await anext(stream)
        self.assertEqual(len(self.requests), 1)

    async def test_http_failures_and_redirect_do_not_retry(self):
        for status in (400, 401, 403, 404, 409, 500, 302):
            client = self.make_client([self.response(status=status)])
            with self.assertRaises(sdk.GatewayError):
                async with self.stream(client) as stream:
                    await anext(stream)
            self.assertEqual(len(self.requests), 1)

    async def test_bad_base_urls_and_identifiers(self):
        for url in ("https://u:p@example.com", "https://example.com?token=x",
                    "https://example.com#f", "file:///tmp/x"):
            with self.assertRaises(ValueError):
                sdk.Client(url, "token")
        client = self.make_client([])
        for agent, session in (("", SESSION), (AGENT, " ")):
            with self.assertRaises(ValueError):
                client.sessions.bind(agent, session)

    async def test_incremental_utf8_multidata_crlf_comments(self):
        encoded = json.dumps(event(1, "世界"), ensure_ascii=False, indent=2)
        raw = b": comment\r\n\r\n" + frame(source()).replace(b"\n", b"\r\n")
        raw += b"event: message\r\n" + b"\r\n".join(("data: " + line).encode() for line in encoded.splitlines()) + b"\r\n\r\n"
        body = Bytes([raw[i:i + 1] for i in range(len(raw))])
        client = self.make_client([httpx.Response(200, headers=HEADERS, stream=body)])
        async with self.stream(client) as stream:
            self.assertEqual((await anext(stream)).event["data"]["text"], "世界")

    async def test_huge_malformed_and_truncated_frames_fail_visibly(self):
        for raw in (b"data: " + b"x" * 4096, b"data: not-json\n\n", b"data: \xff\n\n",
                    frame(source()) + b"data: {", b'data: {"type":"stream.error","type":"CUSTOM"}\n\n'):
            client = self.make_client([httpx.Response(200, headers=HEADERS, stream=Bytes([raw]))],
                                     limits=sdk.StreamLimits(max_frame_bytes=1024))
            with self.assertRaises(sdk.ProtocolError):
                async with self.stream(client) as stream:
                    await anext(stream)

    async def test_item_capacity_blocks_until_ack_without_eviction(self):
        client = self.make_client([self.response(source(), event(1), event(2))],
                                 limits=sdk.StreamLimits(max_unacked_items=1))
        async with self.stream(client) as stream:
            first = await anext(stream)
            pending = asyncio.create_task(anext(stream))
            await asyncio.sleep(0)
            self.assertFalse(pending.done())
            first.ack()
            second = await asyncio.wait_for(pending, 1)
            self.assertEqual(second.event["data"]["streamEventId"], 2)

    async def test_byte_capacity_fails_without_eviction(self):
        client = self.make_client([self.response(source(), event(1, "x" * 2048))],
                                 limits=sdk.StreamLimits(max_unacked_bytes=512))
        with self.assertRaises(sdk.BufferLimitError):
            async with self.stream(client) as stream:
                await anext(stream)

    async def test_close_cancels_read_and_releases_response(self):
        response = self.response(source(), block=True)
        body = self.bytes
        client = self.make_client([response])
        stream = self.stream(client)
        await stream.__aenter__()
        pending = asyncio.create_task(anext(stream))
        await body.waiting.wait()
        await stream.close()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertTrue(body.closed)
        self.assertEqual(len(self.requests), 1)

    async def test_client_close_does_not_wait_for_application_finally(self):
        response = self.response(source(), block=True)
        body = self.bytes
        client = self.make_client([response])
        stream = self.stream(client)
        application_finally = asyncio.Event()
        shutdown_complete = asyncio.Event()

        async def application():
            try:
                await anext(stream)
            finally:
                application_finally.set()
                await shutdown_complete.wait()

        application_task = asyncio.create_task(application())
        close_task = None
        try:
            await asyncio.wait_for(body.waiting.wait(), 1)
            close_task = asyncio.create_task(client.close())
            await asyncio.wait_for(application_finally.wait(), 1)
            # The application cannot finish until its supervisor finishes close.
            for _ in range(10):
                await asyncio.sleep(0)
            self.assertTrue(close_task.done(), "client.close waited for application finally")
            await close_task
            self.assertTrue(body.closed)
            self.assertTrue(client._http.is_closed)
            self.assertFalse(application_task.done())
        finally:
            shutdown_complete.set()
            await asyncio.gather(application_task, return_exceptions=True)
            if close_task is not None:
                await asyncio.gather(close_task, return_exceptions=True)

    async def test_owned_iteration_preserves_concurrent_iteration_guard(self):
        response = self.response(source(), block=True)
        body = self.bytes
        client = self.make_client([response])
        stream = self.stream(client)
        pending = asyncio.create_task(anext(stream))
        try:
            await asyncio.wait_for(body.waiting.wait(), 1)
            with self.assertRaisesRegex(RuntimeError, "concurrent iteration"):
                await anext(stream)
        finally:
            await stream.close()
            await asyncio.gather(pending, return_exceptions=True)
        self.assertTrue(body.closed)

    async def test_close_cancels_owned_capacity_wait(self):
        response = self.response(source(), event(1), event(2))
        body = self.bytes
        client = self.make_client([response], limits=sdk.StreamLimits(max_unacked_items=1))
        stream = self.stream(client)
        first = await anext(stream)
        pending = asyncio.create_task(anext(stream))
        try:
            for _ in range(10):
                await asyncio.sleep(0)
            self.assertFalse(pending.done())
            await asyncio.wait_for(stream.close(), 1)
            with self.assertRaises(asyncio.CancelledError):
                await pending
        finally:
            await stream.close()
            await asyncio.gather(pending, return_exceptions=True)
        self.assertTrue(body.closed)
        self.assertIsNone(stream.confirmed_cursor)

    async def test_close_cancels_connect(self):
        connecting = asyncio.Event()
        async def connect(request):
            connecting.set()
            await asyncio.Event().wait()
        client = self.make_client([connect])
        stream = self.stream(client)
        pending = asyncio.create_task(anext(stream))
        await connecting.wait()
        await stream.close()
        with self.assertRaises(asyncio.CancelledError):
            await pending

    async def test_close_cancels_retry(self):
        retrying = asyncio.Event()
        async def sleep(delay):
            retrying.set()
            await asyncio.Event().wait()
        client = self.make_client([self.response(source())], sleep=sleep)
        stream = self.stream(client)
        pending = asyncio.create_task(anext(stream))
        await retrying.wait()
        await stream.abort()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertEqual(len(self.requests), 1)

    async def test_transport_retries_are_bounded(self):
        sleeps = []
        async def sleep(delay):
            sleeps.append(delay)
        client = self.make_client([self.response(source()) for _ in range(3)], sleep=sleep,
                                 retry_policy=sdk.RetryPolicy(max_attempts=2, delay=0.1))
        with self.assertRaises(sdk.TransportError):
            async with self.stream(client) as stream:
                await anext(stream)
        self.assertEqual(sleeps, [0.1, 0.1])
        self.assertEqual(len(self.requests), 3)

    async def test_injected_http_client_not_owned(self):
        http_client = httpx.AsyncClient(transport=httpx.MockTransport(
            lambda request: self.response(source(), event(1))))
        self.addAsyncCleanup(http_client.aclose)
        client = sdk.Client("https://gateway.example", "token", http_client=http_client)
        async with self.stream(client) as stream:
            await anext(stream)
        await client.close()
        self.assertFalse(http_client.is_closed)

    async def test_injected_cookie_header_and_cookiejar_are_not_credentials(self):
        for settings in ({"headers": {"Cookie": "nexus_human=header-secret"}},
                         {"cookies": {"nexus_human": "jar-secret"}}):
            with self.subTest(settings=settings):
                requests = []
                async def handle(request):
                    requests.append(request)
                    return self.response(source(), event(1))
                http_client = httpx.AsyncClient(transport=httpx.MockTransport(handle), **settings)
                self.addAsyncCleanup(http_client.aclose)
                client = sdk.Client("https://gateway.example", "selected-bearer", http_client=http_client)
                self.addAsyncCleanup(client.close)
                async with self.stream(client) as stream:
                    await anext(stream)
                self.assertNotIn("cookie", requests[0].headers)
                self.assertEqual(requests[0].headers["authorization"], "Bearer selected-bearer")

    async def test_owned_client_set_cookie_is_not_replayed_on_reconnect(self):
        headers = {**HEADERS, "set-cookie": "nexus_human=learned-secret; Path=/"}
        client = self.make_client([self.response(source(), event(1), headers=headers),
                                   self.response(source(), event(2))],
                                 retry_policy=sdk.RetryPolicy(delay=0))
        async with self.stream(client) as stream:
            first = await anext(stream)
            first.ack()
            self.assertEqual((await anext(stream)).cursor, cursor(2))
        self.assertEqual(len(self.requests), 2)
        for request in self.requests:
            self.assertNotIn("cookie", request.headers)
            self.assertEqual(request.headers["authorization"], "Bearer secret-token")


if __name__ == "__main__":
    unittest.main()
