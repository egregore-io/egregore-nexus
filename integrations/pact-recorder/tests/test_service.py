import asyncio
import tempfile
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, Mock

from nexus_pact_recorder.protocol import RecorderError


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_immediate_close_joins_unstarted_intake_and_closes_client(self):
        from nexus_pact_recorder.service import Service
        with tempfile.TemporaryDirectory() as temp:
            service = Service(Path(temp))
            service.client = AsyncMock()
            service.recorder = Mock()
            service.intake = asyncio.create_task(asyncio.sleep(30))
            await service.close()
            self.assertTrue(service.intake.done())
            service.client.close.assert_awaited_once()
            service.recorder.close.assert_called_once()

    async def test_read_only_service_never_creates_root(self):
        from nexus_pact_recorder.service import Service
        binding = {'gateway': 'http://127.0.0.1:4100', 'agentId': 'a', 'sessionId': 's'}
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'absent'
            service = Service(root, read_only=True)
            request = {'version': 1, 'request_id': 'r', 'op': 'history', 'binding': binding,
                       'query': {'cursor': None, 'direction': 'before', 'limit': 80}}
            page = await service.request(request)
            self.assertEqual(page['records'], [])
            self.assertFalse(root.exists())
            with self.assertRaises(RecorderError):
                await service.request({'version': 1, 'request_id': 'r', 'op': 'start', 'binding': binding, 'token': 'secret'})
            await service.close()

    async def test_status_requires_valid_initialized_binding(self):
        from nexus_pact_recorder.service import Service
        with tempfile.TemporaryDirectory() as temp:
            service = Service(Path(temp))
            for version in (True, 1.0, 1):
                with self.assertRaises(RecorderError):
                    await service.request({'version': version, 'request_id': 'r', 'op': 'status'})
            await service.close()


if __name__ == '__main__': unittest.main()
