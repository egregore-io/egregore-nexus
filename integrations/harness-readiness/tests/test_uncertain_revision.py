"""A recovery claim advances intent before its HTTP receipt can be observed."""
import pathlib
import tempfile
import unittest

from egregore.nexus import TransportError
from nexus_harness_readiness import Config, Controller, Ledger


class ClaimedButReceiptLost:
    def __init__(self):
        self.revision = 7
        self.calls = []

    async def get(self, agent_id):
        return {'agent': {'agentId': agent_id, 'disabled': False},
                'runtimes': [{'runtimeId': 's_pending', 'startedAt': 1}]}

    async def recovery_snapshot(self, agent_id, session_id):
        return {'agentId': agent_id, 'sessionId': session_id, 'revision': self.revision,
                'desired': 'running', 'status': 'exited', 'resumable': True}

    async def recover(self, agent_id, session_id, **kwargs):
        self.calls.append(dict(kwargs))
        if len(self.calls) == 1:
            # The server's accepted claim commits a revision before native open/response.
            self.revision += 1
            raise TransportError('HTTP receipt lost after durable claim')
        return {'commandId': 'cmd_original', 'status': 'pending'}


class UncertainRevisionTests(unittest.IsolatedAsyncioTestCase):
    async def test_own_claim_revision_change_does_not_discard_uncertain_key(self):
        with tempfile.TemporaryDirectory() as temporary:
            ledger = Ledger(pathlib.Path(temporary) / 'state.db')
            config = Config.parse({'agents': [{'agent_id': 'a_pending', 'action': 'recover',
                                               'restart_window_seconds': 60,
                                               'attempt_cap': 2, 'backoff_seconds': 5}],
                                   'poll_seconds': 5})
            agents = ClaimedButReceiptLost()
            current = [1000.0]
            controller = Controller(agents, config, ledger, clock=lambda: current[0],
                                    notify=lambda event: None)
            await controller.once()
            original = agents.calls[0]
            current[0] = 1010.0
            await controller.once()
            self.assertEqual(len(agents.calls), 2, 'must reconcile the original accepted key')
            self.assertEqual(agents.calls[1]['idempotency_key'], original['idempotency_key'])
            self.assertEqual(agents.calls[1]['expected_revision'], 7,
                             'replay the original body rather than mint a new claim')
