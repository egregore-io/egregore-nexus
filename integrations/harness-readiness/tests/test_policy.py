import copy
import tempfile
import unittest
from pathlib import Path

from egregore.nexus import GatewayError, TransportError
from nexus_harness_readiness import Config, Controller, Ledger


def config(**changes):
    policy = dict(agent_id='a_worker', action='recover', restart_window_seconds=60,
                  attempt_cap=2, backoff_seconds=5)
    policy.update(changes)
    return Config.parse({'agents': [policy], 'poll_seconds': 5})


class FakeAgents:
    def __init__(self):
        self.snapshot = dict(agentId='a_worker', sessionId='s_one', revision=1,
                             desired='running', status='exited', resumable=True)
        self.calls = []
        self.result = None
        self.phase = 'queued'
        self.memory = {'agentId': 'a_worker', 'override': {'mode': 'custom', 'tasksMax': 50},
                       'effective': {}, 'global': {}, 'applyPolicy': 'next_natural_restart',
                       'appliesToNewLaunchesOnly': True}
        self.harness = 'claude'

    async def get(self, agent_id):
        return {'agent': {'agentId': agent_id}, 'runtimes': [dict(runtimeId=self.snapshot['sessionId'],
                harness=self.harness, startedAt=1)]}

    async def recovery_snapshot(self, agent_id, session_id):
        return copy.deepcopy(self.snapshot)

    async def recover(self, agent_id, session_id, *, expected_revision, idempotency_key):
        self.calls.append((agent_id, session_id, expected_revision, idempotency_key))
        if self.result:
            raise self.result
        return {'commandId': 'c_one', 'sessionId': session_id, 'revision': 2,
                'createdAt': 1, 'seq': 1, 'status': 'pending'}

    async def lifecycle_status(self, agent_id, command_id, session_id):
        return dict(commandId=command_id, agentId=agent_id, sessionId=session_id,
                    action='recover', revision=2, phase=self.phase)

    async def memory_settings(self, agent_id):
        return copy.deepcopy(self.memory)

    async def set_memory_settings(self, agent_id, settings):
        self.memory['override'] = settings
        return copy.deepcopy(self.memory)


class PolicyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'ledger.sqlite3'
        self.api = FakeAgents()
        self.now = 1000
        self.events = []

    def controller(self, cfg=None):
        ledger = Ledger(self.path)
        self.addCleanup(ledger.close)
        return Controller(self.api, cfg or config(), ledger, clock=lambda: self.now, notify=self.events.append)

    async def test_four_harnesses_recover_exited_process_without_any_prompt(self):
        for harness in ('claude', 'agy', 'codex', 'opencode'):
            with self.subTest(harness=harness):
                self.api.harness = harness
                self.path = Path(self.tmp.name) / (harness + '.sqlite3')
                await self.controller().once()
        self.assertEqual(len(self.api.calls), 4)
        self.assertTrue(all(call[:3] == ('a_worker', 's_one', 1) for call in self.api.calls))

    async def test_never_recovers_running_unverified_unresumable_or_stopped(self):
        for patch in ({'status': 'running'}, {'status': 'unverified'}, {'resumable': False},
                      {'desired': 'operator_stopped'}, {'desired': 'unmanaged'}):
            with self.subTest(patch=patch):
                saved = self.api.snapshot.copy()
                self.api.snapshot.update(patch)
                await self.controller().once()
                self.api.snapshot = saved
        self.assertEqual(self.api.calls, [])

    async def test_operator_stop_after_snapshot_is_definitively_rejected(self):
        self.api.result = GatewayError(409, 'stale recovery revision')
        ctl = self.controller()
        await ctl.once()
        self.api.snapshot.update(desired='operator_stopped', revision=2)
        self.now += 20
        await ctl.once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_restart_budget_survives_process_restart_and_policy_toggle(self):
        self.api.phase = 'failed'
        ctl = self.controller()
        await ctl.once()
        self.now += 6
        await ctl.once()
        self.now += 6
        await self.controller(Config.parse({'agents': []})).once()
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 2)
        self.now += 61
        await self.controller().once()
        # Reconcile the failed accepted command, then read a fresh snapshot before retrying.
        self.now += 1
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 3)

    async def test_backoff_and_pending_command_survive_reboot(self):
        await self.controller().once()
        self.now += 1
        await self.controller().once()
        self.now += 30
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_ambiguous_acceptance_reuses_exact_key_and_reconciles(self):
        self.api.result = TransportError('connection lost after acceptance')
        await self.controller().once()
        self.now += 6
        self.api.result = None
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 2)
        self.assertEqual(self.api.calls[0], self.api.calls[1])
        self.now += 6
        self.api.phase = 'resumed'
        self.api.snapshot.update(status='running', revision=2)
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 2)

    async def test_replacement_invalidates_pending_uncertain_old_session(self):
        self.api.result = TransportError('uncertain')
        await self.controller().once()
        self.api.result = None
        self.api.snapshot.update(sessionId='s_two', status='running', revision=3)
        self.now += 10
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_unknown_lifecycle_status_never_creates_second_command(self):
        await self.controller().once()
        self.api.phase = 'unknown'
        self.now += 100
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_accepted_unknown_command_stays_pending_even_while_running(self):
        await self.controller().once()
        self.api.phase = 'unknown'
        self.api.snapshot.update(status='running', revision=2)
        self.now += 100
        await self.controller().once()
        self.api.snapshot.update(status='exited', revision=3)
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_pending_uncertain_acceptance_is_invalidated_by_operator_stop(self):
        self.api.result = TransportError('uncertain')
        await self.controller().once()
        self.api.snapshot.update(desired='operator_stopped', revision=2)
        self.now += 20
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_resource_settings_failure_prevents_recovery_without_leaking_error(self):
        async def refused(*args):
            raise GatewayError(403, 'forbidden', 'SECRET PROVIDER CONTENT')
        self.api.set_memory_settings = refused
        await self.controller(config(memory_max_mib=3072)).once()
        self.assertEqual(self.api.calls, [])
        self.assertNotIn('SECRET', str(self.events))

    async def test_config_toggle_does_not_refund_attempt(self):
        self.api.result = TransportError('uncertain')
        await self.controller(config(attempt_cap=1)).once()
        await self.controller(Config.parse({'agents': []})).once()
        self.now += 20
        await self.controller(config(attempt_cap=1)).once()
        self.assertEqual(len({call[3] for call in self.api.calls}), 1, 'replay keeps the one budgeted command')

    async def test_opt_out_and_notify_suspend_uncertain_key_then_reuse_it(self):
        self.api.result = TransportError('uncertain')
        await self.controller().once()
        self.now += 20
        await self.controller(Config.parse({'agents': []})).once()
        await self.controller(config(action='notify')).once()
        self.assertEqual(len(self.api.calls), 1)
        self.api.result = None
        await self.controller().once()
        self.assertEqual(self.api.calls[0], self.api.calls[1])

    async def test_run_stops_without_an_extra_poll(self):
        import asyncio
        stop = asyncio.Event()
        stop.set()
        await self.controller().run(stop)
        self.assertEqual(self.api.calls, [])

    async def test_stop_during_ambiguous_http_preserves_claim_and_releases_lock(self):
        import asyncio
        started = asyncio.Event()
        stop = asyncio.Event()

        async def blocked(*args, **kwargs):
            started.set()
            await asyncio.Event().wait()

        self.api.recover = blocked
        ctl = self.controller()
        task = asyncio.create_task(ctl.run(stop))
        await asyncio.wait_for(started.wait(), 1)
        stop.set()
        await asyncio.wait_for(task, 1)
        self.assertIsNotNone(ctl.ledger.pending('a_worker'))
        with ctl.ledger.exclusive():
            pass

    async def test_slow_snapshot_does_not_age_budget_before_request_is_sent(self):
        get = self.api.get

        async def slow_once(agent_id):
            self.now += 100
            self.api.get = get
            return await get(agent_id)

        self.api.get = slow_once
        self.api.phase = 'failed'
        await self.controller().once()
        self.now = 1102
        await self.controller().once()
        self.now = 1104
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)
        self.now = 1106
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 2)

    async def test_late_uncertain_replay_extends_existing_command_budget(self):
        cfg = config(attempt_cap=1)
        self.api.result = TransportError('uncertain')
        await self.controller(cfg).once()
        self.now = 1055
        self.api.result = None
        await self.controller(cfg).once()
        self.now = 1056
        self.api.phase = 'failed'
        await self.controller(cfg).once()
        self.now = 1061
        await self.controller(cfg).once()
        self.assertEqual(len({call[3] for call in self.api.calls}), 1)
        self.now = 1116
        await self.controller(cfg).once()
        self.assertEqual(len({call[3] for call in self.api.calls}), 2)

    async def test_notify_and_opt_out_never_recover(self):
        await self.controller(config(action='notify')).once()
        await self.controller(Config.parse({'agents': []})).once()
        self.assertEqual(self.api.calls, [])
        self.assertEqual(self.events[0]['event'], 'recovery_needed')
        self.assertNotIn('prompt', str(self.events))

    async def test_quota_exit_uses_process_facts_without_model_probe(self):
        self.api.snapshot['quotaResetAt'] = 9999999999
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_memory_cap_reuses_settings_and_preserves_other_overrides(self):
        await self.controller(config(memory_max_mib=3072)).once()
        self.assertEqual(self.api.memory['override'], {'mode': 'custom', 'tasksMax': 50, 'memoryMax': '3072MiB'})

    async def test_single_controller_lock_covers_recovery(self):
        ctl = self.controller()
        with ctl.ledger.exclusive():
            with self.assertRaises(RuntimeError):
                await self.controller().once()
        await ctl.once()
        self.assertEqual(len(self.api.calls), 1)

    async def test_clock_rollback_does_not_reset_budget(self):
        self.api.phase = 'failed'
        await self.controller().once()
        self.now -= 100
        await self.controller().once()
        self.assertEqual(len(self.api.calls), 1)


class ConfigTests(unittest.TestCase):
    def test_rejects_unbounded_or_implicit_configuration(self):
        for changes in ({'attempt_cap': 0}, {'attempt_cap': True}, {'backoff_seconds': 0},
                        {'restart_window_seconds': 9999999}, {'action': 'resume'},
                        {'agent_id': 'worker name'}, {'memory_max_mib': 0}, {'unknown': 1}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                config(**changes)
        with self.assertRaises(ValueError):
            Config.parse({'agents': [], 'poll_seconds': 0})
        with self.assertRaises(ValueError):
            Config.parse({'agents': [dict(agent_id='a_worker')]})
