"""Optional operator controller over the existing authenticated Gateway SDK."""
import asyncio
import time

from egregore.nexus import GatewayError, ProtocolError, TransportError


class Controller:
    def __init__(self, agents, config, ledger, *, clock=time.time, notify=print):
        self.agents, self.config, self.ledger = agents, config, ledger
        self.clock, self.notify = clock, notify

    def event(self, event, agent_id, **fields):
        # Structured facts only. Never leak SDK error bodies, tokens, logs or provider content.
        self.notify({'event': event, 'agentId': agent_id, **fields})

    async def once(self):
        with self.ledger.exclusive():
            for policy in self.config.agents:
                try:
                    await self._agent(policy)
                except (GatewayError, ProtocolError, TransportError) as error:
                    self.event('gateway_unavailable', policy.agent_id,
                               **({'httpStatus': error.status_code} if isinstance(error, GatewayError) else {}))

    async def run(self, stop: asyncio.Event):
        while not stop.is_set():
            work = asyncio.create_task(self.once())
            stopped = asyncio.create_task(stop.wait())
            try:
                await asyncio.wait((work, stopped), return_when=asyncio.FIRST_COMPLETED)
                if stop.is_set():
                    work.cancel()
                    await asyncio.gather(work, return_exceptions=True)
                    return
                await work
            finally:
                work.cancel()
                stopped.cancel()
                await asyncio.gather(work, stopped, return_exceptions=True)
            try:
                await asyncio.wait_for(stop.wait(), self.config.poll_seconds)
            except TimeoutError:
                pass

    async def _agent(self, policy):
        agent_id = policy.agent_id
        detail = await self.agents.get(agent_id)
        if detail['agent'].get('agentId') != agent_id or detail['agent'].get('disabled'):
            return
        rows = detail['runtimes']
        # Session choice is only a read target. The conditional daemon command owns authority.
        candidates = [r for r in rows if isinstance(r.get('runtimeId'), str)
                      and type(r.get('startedAt')) is int and r['startedAt'] >= 0]
        candidates.sort(key=lambda r: r['startedAt'], reverse=True)
        if not candidates or (len(candidates) > 1 and candidates[0]['startedAt'] == candidates[1]['startedAt']):
            self.event('runtime_unverified', agent_id)
            return
        session = candidates[0]['runtimeId']
        snapshot = await self.agents.recovery_snapshot(agent_id, session)
        now = self.ledger.now(self.clock())
        pending = self.ledger.pending(agent_id)
        if pending and (pending['session'] != session or snapshot['desired'] != 'running'):
            self.ledger.finish(pending['key'], 'invalidated')
            pending = None
        if snapshot['desired'] != 'running':
            return
        if policy.action == 'notify':
            if snapshot['status'] == 'exited' and snapshot['resumable']:
                self.event('recovery_needed', agent_id, sessionId=session)
            return
        if pending:
            if pending['command']:
                status = await self.agents.lifecycle_status(agent_id, pending['command'], pending['session'])
                if status['phase'] in ('failed', 'cancelled', 'resumed'):
                    self.ledger.finish(pending['key'], status['phase'])
                    # Never issue a second command against the snapshot read before reconciliation.
                    return
                if status['phase'] == 'unknown':
                    self.event('recovery_uncertain', agent_id, sessionId=session)
                return
            if snapshot['status'] == 'running':
                # An ambiguous receipt cannot be assumed settled from process liveness alone.
                # Keep its key, so a later exit cannot accidentally mint a second command.
                self.event('recovery_uncertain', agent_id, sessionId=session)
                return
            # Our accepted conditional claim can itself advance the observed revision before
            # its receipt arrives. Replay the original body/key to discover that receipt;
            # server idempotency lookup precedes admission of any new recovery claim.
            if now - pending['last_sent'] < policy.backoff_seconds:
                return
        if snapshot['status'] != 'exited' or not snapshot['resumable'] or snapshot['revision'] <= 0:
            return
        if policy.memory_max_mib is not None:
            current = await self.agents.memory_settings(agent_id)
            override = {**(current['override'] or {}), 'mode': 'custom', 'memoryMax': f'{policy.memory_max_mib}MiB'}
            if override != current['override']:
                await self.agents.set_memory_settings(agent_id, override)
        now = self.ledger.now(self.clock())
        pending = pending or self.ledger.reserve(policy, session, snapshot['revision'], now)
        if not pending:
            self.event('restart_budget_exhausted', agent_id, sessionId=session)
            return
        # Reservation commits before HTTP; a crash/ambiguous acceptance keeps this exact key.
        self.ledger.sent(pending['key'], now)
        try:
            receipt = await self.agents.recover(agent_id, session, expected_revision=pending['revision'],
                                                idempotency_key=pending['key'])
        except GatewayError as error:
            # Timeout/conflict/server failures can be ambiguous. A 409 is a definitive CAS
            # rejection, while 408/429/5xx keep the original key for reconciliation/replay.
            if 400 <= error.status_code < 500 and error.status_code not in (408, 429):
                self.ledger.finish(pending['key'], 'rejected')
            raise
        self.ledger.sent(pending['key'], now, receipt['commandId'])

