import { Client, Messaging, TransportError, JsonNumber, nexusExtensions, nexusSessionEvent, type AcpWireMessage, type LosslessJson, type Json, type Route } from '@egregore/nexus-sdk';
const client = new Client('http://localhost', 'caller-supplied');
await client.sessions.bind('agent', 'exact-session').acp.setConfigOption('toggle', false);
// @ts-expect-error Numeric 0/1 are never boolean options.
await client.sessions.bind('agent', 'exact-session').acp.setConfigOption('toggle', 0);
const channel = await client.agents.bind('agent', 'exact-session').acp.connect({
  onPermission(request, { signal }) {
    const option = request.value.params.options[0];
    if (signal.aborted || !option) return { outcome: { outcome: 'cancelled' } };
    return { outcome: { outcome: 'selected', optionId: option.optionId } };
  },
});
const initialized = await channel.initialize();
const version: number = initialized.protocolVersion.asSafeInteger();
const raw: AcpWireMessage = await channel.requestRaw('{"jsonrpc":"2.0","id":1e0,"method":"initialize","params":{"protocolVersion":1}}');
const metadata: LosslessJson = raw.value;
const result = await channel.attachExisting().prompt([{ type: 'text', text: 'hello', _meta: { exact: new JsonNumber('1e400') } }]);
const stop: string = result.stopReason;
const primary = channel.attachExisting();
const offered: readonly string[] = nexusExtensions(initialized);
const pushed = await primary.sendQueuedNow();
const why: string = pushed.outcome === 'not_sent' ? pushed.reason : 'sent';
const queue = await primary.queueSnapshot();
await primary.queueMutate({ action: 'edit', clientMutationId: 'm1', commandId: 'cmd_1', expectedRevision: 2, text: 'x' });
// @ts-expect-error Unknown queue actions are refused at compile time.
await primary.queueMutate({ action: 'delete', clientMutationId: 'm2' });
const fact = nexusSessionEvent(raw);
const stage: string | undefined = fact?.type === 'reception' ? fact.stage : undefined;
void [offered, why, queue, stage];
// @ts-expect-error No invented E lifecycle helper in this partial profile.
channel.newSession();
// @ts-expect-error Native numbers require an explicit checked conversion.
const rounded: number = initialized.protocolVersion;
void [version, metadata, stop, rounded];
const bus: Messaging = client.messaging;
const ack = await bus.post('design', 'hello', { summary: 'hi', mention: ['ben'], idempotencyKey: 'k1', signal: AbortSignal.timeout(1000) });
const messageId: string = ack.messageId;
const page = await bus.threadHistory('design', { after: '1700000002000', afterRowid: 7, waitMs: 5000 });
const older = await bus.dmHistory('ben', { limit: 1, before: 1700000002000 });
await bus.threadHistory('design', { after: 1700000002000n });
// @ts-expect-error before and after are exclusive.
await bus.threadHistory('design', { before: 1, after: 2 });
// @ts-expect-error waitMs requires after.
await bus.dmHistory('ben', { waitMs: 10 });
const roster: Json[] = (await bus.threadMembers('design')).members;
const everyone = await bus.members({ includeOffline: true });
const me = await bus.whoami();
await bus.createThread('ops', { members: ['ben'] }); await bus.join('ops'); await bus.leave('ops');
const failed: boolean = new TransportError('x') instanceof Error;
// @ts-expect-error Messaging is obtained from Client, not constructed.
new Messaging(() => null);
void [messageId, page, older, roster, everyone, me, failed];
await channel.close(); await client.close();
const found = await client.identities.resolve('review', { kind: 'agent' });
const target: Route | undefined = found.status === 'found' ? found.route : undefined;
if (target) await client.send(target, 'hello', { metadata: {}, idempotencyKey: 'k1' });
// @ts-expect-error A plain name is not a route.
await client.send('review', 'hello');
await client.notifications.send({ target: { kind: 'agent', agentId: 'a_1' }, source: 'watch', body: 'hi', idempotencyKey: 'n1' });
// @ts-expect-error Unknown notification target kind.
await client.notifications.send({ target: { kind: 'invalid', value: 'x' }, body: 'hi' });
await client.notifications.list({ limit: 10, before: 100 });
await client.notifications.feed({ kind: 'delivery_failure', needsAttention: true, agentId: 'a_1', source: 'watch' });
// @ts-expect-error Unknown notification feed kind.
await client.notifications.feed({ kind: 'other' });
await client.notifications.markRead(['n_1']);
