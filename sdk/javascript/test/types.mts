import { Client, JsonNumber, nexusExtensions, nexusSessionEvent, type AcpWireMessage, type LosslessJson } from '@egregore/nexus-sdk';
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
await channel.close(); await client.close();
