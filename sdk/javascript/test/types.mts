import { Client, JsonNumber, type AcpWireMessage, type LosslessJson } from '@egregore/nexus-sdk';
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
// @ts-expect-error No invented E lifecycle helper in this partial profile.
channel.newSession();
// @ts-expect-error Native numbers require an explicit checked conversion.
const rounded: number = initialized.protocolVersion;
void [version, metadata, stop, rounded];
await channel.close(); await client.close();
