import { canonicalTargetDigest } from './program.mjs';
import { generateKeyPairSync, sign, randomUUID } from 'node:crypto';
import { commandSocket, daemonFrames, readEndpoint, resolveNexusHome, MAX_IPC_FRAME_BYTES } from './endpoint.mjs';

const decode = bytes => JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
const fault = (state, message) => Object.assign(new Error(message), { state });

export class Nexus {
  static async connect({ nexusHome, timeoutMs = 15000, desktopProof } = {}) {
    if (desktopProof !== undefined && typeof desktopProof !== 'function') {
      throw new TypeError('Invalid desktop proof provider');
    }
    const home = resolveNexusHome(nexusHome);
    let endpoint;
    try { endpoint = readEndpoint(home); }
    catch { throw fault('not_reached', 'Nexus has no local endpoint'); }
    if (endpoint.version !== 1) throw fault('not_reached', 'Unsupported Nexus endpoint');
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2147483647) {
      throw new RangeError('Invalid Nexus deadline');
    }
    const capabilities = Object.freeze(Array.isArray(endpoint.capabilities)
      ? endpoint.capabilities.filter(value => typeof value === 'string') : []);
    const commands = commandSocket(endpoint, timeoutMs, decode);
    const { daemonBootId, token } = endpoint;
    const identity = ({ version, daemonBootId, nodeId, path, token, capabilities, commandEvents }) =>
      JSON.stringify([version, daemonBootId, nodeId, path, token, capabilities, commandEvents]);
    const selected = identity(endpoint);
    let keyPair, registration, attestation;
    async function register() {
      keyPair ??= generateKeyPairSync('ed25519');
      const pubkey = keyPair.publicKey.export({ type: 'spki', format: 'der' }).subarray(-32).toString('base64');
      const call = { mode: 'query', method: 'local.operator.proof.register', params: { pubkey } };
      const result = decode(await write(Buffer.from(JSON.stringify(call))));
      const att = result?.attestation;
      if (!result?.ok || result.daemonBootId !== daemonBootId || att?.daemonBootId !== daemonBootId ||
          att.pid !== process.pid || att.pubkey !== pubkey || !(att.expiresAtMs > Date.now())) throw new Error();
      attestation = att;
    }
    function signed(call) {
      const action = call.method;
      if (call.params?.operatorProof || call.mode !== 'query') throw new Error();
      const targetDigest = canonicalTargetDigest(call.params);
      const nonce = randomUUID(), issuedAtMs = Date.now();
      const bytes = ['nexus-operator-proof-v1', daemonBootId, action, targetDigest, nonce, issuedAtMs].join('\n');
      const sig = sign(null, Buffer.from(bytes), keyPair.privateKey).toString('base64');
      const operatorProof = { daemonBootId, action, targetDigest, nonce, issuedAtMs, attestation, sig };
      return { ...call, params: { ...call.params, operatorProof } };
    }
    async function proof(action, target) {
      const value = await desktopProof(action, structuredClone(target), daemonBootId);
      if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error();
      return value;
    }
    async function write(bytes, options) {
      for await (const reply of exchange(bytes, options)) return reply;
    }
    async function* exchange(bytes, { signal, current, authorize, operator: optionsOperator } = {}) {
      let sent = false;
      const active = () => !signal?.aborted && (!current || current()) && identity(readEndpoint(home)) === selected;
      try {
        if (signal?.aborted || bytes.length > MAX_IPC_FRAME_BYTES) throw new Error();
        const unsigned = decode(bytes), command = unsigned.method === 'live.command';
        const durable = unsigned.mode === 'command';
        if (durable && (!optionsOperator || !authorize || command)) throw new Error();
        const persistent = endpoint.commandEvents === true && (command || unsigned.method === 'local.operator.proof.register');
        const permitted = () => (!authorize && !command) || authorize?.(unsigned, capabilities) === true;
        if ((current && !current()) || !permitted()) throw new Error();
        if (!desktopProof && command && (!attestation || attestation.expiresAtMs <= Date.now() + 5000)) {
          await (registration ??= register().finally(() => { registration = undefined; }));
        }
        let call = unsigned;
        if (desktopProof && (command || unsigned.method === 'live.command.status')) {
          if (unsigned.mode !== 'query' || Object.hasOwn(unsigned.params, 'operatorProof')) throw new Error();
          const operatorProof = await proof(unsigned.method, unsigned.params);
          call = { ...unsigned, params: { ...unsigned.params, operatorProof } };
        } else if (command) {
          call = signed(unsigned);
        }
        const requestId = randomUUID();
        const envelope = { version: 1, token, requestId, call };
        if (persistent) envelope.persistent = true;
        if (optionsOperator && (command || !authorize || (!durable && unsigned.mode !== 'query'))) throw new Error();
        if (desktopProof) {
          envelope.operatorProof = await proof('daemon.ipc', call);
        } else if (optionsOperator) {
          const status = decode(await write(Buffer.from(JSON.stringify({
            mode: 'query', method: 'local.operator.session.status', params: {},
          })), { current, signal }));
          if (status.enforceOperatorLoginProof !== false) throw fault('refused', 'Operator proof required');
          envelope.caller = { name: 'lens', project: 'default', sessionId: 'local-operator',
            kind: 'human', locality: 'local', tier: 'admin' };
        }
        const payload = Buffer.from(JSON.stringify(envelope));
        const beforeWrite = () => {
          if (!active() || !permitted()) throw new Error();
          sent = true;
        };
        const replies = persistent ? [await commands(requestId, payload, beforeWrite)]
          : daemonFrames(endpoint, payload, timeoutMs, signal, beforeWrite);
        let first = true;
        for await (const frame of replies) {
          if (!active()) throw new Error();
          if (!first) { yield frame; continue; }
          const reply = persistent ? frame : decode(frame);
          if (reply?.version !== 1 || reply.requestId !== requestId) throw new Error('Uncorrelated reply');
          if (!Object.hasOwn(reply, 'result') && Number.isInteger(reply.error?.code) &&
              typeof reply.error.message === 'string') throw fault('refused', reply.error.message);
          if (reply.error != null || !Object.hasOwn(reply, 'result')) throw new Error('Missing result');
          first = false;
          yield Buffer.from(JSON.stringify(reply.result));
        }
        if (first) throw new Error('Missing Nexus acknowledgement');
      } catch (error) {
        if (error?.state === 'refused') throw error;
        throw fault(sent ? 'unknown' : 'not_reached', 'Nexus did not confirm delivery');
      }
    }
    return Object.freeze({ daemonBootId, capabilities, nodeId: endpoint.nodeId ?? null,
      transport: Object.freeze({ write, listen: exchange }) });
  }
}
