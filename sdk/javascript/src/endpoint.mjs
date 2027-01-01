import { once } from 'node:events';
import { createConnection } from 'node:net';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export const MAX_IPC_FRAME_BYTES = 16 * 1024 * 1024;

export class ProgramIdentityError extends Error {
  constructor(code = 'unavailable', message = undefined) {
    super(message || code);
    this.name = 'ProgramIdentityError';
    this.code = this.reason = code;
  }
}

export function resolveNexusHome(nexusHome) {
  return path.resolve(nexusHome || process.env.NEXUS_HOME || path.join(os.homedir(), '.nexus'));
}

export const nonemptyStr = value => typeof value === 'string' && !!value && value.trim() === value;

export function readEndpoint(home) {
  let data;
  try { data = JSON.parse(fs.readFileSync(path.join(home, 'daemon-ipc-endpoint.json'), 'utf8')); }
  catch (error) {
    throw new ProgramIdentityError(error instanceof SyntaxError ? 'invalid_response' : 'unavailable', error.message);
  }
  if (![data?.path, data?.token, data?.daemonBootId].every(nonemptyStr))
    throw new ProgramIdentityError('invalid_response', 'endpoint JSON missing required fields');
  return data;
}

// Consume split headers and coalesced frames without accumulating a stream in memory.
async function* frames(socket, eof = 'unavailable') {
  const header = Buffer.alloc(4);
  let buffer = header;
  let offset = 0;
  for await (const chunk of socket) {
    let pos = 0;
    while (pos < chunk.length) {
      const copied = chunk.copy(buffer, offset, pos);
      offset += copied;
      pos += copied;
      if (offset !== buffer.length) continue;
      offset = 0;
      if (buffer === header) {
        const length = header.readUInt32BE();
        if (!length || length > MAX_IPC_FRAME_BYTES) throw new ProgramIdentityError('invalid_response', 'Invalid Nexus frame length');
        buffer = Buffer.alloc(length);
      } else {
        yield buffer;
        buffer = header;
      }
    }
  }
  if (offset || buffer !== header) throw new ProgramIdentityError(eof, 'Incomplete Nexus frame');
}

function packet(payload) {
  if (payload.length > MAX_IPC_FRAME_BYTES) throw new ProgramIdentityError('invalid_response', 'IPC request too large');
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length);
  return Buffer.concat([header, payload]);
}

export async function* daemonFrames(endpoint, payload, timeoutMs, signal, beforeWrite) {
  signal?.throwIfAborted();
  const socket = createConnection({ path: endpoint.path, signal });
  // A cancelled connect also reports on the socket, after once() has stopped listening.
  socket.on('error', () => {});
  const timer = setTimeout(() => socket.destroy(new Error('Nexus timed out')), timeoutMs);
  try {
    await once(socket, 'connect', { signal });
    const data = packet(payload);
    beforeWrite?.();
    socket.write(data);
    for await (const frame of frames(socket)) {
      clearTimeout(timer);
      yield frame;
    }
  } finally {
    clearTimeout(timer);
    socket.destroy();
  }
}

export function commandSocket(endpoint, timeoutMs, decode) {
  let connection, opening;
  async function open() {
    const socket = createConnection(endpoint.path), pending = new Map();
    socket.on('error', () => {});
    socket.setTimeout(timeoutMs, () => socket.destroy(new ProgramIdentityError('disconnected')));
    await once(socket, 'connect');
    socket.unref();
    async function receive() {
      let failure;
      try {
        for await (const frame of frames(socket, 'disconnected')) {
          const reply = decode(frame);
          pending.get(reply.requestId)(reply);
          pending.delete(reply.requestId);
          if (!pending.size) socket.unref();
        }
      } catch (error) { failure = error; socket.destroy(); }
      connection = undefined;
      for (const finish of pending.values()) finish(null, failure);
    }
    void receive();
    connection = (id, bytes, check) => new Promise((resolve, reject) => {
      const data = packet(bytes);
      if (socket.destroyed || pending.size >= 128) throw new Error('Nexus unavailable');
      check();
      const timer = setTimeout(() => socket.destroy(), timeoutMs);
      pending.set(id, (frame, error) => {
        clearTimeout(timer);
        if (frame) resolve(frame); else reject(error ?? new ProgramIdentityError('disconnected'));
      });
      socket.ref().write(data);
    });
  }
  return async (id, bytes, check) => {
    if (!connection) await (opening ??= open().finally(() => { opening = undefined; }));
    return connection(id, bytes, check);
  };
}
