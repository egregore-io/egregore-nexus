import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { TextDecoder } from "node:util";
import { WebSocketServer, WebSocket, type RawData } from "ws";
import { daemonQueryCaller } from "../command/ingress";
import { openDaemonAcpChannel } from "../daemon/ipc";
import { AcpAuthorityError, sameAcpPrincipal, type AcpAuthorityOperation, type AcpChannelAuthority, type makeAcpAuthorizer } from "./authority";
import type { AcpChannelSelector, DaemonAcpChannel } from "./daemonChannel";
import { ACP_CONTEXT_PREFIX, ACP_CONTEXT_RESOLVE_METHOD, ACP_INTERNAL_PREFIX, type AcpContextWiring } from "./contextWiring";
import { acpWireError, parseAcpWire, type AcpWireFrame } from "./wire";

const MAX_FRAME = 16 * 1024 * 1024;
const MAX_BYTES = 32 * 1024 * 1024;
const MAX_FRAMES = 16;
type ChannelIntent = "initial-launch-authentication";
export const ACP_WS_PATH = /^\/api\/v1\/agents\/([^/]+)\/acp$/;
export interface AcpWebSocketOptions {
  authorize: ReturnType<typeof makeAcpAuthorizer>;
  open?(target: AcpChannelSelector, authority: AcpChannelAuthority, signal: AbortSignal, intent?: ChannelIntent): Promise<DaemonAcpChannel>;
  nexusHome?: string;
  /** Flag-on only: private descriptor seam, alias registration and local resolve. */
  context?: AcpContextWiring;
}

/** One custom WebSocket transport; standard ACP bodies remain raw JSON-RPC. */
export function createAcpWebSocketTransport(options: AcpWebSocketOptions) {
  const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_FRAME, perMessageDeflate: false,
    handleProtocols: protocols => protocols.has("nexus-acp-v1") ? "nexus-acp-v1" :
      [...protocols].find(protocol => protocol.startsWith("nexus-csrf.")) ?? false,
  });
  const pending = new Set<AbortController>();
  const channels = new Set<{ close(): Promise<void> }>();
  const tasks = new Set<Promise<void>>();
  let stopped = false; let closing: Promise<void> | undefined; let failedClose = false;
  const open: NonNullable<AcpWebSocketOptions["open"]> = options.open ?? (async (target, authority, signal, intent) => {
    const caller = await daemonQueryCaller(authority.caller, { nexusHome: options.nexusHome }, signal);
    signal.throwIfAborted();
    // Initial-launch channels have no descriptor seam and never request one.
    return openDaemonAcpChannel(target, caller, { nexusHome: options.nexusHome, signal, intent, ...(options.context && !intent ? { contextDescriptor: true } : {}) });
  });
  const upgrade = async (req: IncomingMessage, socket: Duplex, head: Buffer, request: Request): Promise<void> => {
    const abort = new AbortController();
    let backend: DaemonAcpChannel | undefined; let upgraded = false;
    if (stopped || pending.size + channels.size >= 128) { reject(socket, 503); return; }
    pending.add(abort);
    const cancel = () => abort.abort(); socket.once("close", cancel);
    const timeout = setTimeout(cancel, 10_000);
    try {
      const url = new URL(request.url); const match = ACP_WS_PATH.exec(url.pathname);
      if (!match || [...url.searchParams.keys()].some(key => key !== "expectedSessionId" && key !== "intent") ||
          url.searchParams.getAll("intent").length > 1 ||
          (url.searchParams.has("intent") && url.searchParams.get("intent") !== "initial-launch-authentication") ||
          url.searchParams.getAll("expectedSessionId").length !== 1) throw new AcpAuthorityError(400);
      const intent: ChannelIntent | undefined = url.searchParams.has("intent") ? "initial-launch-authentication" : undefined;
      const connectOperation = intent ? "bootstrap" : "connect";
      const agentId = decodeURIComponent(match[1]!); const sessionId = url.searchParams.get("expectedSessionId")!;
      if (!agentId.trim() || !sessionId.trim()) throw new AcpAuthorityError(400);
      const authority = await cancellable(options.authorize(request, { agentId, sessionId }, connectOperation, abort.signal), abort.signal);
      abort.signal.throwIfAborted();
      backend = await open(authority.binding, authority, abort.signal, intent);
      if (abort.signal.aborted || stopped || socket.destroyed) throw new Error("closed");
      if (!sameBinding(backend.profile.target, authority.binding)) throw new Error("binding");
      if (options.context && !intent && backend.profile.backend !== "structured-bridge" && !backend.profile.descriptorSeam) throw new Error("context aliases unsupported");
      const current = await cancellable(options.authorize(request, authority.binding, connectOperation, abort.signal), abort.signal);
      abort.signal.throwIfAborted();
      if (!sameAcpPrincipal(authority.caller, current.caller) || !sameBinding(authority.binding, current.binding)) throw new AcpAuthorityError(403);
      const owned = backend;
      wss.handleUpgrade(req, socket, head, ws => {
        upgraded = true;
        const channel = runChannel(ws, request, authority, owned, options.authorize, intent, intent ? undefined : options.context);
        channels.add(channel);
        const task = channel.closed.finally(() => { channels.delete(channel); tasks.delete(task); });
        tasks.add(task);
        void task.catch(() => { failedClose = true; });
      });
      if (!upgraded) throw new Error("upgrade failed");
      backend = undefined;
    } catch (error) {
      // An acquired backend is explicitly closed even when auth/shutdown wins just after open.
      if (backend) await backend.close().catch(() => { failedClose = true; });
      if (!upgraded) reject(socket, error instanceof AcpAuthorityError ? error.status : 503);
    } finally {
      clearTimeout(timeout); socket.removeListener("close", cancel); pending.delete(abort);
    }
  };
  return {
    upgrade(req: IncomingMessage, socket: Duplex, head: Buffer, request: Request) {
      const task = upgrade(req, socket, head, request).finally(() => tasks.delete(task)); tasks.add(task); return task;
    },
    close(): Promise<void> {
      return closing ??= (async () => {
        stopped = true;
        for (const abort of pending) abort.abort();
        for (const channel of channels) void channel.close().catch(() => { failedClose = true; });
        while (tasks.size) await Promise.allSettled([...tasks]);
        for (const ws of wss.clients) ws.terminate();
        await new Promise<void>(resolve => wss.close(() => resolve()));
        if (failedClose) throw new Error("ACP channel shutdown failed");
      })();
    },
  };
}

function runChannel(
  ws: WebSocket, request: Request, initial: AcpChannelAuthority, backend: DaemonAcpChannel,
  authorize: ReturnType<typeof makeAcpAuthorizer>,
  intent?: ChannelIntent,
  wiring?: AcpContextWiring,
) {
  const abort = new AbortController(); let stop: Promise<void> | undefined;
  const queue: { raw: string; bytes: number }[] = []; let retained = 0; let active = false;
  let wake: (() => void) | undefined;
  const requests = new Map<string, number>(); let requestBytes = 0;
  // Gateway-local requests share the request id space and the 32-request bound.
  const locals = new Set<string>();
  let context: ReturnType<AcpContextWiring["attach"]> | undefined;
  const close = () => stop ??= (async () => {
    abort.abort(); queue.length = 0; retained = 0; requests.clear(); locals.clear(); requestBytes = 0;
    wake?.(); wake = undefined;
    const joined = context?.close();
    ws.terminate();
    try { await backend.close(); } finally { await joined; }
  })();
  const fail = () => { void close().catch(() => undefined); };
  const validate = async (operation: AcpAuthorityOperation) => {
    abort.signal.throwIfAborted();
    const current = await cancellable(authorize(request, initial.binding, operation, abort.signal), abort.signal);
    abort.signal.throwIfAborted();
    if (!sameAcpPrincipal(initial.caller, current.caller) || !sameBinding(initial.binding, current.binding)) throw new Error("authority changed");
  };
  // The single egress writer: native frames and Gateway-local frames are serialized here. Each
  // frame's channel authority, and for Gateway-local metadata the captured native connection,
  // is rechecked inside its own queued turn immediately before ws.send. A failed check sends
  // nothing and closes the channel at once, so nothing queued behind it can drain either.
  // Every frame also obeys MAX_FRAME, the bound this channel's own ingress and a conforming peer
  // enforce. Native frames already passed parseAcpWire; Gateway-local replies echo the client's
  // id lexeme and are metered only here. An oversized frame is a limit violation like any other:
  // never sent, rewritten or truncated, and the channel closes (optional or not).
  let writing: Promise<unknown> = Promise.resolve();
  const write = (raw: string, operation: AcpAuthorityOperation, optional = false, proof?: () => Promise<void>) => {
    const run = writing.then(async () => {
      if (abort.signal.aborted) throw new Error("closed");
      const bytes = Buffer.byteLength(raw);
      if (bytes > MAX_FRAME) { fail(); throw new Error("frame capacity"); }
      try { await validate(operation); await proof?.(); } catch (error) { fail(); throw error; }
      if (abort.signal.aborted) throw new Error("closed");
      if (ws.readyState !== WebSocket.OPEN || ws.bufferedAmount + bytes > MAX_BYTES) {
        if (optional) return; throw new Error("capacity");
      }
      await new Promise<void>((resolve, reject) => ws.send(raw, { binary: false, compress: false }, error => error ? reject(error) : resolve()));
    });
    writing = run.catch(() => undefined);
    return run;
  };
  const contextAliasesEnabled = Boolean(wiring);
  if (wiring && backend.profile.descriptorSeam) context = wiring.attach({
    request, authority: initial, nativeConnection: backend.profile.descriptorSeam.nativeConnection,
    backendId: backend.profile.descriptorSeam.backendId, signal: abort.signal, validate,
    // Same drain-time authority recheck and backpressure as any egress frame, plus the wiring's
    // connection proof; an optional notification is dropped under backpressure rather than
    // failing the channel. Never a detached send.
    async emit(raw, optional, proof) {
      if (abort.signal.aborted) return;
      try { await write(raw, "read", optional, proof); } catch { fail(); }
    },
  });
  ws.on("error", fail); ws.once("close", fail);
  ws.on("message", (data: RawData, binary) => {
    if (abort.signal.aborted) return;
    try {
      if (binary) throw new Error("text required");
      const bytes = Array.isArray(data) ? Buffer.concat(data) : Buffer.isBuffer(data) ? data : Buffer.from(data);
      if (bytes.length > MAX_FRAME || retained + bytes.length > MAX_BYTES || queue.length + Number(active) >= MAX_FRAMES) throw new Error("capacity");
      const raw = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
      parseAcpWire(raw); retained += bytes.length; queue.push({ raw, bytes: bytes.length }); wake?.(); wake = undefined;
    } catch { fail(); }
  });
  const ingress = (async () => {
    try {
      while (!abort.signal.aborted) {
        const frame = queue.shift();
        if (!frame) { await new Promise<void>(resolve => { wake = resolve; }); continue; }
        active = true;
        const parsed = parseAcpWire(frame.raw);
        // Reserved Core->Gateway namespace: a client frame there is a protocol violation.
        if (contextAliasesEnabled && parsed.method?.startsWith(ACP_INTERNAL_PREFIX)) throw new Error("reserved method");
        const local = contextAliasesEnabled && parsed.method === ACP_CONTEXT_RESOLVE_METHOD;
        await validate(intent ? (parsed.method === "_nexus/resume_initial_launch" ? "bootstrap-create" : "bootstrap") : local ? "read" : policy(parsed));
        if (parsed.kind === "request") {
          const size = Buffer.byteLength(parsed.idKey!);
          if (requests.has(parsed.idKey!) || locals.has(parsed.idKey!) || requests.size + locals.size >= 32 || requestBytes + size > MAX_BYTES) throw new Error("request capacity");
          if (local) locals.add(parsed.idKey!); else requests.set(parsed.idKey!, size);
          requestBytes += size;
        }
        if (local) {
          const key = parsed.idKey; const size = key === undefined ? 0 : Buffer.byteLength(key);
          // The local work holds this frame across its awaits, so its whole raw size stays
          // charged against ingress retention until it settles, released exactly once. Close
          // has already zeroed the accounting, so a later settle releases nothing.
          let charged = frame.bytes;
          const release = () => {
            if (key !== undefined && locals.delete(key)) requestBytes -= size;
            if (!abort.signal.aborted) retained -= charged;
            charged = 0;
          };
          if (context) {
            context.resolve(parsed, release);
          } else if (parsed.kind === "request") {
            const reply = acpWireError(parsed, -32003, "ACP context alias unavailable")!;
            void write(reply, "read").catch(fail).finally(release);
          } else {
            release();
          }
          active = false; continue;
        }
        // Recorded before forwarding: Core's descriptor may precede the send's completion.
        context?.request(parsed);
        await backend.send(frame.raw);
        retained -= frame.bytes; active = false;
      }
    } catch { fail(); }
  })();
  const egress = (async () => {
    try {
      while (!abort.signal.aborted) {
        const raw = await backend.receive(); if (raw === null) { fail(); break; }
        const parsed = parseAcpWire(raw);
        // Server-only frames are intercepted and NEVER reach the WebSocket.
        if (contextAliasesEnabled && parsed.method?.startsWith(ACP_INTERNAL_PREFIX)) { context?.descriptor(parsed); continue; }
        // Only the Gateway generates `_nexus/context/` frames, so a backend lookalike (request or
        // notification, compared on the decoded method) is dropped like an unmatched descriptor:
        // never forwarded, and a noisy agent cannot close the client's channel with it.
        if (contextAliasesEnabled && parsed.method?.startsWith(ACP_CONTEXT_PREFIX)) { context?.reserved(); continue; }
        const operation = intent ? "bootstrap" : parsed.kind === "request" ? "respond" : "read";
        let arm: (() => void) | undefined;
        if (parsed.kind === "response") {
          const size = requests.get(parsed.idKey!); if (size === undefined) throw new Error("unowned response");
          requests.delete(parsed.idKey!); requestBytes -= size;
          arm = context?.response(parsed);
        }
        // Forwarded unchanged, authority rechecked in its writer turn; registration is armed
        // only afterwards.
        await write(raw, operation);
        arm?.();
      }
    } catch { fail(); }
  })();
  return { close, closed: Promise.allSettled([ingress, egress]).then(async () => { await close(); }) };
}

function policy(frame: AcpWireFrame): AcpAuthorityOperation {
  if (frame.kind === "response") return "respond";
  switch (frame.method) {
    case "initialize": case "session/list": case "_nexus/session/queue/snapshot": return "read";
    case "session/new": return "create";
    case "session/prompt": return "prompt";
    // Pushes already-queued native input into the turn, backgrounds an active task, or mutates pending session queue rows.
    // T-1234: send-now presses a harness key in the agent's terminal: an operator control, not prompt authority.
    case "_nexus/session/send_queued_now": return "operator-control";
    case "_nexus/session/background_task": case "_nexus/session/queue/mutate": return "prompt";
    case "session/cancel": case "session/set_config_option": case "session/set_mode": case "session/set_model": return "configure";
    case "authenticate": case "logout": return "admin";
    case "_nexus/resume_initial_launch": return "bootstrap-create";
    default: return "connect";
  }
}
function sameBinding(a: AcpChannelSelector, b: AcpChannelSelector) {
  return a.agentId === b.agentId && a.runtimeId === b.runtimeId && a.sessionId === b.sessionId;
}
function reject(socket: Duplex, status: number) {
  if (socket.destroyed) return;
  socket.end(`HTTP/1.1 ${status} ACP unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`, () => socket.destroy());
}
function cancellable<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(new Error("closed")); signal.addEventListener("abort", abort, { once: true });
    // Always consume this already-created promise, including an immediate auth
    // rejection when shutdown won before this function was entered.
    promise.then(value => { signal.removeEventListener("abort", abort); resolve(value); },
      error => { signal.removeEventListener("abort", abort); reject(error); });
    if (signal.aborted) abort();
  });
}
