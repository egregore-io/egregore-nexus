import type { Client } from "@libsql/client";
import type { GatewayCallerIdentity } from "../api/http";
import type { AcpAuthorityOperation, AcpChannelAuthority, AcpChannelBinding } from "./authority";
import { requireContextText, requireStoreInstanceId, type AcpContextOwnerAuthority } from "./contextOwner";
import { makeAcpSessionRegistry, type AcpContextBinding } from "./sessionRegistry";
import { parseSessionAcpState, type AcpBinding } from "./session";
import { acpWireError, parseAcpWire, type AcpWireFrame } from "./wire";

/** Private Core->Gateway frame and Gateway-local client additions (rename here only). */
export const ACP_INTERNAL_PREFIX = "_nexus/internal/";
export const ACP_CONTEXT_DESCRIPTOR_METHOD = "_nexus/internal/context_descriptor";
/** Gateway-generated only: a backend frame with a method under this prefix is never forwarded. */
export const ACP_CONTEXT_PREFIX = "_nexus/context/";
export const ACP_CONTEXT_ALIAS_METHOD = "_nexus/context/alias";
export const ACP_CONTEXT_RESOLVE_METHOD = "_nexus/context/resolve";
const DESCRIPTOR_FIELDS = ["version", "publicSessionId", "nativeContextId", "nativeConnection", "backendId", "provenance", "responseId"] as const;
const PROVENANCE = "native-session-new";
const MAX_DESCRIPTOR_BYTES = 8 * 1024;
const MAX_RETAINED_BYTES = 64 * 1024;
const MAX_RUNNING = 2;
const MAX_QUEUED = 8;
const RESOLVE_REFUSAL = { code: -32003, message: "ACP context alias unavailable" } as const;

export interface AcpContextWiringDeps {
  /** The existing serialized Gateway store and its validated component instance. */
  readonly db: Client;
  readonly storeInstanceId: string;
  readonly resolveOwner: (request: Request, target: AcpChannelBinding, operation: AcpAuthorityOperation, signal?: AbortSignal) => Promise<AcpContextOwnerAuthority>;
  /** Core `agent.acp.state` for the exact binding; reread on every repository check. */
  readonly state: (binding: AcpBinding, caller: GatewayCallerIdentity, signal: AbortSignal) => Promise<unknown>;
  /** Safe codes only; never identifiers, locators or credentials. */
  readonly log?: (code: string) => void;
  /** Test seam; production uses the unchanged slice-1 repository. */
  readonly makeRegistry?: typeof makeAcpSessionRegistry;
}
/** The channel's own evidence and its single egress writer. */
export interface AcpContextChannelHost {
  readonly request: Request;
  readonly authority: AcpChannelAuthority;
  /** Captured from this channel's ACK: cached evidence, never sufficient alone. */
  readonly nativeConnection: string;
  /** Core-certified in this channel's ACK, from the same captured Bridge as the connection. */
  readonly backendId: string;
  readonly signal: AbortSignal;
  /** Current channel authority: same principal and binding, or throws. */
  validate(operation: AcpAuthorityOperation): Promise<void>;
  /**
   * Enqueue to the single egress writer; optional frames are dropped under backpressure. The
   * writer rechecks channel authority and then runs `proof` inside the frame's own queued turn,
   * immediately before sending; either failing sends nothing and closes the channel. A frame
   * over the channel's 16 MiB frame bound is never sent either: the writer closes the channel.
   */
  emit(raw: string, optional: boolean, proof?: () => Promise<void>): Promise<void>;
}
interface Descriptor {
  readonly bytes: number; readonly publicSessionId: string; readonly nativeContextId: string;
  readonly nativeConnection: string; readonly backendId: string; readonly provenance: string;
}
interface Task extends Descriptor { state: "stashed" | "queued" | "running" | "done" }
interface Outstanding { readonly idJson: string; state: "open" | "stashed" | "poisoned"; task?: Task }

const sameBinding = (a: AcpChannelBinding, b: AcpChannelBinding) => a.agentId === b.agentId && a.runtimeId === b.runtimeId && a.sessionId === b.sessionId;
const deny = (): never => { throw new Error("ACP context authority unavailable"); };

/** Correlation key is the exact parseAcpWire idKey of the descriptor's raw responseId token. */
function readDescriptor(frame: AcpWireFrame): { key?: string; idJson?: string; value?: Descriptor } {
  let key: string | undefined; let idJson: string | undefined;
  try {
    if (frame.kind !== "notification" || frame.method !== ACP_CONTEXT_DESCRIPTOR_METHOD) return {};
    const params = parseAcpWire(frame.raw, undefined, { params: true }).paramsJson;
    const token = params?.get("responseId");
    if (!params || token === undefined) return {};
    // An explicit null token is a real id (idKey "null"); only an absent responseId has none.
    const id = parseAcpWire(`{"jsonrpc":"2.0","id":${token},"result":null}`);
    if (id.idKey === undefined) return {};
    key = id.idKey; idJson = id.idJson;
    const bytes = Buffer.byteLength(frame.raw);
    if (bytes > MAX_DESCRIPTOR_BYTES || params.size !== DESCRIPTOR_FIELDS.length || DESCRIPTOR_FIELDS.some(field => !params.has(field)) ||
        params.get("version") !== "1") return { key, idJson };
    const text = (field: (typeof DESCRIPTOR_FIELDS)[number], max = 256): string => {
      const raw = params.get(field)!; if (!raw.startsWith('"')) return deny();
      const value: unknown = JSON.parse(raw); requireContextText(value, max); return value;
    };
    const value = { bytes, publicSessionId: text("publicSessionId"), nativeContextId: text("nativeContextId", 1024),
      nativeConnection: text("nativeConnection"), backendId: text("backendId"), provenance: text("provenance") };
    if (!value.publicSessionId.startsWith("context-") || value.publicSessionId === "context-" || value.provenance !== PROVENANCE) return { key, idJson };
    return { key, idJson, value };
  } catch { return { key, idJson }; }
}

/**
 * Flag-on wiring between one ACP channel and the slice-1 alias repository. Registration is
 * off the response path, owned and bounded per channel; disclosure goes through the channel's
 * single egress writer. Any failure sends nothing and is never retried. Best-effort only.
 */
export function makeAcpContextWiring(deps: AcpContextWiringDeps) {
  if (!deps?.db || typeof deps.resolveOwner !== "function" || typeof deps.state !== "function") throw new TypeError("invalid ACP context wiring");
  requireStoreInstanceId(deps.storeInstanceId);
  const log = deps.log ?? ((code: string) => { process.stderr.write(`[gateway:acp-context] ${code}\n`); });
  return Object.freeze({ attach(host: AcpContextChannelHost) {
    const binding: AcpChannelBinding = Object.freeze({ agentId: host.authority.binding.agentId, runtimeId: host.authority.binding.runtimeId, sessionId: host.authority.binding.sessionId });
    const connection = host.nativeConnection;
    // One channel, one backend: the ACK's, never the Gateway's own runtime records.
    const backendId = host.backendId;
    let retired = false;
    const outstanding = new Map<string, Outstanding>();
    const tasks = new Set<Task>(); const queue: Task[] = []; const owned = new Set<Promise<void>>();
    let retainedBytes = 0; let waiting = 0; let running = 0;
    const live = () => { if (retired || host.signal.aborted) deny(); };

    // Rereads the SAME captured native connection from Core; a missing, null or different
    // connection never re-selects a successor. Used by every repository check and again by
    // the writer immediately before any metadata frame is disclosed.
    const proveConnection = async () => {
      live();
      const state = parseSessionAcpState(await deps.state({ agentId: binding.agentId, sessionId: binding.sessionId }, host.authority.caller, host.signal),
        { agentId: binding.agentId, sessionId: binding.sessionId });
      live();
      if (state.binding.runtimeId !== binding.runtimeId || state.nativeConnection !== connection) deny();
    };
    // Rereads channel authority, owner and the current connection on every repository check.
    const authorize = async (_target: AcpContextBinding, operation: "register" | "resolve") => {
      const op = operation === "register" ? "create" : "read";
      live(); await host.validate(op); live();
      const current = await deps.resolveOwner(host.request, binding, op, host.signal); live();
      if (!sameBinding(current.binding, binding)) deny();
      await proveConnection();
      return { owner: current.owner, binding: { agentId: binding.agentId, backendId, runtimeId: binding.runtimeId, sessionId: binding.sessionId, nativeOwnerGeneration: connection } };
    };
    const registry = (deps.makeRegistry ?? makeAcpSessionRegistry)({ db: deps.db, storeInstanceId: deps.storeInstanceId, authorize });

    const release = (task: Task) => {
      if (task.state === "done") return;
      retainedBytes -= task.bytes; if (task.state === "running") running--; else waiting--;
      task.state = "done"; tasks.delete(task);
    };
    const execute = async (task: Task) => {
      try {
        const alias = await registry.register({ agentId: binding.agentId, backendId: task.backendId, runtimeId: binding.runtimeId, sessionId: binding.sessionId,
          nativeOwnerGeneration: task.nativeConnection, nativeContextId: task.nativeContextId, provenance: task.provenance });
        if (retired || host.signal.aborted) return;
        await host.emit(JSON.stringify({ jsonrpc: "2.0", method: ACP_CONTEXT_ALIAS_METHOD, params: { sessionId: task.publicSessionId, alias } }), true, proveConnection);
      } catch { log("acp_context_registration_failed"); }
    };
    const pump = () => {
      while (!retired && running < MAX_RUNNING && queue.length) {
        const task = queue.shift()!; waiting--; running++; task.state = "running";
        const run: Promise<void> = execute(task).finally(() => { release(task); owned.delete(run); pump(); });
        owned.add(run);
      }
    };
    const poison = (entry: Outstanding, code: string) => {
      if (entry.task) release(entry.task);
      entry.task = undefined; entry.state = "poisoned"; log(code);
    };

    return Object.freeze({
      /**
       * Ingress: record an outstanding client session/new before it is forwarded. An explicit
       * `"id":null` is a request like any other; a frame without an id member is a notification
       * and is never tracked.
       */
      request(frame: AcpWireFrame) {
        if (retired || frame.kind !== "request" || frame.method !== "session/new" || frame.idKey === undefined) return;
        outstanding.set(frame.idKey, { idJson: frame.idJson!, state: "open" });
      },
      /** Egress: an intercepted reserved frame. Never forwarded; may only stash, never register. */
      descriptor(frame: AcpWireFrame) {
        if (retired) return;
        const read = readDescriptor(frame);
        const entry = read.key === undefined ? undefined : outstanding.get(read.key);
        if (!entry) { log("acp_context_descriptor_unmatched"); return; }
        const value = read.value;
        // Exactly one well-formed descriptor per outstanding session/new, with the client's
        // exact id lexeme and this channel's captured connection; anything else poisons it.
        if (entry.state !== "open" || read.idJson !== entry.idJson || !value || value.nativeConnection !== connection) { poison(entry, "acp_context_descriptor_rejected"); return; }
        // A descriptor for any backend other than the one Core certified in the ACK is discarded.
        if (value.backendId !== backendId) { poison(entry, "acp_context_backend_mismatch"); return; }
        if (waiting >= MAX_QUEUED || retainedBytes + value.bytes > MAX_RETAINED_BYTES) { poison(entry, "acp_context_registrar_capacity"); return; }
        const task: Task = { ...value, state: "stashed" };
        retainedBytes += task.bytes; waiting++; tasks.add(task); entry.task = task; entry.state = "stashed";
      },
      /** Egress: a backend frame in the Gateway-owned `_nexus/context/` namespace. Dropped, never forwarded. */
      reserved() { log("acp_context_backend_reserved"); },
      /** Egress: a response about to be forwarded unchanged. Returns the arm step for after forwarding. */
      response(frame: AcpWireFrame): (() => void) | undefined {
        const entry = frame.idKey === undefined ? undefined : outstanding.get(frame.idKey);
        if (!entry) return undefined;
        outstanding.delete(frame.idKey!);
        const task = entry.task;
        if (entry.state !== "stashed" || !task) return undefined;
        let sessionId: unknown;
        try {
          // The wire scan already refused duplicate keys; only a string field is read here.
          const value = JSON.parse(frame.raw);
          if (value.error === undefined && value.result !== null && typeof value.result === "object" && !Array.isArray(value.result)) sessionId = value.result.sessionId;
        } catch { sessionId = undefined; }
        if (typeof sessionId !== "string" || sessionId !== task.publicSessionId) { release(task); log("acp_context_response_mismatch"); return undefined; }
        return () => {
          if (task.state !== "stashed") return;
          if (retired) { release(task); return; }
          task.state = "queued"; queue.push(task); pump();
        };
      },
      /** Ingress: a Gateway-local metadata lookup. Never forwarded to Core. */
      resolve(frame: AcpWireFrame, settled: () => void) {
        if (retired || frame.kind !== "request") { settled(); return; }
        const run: Promise<void> = (async () => {
          let reply = acpWireError(frame, RESOLVE_REFUSAL.code, RESOLVE_REFUSAL.message)!;
          // Only a result discloses metadata, so only a result needs the connection proof.
          let proof: (() => Promise<void>) | undefined;
          try {
            const params = parseAcpWire(frame.raw, undefined, { params: true }).paramsJson;
            const token = params?.get("alias");
            if (params?.size !== 1 || !token?.startsWith('"')) deny();
            const record = await registry.resolve(JSON.parse(token!), { agentId: binding.agentId, backendId, runtimeId: binding.runtimeId,
              sessionId: binding.sessionId, nativeOwnerGeneration: connection });
            // Metadata only: never the native context id, provenance or connection.
            reply = `{"jsonrpc":"2.0","id":${frame.idJson},"result":${JSON.stringify({ alias: record.alias, agentId: record.descriptor.agentId, backendId: record.descriptor.backendId, createdAt: record.createdAt })}}`;
            proof = proveConnection;
          } catch { /* one uniform refusal for unknown, foreign, stale and malformed */ }
          if (!retired && !host.signal.aborted) await host.emit(reply, false, proof);
        })().catch(() => undefined).finally(() => { owned.delete(run); settled(); });
        owned.add(run);
      },
      /** Retire queued/stashed work, stop disclosure, and join running work. */
      async close() {
        retired = true;
        for (const task of [...tasks]) if (task.state !== "running") release(task);
        queue.length = 0; outstanding.clear();
        while (owned.size) await Promise.allSettled([...owned]);
      },
    });
  } });
}
export type AcpContextWiring = ReturnType<typeof makeAcpContextWiring>;
