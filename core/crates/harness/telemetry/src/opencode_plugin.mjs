import { createHash, randomBytes } from "node:crypto";

const guard = globalThis.__nexusOpenCodePlugin ??= {};

function log(message) {
  process.stderr.write(`[nexus-opencode-plugin] ${message}\n`);
}

export const nexus = async () => {
  if (guard.hooks) return guard.hooks;

  const bridgeUrl = process.env.NEXUS_OPENCODE_BRIDGE_URL?.trim();
  const bridgeToken = process.env.NEXUS_OPENCODE_BRIDGE_TOKEN?.trim();
  const serverUrl = process.env.NEXUS_OPENCODE_SERVER_URL?.trim();
  const serverUser = process.env.OPENCODE_SERVER_USERNAME?.trim() || "opencode";
  const serverPassword = process.env.OPENCODE_SERVER_PASSWORD?.trim();
  const name = process.env.NEXUS_NAME?.trim() || process.env.NEXUS_AGENT_ID?.trim();
  const project = process.env.NEXUS_PROJECT?.trim() || "default";
  const explicitSession = process.env.NEXUS_OPENCODE_SESSION_ID?.trim();
  const configuredPromptModel = process.env.NEXUS_OPENCODE_PROMPT_MODEL?.trim();
  const configuredPromptAgent = process.env.NEXUS_OPENCODE_PROMPT_AGENT?.trim();

  if (!bridgeUrl || !bridgeToken || !serverUrl || !serverPassword || !name) {
    log("missing Nexus/OpenCode identity; plugin inert");
    return {};
  }

  const serverAuth = `Basic ${Buffer.from(`${serverUser}:${serverPassword}`).toString("base64")}`;
  let sessionID;
  let busy = false;
  let nativeBusy = false;
  let nativeBusyEpoch = 0;
  let activeTurn;
  let deferredTurn;
  let pollStarted = false;
  const roles = new Map();
  const partText = new Map();
  const userMessageEmitCount = new Map();
  const MAX_USER_MESSAGE_EMIT_COUNTS = 4096;
  const userInputIncarnation = randomBytes(6).toString("hex");
  let userInputSequence = 0;
  let userMessageEmitEvicted = false;
  const canonicalInputs = new Map();
  let messageClock = 0n;
  let turnEndEmitted = false;
  let promptContext;
  let modelSelectionAvailable = false;
  let acpPromptContext;
  let telemetrySequence = 0;
  let telemetryTail = Promise.resolve();
  let telemetryPending = 0;
  let telemetryBytes = 0;
  let telemetryStopped = false;
  let telemetryRoot;
  const providerLimitsCache = new Map();
  const MAX_PROVIDER_LIMITS_CACHE = 256;
  // Child sessions. Ancestry comes only from native `session.created` parentID links (never
  // from names, text or timing) and is bounded; task refs come from the root's own task parts.
  // Every child event carries a source ref within this plugin instance's generation.
  // Every child map is bounded and evicts its oldest entry; each eviction has a visible
  // consequence rather than a silent one: an evicted ancestry entry makes later events
  // unresolved, an evicted role makes later text carry role "unknown", an evicted active
  // session gets a forced turn_end, and an evicted text prior makes the next update a
  // snapshot instead of a delta. Text priors are kept as length plus digest, never the text.
  const MAX_CHILD_ENTRIES = 256;
  const MAX_CHILD_ROLES = 1024;
  const MAX_CHILD_TEXT_PARTS = 512;
  // A native id is retained or referenced only as a nonempty string within this byte cap;
  // anything else (a number, an object, an oversized string) is malformed and never becomes a
  // map key, a child id or a source ref component.
  const MAX_NATIVE_ID_BYTES = 512;
  const nativeId = value =>
    typeof value === "string" && value.length > 0 && Buffer.byteLength(value) <= MAX_NATIVE_ID_BYTES
      ? value
      : undefined;
  const nativeRole = value => (value === "user" || value === "assistant" ? value : undefined);
  const ancestry = new Map();
  const childRefs = new Map();
  const childRoles = new Map();
  const childActive = new Map();
  const childTextPriors = new Map();
  const childGeneration = `${process.pid.toString(36)}-${Date.now().toString(36)}`;
  let childSequence = 0;

  async function bridge(path, init = {}, timeoutMs = 30_000) {
    const res = await fetch(`${bridgeUrl}${path}`, {
      ...init,
      signal: init.signal ?? AbortSignal.timeout(timeoutMs),
      headers: {
        authorization: `Bearer ${bridgeToken}`,
        "content-type": "application/json",
        ...(init.headers ?? {}),
      },
    });
    if (res.status === 204) return undefined;
    if (!res.ok) throw new Error(`Nexus bridge HTTP ${res.status} ${res.statusText} for ${path}`);
    return await res.json();
  }

  async function opencode(path, init = {}, timeoutMs = 30_000) {
    const res = await fetch(`${serverUrl}${path}`, {
      ...init,
      signal: init.signal ?? AbortSignal.timeout(timeoutMs),
      headers: {
        authorization: serverAuth,
        "content-type": "application/json",
        ...(init.headers ?? {}),
      },
    });
    if (res.status === 204) return undefined;
    if (!res.ok) throw new Error(`OpenCode HTTP ${res.status} ${res.statusText} for ${path}`);
    return await res.json();
  }

  // ACP-owned native reads never enter the permissive legacy JSON/cache path.
  // Check declared and streamed bytes before joining/decoding/parsing. The same
  // cap also covers the final synchronous message body without lexical rewriting.
  async function readAcpNativeBody(response, label) {
    const limit = 128 * 1024;
    const declared = response.headers.get("content-length");
    if (declared !== null && (declared.length > 20 || !/^\d+$/.test(declared) || BigInt(declared) > BigInt(limit))) {
      await response.body?.cancel();
      throw new Error(`OpenCode ACP ${label} exceeds 128 KiB or has invalid content length`);
    }
    // One fixed byte reservation, not a retained array of arbitrarily many
    // tiny stream-chunk objects. Decode only the initialized prefix on success.
    const buffer = Buffer.allocUnsafe(limit);
    let bytes = 0;
    const reader = response.body?.getReader();
    if (reader) {
      try {
        while (true) {
          const {done, value} = await reader.read();
          if (done) break;
          if (value.byteLength > limit - bytes) throw new Error(`OpenCode ACP ${label} exceeds 128 KiB`);
          buffer.set(value, bytes);
          bytes += value.byteLength;
        }
      } catch (error) {
        try { await reader.cancel(); } catch { /* Preserve the original read failure. */ }
        throw error;
      } finally { reader.releaseLock(); }
    }
    try { return new TextDecoder("utf-8", {fatal:true}).decode(buffer.subarray(0, bytes)); }
    catch { throw new Error(`OpenCode ACP ${label} has invalid UTF-8`); }
  }

  async function acpConfiguration(path) {
    const response = await fetch(`${serverUrl}${path}`, {
      redirect: "error", signal: AbortSignal.timeout(10_000),
      headers: {authorization:serverAuth, "content-type":"application/json"},
    });
    if (response.status !== 200) {
      await response.body?.cancel();
      throw new Error(`OpenCode ACP configuration HTTP ${response.status}`);
    }
    const raw = await readAcpNativeBody(response, "configuration");
    try { return JSON.parse(raw); }
    catch { throw new Error("OpenCode ACP invalid configuration JSON"); }
  }

  async function resolveAcpPromptContext() {
    if (acpPromptContext) return acpPromptContext;
    // Only this bounded strict lookup can populate ACP's cache. A prior legacy
    // lookup (including a failed or oversized permissive lookup) grants no proof.
    acpPromptContext = (async () => {
      const object = value => value !== null && typeof value === "object" && !Array.isArray(value);
      const string = value => typeof value === "string" && value.trim().length > 0;
      const invalid = () => { throw new Error("OpenCode ACP invalid configuration basis"); };
      const cfg = await acpConfiguration("/config");
      if (!object(cfg) || (cfg.default_agent !== undefined && !string(cfg.default_agent)) ||
          (cfg.model !== undefined && !string(cfg.model))) invalid();
      const selected = configuredPromptModel ?? cfg.model;
      let model = parseModelRef(selected);
      if (selected !== undefined && !model) invalid();
      if (!model) {
        const result = await acpConfiguration("/config/providers");
        if (!object(result) || !Array.isArray(result.providers) ||
            (result.default !== undefined && !object(result.default))) invalid();
        if (result.default && Object.values(result.default).some(value => !string(value))) invalid();
        for (const provider of result.providers) {
          if (!object(provider) || !string(provider.id) || !object(provider.models)) invalid();
          if (Object.values(provider.models).some(value => !string(value) &&
              (!object(value) || (value.id !== undefined && !string(value.id))))) invalid();
        }
        for (const provider of result.providers) {
          const modelID = result.default?.[provider.id] ?? firstProviderModel(provider);
          if (modelID) { model = {providerID:provider.id, modelID}; break; }
        }
        if (!model || !string(model.providerID) || !string(model.modelID)) invalid();
      }
      return {agent:configuredPromptAgent || cfg.default_agent || "build", model};
    })();
    return acpPromptContext;
  }

  function parseModelRef(value) {
    if (!value || !value.includes("/")) return undefined;
    const [providerID, ...rest] = value.split("/");
    const modelID = rest.join("/");
    if (!providerID || !modelID) return undefined;
    return { providerID, modelID };
  }

  function firstProviderModel(provider) {
    const models = provider?.models ?? {};
    const first = Object.values(models)[0];
    if (typeof first === "string") return first;
    if (first?.id) return first.id;
    return Object.keys(models)[0];
  }

  async function resolvePromptContext() {
    if (promptContext) return promptContext;
    promptContext = (async () => {
      let cfg = {};
      try {
        cfg = await opencode("/config", {}, 10_000) ?? {};
      } catch (error) {
        log(`config lookup failed: ${error.message}`);
      }
      let model = parseModelRef(configuredPromptModel) ?? parseModelRef(cfg.model);
      if (!model) {
        try {
          const result = await opencode("/config/providers", {}, 10_000);
          const providers = Array.isArray(result?.providers) ? result.providers : [];
          for (const provider of providers) {
            const providerID = provider?.id;
            if (!providerID) continue;
            const modelID = result?.default?.[providerID] ?? firstProviderModel(provider);
            if (modelID) {
              model = { providerID, modelID };
              break;
            }
          }
        } catch (error) {
          log(`provider lookup failed: ${error.message}`);
        }
      }
      return {
        agent: configuredPromptAgent || cfg.default_agent || "build",
        model,
      };
    })();
    return promptContext;
  }

  async function publishModelCatalog() {
    const session = await ensureSession();
    if (!session) return;
    try {
      const catalog = await opencode("/provider", {}, 5_000);
      if (!Array.isArray(catalog?.all) || !Array.isArray(catalog?.connected)) return;
      const connected = new Set(catalog.connected);
      const options = catalog.all.flatMap(provider => {
        if (!connected.has(provider?.id)) return [];
        return Object.entries(provider.models ?? {}).flatMap(([model, descriptor]) => {
          if (!descriptor || descriptor.status === "deprecated" || descriptor.disabled === true) return [];
          const efforts = Object.entries(descriptor.variants ?? {})
            .filter(([, value]) => value && value.disabled !== true)
            .map(([effort]) => effort);
          return [{provider: provider.id, model, name: descriptor.name || model, efforts}];
        });
      });
      if (options.length === 0 || options.length > 512) return;
      const body = JSON.stringify({sessionId: session, options});
      // Native discovery can finish before Nexus binds the plugin's ready-handshake root.
      for (let attempt = 0; attempt < 12; ++attempt) {
        try {
          await bridge("/model-catalog", {method: "POST", body}, 1_000);
          modelSelectionAvailable = true;
          return;
        } catch (error) {
          if (!error.message.includes("HTTP 409")) throw error;
          await new Promise(resolve => setTimeout(resolve, 250));
        }
      }
    } catch (error) {
      log(`model catalog unavailable: ${error.message}`);
    }
  }

  let lastReportedBusy;
  async function reportBusy(isBusy) {
    const next = Boolean(isBusy);
    if (lastReportedBusy === next) return;
    lastReportedBusy = next;
    try {
      await bridge("/status", { method: "POST", body: JSON.stringify({ busy: next }) }, 5_000);
    } catch (error) {
      log(`status bridge failed: ${error.message}`);
    }
  }

  let interruptPollStopped = false;
  async function pollInterrupts() {
    while (!interruptPollStopped) {
      try {
        const req = await bridge("/interrupt/next", {}, 35_000);
        if (!req?.id) continue;
        let ok = false;
        let error;
        try {
          const id = await ensureSession();
          if (!id) throw new Error("OpenCode session is not ready");
          await opencode(`/session/${encodeURIComponent(id)}/abort`, { method: "POST", body: "{}" }, 10_000);
          ok = true;
        } catch (err) {
          error = err?.message || String(err);
          log(`session abort failed: ${error}`);
        }
        try {
          await bridge(`/interrupt/${encodeURIComponent(req.id)}/ack`, {
            method: "POST",
            body: JSON.stringify(ok ? { ok: true } : { ok: false, error }),
          }, 10_000);
        } catch (ackErr) {
          log(`interrupt ack failed: ${ackErr.message}`);
        }
      } catch {
        if (!interruptPollStopped) await new Promise((resolve) => setTimeout(resolve, 1_000));
      }
    }
  }

  async function emit(kind, data = {}) {
    try {
      await bridge("/event", { method: "POST", body: JSON.stringify({ kind, data }) }, 10_000);
    } catch (error) {
      log(`event bridge failed: ${error.message}`);
    }
  }

  async function emitTurnEnd() {
    if (turnEndEmitted) return;
    turnEndEmitted = true;
    await emit("turn_end", {});
  }

  function ours(id) {
    return Boolean(id && telemetryRoot && id === telemetryRoot);
  }

  // Insert or refresh, evicting the oldest entry past `limit`; returns the evicted key.
  function remember(map, key, value, limit = MAX_CHILD_ENTRIES) {
    if (map.has(key)) map.delete(key);
    map.set(key, value);
    if (map.size > limit) {
      const oldest = map.keys().next().value;
      map.delete(oldest);
      return oldest;
    }
    return undefined;
  }

  // Follow native parentID links toward the captured root. Verified only when the chain
  // reaches the root; depth is then the hop count. Bounded by the ancestry map itself.
  function lineage(id) {
    const seen = new Set();
    let cursor = id;
    let hops = 0;
    while (cursor && !seen.has(cursor) && hops <= MAX_CHILD_ENTRIES) {
      if (cursor === telemetryRoot) return { verified: true, depth: hops };
      seen.add(cursor);
      const entry = ancestry.get(cursor);
      if (!entry) return { verified: false };
      cursor = entry.parentID;
      hops += 1;
    }
    return { verified: false };
  }

  function childStream(id) {
    const child = { harness: "opencode", root: telemetryRoot ?? "", id, locator: `opencode:session/${id}` };
    const entry = ancestry.get(id);
    if (entry?.parentID) child.parent = entry.parentID;
    const ref = childRefs.get(id);
    if (ref) child.parentRef = ref;
    const line = lineage(id);
    if (line.verified) {
      child.depth = line.depth;
      child.resolution = "lineage_verified";
      child.evidence = "session.created.parentID chain to root";
    } else {
      child.resolution = "unresolved";
    }
    return child;
  }

  // A part whose session id is missing or malformed cannot be attributed to any child: it
  // goes to one unresolved lane per root under a fixed locator, with the native message and
  // part ids only in the source ref and the provenance ("missing" or "malformed") in the
  // data. No id or role is invented for it.
  function unidentifiedStream() {
    return {
      harness: "opencode",
      root: telemetryRoot ?? "",
      locator: "opencode:unidentified",
      resolution: "unresolved",
    };
  }

  async function postChild(child, id, kind, data, source) {
    const sequence = ++childSequence;
    const sourceRef = `opencode:${id ?? "-"}/${source.messageID ?? "-"}/${source.partID ?? "-"}@${childGeneration}#${sequence}`;
    try {
      await bridge("/child", {
        method: "POST",
        body: JSON.stringify({ child, kind, sourceRef, data }),
      }, 10_000);
    } catch (error) {
      log(`child bridge failed: ${error.message}`);
    }
  }

  async function emitChild(id, kind, data = {}, source = {}) {
    if (kind !== "turn_end") {
      const evicted = remember(childActive, id, true);
      if (evicted !== undefined && evicted !== id) {
        // Bounded active-session tracking: the evicted session is closed visibly.
        await postChild(childStream(evicted), evicted, "turn_end", { reason: "child_state_evicted" }, {});
      }
    }
    await postChild(childStream(id), id, kind, data, source);
  }

  async function endChildTurn(id) {
    if (!id || !childActive.has(id)) return;
    childActive.delete(id);
    await emitChild(id, "turn_end", {});
  }

  // Child text priors are (length, digest) per exact session/message/part key, so a part of
  // any size costs O(1) memory. A snapshot that extends a known prior yields a delta; a part
  // with no known prior (first sight, or evicted) yields the whole snapshot marked as such.
  function childTextUpdate(id, messageID, partID, part) {
    // Absent or nonstring text is no observation; an explicit empty string is a snapshot.
    const text = typeof part.text === "string" ? part.text : typeof part.content === "string" ? part.content : undefined;
    if (text === undefined) return undefined;
    // Without proven part identity there is no prior to relate to: every observation is an
    // independent snapshot and nothing is cached under a shared key.
    if (!id || !messageID || !partID) return { text, delivery: "snapshot" };
    // Injective key: the tuple encoded as JSON, never a delimiter-joined string.
    const key = JSON.stringify([id, messageID, partID]);
    const digest = value => createHash("sha1").update(value).digest("base64");
    const prior = childTextPriors.get(key);
    remember(childTextPriors, key, { len: text.length, digest: digest(text) }, MAX_CHILD_TEXT_PARTS);
    if (prior && text.length >= prior.len && digest(text.slice(0, prior.len)) === prior.digest) {
      const delta = text.slice(prior.len);
      return delta ? { text: delta, delivery: "delta" } : undefined;
    }
    // No prior (first sight, or evicted), or a snapshot that does not extend the prior: the
    // whole snapshot, marked as such. An explicit empty string replaces earlier text the same
    // way, so nothing downstream is left stale.
    return { text, delivery: "snapshot" };
  }

  // C-TOOL v1 (docs/tool-call-contract.md): `tool` = the registered machine name,
  // `input` = the structured args value; keys are omitted when absent, never null-padded.
  function toolPayload(part) {
    const toolName = String(part.tool ?? part.name ?? "tool");
    const payload = {
      id: String(part.callID ?? part.toolCallID ?? part.toolCallId ?? part.id ?? "tool"),
      tool: toolName,
      title: toolName,
      status: (part.state?.status ?? part.status) === "error"
        ? "failed" : (part.state?.status ?? part.status ?? "in_progress"),
    };
    const input = part.input ?? part.arguments ?? part.state?.input;
    if (input != null) payload.input = input;
    const output = part.output ?? part.result ?? part.state?.output;
    const error = part.state?.error;
    if (payload.status === "failed" && error != null) payload.content = error;
    else if (output != null) payload.content = output;
    return payload;
  }

  // A part of a session that is not the root: a child lane event, verified when native
  // ancestry reaches the root and unresolved otherwise. Never the parent lane, never
  // silently dropped: a missing session id goes to the unidentified unresolved lane and an
  // unknown role is carried as "unknown".
  async function observeChildPart(id, part, identity) {
    if (!telemetryRoot) {
      log("child part observed before the root is known; not attributable");
      return;
    }
    const messageID = nativeId(part.messageID ?? part.messageId);
    const partID = nativeId(part.id);
    const source = { messageID, partID };
    const type = part.type;
    const send = (kind, data) => id
      ? emitChild(id, kind, data, source)
      : postChild(unidentifiedStream(), undefined, kind, { ...data, identity }, source);
    if (type === "text" || type === "reasoning") {
      const update = childTextUpdate(id, messageID, partID, part);
      if (!update) return;
      const role = (messageID && (roles.get(messageID) ?? childRoles.get(messageID))) ?? "unknown";
      const data = { ...update };
      if (partID ?? messageID) data.itemId = partID ?? messageID;
      if (messageID) data.nativeMessageId = messageID;
      if (type === "reasoning") await send("thinking", data);
      else if (role === "user") {
        if (messageID ?? partID) data.clientMessageId = messageID ?? partID;
        await send("user_input", data);
      } else await send("text", role === "assistant" ? data : { ...data, role: "unknown" });
      return;
    }
    if (type === "tool") {
      await send("tool_call", toolPayload(part));
      return;
    }
    if (type === "step-finish") {
      if (id) await endChildTurn(id);
      else await send("turn_end", {});
    }
  }

  const sessionReady = (async () => {
    if (explicitSession) {
      sessionID = explicitSession;
      telemetryRoot = explicitSession;
      process.stderr.write(`[nexus-opencode-session] ${sessionID}\n`);
      return sessionID;
    }
    try {
      const res = await opencode("/session", {
        method: "POST",
        body: JSON.stringify({ title: `nexus:${project}:${name}` }),
      }, 10_000);
      if (res?.id) {
        sessionID = res.id;
        telemetryRoot = res.id;
        process.stderr.write(`[nexus-opencode-session] ${sessionID}\n`);
      }
    } catch (error) {
      log(`session create failed: ${error.message}`);
    }
    return sessionID;
  })();

  async function stopTelemetry() {
    if (telemetryStopped) return;
    telemetryStopped = true;
    const root = await sessionReady;
    if (!root) return;
    try { await bridge("/model", {method:"POST", body:JSON.stringify({info:{sessionID:root}, telemetry:{unavailable:true}})}, 1_000); }
    catch (error) { log(`telemetry owner unavailable: ${error.message}`); }
  }

  // Preserve callback order across capacity reads, including user rows/removals that determine
  // the native 100-row window. Bounds fail closed; this is not a second prompt/execution queue.
  function queueTelemetry(original, sequence, removed = false) {
    if (telemetryStopped || !telemetryRoot || original.sessionID !== telemetryRoot) return Promise.resolve();
    let raw;
    try {
      raw = JSON.stringify({sessionID:original.sessionID,id:original.id,role:original.role,
        providerID:original.providerID,modelID:original.modelID,finish:original.finish,tokens:original.tokens});
    } catch { return stopTelemetry(); }
    const bytes = Buffer.byteLength(raw);
    if (telemetryPending >= 256 || bytes > 1_048_576 - telemetryBytes) return stopTelemetry();
    const info = JSON.parse(raw);
    telemetryPending++;
    telemetryBytes += bytes;
    const pending = telemetryTail.then(async () => {
      const root = await sessionReady;
      if (telemetryStopped || !root || info.sessionID !== root) return;
      let contextCapacity = null;
      let outputReserve = null;
      if (!removed && info.role === "assistant" && info.tokens?.output > 0 && typeof info.providerID === "string" && typeof info.modelID === "string") {
        const limitKey = JSON.stringify([info.providerID, info.modelID]);
        let limits = providerLimitsCache.get(limitKey);
        if (limits === undefined) {
          try {
            const result = await opencode("/config/providers", {}, 1_000);
            const provider = Array.isArray(result?.providers)
              ? result.providers.find((entry) => entry?.id === info.providerID)
              : undefined;
            const descriptor = provider?.models?.[info.modelID];
            if (descriptor && typeof descriptor === "object") {
              limits = {
                context: descriptor.limit?.context ?? null,
                output: descriptor.limit?.output ?? null,
              };
              remember(providerLimitsCache, limitKey, limits, MAX_PROVIDER_LIMITS_CACHE);
            } else {
              limits = { context: null, output: null };
            }
          } catch (error) {
            log(`context capacity unavailable: ${error.message}`);
            limits = { context: null, output: null };
          }
        }
        contextCapacity = limits.context ?? null;
        outputReserve = limits.output ?? null;
      }
      if (telemetryStopped) return;
      await bridge("/model", {method:"POST", body:JSON.stringify({info,telemetry:{sequence,contextCapacity,outputReserve,removed}})}, 1_000);
    }).catch(async (error) => {
      log(`telemetry unavailable: ${error.message}`);
      await stopTelemetry();
    }).finally(() => {telemetryPending--; telemetryBytes -= bytes;});
    telemetryTail = pending;
    return pending;
  }

  async function ensureSession() {
    return await sessionReady;
  }

  function nextMessageId() {
    // OpenCode 1.17.17 accepts client-supplied IDs. Preserve its chronological
    // 48-bit timestamp/counter prefix and 14-character random suffix shape.
    const now = BigInt(Date.now()) * 4096n;
    messageClock = now > messageClock ? now : messageClock + 1n;
    return `msg_${messageClock.toString(16).padStart(12, "0").slice(-12)}${randomBytes(7).toString("hex")}`;
  }

  function observeUserReceipt(info, text) {
    const turn = activeTurn;
    if (turn?.phase !== "submitted" || !turn.nativeBinding || info.role !== "user" ||
        info.sessionID !== turn.nativeBinding.sessionID || info.id !== turn.nativeBinding.messageID) return;
    if (typeof text !== "string") return;
    turn.nativeInputObserved = true;
    if (!turn.receipt) {
      // message.part.updated (persisted text part) is post-persistence; chat.message is deliberately not used.
      turn.receipt = bridge(`/turn/${encodeURIComponent(turn.id)}/accepted`, {
        method: "POST", body: JSON.stringify({...turn.nativeBinding, text}),
      }, 10_000).then(result => result?.canonicalEcho === true);
      canonicalInputs.set(info.id, turn.receipt);
      while (canonicalInputs.size > 1024) canonicalInputs.delete(canonicalInputs.keys().next().value);
      // Retain rejection for exact later consumers without an unhandled-promise warning.
      void turn.receipt.catch(error => log(`native input receipt unavailable: ${error.message}`));
    }
    return turn.receipt;
  }

  async function completeActiveTurn() {
    if (!busy && !activeTurn) return;
    const turn = activeTurn;
    // ACP owns synchronous /message completion, not receipt/idle. In particular
    // a delayed native idle must never clear its immutable callback occurrence.
    if (turn?.acp && turn.phase === "submitted") return;
    if (turn && turn.phase !== "submitted") {
      // Local activity may end while our claimed command is still resolving
      // configuration/binding. That lifecycle does not belong to the command.
      busy = nativeBusy;
      await emitTurnEnd();
      await submitPreparedTurn(turn);
      return;
    }
    // A delayed idle from prior local work is not this prompt's completion.
    // Post-persistence identity is the first eligible native turn evidence.
    if (turn && !turn.receipt && !turn.nativeInputObserved) return;
    if (turn?.receipt) {
      try { await turn.receipt; }
      catch (error) { await failActiveTurn(error, undefined, turn); return; }
    }
    if (activeTurn !== turn) return;
    activeTurn = undefined;
    busy = false;
    void reportBusy(false);
    await emitTurnEnd();
    if (turn) {
      try {
        await bridge(`/turn/${encodeURIComponent(turn.id)}/complete`, { method: "POST", body: "{}" }, 10_000);
      } catch (error) {
        log(`turn complete failed: ${error.message}`);
      }
    }
    queueMicrotask(() => void pollTurns());
  }

  async function failActiveTurn(error, providerError, turn = activeTurn) {
    if (activeTurn !== turn) return;
    activeTurn = undefined;
    // A failed command request does not prove native activity has stopped.
    busy = nativeBusy;
    if (turn) {
      try {
        const payload = { error: error.message || String(error) };
        if (turn.acp) payload.binding = turn.nativeBinding ?? {sessionID:turn.acp.sessionID,messageID:turn.acp.messageID};
        if (providerError) payload.providerError = providerError;
        await bridge(`/turn/${encodeURIComponent(turn.id)}/${turn.acp ? "acp-error" : "error"}`, {
          method: "POST",
          body: JSON.stringify(payload),
        }, 10_000);
      } catch (bridgeError) {
        log(`turn error report failed: ${bridgeError.message}`);
      }
    }
    setTimeout(() => void pollTurns(), 1_000).unref?.();
  }

  async function drive(turn) {
    if (busy || nativeBusy || activeTurn) {
      // A bridge long-poll can already be outstanding when OpenCode begins a local/setup turn.
      // The bridge has transferred ownership of this turn to the plugin, so returning here would
      // strand the daemon's completion waiter forever. Retain it and submit it after the native
      // session reports idle.
      deferredTurn = turn;
      return;
    }
    const captured = {...turn, phase: "setup"};
    activeTurn = captured;
    busy = true;
    turnEndEmitted = false;
    try {
      const id = await ensureSession();
      if (activeTurn !== captured) return;
      if (!id) throw new Error("OpenCode session is not ready");
      const prompt = await (turn.acp ? resolveAcpPromptContext() : resolvePromptContext());
      if (activeTurn !== captured) return;
      const nativeBinding = {sessionID: id, messageID: nextMessageId()};
      if (turn.acp) {
        if (id !== turn.acp.sessionID) throw new Error("OpenCode ACP launch root mismatch");
        nativeBinding.messageID = turn.acp.messageID;
      }
      captured.nativeBinding = nativeBinding;
      const body = {
        messageID: nativeBinding.messageID,
        agent: prompt.agent,
        parts: turn.acp ? turn.acp.parts : [{ type: "text", text: turn.text }],
      };
      if (prompt.model) body.model = prompt.model;
      await bridge(`/turn/${encodeURIComponent(turn.id)}/bind`, {
        method: "POST", body: JSON.stringify(nativeBinding),
      }, 10_000);
      if (activeTurn !== captured) return;
      captured.body = body;
      captured.phase = "ready";
      await submitPreparedTurn(captured);
    } catch (error) {
      // Never retry a possibly submitted native prompt under a fresh identity.
      await failActiveTurn(error, undefined, captured);
    }
  }

  async function submitPreparedTurn(turn) {
    if (activeTurn !== turn || turn.phase !== "ready" || nativeBusy) return;
    try {
      if (turn.acp) {
        // Mark before dispatch so concurrent idle events cannot submit it again.
        turn.phase = "submitted";
        busy = true;
        turnEndEmitted = false;
        // Smaller explicit adapter cap, never raising HTTP/body host limits. The
        // actual UTF-8 encoding (including escapes/agent/model) is checked before
        // fetch. No deprecated tools field: native UI/policy keeps approvals.
        const body = JSON.stringify(turn.body);
        const limit = 128 * 1024;
        if (Buffer.byteLength(body) > limit) throw new Error("OpenCode ACP encoded prompt exceeds 128 KiB");
        const response = await fetch(`${serverUrl}/session/${encodeURIComponent(turn.nativeBinding.sessionID)}/message`, {
          method: "POST", body, redirect: "error",
          signal: AbortSignal.timeout(Math.max(1, turn.acp.timeoutMs)),
          headers: {authorization: serverAuth, "content-type": "application/json"},
        });
        // Never use response.json(): retain the complete HTTP body token stream.
        // A streaming byte bound prevents an unbounded whole-body allocation.
        const rawHttpBody = await readAcpNativeBody(response, "native response; outcome unknown");
        await bridge(`/turn/${encodeURIComponent(turn.id)}/acp-result`, {
          method: "POST", body: JSON.stringify({binding:turn.nativeBinding, status:response.status, rawHttpBody}),
        }, 10_000);
        if (activeTurn !== turn) return;
        activeTurn = undefined;
        busy = nativeBusy;
        if (!busy) queueMicrotask(() => void pollTurns());
        return;
      }
      if (modelSelectionAvailable && (!turn.selectionLoaded || turn.recheckSelection)) {
        // A newer native turn can start during selection. Re-certify the
        // retained choice when resuming and dispatch only from native idle.
        turn.phase = "selecting";
        const busyEpoch = nativeBusyEpoch;
        const choice = await bridge(`/turn/${encodeURIComponent(turn.id)}/model-selection`, {
          method: "POST", body: JSON.stringify(turn.nativeBinding),
        }, 2_000);
        if (activeTurn !== turn) return;
        turn.selection = choice;
        turn.selectionLoaded = true;
        turn.phase = "ready";
        if (nativeBusy || (choice && busyEpoch !== nativeBusyEpoch)) {
          turn.recheckSelection = Boolean(choice);
          if (!nativeBusy) queueMicrotask(() => void submitPreparedTurn(turn));
          return;
        }
      }
      if (turn.selection) {
        turn.body.model = turn.selection.model;
        if (turn.selection.variant) turn.body.variant = turn.selection.variant;
      }
      // Mark before dispatch so concurrent idle events cannot submit it again.
      turn.phase = "submitted";
      busy = true;
      turnEndEmitted = false;
      await opencode(`/session/${encodeURIComponent(turn.nativeBinding.sessionID)}/prompt_async`, {
        method: "POST", body: JSON.stringify(turn.body),
      }, 10_000);
    } catch (error) {
      await failActiveTurn(error, undefined, turn);
    }
  }

  async function pollTurns() {
    if (pollStarted || busy || nativeBusy || activeTurn) return;
    pollStarted = true;
    try {
      while (!busy && !nativeBusy && !activeTurn) {
        const turn = deferredTurn ?? await bridge("/turn/next", {}, 35_000);
        if (!turn) continue;
        if (turn === deferredTurn) deferredTurn = undefined;
        await drive(turn);
      }
    } catch (error) {
      if (!busy && !nativeBusy && !activeTurn) setTimeout(() => void pollTurns(), 1_000).unref?.();
    } finally {
      pollStarted = false;
    }
  }

  function textDelta(part) {
    const key = `${part.messageID ?? part.messageId ?? ""}:${part.id ?? ""}`;
    const text = typeof part.text === "string" ? part.text : typeof part.content === "string" ? part.content : "";
    const prior = partText.get(key) ?? "";
    partText.set(key, text);
    return text.startsWith(prior) ? text.slice(prior.length) : text;
  }

  async function observePart(part) {
    const rawSession = part.sessionID ?? part.sessionId;
    const partSession = nativeId(rawSession);
    if (!ours(partSession)) {
      const identity = partSession ? undefined : rawSession == null ? "missing" : "malformed";
      await observeChildPart(partSession, part, identity);
      return;
    }
    const messageId = part.messageID ?? part.messageId;
    const bound = activeTurn?.nativeBinding;
    if (part.type === "text" &&
        bound?.sessionID === partSession && bound?.messageID === messageId &&
        typeof part.text === "string") {
      try {
        await observeUserReceipt({sessionID: partSession, id: messageId, role: "user"}, part.text);
      } catch {
        // A later update to this same persisted part may carry the complete id.
        const turn = activeTurn;
        if (turn?.nativeBinding === bound) turn.receipt = undefined;
        return;
      }
    }
    // A revoked/uncertain command receipt does not revoke this root's native
    // display. Preserve ordering when available, then continue actual output.
    if (activeTurn?.receipt) {
      try { await activeTurn.receipt; }
      catch { /* No canonical admission claim and no native input replay. */ }
    }
    const type = part.type;
    if (type === "text" || type === "reasoning") {
      const messageId = part.messageID ?? part.messageId;
      const role = roles.get(messageId);
      if (role !== "user" && role !== "assistant") return;
      const delta = textDelta(part);
      if (!delta) return;
      if (role === "user") {
        try { if (await canonicalInputs.get(messageId)) return; }
        catch {
          // The canonical echo may already have happened before its HTTP
          // response was lost. Do not fabricate a second input representation.
          return;
        }
        const priorCount = userMessageEmitCount.get(messageId) ?? 0;
        const emitCount = priorCount + 1;
        const evicted = remember(userMessageEmitCount, messageId, emitCount, MAX_USER_MESSAGE_EMIT_COUNTS);
        if (evicted !== undefined) userMessageEmitEvicted = true;
        const partId = nativeId(part.id);
        const seq = ++userInputSequence;
        const firstEmissionProven = emitCount === 1 && !userMessageEmitEvicted;
        const clientMessageId = firstEmissionProven
          ? messageId
          : partId
            ? `${messageId}:${partId}:${userInputIncarnation}:d${seq}`
            : `${messageId}:${userInputIncarnation}:d${seq}`;
        await emit("user_input", { text: delta, clientMessageId });
      } else {
        await emit(type === "reasoning" ? "thinking" : "text", {
          text: delta, itemId: part.id ?? messageId, nativeMessageId: messageId,
        });
      }
      return;
    }
    if (type === "tool") {
      const payload = toolPayload(part);
      // A root task part names the child session it spawned: the only native link from a
      // parent tool call to a child session. The call stays in the parent lane.
      const spawned = nativeId(part.state?.metadata?.sessionId ?? part.state?.metadata?.sessionID);
      // The child's parent ref is provenance: it needs the original call id to be a
      // well-formed native id. Otherwise the ref is omitted, never coerced or truncated. The
      // parent lane's own tool payload keeps its existing coercion.
      const callId = nativeId(part.callID ?? part.toolCallID ?? part.toolCallId ?? part.id);
      if (spawned && spawned !== telemetryRoot && callId) {
        const messageID = nativeId(part.messageID ?? part.messageId) ?? "-";
        const partID = nativeId(part.id) ?? "-";
        remember(childRefs, spawned, `opencode:${messageID}/${partID}/${callId}`);
      }
      await emit("tool_call", payload);
      return;
    }
    if (type === "step-finish") {
      await emitTurnEnd();
    }
  }

  function eventErrorMessage(properties) {
    const error = properties?.error;
    if (!error) return properties?.message ?? "OpenCode session error";
    return error.data?.message ?? error.message ?? error.name ?? JSON.stringify(error);
  }

  function firstPresent(...values) {
    for (const value of values) {
      if (value !== undefined && value !== null && value !== "") return value;
    }
    return undefined;
  }

  function assignIfPresent(target, key, ...values) {
    const value = firstPresent(...values);
    if (value !== undefined) target[key] = value;
  }

  function eventProviderError(properties) {
    const error = properties?.error ?? {};
    const data = error.data ?? properties?.data ?? {};
    const nested = data.providerError ?? data.provider_error ?? properties?.providerError ?? properties?.provider_error ?? {};
    const providerError = {};
    assignIfPresent(providerError, "reason", nested.reason, data.reason, error.reason);
    assignIfPresent(providerError, "code", nested.code, data.code, error.code);
    assignIfPresent(providerError, "type", nested.type, data.type, error.type);
    assignIfPresent(providerError, "errorCode", nested.errorCode, nested.error_code, data.errorCode, data.error_code, error.errorCode, error.error_code);
    assignIfPresent(providerError, "providerErrorCode", nested.providerErrorCode, nested.provider_error_code, data.providerErrorCode, data.provider_error_code);
    assignIfPresent(providerError, "status", nested.status, data.status, error.status);
    assignIfPresent(providerError, "statusCode", nested.statusCode, nested.status_code, data.statusCode, data.status_code, error.statusCode, error.status_code);
    assignIfPresent(providerError, "httpStatusCode", nested.httpStatusCode, nested.http_status_code, data.httpStatusCode, data.http_status_code, error.httpStatusCode, error.http_status_code);
    assignIfPresent(providerError, "retryAfterMs", nested.retryAfterMs, nested.retry_after_ms, data.retryAfterMs, data.retry_after_ms);
    assignIfPresent(providerError, "retryAfter", nested.retryAfter, nested.retry_after, nested["retry-after"], data.retryAfter, data.retry_after, data["retry-after"]);
    assignIfPresent(providerError, "resetAt", nested.resetAt, nested.reset_at, data.resetAt, data.reset_at);
    assignIfPresent(providerError, "resetsAt", nested.resetsAt, nested.resets_at, data.resetsAt, data.resets_at);
    assignIfPresent(providerError, "provider", nested.provider, data.provider, error.provider);
    assignIfPresent(providerError, "model", nested.model, data.model, error.model);
    return Object.keys(providerError).length ? providerError : undefined;
  }

  const hooks = {
    "chat.message": async (input) => {
      await sessionReady;
      if (!ours(input.sessionID)) return;
      busy = true;
      nativeBusy = true;
      nativeBusyEpoch += 1;
      turnEndEmitted = false;
      void reportBusy(true);
    },
    event: async ({ event }) => {
      switch (event.type) {
        case "session.created": {
          const info = event.properties?.info ?? {};
          const created = nativeId(info.id);
          const parent = nativeId(info.parentID);
          if (!info.parentID && created) sessionID = created;
          // Native ancestry: a child session names its parent at creation. Only well-formed
          // ids are retained.
          if (parent && created) remember(ancestry, created, { parentID: parent });
          break;
        }
        case "message.updated": {
          const info = event.properties?.info ?? {};
          if (ours(info.sessionID) && info.id && info.role) roles.set(info.id, info.role);
          else if (nativeId(info.sessionID) && nativeId(info.id) && nativeRole(info.role)) {
            remember(childRoles, info.id, info.role, MAX_CHILD_ROLES);
          }
          const receipt = ours(info.sessionID) ? observeUserReceipt(info) : undefined;
          // Capture before any asynchronous lookup; same-ID older responses cannot overwrite newer.
          const sequence = ++telemetrySequence;
          const telemetry = info.role === "assistant" || info.role === "user"
            ? queueTelemetry(info, sequence) : Promise.resolve();
          // Forward original native metadata, never requested prompt configuration. The bridge's
          // immutable ready-handshake root owns attribution independently of mutable display state.
          if (info.role === "assistant") {
            try { await bridge("/model", { method: "POST", body: JSON.stringify(info) }); }
            catch (error) { log(`model metadata unavailable: ${error}`); }
          }
          await telemetry;
          if (receipt) await receipt;
          break;
        }
        case "message.removed": {
          const sequence = ++telemetrySequence;
          const info = {sessionID: event.properties?.sessionID, id: event.properties?.messageID};
          await queueTelemetry(info, sequence, true);
          break;
        }
        case "message.part.updated":
          await observePart(event.properties?.part ?? {});
          break;
        case "session.status":
          if (!ours(event.properties?.sessionID)) {
            if (event.properties?.status?.type === "idle") await endChildTurn(event.properties?.sessionID);
            return;
          }
          if (event.properties?.status?.type === "busy") {
            busy = true;
            nativeBusy = true;
            nativeBusyEpoch += 1;
            void reportBusy(true);
          } else if (event.properties?.status?.type === "idle") {
            nativeBusy = false;
            if (activeTurn) await completeActiveTurn();
            else {
              busy = false;
              void reportBusy(false);
              queueMicrotask(() => void pollTurns());
            }
          }
          break;
        case "session.idle":
          if (!ours(event.properties?.sessionID)) {
            await endChildTurn(event.properties?.sessionID);
            return;
          }
          nativeBusy = false;
          await completeActiveTurn();
          void reportBusy(false);
          break;
        case "session.error":
          if (event.properties?.sessionID && !ours(event.properties.sessionID)) return;
          nativeBusy = false;
          // Generic session events can belong to manual activity. The exact
          // synchronous response alone decides this ACP occurrence's outcome.
          if (activeTurn?.acp) break;
          if (activeTurn && activeTurn.phase !== "submitted") {
            busy = false;
            void reportBusy(false);
            await submitPreparedTurn(activeTurn);
            break;
          }
          await failActiveTurn(
            new Error(eventErrorMessage(event.properties)),
            eventProviderError(event.properties),
          );
          void reportBusy(false);
          break;
      }
    },
    "permission.ask": async (input, output) => {
      if (input?.sessionID && !ours(input.sessionID)) return;
      try {
        const res = await bridge("/permission", {
          method: "POST",
          body: JSON.stringify(input ?? {}),
        }, 300_000);
        if (res?.status === "allow" || res?.status === "deny") {
          output.status = res.status;
        } else {
          output.status = "deny";
        }
      } catch (error) {
        log(`permission bridge failed (failing closed): ${error.message}`);
        output.status = "deny";
      }
    },
    "tool.execute.before": async (input) => {
      if (!ours(input.sessionID)) return;
      // Tool parts carry their native identity, inputs and lifecycle. This hook
      // is not model reasoning and must not fabricate an assistant text row.
    },
    dispose: async () => {
      interruptPollStopped = true;
      await stopTelemetry();
      busy = false;
      nativeBusy = false;
      activeTurn = undefined;
      deferredTurn = undefined;
      void reportBusy(false);
    },
  };

  guard.hooks = hooks;
  void publishModelCatalog();
  void pollTurns();
  void pollInterrupts();
  log(`ready for ${project}:${name}`);
  return hooks;
};
