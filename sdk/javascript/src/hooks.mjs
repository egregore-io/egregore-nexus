/**
 * Owner 2026-12-06 SDK hooks model: layers x tiers + explicit blocking hooks.
 *
 * Layers: "bus" | "tool_calls" | "model_traffic"
 * Tiers:  "observe" | "annotate" | "alter" | "block"
 * Block:  undefined/null (non-blocking) | "local" | "proxy" (explicit; no auto-pick or silent fallback)
 */
import { createHash, createHmac, randomBytes } from 'node:crypto';

export const HOOK_LAYERS = Object.freeze(['bus', 'tool_calls', 'model_traffic']);
export const HOOK_TIERS = Object.freeze(['observe', 'annotate', 'alter', 'block']);
export const BLOCK_LEVELS = Object.freeze(['local', 'proxy']);
export const ON_FAILURE_MODES = Object.freeze(['fail_open', 'fail_closed']);
export const KNOWN_HARNESSES = Object.freeze(['claude', 'codex', 'antigravity', 'opencode', 'hermes', 'pi']);

export const CAPABILITY_TABLE = Object.freeze({
  claude: Object.freeze({
    bus: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local']) }),
    tool_calls: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local', 'proxy']) }),
    model_traffic: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
  }),
  codex: Object.freeze({
    bus: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local']) }),
    tool_calls: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
    model_traffic: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
  }),
  antigravity: Object.freeze({
    bus: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local']) }),
    tool_calls: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
    model_traffic: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
  }),
  opencode: Object.freeze({
    bus: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local']) }),
    tool_calls: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local', 'proxy']) }),
    model_traffic: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
  }),
  hermes: Object.freeze({
    bus: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local']) }),
    tool_calls: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local', 'proxy']) }),
    model_traffic: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
  }),
  pi: Object.freeze({
    bus: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local']) }),
    tool_calls: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['local', 'proxy']) }),
    model_traffic: Object.freeze({ tiers: HOOK_TIERS, block: Object.freeze(['proxy']) }),
  }),
});

export class UnsupportedHookCombinationError extends Error {
  constructor(message) {
    super(message);
    this.name = 'UnsupportedHookCombinationError';
  }
}

export function getCapabilities(harness) {
  if (harness === undefined || harness === null) {
    const out = {};
    for (const [h, layers] of Object.entries(CAPABILITY_TABLE)) {
      out[h] = {};
      for (const [layer, spec] of Object.entries(layers)) {
        out[h][layer] = { tiers: [...spec.tiers], block: [...spec.block] };
      }
    }
    return out;
  }
  if (typeof harness !== 'string' || !Object.hasOwn(CAPABILITY_TABLE, harness)) {
    throw new UnsupportedHookCombinationError(`unknown harness: ${String(harness)}`);
  }
  const out = {};
  for (const [layer, spec] of Object.entries(CAPABILITY_TABLE[harness])) {
    out[layer] = { tiers: [...spec.tiers], block: [...spec.block] };
  }
  return out;
}

export function validateHookSpec({ layer, tier, block = null, harness = null, onFailure = null } = {}) {
  if (typeof layer !== 'string' || !HOOK_LAYERS.includes(layer)) {
    throw new UnsupportedHookCombinationError(`unsupported hook layer: ${String(layer)}`);
  }
  if (typeof tier !== 'string' || !HOOK_TIERS.includes(tier)) {
    throw new UnsupportedHookCombinationError(`unsupported hook tier: ${String(tier)}`);
  }
  const normBlock = block === undefined ? null : block;
  if (normBlock !== null && (typeof normBlock !== 'string' || !BLOCK_LEVELS.includes(normBlock))) {
    throw new UnsupportedHookCombinationError(
      `invalid block level ${String(normBlock)}; must be "local", "proxy", or omitted (no auto-pick)`,
    );
  }
  if (tier === 'observe' && normBlock !== null) {
    throw new UnsupportedHookCombinationError('observe tier hooks cannot be blocking');
  }
  if (tier === 'block' && normBlock === null) {
    throw new UnsupportedHookCombinationError('block tier requires explicit block="local" or block="proxy" (no auto-pick)');
  }
  if (onFailure !== null && onFailure !== undefined && !ON_FAILURE_MODES.includes(onFailure)) {
    throw new UnsupportedHookCombinationError(`invalid onFailure policy: ${String(onFailure)}`);
  }
  const effectiveFailure = onFailure ?? (tier === 'block' ? 'fail_closed' : 'fail_open');

  if (harness !== null && harness !== undefined) {
    if (typeof harness !== 'string' || !Object.hasOwn(CAPABILITY_TABLE, harness)) {
      throw new UnsupportedHookCombinationError(`unknown harness: ${String(harness)}`);
    }
    const cap = CAPABILITY_TABLE[harness][layer];
    if (!cap.tiers.includes(tier)) {
      throw new UnsupportedHookCombinationError(`harness "${harness}" does not support tier "${tier}" on layer "${layer}"`);
    }
    if (normBlock !== null && !cap.block.includes(normBlock)) {
      throw new UnsupportedHookCombinationError(
        `harness "${harness}" does not support block="${normBlock}" on layer "${layer}" (supported: ${cap.block.join(', ')})`,
      );
    }
  } else {
    const anySupports = KNOWN_HARNESSES.some(
      (h) => normBlock === null || CAPABILITY_TABLE[h][layer].block.includes(normBlock),
    );
    if (!anySupports) {
      throw new UnsupportedHookCombinationError(`layer "${layer}" does not support block="${normBlock}" on any harness`);
    }
  }
  return effectiveFailure;
}

export function supportsHook(harness, layer, tier, block = null) {
  try {
    validateHookSpec({ harness, layer, tier, block });
    return true;
  } catch (err) {
    if (err instanceof UnsupportedHookCombinationError) return false;
    throw err;
  }
}

export const ModelTrafficDecision = Object.freeze({
  pass() {
    return Object.freeze({ decision: 'pass', synthetic: false });
  },
  annotate(metadata) {
    return Object.freeze({ decision: 'annotate', metadata: Object.freeze({ ...metadata }), synthetic: false });
  },
  alterRequest(edits, { stripMarkers = [] } = {}) {
    return Object.freeze({
      decision: 'edit',
      edits: Object.freeze(edits.map((e) => Object.freeze({ ...e }))),
      stripMarkers: Object.freeze([...stripMarkers]),
      synthetic: false,
    });
  },
  blockApi(reasonCode, message = 'blocked by hook') {
    return Object.freeze({ decision: 'deny', reasonCode: String(reasonCode), message: String(message), synthetic: false });
  },
  blockSynthetic(body, reasonCode = 'synthetic_block') {
    return Object.freeze({ decision: 'synthetic', reasonCode: String(reasonCode), synthetic: true, syntheticBody: body });
  },
});

export function createHookVerdictReceipt({ hookId, layer, tier, block = null, decision, synthetic = false, reasonCode = null, metadata = {} }) {
  return Object.freeze({
    hookId: String(hookId),
    layer,
    tier,
    block: block ?? null,
    decision: String(decision),
    synthetic: Boolean(synthetic),
    reasonCode: reasonCode ?? null,
    metadata: Object.freeze({ ...metadata }),
    recordedAtMs: Date.now(),
  });
}

export class HookRegistry {
  #hooks = [];

  register(spec, callback) {
    if (typeof callback !== 'function') {
      throw new TypeError('hook callback must be a function');
    }
    const { layer, tier, block = null, harness = null, onFailure = null, hookId } = spec ?? {};
    const effectiveFailure = validateHookSpec({ layer, tier, block, harness, onFailure });
    const id = String(hookId || callback.name || `hook_${this.#hooks.length + 1}`).trim();
    if (this.#hooks.some((h) => h.hookId === id)) {
      throw new Error(`duplicate hookId: ${id}`);
    }
    const reg = Object.freeze({
      hookId: id,
      layer,
      tier,
      block: block ?? null,
      harness: harness ?? null,
      onFailure: effectiveFailure,
      requiresApproval: tier === 'alter' || tier === 'block',
      callback,
    });
    this.#hooks.push(reg);
    return reg;
  }

  list(layer) {
    if (layer === undefined || layer === null) return [...this.#hooks];
    return this.#hooks.filter((h) => h.layer === layer);
  }

  clear() {
    this.#hooks.length = 0;
  }

  exportManifest() {
    return {
      schemaVersion: 1,
      hooks: this.#hooks.map(({ callback: _cb, ...meta }) => ({ ...meta })),
      capabilities: getCapabilities(),
    };
  }
}

const defaultRegistry = new HookRegistry();

export function registerHook(spec, callback, registry = defaultRegistry) {
  return registry.register(spec, callback);
}

export function busHook(spec, callback, registry = defaultRegistry) {
  return registry.register({ ...spec, layer: 'bus' }, callback);
}

export function toolHook(spec, callback, registry = defaultRegistry) {
  return registry.register({ ...spec, layer: 'tool_calls' }, callback);
}

export function modelHook(spec, callback, registry = defaultRegistry) {
  return registry.register({ ...spec, layer: 'model_traffic' }, callback);
}

export function exportHookManifest(registry = defaultRegistry) {
  return registry.exportManifest();
}

export class ProxyHookClient {
  #base;
  #key;
  #timeoutMs;

  constructor(controlUrl, controlKey, { timeoutMs = 10_000 } = {}) {
    if (typeof controlUrl !== 'string' || (!controlUrl.startsWith('http://127.0.0.1:') && !controlUrl.startsWith('http://localhost:'))) {
      throw new TypeError('controlUrl must be a loopback http:// URL');
    }
    const keyBuf = Buffer.isBuffer(controlKey) ? controlKey : Buffer.from(controlKey ?? '');
    if (keyBuf.length !== 32) {
      throw new TypeError('controlKey must be exactly 32 raw bytes');
    }
    this.#base = controlUrl.replace(/\/+$/, '');
    this.#key = Buffer.from(keyBuf);
    this.#timeoutMs = timeoutMs;
  }

  async #signedRequest(method, path, body) {
    const raw = body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(body), 'utf8');
    const ts = String(Date.now());
    const nonce = randomBytes(16).toString('hex');
    const direction = 'core-to-plugin';
    const bodyHash = createHash('sha256').update(raw).digest('hex');
    const canonical = `v1\n${direction}\n${method}\n${path}\n${ts}\n${nonce}\n${bodyHash}`;
    const sig = createHmac('sha256', this.#key).update(canonical).digest('hex');
    const res = await fetch(`${this.#base}${path}`, {
      method,
      body: method === 'GET' ? undefined : raw,
      signal: AbortSignal.timeout(this.#timeoutMs),
      headers: {
        'content-type': 'application/json',
        'x-nexus-control-version': '1',
        'x-nexus-control-direction': direction,
        'x-nexus-control-timestamp': ts,
        'x-nexus-control-nonce': nonce,
        'x-nexus-control-signature': sig,
      },
    });
    const text = await res.text();
    if (!res.ok) {
      throw new Error(`proxy control ${method} ${path} failed (${res.status}): ${text.slice(0, 200)}`);
    }
    return JSON.parse(text);
  }

  setTurnBoundary({ bindingId, runtimeId, incarnation, turnId, phase }) {
    if (phase !== 'start' && phase !== 'end') {
      throw new TypeError('phase must be "start" or "end"');
    }
    return this.#signedRequest('POST', '/v1/turn-boundary', {
      bindingId,
      runtimeId,
      incarnation: Number(incarnation),
      turnId,
      phase,
    });
  }

  queueTurnInjection({ editId, bindingId, turnId, content, scope = 'turn', expiresAtMs }) {
    if (scope !== 'turn' && scope !== 'once') {
      throw new TypeError('scope must be "turn" or "once"');
    }
    return this.#signedRequest('POST', '/v1/injections', {
      editId,
      bindingId,
      turnId,
      content,
      scope,
      ...(expiresAtMs !== undefined ? { expiresAtMs: Number(expiresAtMs) } : {}),
    });
  }

  getEditReceipt({ bindingId, turnId, editId }) {
    return this.#signedRequest('GET', `/v1/receipts/${encodeURIComponent(bindingId)}/${encodeURIComponent(turnId)}/${encodeURIComponent(editId)}`);
  }
}
