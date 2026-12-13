#!/usr/bin/env node
// Built-in Slack IM adapter for the Nexus Gateway (transport protocol v2).
//
// Runs as a Gateway-supervised child process: newline-delimited JSON frames
// over stdin/stdout, each frame one line under 64 KiB. Connects with Socket
// Mode (app-level xapp- token) for inbound events and the Web API (bot xoxb-
// token) for posting and room queries. Tokens arrive only in the init frame and
// never leave this process in a frame, a log line or an error.
//
// Dependencies: Node builtins, global fetch, and the `ws` package.
import { createInterface } from "node:readline";
import WebSocket from "ws";

const PROTOCOL_VERSION = 2;
const MAX_FRAME_BYTES = 64 * 1024;
const INGRESS_FRAME_BUDGET = 60 * 1024;
const RESULT_FRAME_BUDGET = 60 * 1024;
const DEFAULT_API_BASE = "https://slack.com/api";
const RECONNECT_MIN_MS = 1_000;
const RECONNECT_MAX_MS = 30_000;
const SOCKET_HELLO_TIMEOUT_MS = 30_000;
const MENTION_HOLD_MS = 1_500;
// chat.postMessage is retried in-process only after an explicit no-effect rejection (429,
// ratelimited, 503). Exhaustion hands the obligation back to the host with transport/retry.
const DELIVER_MAX_ATTEMPTS = 3;
const DELIVER_RETRY_AFTER_MS = 30_000;
const AUTH_RETRY_AFTER_MS = 60_000;
const QUERY_MAX_ATTEMPTS = 5;
const MAX_PAGES = 100;
const DEDUPE_LIMIT = 5_000;
const USER_CACHE_LIMIT = 5_000;

// workspace_*: the credentials are not for the account's workspace; stop, as for bad tokens.
const AUTH_ERRORS = new Set([
  "invalid_auth", "token_revoked", "account_inactive", "not_authed", "token_expired",
  "workspace_mismatch", "workspace_unproven",
]);
const PERMANENT_DELIVER_ERRORS = new Set([
  "channel_not_found",
  "is_archived",
  "channel_is_archived",
  "msg_too_long",
  "no_text",
  "invalid_blocks",
  "restricted_action",
]);
const TRANSIENT_ERRORS = new Set([
  "ratelimited",
  "rate_limited",
  "internal_error",
  "fatal_error",
  "service_unavailable",
  "request_timeout",
  "http_5xx",
  "http_503",
  "network_error",
  "invalid_response",
]);
// Failures where Slack answered and the request provably did nothing: safe to retry a write.
const NO_EFFECT_ERRORS = new Set(["ratelimited", "rate_limited", "http_503", "service_unavailable"]);
// Subtypes that carry a human's message. Everything else (bot_message, edits,
// deletes, joins/leaves, topic/purpose/name changes, pins, ...) is dropped.
const KEPT_SUBTYPES = new Set(["thread_broadcast", "file_share"]);

// ---------------------------------------------------------------- output ----

/** Tokens only ever go to Slack itself, or to a loopback mock in tests. */
function allowedApiBase(value) {
  if (typeof value !== "string" || !value) return undefined;
  let url;
  try { url = new URL(value); } catch { return undefined; }
  const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
  const slack = url.protocol === "https:" && url.hostname === "slack.com";
  if (!slack && !(loopback && (url.protocol === "http:" || url.protocol === "https:"))) return undefined;
  return value.replace(/\/+$/, "");
}

function redact(value) {
  return String(value).replace(/x(?:ox[a-z]?|app)-[A-Za-z0-9-]*/gi, "[redacted]");
}

let stdoutClosed = false;
process.stdout.on("error", () => {
  stdoutClosed = true;
  process.exit(0);
});

function writeFrame(frame, callback) {
  if (stdoutClosed) return false;
  let line = JSON.stringify(frame);
  if (Buffer.byteLength(line, "utf8") >= MAX_FRAME_BYTES) {
    // Never emit an oversize frame; callers size their frames, so this is a
    // last-resort guard that degrades to a log line.
    line = JSON.stringify({ t: "transport/log", level: "error", message: `dropped oversize ${String(frame.t)} frame` });
  }
  process.stdout.write(`${line}\n`, callback);
  return true;
}

function log(level, message) {
  writeFrame({ t: "transport/log", level, message: redact(message).slice(0, 2_000) });
}

let health = { state: undefined, reason: undefined };
function setHealth(state, reason, self) {
  if (health.state === state && health.reason === reason && state !== "ready") return;
  health = { state, reason };
  const frame = { t: "transport/health", state };
  if (reason !== undefined) frame.reason = reason;
  if (self) frame.self = self;
  writeFrame(frame);
}

function errorCode(error) {
  if (error instanceof SlackError) return redact(error.code);
  const cause = error && typeof error === "object" ? error.cause : undefined;
  const code = (cause && typeof cause === "object" && cause.code) || (error && error.code) || (error && error.name);
  return typeof code === "string" ? redact(code) : "error";
}

process.on("uncaughtException", (error) => {
  log("error", `uncaught ${errorCode(error)}`);
  process.exit(1);
});
process.on("unhandledRejection", (error) => {
  log("error", `unhandled rejection ${errorCode(error)}`);
  process.exit(1);
});

// ------------------------------------------------------------------ state ----

let initialized = false;
let stopping = false;
let config = {};
let apiBase = DEFAULT_API_BASE;
let botToken = "";
let appToken = "";
let since = 0;
let self; // { userId, displayName?, botId?, teamId }
let configuredTeam = ""; // init.account.workspace; empty = discover and report
let authBlocked = false;
let socket;
let connectLoopRunning = false;
let wakeReconnect;

const seenIngress = new Set();
const pendingMentions = new Map(); // key -> timer
const userNames = new Map(); // userId -> displayName
const delivered = new Map(); // obligationId | idempotencyKey -> externalMessageId
const inflight = new Map(); // obligationId | idempotencyKey -> Promise<string|undefined>
const channelQueues = new Map(); // channel -> Promise
let ingressQueue = Promise.resolve();

function remember(set, key, limit) {
  set.add(key);
  if (set.size > limit) set.delete(set.values().next().value);
}

const sleep = (ms) => new Promise((resolve) => {
  const timer = setTimeout(resolve, ms);
  timer.unref?.();
});

// -------------------------------------------------------------- web api ----

class SlackError extends Error {
  constructor(code, { needed, retryAfterMs } = {}) {
    super(code);
    this.code = code;
    this.needed = needed;
    this.retryAfterMs = retryAfterMs;
  }
}

function retryAfterMs(response) {
  const header = Number(response.headers.get("retry-after"));
  return Number.isFinite(header) && header > 0 ? Math.min(header * 1_000, 120_000) : 1_000;
}

// One Web API call. Resolves with the parsed body when ok; throws SlackError
// with the Slack error code (or ratelimited / http_5xx / network_error).
async function slack(method, params, token) {
  const body = new URLSearchParams();
  for (const [key, value] of Object.entries(params ?? {})) {
    if (value !== undefined && value !== null) body.set(key, String(value));
  }
  let response;
  try {
    response = await fetch(`${apiBase}/${method}`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/x-www-form-urlencoded; charset=utf-8",
      },
      body,
      signal: AbortSignal.timeout(30_000),
    });
  } catch {
    throw new SlackError("network_error");
  }
  if (response.status === 429) {
    await response.body?.cancel().catch(() => {});
    throw new SlackError("ratelimited", { retryAfterMs: retryAfterMs(response) });
  }
  if (response.status === 503) {
    await response.body?.cancel().catch(() => {});
    throw new SlackError("http_503", { retryAfterMs: retryAfterMs(response) });
  }
  if (response.status >= 500) {
    await response.body?.cancel().catch(() => {});
    throw new SlackError("http_5xx");
  }
  let data;
  try {
    data = await response.json();
  } catch {
    throw new SlackError(response.ok ? "invalid_response" : `http_${response.status}`);
  }
  if (!data || data.ok !== true) {
    const code = typeof data?.error === "string" ? data.error : "unknown_error";
    throw new SlackError(code, {
      needed: typeof data?.needed === "string" ? data.needed : undefined,
      retryAfterMs: code === "ratelimited" ? retryAfterMs(response) : undefined,
    });
  }
  return data;
}

function isTransient(error) {
  return error instanceof SlackError && TRANSIENT_ERRORS.has(error.code);
}

function isAuthError(error) {
  return error instanceof SlackError && (AUTH_ERRORS.has(error.code) || error.code === "missing_scope");
}

function authReason(error) {
  return redact(error.code === "missing_scope" ? `missing_scope:${error.needed ?? "unknown"}` : error.code);
}

function markAuthFailure(error) {
  authBlocked = true;
  setHealth("needs_auth", authReason(error));
  if (socket) {
    try { socket.terminate(); } catch { /* already closed */ }
  }
}

// Web API call with bounded retry of transient failures (ratelimit honours
// Retry-After, others back off exponentially).
async function slackRetry(method, params, token, maxAttempts) {
  let backoff = RECONNECT_MIN_MS;
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await slack(method, params, token);
    } catch (error) {
      if (!isTransient(error) || attempt >= maxAttempts || stopping) throw error;
      const wait = error.code === "ratelimited" || error.code === "rate_limited"
        ? (error.retryAfterMs ?? 1_000)
        : backoff;
      backoff = Math.min(backoff * 2, RECONNECT_MAX_MS);
      await sleep(wait);
    }
  }
}

async function paginate(method, params, key, token) {
  const out = [];
  let cursor;
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const data = await slackRetry(method, { ...params, cursor }, token, QUERY_MAX_ATTEMPTS);
    const items = Array.isArray(data[key]) ? data[key] : [];
    out.push(...items);
    cursor = data.response_metadata?.next_cursor;
    if (!cursor) break;
  }
  return out;
}

// ------------------------------------------------------------- connection ----

async function connectLoop() {
  if (connectLoopRunning) return;
  connectLoopRunning = true;
  let backoff = RECONNECT_MIN_MS;
  try {
    while (!stopping && !authBlocked) {
      if (health.state !== "degraded") setHealth("connecting");
      let outcome;
      try {
        if (!self) {
          const auth = await slack("auth.test", {}, botToken);
          const teamId = typeof auth.team_id === "string" ? auth.team_id.trim() : "";
          if (!teamId) throw new SlackError("workspace_unproven");
          if (configuredTeam && teamId !== configuredTeam) throw new SlackError("workspace_mismatch");
          self = {
            userId: String(auth.user_id ?? ""),
            displayName: typeof auth.user === "string" ? auth.user : undefined,
            botId: typeof auth.bot_id === "string" ? auth.bot_id : undefined,
            teamId,
          };
        }
        const open = await slack("apps.connections.open", {}, appToken);
        if (typeof open.url !== "string" || !open.url) throw new SlackError("invalid_response");
        outcome = await runSocket(open.url, () => { backoff = RECONNECT_MIN_MS; });
      } catch (error) {
        if (isAuthError(error)) {
          markAuthFailure(error);
          return;
        }
        outcome = { reason: errorCode(error), retryAfterMs: error?.retryAfterMs };
      }
      if (stopping || authBlocked) return;
      if (outcome.reason === "disconnect" && outcome.wasReady) {
        log("info", "socket mode disconnect requested; reconnecting");
        continue;
      }
      setHealth("degraded", outcome.reason);
      const wait = Math.max(backoff, outcome.retryAfterMs ?? 0);
      backoff = Math.min(backoff * 2, RECONNECT_MAX_MS);
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, wait);
        wakeReconnect = () => { clearTimeout(timer); resolve(); };
      });
      wakeReconnect = undefined;
    }
  } finally {
    connectLoopRunning = false;
  }
}

// Opens one Socket Mode connection; resolves when it ends with
// { reason: "disconnect" } (server asked us to reconnect) or another reason.
function runSocket(url, onReady) {
  return new Promise((resolve) => {
    let settled = false;
    let reason = "socket_closed";
    let wasReady = false;
    const ws = new WebSocket(url);
    socket = ws;
    const helloTimer = setTimeout(() => {
      reason = "hello_timeout";
      ws.terminate();
    }, SOCKET_HELLO_TIMEOUT_MS);
    const finish = () => {
      if (settled) return;
      settled = true;
      clearTimeout(helloTimer);
      if (socket === ws) socket = undefined;
      resolve({ reason, wasReady });
    };
    ws.on("message", (data) => {
      let envelope;
      try {
        envelope = JSON.parse(String(data));
      } catch {
        log("warn", "socket mode sent invalid JSON");
        return;
      }
      if (!envelope || typeof envelope !== "object") return;
      if (typeof envelope.envelope_id === "string" && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ envelope_id: envelope.envelope_id }));
      }
      switch (envelope.type) {
        case "hello":
          clearTimeout(helloTimer);
          wasReady = true;
          onReady();
          setHealth("ready", undefined, {
            userId: self.userId,
            workspace: self.teamId,
            ...(self.displayName ? { displayName: self.displayName } : {}),
          });
          return;
        case "disconnect":
          reason = "disconnect";
          ws.close();
          setTimeout(() => ws.terminate(), 2_000).unref?.();
          return;
        case "events_api": {
          // Socket Mode provenance must be the authenticated bot's team; an app token from
          // another workspace (or a foreign team's event) never reaches a Nexus lane.
          const team = envelope.payload?.team_id;
          if (typeof team !== "string" || team !== self?.teamId) {
            log("warn", "events_api envelope from another or unknown workspace dropped");
            return;
          }
          handleEvent(envelope.payload?.event);
          return;
        }
        default:
          return;
      }
    });
    ws.on("error", (error) => {
      if (reason === "socket_closed") reason = errorCode(error) === "error" ? "socket_error" : errorCode(error);
    });
    ws.on("close", finish);
  });
}

// ---------------------------------------------------------------- inbound ----

function roomKindFor(event) {
  switch (event.channel_type) {
    case "channel": return "channel";
    case "group": return "group";
    case "im":
    case "mpim": return "dm";
    default: break;
  }
  const prefix = String(event.channel ?? "").charAt(0);
  if (prefix === "D") return "dm";
  if (prefix === "G") return "group";
  return "channel";
}

function handleEvent(event) {
  if (!event || typeof event !== "object") return;
  if (event.type !== "message" && event.type !== "app_mention") return;
  if (event.subtype !== undefined && !KEPT_SUBTYPES.has(event.subtype)) return;
  if (self?.botId && event.bot_id === self.botId) return;
  if (typeof event.user !== "string" || !event.user) return;
  if (self?.userId && event.user === self.userId) return;
  if (typeof event.channel !== "string" || typeof event.ts !== "string") return;
  const tsNumber = Number(event.ts);
  if (!Number.isFinite(tsNumber)) return;
  const sentAt = Math.round(tsNumber * 1000);
  if (since && sentAt < since) return;
  const key = `${event.channel}:${event.ts}`;
  if (seenIngress.has(key)) return;
  if (event.type === "app_mention") {
    // Slack sends both message and app_mention for one mention; message wins
    // (it carries channel_type). Hold the mention briefly in case only the
    // app_mention subscription exists.
    if (pendingMentions.has(key)) return;
    const timer = setTimeout(() => {
      pendingMentions.delete(key);
      if (seenIngress.has(key)) return;
      remember(seenIngress, key, DEDUPE_LIMIT);
      enqueueIngress(event, key, sentAt, true);
    }, MENTION_HOLD_MS);
    pendingMentions.set(key, timer);
    return;
  }
  const held = pendingMentions.get(key);
  if (held) {
    clearTimeout(held);
    pendingMentions.delete(key);
  }
  remember(seenIngress, key, DEDUPE_LIMIT);
  enqueueIngress(event, key, sentAt, false);
}

function enqueueIngress(event, key, sentAt, fromMention) {
  ingressQueue = ingressQueue
    .then(() => emitIngress(event, key, sentAt, fromMention))
    .catch((error) => log("warn", `ingress failed: ${errorCode(error)}`));
}

async function displayNameFor(userId) {
  if (userNames.has(userId)) return userNames.get(userId);
  try {
    const data = await slackRetry("users.info", { user: userId }, botToken, 2);
    const user = data.user ?? {};
    const profile = user.profile ?? {};
    const name = [profile.display_name, profile.real_name, user.name]
      .find((candidate) => typeof candidate === "string" && candidate.trim());
    if (name) {
      userNames.set(userId, name);
      if (userNames.size > USER_CACHE_LIMIT) userNames.delete(userNames.keys().next().value);
    }
    return name;
  } catch (error) {
    log("warn", `users.info failed: ${errorCode(error)}`);
    return undefined;
  }
}

function truncateToFit(frame, field, budget) {
  let text = frame[field];
  let size = Buffer.byteLength(JSON.stringify(frame), "utf8");
  while (size >= budget && text.length > 0) {
    const chars = Array.from(text);
    const keep = Math.max(0, Math.floor(chars.length * (budget / size) * 0.95) - 1);
    text = chars.slice(0, keep).join("");
    frame[field] = text;
    size = Buffer.byteLength(JSON.stringify(frame), "utf8");
  }
  return frame;
}

async function emitIngress(event, key, sentAt, fromMention) {
  const displayName = await displayNameFor(event.user);
  const text = typeof event.text === "string" ? event.text : "";
  const frame = {
    t: "transport/ingress",
    ingressId: key,
    external: { userId: event.user, ...(displayName ? { displayName } : {}) },
    chatId: event.channel,
    roomKind: roomKindFor(event),
    text,
    sentAt,
    mentionsSelf: fromMention || Boolean(self?.userId && text.includes(`<@${self.userId}>`)),
  };
  if (typeof event.thread_ts === "string" && event.thread_ts !== event.ts) frame.threadRef = event.thread_ts;
  writeFrame(truncateToFit(frame, "text", INGRESS_FRAME_BUDGET));
}

// --------------------------------------------------------------- outbound ----

function postParams(frame) {
  const params = { channel: frame.externalChatId, text: String(frame.text ?? "") };
  if (typeof frame.threadRef === "string" && frame.threadRef) params.thread_ts = frame.threadRef;
  const as = frame.as && typeof frame.as === "object" ? frame.as : undefined;
  if (as && typeof as.name === "string" && as.name) params.username = as.name;
  const avatars = config.avatars && typeof config.avatars === "object" ? config.avatars : {};
  const iconUrl = (as && typeof as.avatarUrl === "string" && as.avatarUrl)
    || (as && typeof avatars[as.name] === "string" && avatars[as.name])
    || undefined;
  if (iconUrl) params.icon_url = iconUrl;
  else if (typeof config.defaultIcon === "string" && config.defaultIcon) params.icon_emoji = config.defaultIcon;
  return params;
}

/**
 * Post once per attempt. Only an explicit no-effect rejection (429 / ratelimited / 503) is
 * retried here; a lost response or other server error may have posted the message, so it is
 * never replayed (R2). Throws the last error; `error.noEffect` says whether retrying is safe.
 */
async function postWithRetry(params) {
  let joined = false;
  let backoff = RECONNECT_MIN_MS;
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await slack("chat.postMessage", params, botToken);
    } catch (error) {
      if (stopping) throw error;
      if (error instanceof SlackError && error.code === "not_in_channel" && !joined) {
        // Slack refused the post (no effect); joining is idempotent.
        joined = true;
        try {
          await slackRetry("conversations.join", { channel: params.channel }, botToken, QUERY_MAX_ATTEMPTS);
        } catch (joinError) {
          if (isAuthError(joinError) || isTransient(joinError)) {
            if (joinError instanceof SlackError) joinError.noEffect = true;
            throw joinError;
          }
          throw new SlackError("not_in_channel");
        }
        continue;
      }
      const noEffect = error instanceof SlackError && NO_EFFECT_ERRORS.has(error.code);
      if (error instanceof SlackError) error.noEffect = noEffect || isAuthError(error) || !isTransient(error);
      if (!noEffect || attempt >= DELIVER_MAX_ATTEMPTS) throw error;
      const wait = Math.max(error.retryAfterMs ?? 0, backoff);
      backoff = Math.min(backoff * 2, RECONNECT_MAX_MS);
      await sleep(wait);
    }
  }
}

/** One delivery's outcome: exactly one of receipt, reject, retry (no effect) or uncertain. */
async function performDeliver(frame) {
  if (!botToken) {
    return { kind: "retry", reason: "missing_credentials", retryAfterMs: AUTH_RETRY_AFTER_MS };
  }
  try {
    const data = await postWithRetry(postParams(frame));
    const channel = typeof data.channel === "string" && data.channel ? data.channel : frame.externalChatId;
    return { kind: "receipt", externalMessageId: `${channel}:${data.ts}` };
  } catch (error) {
    if (isAuthError(error)) {
      // Slack answered with an auth error: nothing was posted. Hand it back for later.
      markAuthFailure(error);
      return { kind: "retry", reason: authReason(error), retryAfterMs: AUTH_RETRY_AFTER_MS };
    }
    if (isTransient(error)) {
      if (error.noEffect) {
        return {
          kind: "retry",
          reason: errorCode(error),
          retryAfterMs: Math.max(error.retryAfterMs ?? 0, DELIVER_RETRY_AFTER_MS),
        };
      }
      return { kind: "uncertain", reason: errorCode(error) };
    }
    const reason = errorCode(error);
    if (!PERMANENT_DELIVER_ERRORS.has(reason)) log("warn", `deliver rejected with ${reason}`);
    return { kind: "reject", reason };
  }
}

function handleDeliver(frame) {
  const obligationId = typeof frame.obligationId === "string" ? frame.obligationId : "";
  const channel = typeof frame.externalChatId === "string" ? frame.externalChatId : "";
  if (!obligationId) {
    log("warn", "deliver without obligationId ignored");
    return;
  }
  if (!channel) {
    writeFrame({ t: "transport/reject", obligationId, reason: "channel_not_found" });
    return;
  }
  // Within this process a re-sent obligation gets its stored receipt (never a second post).
  const known = delivered.get(obligationId);
  if (known) {
    writeFrame({ t: "transport/receipt", obligationId, externalMessageId: known });
    return;
  }
  if (inflight.has(obligationId)) return;
  const previous = channelQueues.get(channel) ?? Promise.resolve();
  const task = previous.then(() => performDeliver(frame));
  inflight.set(obligationId, task);
  const settled = task.then((outcome) => {
    inflight.delete(obligationId);
    switch (outcome.kind) {
      case "receipt":
        delivered.set(obligationId, outcome.externalMessageId);
        if (delivered.size > DEDUPE_LIMIT * 4) delivered.delete(delivered.keys().next().value);
        writeFrame({ t: "transport/receipt", obligationId, externalMessageId: outcome.externalMessageId });
        return;
      case "reject":
        writeFrame({ t: "transport/reject", obligationId, reason: outcome.reason });
        return;
      case "retry":
        writeFrame({ t: "transport/retry", obligationId, reason: outcome.reason, retryAfterMs: outcome.retryAfterMs });
        return;
      default:
        writeFrame({ t: "transport/uncertain", obligationId, reason: outcome.reason });
    }
  }, (error) => {
    // An unexpected failure mid-attempt: the post may have happened. Report, never replay.
    inflight.delete(obligationId);
    writeFrame({ t: "transport/uncertain", obligationId, reason: errorCode(error) });
  });
  channelQueues.set(channel, settled);
  settled.then(() => {
    if (channelQueues.get(channel) === settled) channelQueues.delete(channel);
  });
}

// ---------------------------------------------------------------- queries ----

function slackChannelName(threadName, prefix = "") {
  const slug = String(threadName ?? "").toLowerCase()
    .replace(/[^a-z0-9_-]/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-+|-+$/g, "") || "nexus-thread";
  const name = `${String(prefix ?? "")}${slug}`.slice(0, 80).replace(/^-+|-+$/g, "");
  return name || "nexus-thread";
}

function sizedRows(id, rows) {
  const out = [];
  let size = Buffer.byteLength(JSON.stringify({ t: "transport/result", id, ok: true, rows: [] }), "utf8");
  for (const row of rows) {
    const rowSize = Buffer.byteLength(JSON.stringify(row), "utf8") + 1;
    if (size + rowSize >= RESULT_FRAME_BUDGET) {
      log("warn", `query result truncated to ${out.length} of ${rows.length} rows`);
      break;
    }
    out.push(row);
    size += rowSize;
  }
  return out;
}

async function ensureRoom(threadName) {
  const name = slackChannelName(threadName, typeof config.channelPrefix === "string" ? config.channelPrefix : "");
  try {
    const created = await slackRetry("conversations.create", { name }, botToken, QUERY_MAX_ATTEMPTS);
    return created.channel.id;
  } catch (error) {
    if (!(error instanceof SlackError) || error.code !== "name_taken") throw error;
  }
  const channels = await paginate("conversations.list", { types: "public_channel", exclude_archived: true, limit: 200 }, "channels", botToken);
  const found = channels.find((channel) => channel?.name === name);
  if (!found?.id) throw new SlackError("name_taken");
  await slackRetry("conversations.join", { channel: found.id }, botToken, QUERY_MAX_ATTEMPTS);
  return found.id;
}

function roomKindOf(channel) {
  if (channel.is_im || channel.is_mpim) return "dm";
  if (channel.is_private || channel.is_group) return "group";
  return "channel";
}

async function handleQuery(frame) {
  const id = frame.id;
  const reply = (body) => writeFrame({ t: "transport/result", id, ...body });
  if (!botToken) {
    reply({ ok: false, error: "missing_credentials" });
    return;
  }
  try {
    switch (frame.op) {
      case "ensureRoom": {
        const roomId = await ensureRoom(frame.threadName);
        reply({ ok: true, roomId });
        return;
      }
      case "rooms": {
        const channels = await paginate("conversations.list", { types: "public_channel,private_channel", exclude_archived: true, limit: 200 }, "channels", botToken);
        const rows = channels
          .filter((channel) => channel && typeof channel.id === "string")
          .map((channel) => ({ roomId: channel.id, kind: roomKindOf(channel), name: String(channel.name ?? "") }));
        reply({ ok: true, rows: sizedRows(id, rows) });
        return;
      }
      case "members": {
        if (typeof frame.room !== "string" || !frame.room) {
          reply({ ok: false, error: "channel_not_found" });
          return;
        }
        const members = await paginate("conversations.members", { channel: frame.room, limit: 200 }, "members", botToken);
        const rows = members.filter((userId) => typeof userId === "string").map((userId) => ({ userId }));
        reply({ ok: true, rows: sizedRows(id, rows) });
        return;
      }
      default:
        reply({ ok: false, error: "unsupported_op" });
        return;
    }
  } catch (error) {
    if (isAuthError(error)) markAuthFailure(error);
    reply({ ok: false, error: errorCode(error) });
  }
}

// ------------------------------------------------------------------ frames ----

function handleInit(frame) {
  if (initialized) {
    log("warn", "duplicate transport/init ignored");
    return;
  }
  initialized = true;
  config = frame.config && typeof frame.config === "object" ? frame.config : {};
  configuredTeam = frame.account && typeof frame.account.workspace === "string" ? frame.account.workspace.trim() : "";
  apiBase = allowedApiBase(config.apiBaseUrl) ?? DEFAULT_API_BASE;
  if (config.apiBaseUrl !== undefined && apiBase === DEFAULT_API_BASE) {
    log("warn", "config.apiBaseUrl ignored: only https://slack.com or a loopback test server may receive tokens");
  }
  since = Number.isFinite(Number(frame.since)) ? Number(frame.since) : 0;
  const credentials = frame.credentials && typeof frame.credentials === "object" ? frame.credentials : {};
  const bot = typeof credentials.botToken === "string" ? credentials.botToken.trim() : "";
  const app = typeof credentials.appToken === "string" ? credentials.appToken.trim() : "";
  if (!bot || !app) {
    setHealth("needs_auth", "missing_credentials");
    return;
  }
  if (!bot.startsWith("xoxb-") || !app.startsWith("xapp-")) {
    setHealth("needs_auth", "invalid_auth");
    return;
  }
  botToken = bot;
  appToken = app;
  void connectLoop();
}

function shutdown() {
  if (stopping) return;
  stopping = true;
  for (const timer of pendingMentions.values()) clearTimeout(timer);
  pendingMentions.clear();
  wakeReconnect?.();
  if (socket) {
    try { socket.close(); } catch { /* already closed */ }
  }
  const frame = { t: "transport/health", state: "stopped" };
  if (!writeFrame(frame, () => process.exit(0))) process.exit(0);
}

function onLine(line) {
  if (!line.trim()) return;
  let frame;
  try {
    frame = JSON.parse(line);
  } catch {
    log("warn", "host sent invalid JSON");
    return;
  }
  if (!frame || typeof frame !== "object") return;
  if (stopping) return;
  if (frame.t === "transport/shutdown") {
    shutdown();
    return;
  }
  if (frame.t === "transport/init") {
    handleInit(frame);
    return;
  }
  if (!initialized) return;
  switch (frame.t) {
    case "transport/deliver":
      handleDeliver(frame);
      return;
    case "transport/query":
      void handleQuery(frame);
      return;
    case "transport/ping":
      return;
    default:
      return;
  }
}

writeFrame({ t: "transport/hello", protocolVersion: PROTOCOL_VERSION });
const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
input.on("line", onLine);
input.on("close", () => {
  if (stopping) return;
  stopping = true;
  if (socket) {
    try { socket.terminate(); } catch { /* already closed */ }
  }
  process.exit(0);
});
