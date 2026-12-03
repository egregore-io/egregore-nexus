#!/usr/bin/env node

import { realpathSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const SESSION_COOKIE_NAME = "nexus_human";
const CSRF_COOKIE_NAME = "nexus_csrf";
const CSRF_HEADER_NAME = "x-nexus-csrf";
const COOKIE_ATTRIBUTES = new Set([
  "path",
  "domain",
  "expires",
  "max-age",
  "samesite",
  "secure",
  "httponly",
  "partitioned",
  "priority",
]);

const MUTATING_METHODS = new Set(["POST", "PUT", "PATCH", "DELETE"]);
const MIN_INVITE_TTL_MS = 1_000;
const MAX_INVITE_TTL_MS = 7 * 24 * 60 * 60 * 1000;

class CliUsageError extends Error {
  constructor(message, command) {
    super(message);
    this.name = "CliUsageError";
    this.command = command;
  }
}

class HttpRequestError extends Error {
  constructor(status, code, message, body) {
    super(message);
    this.name = "HttpRequestError";
    this.status = status;
    this.code = code;
    this.body = body;
  }
}

const COMMAND_HELP = {
  invite: `Usage: nexus-link invite [options]

Create a single-use peer link invite on the local Gateway.
Route: POST /api/v1/links/invites

Options:
  --mode <talk|owner>         Link mode (default: server default, talk)
  --node <name>               Expected peer node slug (optional for talk invites)
  --grant <kind:target>       Repeatable bundled grant: agent:<nameOrId> or thread:<name>
  --ttl <duration>            Expiry duration (e.g. 30s, 15m, 2h, 1d; 1s..7d)
  --public-url <url>          Public URL advertised inside the nxinvite_ code
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  accept: `Usage: nexus-link accept <nxinvite_...>
       nexus-link accept --node <name> --url <url> --token <token> [--mode talk|owner]

Accept a peer invite code and connect outbound to the inviting node.
Route: POST /api/v1/links/accept

Options:
  --node <name>               Peer node slug (when accepting without inviteCode)
  --url <url>                 Peer Gateway URL (when accepting without inviteCode)
  --token <token>             Pairing token (when accepting without inviteCode)
  --mode <talk|owner>         Override link mode
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  list: `Usage: nexus-link list

List configured peer links on the local Gateway.
Route: GET /api/v1/links

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  show: `Usage: nexus-link show <node>

Show detailed peer link status, grants, shared threads, and remote agents.
Route: GET /api/v1/links/:node

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  approve: `Usage: nexus-link approve <node>

Approve a pending inbound peer link.
Route: POST /api/v1/links/:node/approve

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  refuse: `Usage: nexus-link refuse <node>

Refuse a pending or active peer link and revoke its grants.
Route: POST /api/v1/links/:node/refuse

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  grant: `Usage: nexus-link grant <node> agent <nameOrId> [--cap <cap1,cap2,...>]
       nexus-link grant <node> thread <name> [--cap <cap1,cap2,...>]

Grant a peer node revocable access to a local agent or thread.
Agent names are resolved to agentId via GET /api/v1/members?includeOffline=true.
Route: POST /api/v1/links/:node/grants

Options:
  --cap <caps>                Comma-separated capabilities (repeatable), e.g. dm,session.read
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  revoke: `Usage: nexus-link revoke <node>
       nexus-link revoke <node> <agent|thread> <nameOrId>

Revoke all grants for a peer node, or a single agent/thread grant.
Routes: DELETE /api/v1/links/:node/grants
        DELETE /api/v1/links/:node/grants/:subjectKind/:subjectId

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  share: `Usage: nexus-link share <node> <thread>

Share a local thread across an approved peer link.
Route: POST /api/v1/links/:node/threads

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  unshare: `Usage: nexus-link unshare <node> <thread>

Unshare a thread from a peer link.
Route: DELETE /api/v1/links/:node/threads/:thread

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  invites: `Usage: nexus-link invites

List peer invites created on the local Gateway.
Route: GET /api/v1/links/invites

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  "invite-revoke": `Usage: nexus-link invite-revoke <inviteId>

Revoke an unused peer invite by ID.
Route: DELETE /api/v1/links/invites/:inviteId

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,

  remove: `Usage: nexus-link remove <node>

Remove a peer link from the local Gateway.
Route: DELETE /api/v1/links/:node

Options:
  --json                      Print raw JSON response
  --cookie-file <path>        Cookie file for remote-human auth mode
  -h, --help                  Show this help`,
};

const TOP_LEVEL_HELP = `Usage: nexus-link [global options] <command> [command options]

Headless peer-link administration helper for the local Nexus Gateway.
Reads \${NEXUS_HOME:-~/.nexus}/gateway.json and talks ONLY to a loopback Gateway URL.

Commands:
  invite              Create a peer link invite code/token
  accept              Accept an nxinvite_... code from a peer
  list                List peer links
  show <node>         Show details, grants, and shared threads for a peer link
  approve <node>      Approve a pending inbound peer link
  refuse <node>       Refuse a peer link and revoke its grants
  grant               Grant a peer access to a local agent or thread
  revoke              Revoke all grants or a specific agent/thread grant
  share               Share a local thread with a peer
  unshare             Unshare a thread from a peer
  invites             List peer invites
  invite-revoke <id>  Revoke a peer invite
  remove <node>       Remove a peer link

Global options:
  --json                 Print raw JSON output
  --cookie-file <path>   Cookie file for remote-human auth (or set NEXUS_LINK_COOKIE)
  -h, --help             Show help (use "<command> --help" for command details)

Exit codes:
  0  Success
  1  Usage, discovery, or local validation error
  2  Gateway HTTP or connection error`;

export function nexusHome(env = process.env) {
  const raw = env.NEXUS_HOME?.trim();
  return raw ? raw : join(homedir(), ".nexus");
}

export function isLoopbackHostname(hostname) {
  const lower = hostname.trim().toLowerCase();
  if (lower === "localhost" || lower === "::1" || lower === "[::1]") {
    return true;
  }
  return /^127\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)$/.test(
    lower,
  );
}

export function assertLoopbackGatewayUrl(rawUrl) {
  if (typeof rawUrl !== "string" || !rawUrl.trim()) {
    throw new CliUsageError("gateway.json is missing a valid url field");
  }
  let parsed;
  try {
    parsed = new URL(rawUrl.trim());
  } catch {
    throw new CliUsageError(`invalid gateway.json url: ${rawUrl}`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new CliUsageError(
      `refusing non-HTTP gateway url protocol "${parsed.protocol}" (${maskUrl(rawUrl)})`,
    );
  }
  if (parsed.username || parsed.password) {
    throw new CliUsageError(`refusing gateway url with embedded credentials (${maskUrl(rawUrl)})`);
  }
  if (!isLoopbackHostname(parsed.hostname)) {
    throw new CliUsageError(
      `refusing non-loopback Gateway url "${maskUrl(rawUrl)}": nexus-link only talks to the local loopback Gateway`,
    );
  }
  return parsed.origin;
}

export async function discoverGatewayUrl(env = process.env) {
  const discoveryPath = join(nexusHome(env), "gateway.json");
  let raw;
  try {
    raw = await readFile(discoveryPath, "utf8");
  } catch (err) {
    if (err && typeof err === "object" && err.code === "ENOENT") {
      throw new CliUsageError(
        `Gateway discovery file not found at ${discoveryPath}. Start the local Nexus Gateway first.`,
      );
    }
    throw new CliUsageError(
      `Failed to read Gateway discovery file at ${discoveryPath}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new CliUsageError(`Invalid JSON in Gateway discovery file at ${discoveryPath}`);
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new CliUsageError(`Invalid Gateway discovery record at ${discoveryPath}`);
  }
  return assertLoopbackGatewayUrl(parsed.url);
}

export function maskUrl(raw) {
  if (typeof raw !== "string") return "";
  const trimmed = raw.trim();
  if (!trimmed) return "";

  let working = trimmed;
  let hasHash = false;
  const hashIdx = working.indexOf("#");
  if (hashIdx !== -1) {
    working = working.slice(0, hashIdx);
    hasHash = true;
  }

  try {
    const parsed = new URL(working);
    if (parsed.username) parsed.username = "***";
    if (parsed.password) parsed.password = "***";
    let maskedSearch = "";
    if (parsed.searchParams.size > 0) {
      const parts = [];
      for (const [key, value] of parsed.searchParams.entries()) {
        if (/^(token|slot|secret|key|auth)$/i.test(key)) {
          parts.push(`${new URLSearchParams([[key, ""]]).toString()}…`);
        } else {
          parts.push(new URLSearchParams([[key, value]]).toString());
        }
      }
      maskedSearch = `?${parts.join("&")}`;
    }
    parsed.search = "";
    let out = parsed.toString();
    // Preserve compact origin without added trailing "/" when original had no path.
    if (out.endsWith("/") && !working.endsWith("/") && parsed.pathname === "/") {
      out = out.slice(0, -1);
    }
    out = `${out}${maskedSearch}`;
    return hasHash ? `${out}#…` : out;
  } catch {
    return hasHash ? `${working}#…` : working;
  }
}

export function parseTtlMs(raw) {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new CliUsageError('Missing value for --ttl (expected e.g. "15m", "2h", "30s")', "invite");
  }
  const match = /^(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)$/i.exec(raw.trim());
  if (!match) {
    throw new CliUsageError(
      `Invalid --ttl "${raw}". Expected a duration such as 30s, 15m, 2h, or 1d.`,
      "invite",
    );
  }
  const amount = Number(match[1]);
  const unit = match[2].toLowerCase();
  const multipliers = {
    ms: 1,
    s: 1_000,
    m: 60_000,
    h: 3_600_000,
    d: 86_400_000,
  };
  const ms = Math.round(amount * multipliers[unit]);
  if (!Number.isFinite(ms) || ms < MIN_INVITE_TTL_MS || ms > MAX_INVITE_TTL_MS) {
    throw new CliUsageError(
      `--ttl "${raw}" must be between 1s and 7d (${MIN_INVITE_TTL_MS}..${MAX_INVITE_TTL_MS} ms).`,
      "invite",
    );
  }
  return ms;
}

export function looksLikeAgentId(value) {
  if (/^a_[A-Za-z0-9._-]+$/.test(value)) return true;
  if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value)) return true;
  return false;
}

export function parseCookieInput(raw) {
  const trimmed = raw.trim();
  if (!trimmed) return null;

  const cookies = new Map();

  if (trimmed.startsWith("{")) {
    let obj;
    try {
      obj = JSON.parse(trimmed);
    } catch {
      throw new CliUsageError("Cookie input starts with '{' but is not valid JSON");
    }
    if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
      throw new CliUsageError("Cookie JSON must be an object");
    }
    if (typeof obj.cookie === "string") {
      mergeCookiePairs(cookies, obj.cookie);
    }
    if (typeof obj.nexus_human === "string" && obj.nexus_human.trim()) {
      cookies.set(SESSION_COOKIE_NAME, obj.nexus_human.trim());
    }
    const csrf =
      typeof obj.nexus_csrf === "string"
        ? obj.nexus_csrf
        : typeof obj.csrfToken === "string"
          ? obj.csrfToken
          : undefined;
    if (csrf && csrf.trim()) {
      cookies.set(CSRF_COOKIE_NAME, csrf.trim());
    }
  } else {
    const lines = trimmed.split(/\r?\n/);
    for (const rawLine of lines) {
      const line = rawLine.trim();
      if (!line) continue;
      // Netscape cookies.txt line (7 tab-separated columns).
      const cleanLine = line.startsWith("#HttpOnly_") ? line.slice("#HttpOnly_".length) : line;
      if (cleanLine.startsWith("#")) continue;
      const cols = cleanLine.split("\t");
      if (cols.length >= 7) {
        const name = cols[5]?.trim();
        const value = cols[6]?.trim();
        if (name && value !== undefined) {
          cookies.set(name, value);
        }
        continue;
      }
      if (!line.includes("=")) {
        if (!cookies.has(SESSION_COOKIE_NAME) && lines.length === 1) {
          cookies.set(SESSION_COOKIE_NAME, line);
        }
        continue;
      }
      if (/^set-cookie:/i.test(line)) {
        const body = line.slice("set-cookie:".length).trim();
        const firstSemi = body.indexOf(";");
        const pair = firstSemi === -1 ? body : body.slice(0, firstSemi);
        mergeCookiePairs(cookies, pair);
        continue;
      }
      const normalized = /^cookie:/i.test(line) ? line.slice("cookie:".length).trim() : line;
      mergeCookiePairs(cookies, normalized);
    }
  }

  if (cookies.size === 0) {
    throw new CliUsageError("Cookie source did not contain any cookies");
  }
  const cookieHeader = [...cookies.entries()].map(([k, v]) => `${k}=${v}`).join("; ");
  const csrfToken = cookies.get(CSRF_COOKIE_NAME);
  return { cookieHeader, csrfToken };
}

function mergeCookiePairs(target, rawHeader) {
  for (const part of rawHeader.split(";")) {
    const eq = part.indexOf("=");
    if (eq <= 0) continue;
    const name = part.slice(0, eq).trim();
    const value = part.slice(eq + 1).trim();
    if (!name || COOKIE_ATTRIBUTES.has(name.toLowerCase())) continue;
    target.set(name, value);
  }
}

async function loadCookieAuth(cookieFile, env = process.env) {
  if (cookieFile) {
    let content;
    try {
      content = await readFile(cookieFile, "utf8");
    } catch (err) {
      throw new CliUsageError(
        `Failed to read --cookie-file "${cookieFile}": ${err instanceof Error ? err.message : String(err)}`,
      );
    }
    return parseCookieInput(content);
  }
  const envCookie = env.NEXUS_LINK_COOKIE;
  if (envCookie && envCookie.trim()) {
    return parseCookieInput(envCookie);
  }
  return null;
}

export async function requestGateway(
  baseUrl,
  method,
  path,
  { body, cookieAuth, fetchImpl = fetch } = {},
) {
  const url = new URL(path, baseUrl);
  const headers = new Headers({
    accept: "application/json",
  });
  let payload;
  if (body !== undefined) {
    headers.set("content-type", "application/json");
    payload = JSON.stringify(body);
  }
  if (cookieAuth?.cookieHeader) {
    headers.set("cookie", cookieAuth.cookieHeader);
  }
  if (MUTATING_METHODS.has(method.toUpperCase()) && cookieAuth?.csrfToken) {
    headers.set(CSRF_HEADER_NAME, cookieAuth.csrfToken);
  }

  let response;
  try {
    response = await fetchImpl(url, {
      method: method.toUpperCase(),
      headers,
      body: payload,
    });
  } catch (err) {
    throw new HttpRequestError(
      null,
      "connection_failed",
      `Failed to connect to local Gateway at ${maskUrl(url.toString())}: ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  const text = await response.text();
  let data = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
  }

  if (!response.ok) {
    const errObj =
      data && typeof data === "object" && !Array.isArray(data)
        ? data.error && typeof data.error === "object" && !Array.isArray(data.error)
          ? data.error
          : data
        : null;
    const code =
      (errObj && typeof errObj.code === "string" && errObj.code) ||
      (data && typeof data === "object" && typeof data.error === "string" && data.error) ||
      undefined;
    const message =
      (errObj && typeof errObj.message === "string" && errObj.message) ||
      (typeof data === "string" && data.trim()) ||
      response.statusText ||
      "request failed";

    let fullMessage = `HTTP ${response.status}${code ? ` (${code})` : ""}: ${message}`;
    if (response.status === 401 || response.status === 403) {
      fullMessage +=
        "\nHint: /api/v1/links* requires local operator auth. Run the local Gateway in local auth mode on loopback, or log in on loopback and pass --cookie-file <path> or NEXUS_LINK_COOKIE (with nexus_human and nexus_csrf cookies).";
    }
    throw new HttpRequestError(response.status, code ?? null, fullMessage, data);
  }

  return data;
}

async function resolveAgentId(baseUrl, nameOrId, { cookieAuth, fetchImpl, allowFallback = false }) {
  const clean = nameOrId.trim();
  if (!clean) {
    throw new CliUsageError("agent name or id must not be empty");
  }
  if (looksLikeAgentId(clean)) {
    return clean;
  }

  const membersPayload = await requestGateway(
    baseUrl,
    "GET",
    "/api/v1/members?includeOffline=true",
    { cookieAuth, fetchImpl },
  );
  const members = Array.isArray(membersPayload)
    ? membersPayload
    : membersPayload && typeof membersPayload === "object" && Array.isArray(membersPayload.members)
      ? membersPayload.members
      : null;
  if (!members) {
    throw new HttpRequestError(
      200,
      "invalid_members_response",
      "Unexpected response shape from GET /api/v1/members",
      membersPayload,
    );
  }

  const localNamed = members.filter(
    (m) => m && typeof m === "object" && m.remote !== true && m.name === clean,
  );
  const agentMatches = localNamed.filter(
    (m) =>
      m.kind !== "human" &&
      m.kind !== "local.human" &&
      m.kind !== "notification" &&
      typeof m.agentId === "string" &&
      m.agentId.trim().length > 0,
  );

  if (agentMatches.length === 1) {
    return agentMatches[0].agentId.trim();
  }
  if (agentMatches.length > 1) {
    const ids = agentMatches.map((m) => m.agentId).join(", ");
    throw new CliUsageError(
      `Ambiguous agent name "${clean}" (matches: ${ids}). Pass an explicit agentId.`,
    );
  }
  if (localNamed.some((m) => m.kind === "human" || m.kind === "local.human")) {
    throw new CliUsageError(`Member "${clean}" is a human, not a local agent.`);
  }
  if (allowFallback) {
    return clean;
  }
  throw new HttpRequestError(
    404,
    "agent_not_found",
    `Local agent "${clean}" not found in /api/v1/members.`,
  );
}

function takeFlagValue(argv, index, flag, inlineValue, command) {
  if (inlineValue !== undefined) {
    if (!inlineValue) {
      throw new CliUsageError(`Missing value for ${flag}`, command);
    }
    return { value: inlineValue, nextIndex: index };
  }
  const next = argv[index + 1];
  if (next === undefined) {
    throw new CliUsageError(`Missing value for ${flag}`, command);
  }
  return { value: next, nextIndex: index + 1 };
}

export function parseCliArgs(argv) {
  let json = false;
  let help = false;
  let cookieFile;
  const remaining = [];

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--json") {
      json = true;
      continue;
    }
    if (token === "--help" || token === "-h") {
      help = true;
      continue;
    }
    if (token === "--cookie-file" || token.startsWith("--cookie-file=")) {
      const inline = token.includes("=") ? token.slice(token.indexOf("=") + 1) : undefined;
      const taken = takeFlagValue(argv, i, "--cookie-file", inline);
      cookieFile = taken.value;
      i = taken.nextIndex;
      continue;
    }
    remaining.push(token);
  }

  const command = remaining[0];
  const rest = remaining.slice(1);
  return { json, help, cookieFile, command, rest };
}

function parseInviteOptions(args) {
  const opts = { grants: [] };
  for (let i = 0; i < args.length; i += 1) {
    const token = args[i];
    const eq = token.indexOf("=");
    const flag = eq === -1 ? token : token.slice(0, eq);
    const inline = eq === -1 ? undefined : token.slice(eq + 1);

    if (flag === "--mode") {
      const taken = takeFlagValue(args, i, "--mode", inline, "invite");
      const mode = taken.value.trim().toLowerCase();
      if (mode !== "talk" && mode !== "owner") {
        throw new CliUsageError(`Invalid --mode "${taken.value}". Expected talk or owner.`, "invite");
      }
      opts.mode = mode;
      i = taken.nextIndex;
    } else if (flag === "--node") {
      const taken = takeFlagValue(args, i, "--node", inline, "invite");
      opts.node = taken.value.trim().toLowerCase();
      i = taken.nextIndex;
    } else if (flag === "--grant") {
      const taken = takeFlagValue(args, i, "--grant", inline, "invite");
      const colon = taken.value.indexOf(":");
      if (colon <= 0 || colon === taken.value.length - 1) {
        throw new CliUsageError(
          `Invalid --grant "${taken.value}". Expected agent:<nameOrId> or thread:<name>.`,
          "invite",
        );
      }
      const subjectKind = taken.value.slice(0, colon).trim().toLowerCase();
      const target = taken.value.slice(colon + 1).trim();
      if ((subjectKind !== "agent" && subjectKind !== "thread") || !target) {
        throw new CliUsageError(
          `Invalid --grant "${taken.value}". Expected agent:<nameOrId> or thread:<name>.`,
          "invite",
        );
      }
      opts.grants.push({ subjectKind, target });
      i = taken.nextIndex;
    } else if (flag === "--ttl") {
      const taken = takeFlagValue(args, i, "--ttl", inline, "invite");
      opts.expiresInMs = parseTtlMs(taken.value);
      i = taken.nextIndex;
    } else if (flag === "--public-url") {
      const taken = takeFlagValue(args, i, "--public-url", inline, "invite");
      opts.publicUrl = taken.value.trim();
      i = taken.nextIndex;
    } else if (token.startsWith("-")) {
      throw new CliUsageError(`Unknown option for invite: ${token}`, "invite");
    } else {
      throw new CliUsageError(`Unexpected argument for invite: ${token}`, "invite");
    }
  }
  return opts;
}

function parseAcceptOptions(args) {
  const opts = {};
  const positionals = [];
  for (let i = 0; i < args.length; i += 1) {
    const token = args[i];
    const eq = token.indexOf("=");
    const flag = eq === -1 ? token : token.slice(0, eq);
    const inline = eq === -1 ? undefined : token.slice(eq + 1);

    if (flag === "--node") {
      const taken = takeFlagValue(args, i, "--node", inline, "accept");
      opts.node = taken.value.trim().toLowerCase();
      i = taken.nextIndex;
    } else if (flag === "--url") {
      const taken = takeFlagValue(args, i, "--url", inline, "accept");
      opts.url = taken.value.trim();
      i = taken.nextIndex;
    } else if (flag === "--token") {
      const taken = takeFlagValue(args, i, "--token", inline, "accept");
      opts.token = taken.value.trim();
      i = taken.nextIndex;
    } else if (flag === "--mode") {
      const taken = takeFlagValue(args, i, "--mode", inline, "accept");
      const mode = taken.value.trim().toLowerCase();
      if (mode !== "talk" && mode !== "owner") {
        throw new CliUsageError(`Invalid --mode "${taken.value}". Expected talk or owner.`, "accept");
      }
      opts.mode = mode;
      i = taken.nextIndex;
    } else if (token.startsWith("-")) {
      throw new CliUsageError(`Unknown option for accept: ${token}`, "accept");
    } else {
      positionals.push(token);
    }
  }
  if (positionals.length > 1) {
    throw new CliUsageError(`Unexpected argument for accept: ${positionals[1]}`, "accept");
  }
  if (positionals.length === 1) {
    opts.inviteCode = positionals[0].trim();
  }
  if (!opts.inviteCode && (!opts.node || !opts.url || !opts.token)) {
    throw new CliUsageError(
      "accept requires <nxinvite_...> (or --node, --url, and --token)",
      "accept",
    );
  }
  return opts;
}

function parseGrantOptions(args) {
  const positionals = [];
  const capabilities = [];
  for (let i = 0; i < args.length; i += 1) {
    const token = args[i];
    const eq = token.indexOf("=");
    const flag = eq === -1 ? token : token.slice(0, eq);
    const inline = eq === -1 ? undefined : token.slice(eq + 1);

    if (flag === "--cap") {
      const taken = takeFlagValue(args, i, "--cap", inline, "grant");
      const parts = taken.value
        .split(",")
        .map((c) => c.trim())
        .filter(Boolean);
      if (parts.length === 0) {
        throw new CliUsageError("--cap requires at least one capability", "grant");
      }
      capabilities.push(...parts);
      i = taken.nextIndex;
    } else if (token.startsWith("-")) {
      throw new CliUsageError(`Unknown option for grant: ${token}`, "grant");
    } else {
      positionals.push(token);
    }
  }
  if (positionals.length !== 3) {
    throw new CliUsageError(
      "grant requires <node> <agent|thread> <nameOrId>",
      "grant",
    );
  }
  const [rawNode, rawKind, rawTarget] = positionals;
  const node = rawNode.trim().toLowerCase();
  const subjectKind = rawKind.trim().toLowerCase();
  const target = rawTarget.trim();
  if (!node || (subjectKind !== "agent" && subjectKind !== "thread") || !target) {
    throw new CliUsageError(
      "grant requires <node> <agent|thread> <nameOrId>",
      "grant",
    );
  }
  return {
    node,
    subjectKind,
    target,
    ...(capabilities.length > 0 ? { capabilities } : {}),
  };
}

function assertNoFlagsAndCount(command, args, min, max, usageMsg) {
  for (const token of args) {
    if (token.startsWith("-")) {
      throw new CliUsageError(`Unknown option for ${command}: ${token}`, command);
    }
  }
  if (args.length < min || args.length > max) {
    throw new CliUsageError(usageMsg, command);
  }
  return args;
}

function formatTable(headers, rows) {
  const widths = headers.map((h, i) =>
    Math.max(h.length, ...rows.map((r) => String(r[i] ?? "").length)),
  );
  const renderRow = (cols) =>
    cols.map((col, i) => String(col ?? "").padEnd(widths[i])).join("  ").trimEnd();
  return [
    renderRow(headers),
    renderRow(widths.map((w) => "-".repeat(w))),
    ...rows.map(renderRow),
  ].join("\n");
}

function formatExpiry(expiresAt) {
  if (typeof expiresAt !== "number" || !Number.isFinite(expiresAt)) return "unknown";
  const iso = new Date(expiresAt).toISOString();
  const diffMs = expiresAt - Date.now();
  if (diffMs <= 0) return `${iso} (expired)`;
  const secs = Math.round(diffMs / 1000);
  if (secs < 60) return `${iso} (in ${secs}s)`;
  const mins = Math.round(secs / 60);
  if (mins < 60) return `${iso} (in ${mins}m)`;
  const hours = Math.round(mins / 60);
  return `${iso} (in ${hours}h)`;
}

function formatInviteResult(res) {
  const lines = [];
  const invite = res?.invite ?? {};
  lines.push(`Invite ID: ${invite.inviteId ?? "-"}`);
  lines.push(`Mode:      ${invite.mode ?? "-"}`);
  lines.push(`Node:      ${invite.node ?? "*"}`);
  lines.push(`Expires:   ${formatExpiry(invite.expiresAt)}`);
  if (Array.isArray(invite.grants) && invite.grants.length > 0) {
    lines.push(
      `Grants:    ${invite.grants.map((g) => `${g.subjectKind}:${g.subjectId}`).join(", ")}`,
    );
  }
  if (typeof res?.inviteCode === "string" && res.inviteCode) {
    lines.push(`Invite code:`);
    lines.push(res.inviteCode);
  } else if (typeof res?.token === "string" && res.token) {
    lines.push(`Token: ${res.token}`);
    lines.push(
      "Hint: No inviteCode was generated because the Gateway has no publicUrl configured and --public-url was omitted. Pass --public-url <url> to generate an nxinvite_... code, or run accept with --node, --url, and --token.",
    );
  }
  return lines.join("\n");
}

function formatLinkSummary(link) {
  if (!link || typeof link !== "object") return "ok";
  const parts = [
    `node=${link.node ?? "-"}`,
    `mode=${link.mode ?? "-"}`,
    `direction=${link.direction ?? "-"}`,
    `approval=${link.approvalState ?? "-"}`,
    `status=${link.status ?? "-"}`,
  ];
  if (link.url) parts.push(`url=${maskUrl(link.url)}`);
  return parts.join(" ");
}

function formatLinksList(res) {
  const links = Array.isArray(res?.links) ? res.links : [];
  const header = res?.node
    ? `Local node: ${res.node}${res.ownerName ? ` (owner: ${res.ownerName})` : ""}${res.fingerprint ? ` [${res.fingerprint}]` : ""}`
    : null;
  if (links.length === 0) {
    return header ? `${header}\nNo peer links configured.` : "No peer links configured.";
  }
  const rows = links.map((link) => [
    link.node ?? "-",
    link.mode ?? "-",
    link.direction ?? "-",
    link.approvalState ?? "-",
    link.status === "connected" ? "yes" : link.status ?? "no",
    link.url ? maskUrl(link.url) : "-",
  ]);
  const table = formatTable(
    ["NODE", "MODE", "DIRECTION", "APPROVAL", "CONNECTED", "URL"],
    rows,
  );
  return header ? `${header}\n${table}` : table;
}

function formatLinkDetail(res) {
  const link = res?.link ?? {};
  const lines = [
    `Node:       ${link.node ?? "-"}`,
    `Mode:       ${link.mode ?? "-"}`,
    `Direction:  ${link.direction ?? "-"}`,
    `Approval:   ${link.approvalState ?? "-"}`,
    `Connected:  ${link.status === "connected" ? "yes" : link.status ?? "no"}`,
    `URL:        ${link.url ? maskUrl(link.url) : "-"}`,
  ];
  if (link.ownerName) lines.push(`Owner:      ${link.ownerName}`);
  if (link.fingerprint) lines.push(`Fingerprint:${" "}${link.fingerprint}`);
  if (link.lastError) lines.push(`Last error: ${link.lastError}`);

  const grants = Array.isArray(res?.grants) ? res.grants : [];
  lines.push(`Grants (${grants.length}):`);
  for (const g of grants) {
    const caps = Array.isArray(g.capabilities) ? g.capabilities.join(",") : "";
    lines.push(`  - ${g.subjectKind}:${g.subjectId}${caps ? ` [${caps}]` : ""}`);
  }

  const threads = Array.isArray(res?.sharedThreads) ? res.sharedThreads : [];
  lines.push(`Shared threads (${threads.length}):`);
  for (const t of threads) {
    lines.push(`  - ${t.threadName}`);
  }

  const remoteAgents = Array.isArray(res?.remoteAgents) ? res.remoteAgents : [];
  lines.push(`Remote agents (${remoteAgents.length}):`);
  for (const a of remoteAgents) {
    lines.push(`  - ${a.qualifiedName ?? a.remoteName ?? a.agentId} (${a.presence ?? "unknown"})`);
  }
  return lines.join("\n");
}

function formatInvitesList(res) {
  const invites = Array.isArray(res?.invites) ? res.invites : [];
  if (invites.length === 0) return "No peer invites.";
  const rows = invites.map((inv) => [
    inv.inviteId ?? "-",
    inv.node ?? "*",
    inv.mode ?? "-",
    inv.status ?? "-",
    typeof inv.expiresAt === "number" ? new Date(inv.expiresAt).toISOString() : "-",
    Array.isArray(inv.grants) && inv.grants.length > 0
      ? inv.grants.map((g) => `${g.subjectKind}:${g.subjectId}`).join(",")
      : "-",
  ]);
  return formatTable(["INVITE_ID", "NODE", "MODE", "STATUS", "EXPIRES_AT", "GRANTS"], rows);
}

export async function runCli(argv, io = {}) {
  const stdout = io.stdout ?? process.stdout;
  const stderr = io.stderr ?? process.stderr;
  const env = io.env ?? process.env;
  const fetchImpl = io.fetch ?? fetch;

  let parsed;
  try {
    parsed = parseCliArgs(argv);
  } catch (err) {
    if (err instanceof CliUsageError) {
      stderr.write(`${err.message}\n`);
      return 1;
    }
    throw err;
  }

  const { json, help, cookieFile, command, rest } = parsed;

  if (help) {
    if (!command || command === "help") {
      stdout.write(`${TOP_LEVEL_HELP}\n`);
      return 0;
    }
    if (Object.hasOwn(COMMAND_HELP, command)) {
      stdout.write(`${COMMAND_HELP[command]}\n`);
      return 0;
    }
    stderr.write(`Unknown command: ${command}\n\n${TOP_LEVEL_HELP}\n`);
    return 1;
  }

  if (!command) {
    stderr.write(`${TOP_LEVEL_HELP}\n`);
    return 1;
  }

  if (command === "help") {
    const target = rest[0];
    if (!target) {
      stdout.write(`${TOP_LEVEL_HELP}\n`);
      return 0;
    }
    if (Object.hasOwn(COMMAND_HELP, target)) {
      stdout.write(`${COMMAND_HELP[target]}\n`);
      return 0;
    }
    stderr.write(`Unknown command: ${target}\n\n${TOP_LEVEL_HELP}\n`);
    return 1;
  }

  if (!Object.hasOwn(COMMAND_HELP, command)) {
    stderr.write(`Unknown command: ${command}\n\n${TOP_LEVEL_HELP}\n`);
    return 1;
  }

  try {
    const cookieAuth = await loadCookieAuth(cookieFile, env);
    const reqOpts = { cookieAuth, fetchImpl };

    // Validate CLI arguments before reading gateway.json so usage errors don't depend on state.
    let plan;
    switch (command) {
      case "invite": {
        plan = { kind: "invite", opts: parseInviteOptions(rest) };
        break;
      }
      case "accept": {
        plan = { kind: "accept", opts: parseAcceptOptions(rest) };
        break;
      }
      case "list": {
        assertNoFlagsAndCount("list", rest, 0, 0, "list takes no positional arguments");
        plan = { kind: "list" };
        break;
      }
      case "show": {
        const [node] = assertNoFlagsAndCount("show", rest, 1, 1, "show requires <node>");
        plan = { kind: "show", node: node.trim().toLowerCase() };
        break;
      }
      case "approve": {
        const [node] = assertNoFlagsAndCount("approve", rest, 1, 1, "approve requires <node>");
        plan = { kind: "approve", node: node.trim().toLowerCase() };
        break;
      }
      case "refuse": {
        const [node] = assertNoFlagsAndCount("refuse", rest, 1, 1, "refuse requires <node>");
        plan = { kind: "refuse", node: node.trim().toLowerCase() };
        break;
      }
      case "grant": {
        plan = { kind: "grant", opts: parseGrantOptions(rest) };
        break;
      }
      case "revoke": {
        for (const token of rest) {
          if (token.startsWith("-")) {
            throw new CliUsageError(`Unknown option for revoke: ${token}`, "revoke");
          }
        }
        if (rest.length === 1) {
          plan = { kind: "revokeAll", node: rest[0].trim().toLowerCase() };
        } else if (rest.length === 3) {
          const subjectKind = rest[1].trim().toLowerCase();
          const target = rest[2].trim();
          if ((subjectKind !== "agent" && subjectKind !== "thread") || !target) {
            throw new CliUsageError(
              "revoke requires <node> or <node> <agent|thread> <nameOrId>",
              "revoke",
            );
          }
          plan = {
            kind: "revokeOne",
            node: rest[0].trim().toLowerCase(),
            subjectKind,
            target,
          };
        } else {
          throw new CliUsageError(
            "revoke requires <node> or <node> <agent|thread> <nameOrId>",
            "revoke",
          );
        }
        break;
      }
      case "share": {
        const [node, thread] = assertNoFlagsAndCount(
          "share",
          rest,
          2,
          2,
          "share requires <node> <thread>",
        );
        plan = { kind: "share", node: node.trim().toLowerCase(), thread: thread.trim() };
        break;
      }
      case "unshare": {
        const [node, thread] = assertNoFlagsAndCount(
          "unshare",
          rest,
          2,
          2,
          "unshare requires <node> <thread>",
        );
        plan = { kind: "unshare", node: node.trim().toLowerCase(), thread: thread.trim() };
        break;
      }
      case "invites": {
        assertNoFlagsAndCount("invites", rest, 0, 0, "invites takes no positional arguments");
        plan = { kind: "invites" };
        break;
      }
      case "invite-revoke": {
        const [inviteId] = assertNoFlagsAndCount(
          "invite-revoke",
          rest,
          1,
          1,
          "invite-revoke requires <inviteId>",
        );
        plan = { kind: "inviteRevoke", inviteId: inviteId.trim() };
        break;
      }
      case "remove": {
        const [node] = assertNoFlagsAndCount("remove", rest, 1, 1, "remove requires <node>");
        plan = { kind: "remove", node: node.trim().toLowerCase() };
        break;
      }
    }

    const baseUrl = await discoverGatewayUrl(env);
    let data;
    let humanText;

    switch (plan.kind) {
      case "invite": {
        const { opts } = plan;
        const grants = [];
        for (const grant of opts.grants) {
          const subjectId =
            grant.subjectKind === "agent"
              ? await resolveAgentId(baseUrl, grant.target, reqOpts)
              : grant.target;
          grants.push({ subjectKind: grant.subjectKind, subjectId });
        }
        const body = {
          ...(opts.node ? { node: opts.node } : {}),
          ...(opts.mode ? { mode: opts.mode } : {}),
          ...(opts.expiresInMs !== undefined ? { expiresInMs: opts.expiresInMs } : {}),
          ...(opts.publicUrl ? { publicUrl: opts.publicUrl } : {}),
          ...(grants.length > 0 ? { grants } : {}),
        };
        data = await requestGateway(baseUrl, "POST", "/api/v1/links/invites", {
          ...reqOpts,
          body,
        });
        humanText = formatInviteResult(data);
        break;
      }
      case "accept": {
        const { opts } = plan;
        const body = {
          ...(opts.inviteCode ? { inviteCode: opts.inviteCode } : {}),
          ...(opts.node ? { node: opts.node } : {}),
          ...(opts.url ? { url: opts.url } : {}),
          ...(opts.token ? { token: opts.token } : {}),
          ...(opts.mode ? { mode: opts.mode } : {}),
        };
        data = await requestGateway(baseUrl, "POST", "/api/v1/links/accept", {
          ...reqOpts,
          body,
        });
        humanText = `Accepted peer link: ${formatLinkSummary(data?.link)}`;
        break;
      }
      case "list": {
        data = await requestGateway(baseUrl, "GET", "/api/v1/links", reqOpts);
        humanText = formatLinksList(data);
        break;
      }
      case "show": {
        data = await requestGateway(
          baseUrl,
          "GET",
          `/api/v1/links/${encodeURIComponent(plan.node)}`,
          reqOpts,
        );
        humanText = formatLinkDetail(data);
        break;
      }
      case "approve": {
        data = await requestGateway(
          baseUrl,
          "POST",
          `/api/v1/links/${encodeURIComponent(plan.node)}/approve`,
          reqOpts,
        );
        humanText = `Approved peer link: ${formatLinkSummary(data?.link)}`;
        break;
      }
      case "refuse": {
        data = await requestGateway(
          baseUrl,
          "POST",
          `/api/v1/links/${encodeURIComponent(plan.node)}/refuse`,
          reqOpts,
        );
        humanText = `Refused peer link: ${formatLinkSummary(data?.link)}`;
        break;
      }
      case "grant": {
        const { opts } = plan;
        const subjectId =
          opts.subjectKind === "agent"
            ? await resolveAgentId(baseUrl, opts.target, reqOpts)
            : opts.target;
        const body = {
          subjectKind: opts.subjectKind,
          subjectId,
          ...(opts.capabilities ? { capabilities: opts.capabilities } : {}),
        };
        data = await requestGateway(
          baseUrl,
          "POST",
          `/api/v1/links/${encodeURIComponent(opts.node)}/grants`,
          { ...reqOpts, body },
        );
        const g = data?.grant ?? {};
        const caps = Array.isArray(g.capabilities) ? g.capabilities.join(",") : "";
        humanText = `Granted ${g.subjectKind ?? opts.subjectKind}:${g.subjectId ?? subjectId} on ${opts.node}${caps ? ` [${caps}]` : ""}`;
        break;
      }
      case "revokeAll": {
        data = await requestGateway(
          baseUrl,
          "DELETE",
          `/api/v1/links/${encodeURIComponent(plan.node)}/grants`,
          reqOpts,
        );
        humanText = `Revoked ${data?.revokedCount ?? 0} grant(s) on ${plan.node}`;
        break;
      }
      case "revokeOne": {
        const subjectId =
          plan.subjectKind === "agent"
            ? await resolveAgentId(baseUrl, plan.target, { ...reqOpts, allowFallback: true })
            : plan.target;
        data = await requestGateway(
          baseUrl,
          "DELETE",
          `/api/v1/links/${encodeURIComponent(plan.node)}/grants/${encodeURIComponent(plan.subjectKind)}/${encodeURIComponent(subjectId)}`,
          reqOpts,
        );
        humanText = `Revoked ${plan.subjectKind}:${subjectId} on ${plan.node}`;
        break;
      }
      case "share": {
        data = await requestGateway(
          baseUrl,
          "POST",
          `/api/v1/links/${encodeURIComponent(plan.node)}/threads`,
          { ...reqOpts, body: { thread: plan.thread } },
        );
        humanText = `Shared thread ${data?.thread ?? plan.thread} with ${data?.node ?? plan.node}`;
        break;
      }
      case "unshare": {
        data = await requestGateway(
          baseUrl,
          "DELETE",
          `/api/v1/links/${encodeURIComponent(plan.node)}/threads/${encodeURIComponent(plan.thread)}`,
          reqOpts,
        );
        humanText = `Unshared thread ${data?.thread ?? plan.thread} from ${data?.node ?? plan.node}`;
        break;
      }
      case "invites": {
        data = await requestGateway(baseUrl, "GET", "/api/v1/links/invites", reqOpts);
        humanText = formatInvitesList(data);
        break;
      }
      case "inviteRevoke": {
        data = await requestGateway(
          baseUrl,
          "DELETE",
          `/api/v1/links/invites/${encodeURIComponent(plan.inviteId)}`,
          reqOpts,
        );
        humanText = `Revoked invite ${data?.inviteId ?? plan.inviteId}`;
        break;
      }
      case "remove": {
        data = await requestGateway(
          baseUrl,
          "DELETE",
          `/api/v1/links/${encodeURIComponent(plan.node)}`,
          reqOpts,
        );
        humanText = `Removed peer link ${data?.node ?? plan.node}`;
        break;
      }
    }

    if (json) {
      stdout.write(`${JSON.stringify(data, null, 2)}\n`);
    } else {
      stdout.write(`${humanText}\n`);
    }
    return 0;
  } catch (err) {
    if (err instanceof CliUsageError) {
      stderr.write(`${err.message}\n`);
      if (err.command && Object.hasOwn(COMMAND_HELP, err.command)) {
        stderr.write(`\n${COMMAND_HELP[err.command]}\n`);
      }
      return 1;
    }
    if (err instanceof HttpRequestError) {
      stderr.write(`${err.message}\n`);
      return 2;
    }
    stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
    return 1;
  }
}

function isExecutedAsEntrypoint() {
  if (!process.argv[1]) return false;
  try {
    return (
      realpathSync(resolve(process.argv[1])) ===
      realpathSync(fileURLToPath(import.meta.url))
    );
  } catch {
    return resolve(process.argv[1]) === fileURLToPath(import.meta.url);
  }
}

if (isExecutedAsEntrypoint()) {
  const code = await runCli(process.argv.slice(2));
  process.exitCode = code;
}
