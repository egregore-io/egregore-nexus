/**
 * Shared transient storage error classification and strict short-class sanitization
 * for unauthenticated status/health surfaces.
 */

export type TransientStorageErrorClass =
  | "sqlite_full"
  | "sqlite_busy"
  | "sqlite_locked"
  | "sqlite_ioerr"
  | "sqlite_cantopen"
  | "sqlite_readonly"
  | "sqlite_protocol"
  | "disk_full"
  | "storage_io_error"
  | "storage_oom";

export type SafeStatusErrorClass =
  | TransientStorageErrorClass
  | "projection_error"
  | "projection_stalled"
  | "store_unavailable"
  | "hook_processing_error"
  | "hook_receipt_error"
  | "hook_merge_error"
  | "integrity_failure"
  | "unavailable"
  | "backpressure"
  | "invalid_request"
  | "invalid_result"
  | "identity_mismatch"
  | "input_rejected";

const SAFE_EXPLICIT_CODES = new Set<SafeStatusErrorClass>([
  "sqlite_full",
  "sqlite_busy",
  "sqlite_locked",
  "sqlite_ioerr",
  "sqlite_cantopen",
  "sqlite_readonly",
  "sqlite_protocol",
  "disk_full",
  "storage_io_error",
  "storage_oom",
  "projection_error",
  "projection_stalled",
  "store_unavailable",
  "hook_processing_error",
  "hook_receipt_error",
  "hook_merge_error",
  "integrity_failure",
  "unavailable",
  "backpressure",
  "invalid_request",
  "invalid_result",
  "identity_mismatch",
  "input_rejected",
]);

/** Domain/application error classes that must never be misclassified as transient storage faults. */
const NON_STORAGE_ERROR_NAMES = new Set([
  "ProcessingAdapterError",
  "RecordingError",
  "HookRunnerFailure",
  "ValidationError",
  "GatewayError",
  "SyntaxError",
  "TypeError",
  "RangeError",
]);

/** Non-transient SQLite/domain codes that must short-circuit classification immediately. */
const NON_STORAGE_CODE_PREFIXES = [
  "SQLITE_CORRUPT",
  "SQLITE_NOTADB",
  "SQLITE_CONSTRAINT",
  "SQLITE_ERROR",
  "SQLITE_MISMATCH",
  "SQLITE_MISUSE",
  "SQLITE_RANGE",
  "SQL_INPUT_ERROR",
  "INTEGRITY_FAILURE",
  "INVALID_REQUEST",
  "INVALID_RESULT",
  "IDENTITY_MISMATCH",
  "INPUT_REJECTED",
  "PLUGIN_DB_TX",
] as const;

const CODE_RULES: ReadonlyArray<readonly [string, TransientStorageErrorClass]> = [
  ["SQLITE_FULL", "sqlite_full"],
  ["SQLITE_BUSY", "sqlite_busy"],
  ["SQLITE_LOCKED", "sqlite_locked"],
  ["SQLITE_IOERR", "sqlite_ioerr"],
  ["SQLITE_CANTOPEN", "sqlite_cantopen"],
  ["SQLITE_READONLY", "sqlite_readonly"],
  ["SQLITE_PROTOCOL", "sqlite_protocol"],
  ["SQLITE_NOMEM", "storage_oom"],
  ["ENOSPC", "disk_full"],
  ["EROFS", "sqlite_readonly"],
  ["EBUSY", "sqlite_busy"],
  ["EIO", "storage_io_error"],
  ["EACCES", "storage_io_error"],
  ["EPERM", "storage_io_error"],
  ["EMFILE", "storage_io_error"],
  ["ENFILE", "storage_io_error"],
  ["ENOMEM", "storage_oom"],
];

const CLASS_DESCRIPTIONS: Record<SafeStatusErrorClass, string> = {
  sqlite_full: "database or disk is full",
  sqlite_busy: "database is locked",
  sqlite_locked: "database table is locked",
  sqlite_ioerr: "disk I/O error",
  sqlite_cantopen: "unable to open database file",
  sqlite_readonly: "database or filesystem is read-only",
  sqlite_protocol: "database locking protocol error",
  disk_full: "no space left on device",
  storage_io_error: "storage I/O error",
  storage_oom: "storage out of memory",
  projection_error: "projection error",
  store_unavailable: "store unavailable",
  hook_processing_error: "hook processing error",
  hook_receipt_error: "hook receipt error",
  hook_merge_error: "hook merge error",
  integrity_failure: "integrity failure",
  projection_stalled: "projection stalled",
  unavailable: "service unavailable",
  backpressure: "backpressure",
  invalid_request: "invalid request",
  invalid_result: "invalid result",
  identity_mismatch: "identity mismatch",
  input_rejected: "input rejected",
};

const MAX_LOG_LINE_LEN = 300;

/**
 * Strict finite allowlist of canonical JS/Node/SQLite/Gateway error class names permitted
 * in diagnostic `errName=` / `causeName=` fields. Unrecognized or untrusted `error.name`
 * values are omitted — NEVER matched via open regexes.
 */
const ALLOWED_ERROR_NAMES: ReadonlySet<string> = new Set([
  // Standard JavaScript Error classes
  "Error",
  "TypeError",
  "RangeError",
  "ReferenceError",
  "SyntaxError",
  "URIError",
  "EvalError",
  "AggregateError",
  "InternalError",
  // Standard Node.js / Web Error classes
  "AbortError",
  "TimeoutError",
  "DOMException",
  "SystemError",
  "AssertionError",
  // SQLite / libSQL driver Error classes
  "SqliteError",
  "LibsqlError",
  // Canonical Gateway / Nexus domain Error classes
  "ProjectionError",
  "StorageError",
  "GatewayError",
  "GatewayPluginDbError",
  "ValidationError",
  "DaemonIpcError",
  "ProcessingAdapterError",
  "RecordingError",
  "HookRunnerFailure",
  "HookManifestError",
  "HookMetadataError",
  "HookResultValidationError",
  "HookCommandError",
  "TransportManifestError",
  "GatewayStoreConfigError",
  "LaneBindingConflictError",
  "BearerTokenError",
  "HumanAuthError",
  "AcpWireError",
  "AcpRequestError",
  "AcpAuthorityError",
  "AcpChannelError",
  "EntityKindError",
]);

/**
 * Strict finite allowlist of canonical SQLite primary/extended codes, libSQL codes,
 * POSIX/Node system errno codes, Node `ERR_*` codes, and explicit Gateway domain codes
 * permitted in diagnostic `rawCode=` / `causeCode=` fields.
 * Arbitrary tokens and untrusted suffixes are rejected — zero open regexes.
 */
const ALLOWED_RAW_CODES: ReadonlySet<string> = new Set([
  // SQLite primary result codes
  "SQLITE_ERROR",
  "SQLITE_INTERNAL",
  "SQLITE_PERM",
  "SQLITE_ABORT",
  "SQLITE_BUSY",
  "SQLITE_LOCKED",
  "SQLITE_NOMEM",
  "SQLITE_READONLY",
  "SQLITE_INTERRUPT",
  "SQLITE_IOERR",
  "SQLITE_CORRUPT",
  "SQLITE_NOTFOUND",
  "SQLITE_FULL",
  "SQLITE_CANTOPEN",
  "SQLITE_PROTOCOL",
  "SQLITE_EMPTY",
  "SQLITE_SCHEMA",
  "SQLITE_TOOBIG",
  "SQLITE_CONSTRAINT",
  "SQLITE_MISMATCH",
  "SQLITE_MISUSE",
  "SQLITE_NOLFS",
  "SQLITE_AUTH",
  "SQLITE_FORMAT",
  "SQLITE_RANGE",
  "SQLITE_NOTADB",
  "SQLITE_NOTICE",
  "SQLITE_WARNING",
  // Official SQLite extended result codes
  "SQLITE_CONSTRAINT_CHECK",
  "SQLITE_CONSTRAINT_COMMITHOOK",
  "SQLITE_CONSTRAINT_DATATYPE",
  "SQLITE_CONSTRAINT_FOREIGNKEY",
  "SQLITE_CONSTRAINT_FUNCTION",
  "SQLITE_CONSTRAINT_NOTNULL",
  "SQLITE_CONSTRAINT_PINNED",
  "SQLITE_CONSTRAINT_PRIMARYKEY",
  "SQLITE_CONSTRAINT_ROWID",
  "SQLITE_CONSTRAINT_TRIGGER",
  "SQLITE_CONSTRAINT_UNIQUE",
  "SQLITE_CONSTRAINT_VTAB",
  "SQLITE_BUSY_RECOVERY",
  "SQLITE_BUSY_SNAPSHOT",
  "SQLITE_BUSY_TIMEOUT",
  "SQLITE_LOCKED_SHAREDCACHE",
  "SQLITE_LOCKED_VTAB",
  "SQLITE_IOERR_ACCESS",
  "SQLITE_IOERR_BLOCKED",
  "SQLITE_IOERR_CHECKRESERVEDLOCK",
  "SQLITE_IOERR_CLOSE",
  "SQLITE_IOERR_CONVPATH",
  "SQLITE_IOERR_DELETE",
  "SQLITE_IOERR_DELETE_NOENT",
  "SQLITE_IOERR_DIR_CLOSE",
  "SQLITE_IOERR_DIR_FSYNC",
  "SQLITE_IOERR_FSTAT",
  "SQLITE_IOERR_FSYNC",
  "SQLITE_IOERR_GETTEMPPATH",
  "SQLITE_IOERR_LOCK",
  "SQLITE_IOERR_MMAP",
  "SQLITE_IOERR_NOMEM",
  "SQLITE_IOERR_RDLOCK",
  "SQLITE_IOERR_READ",
  "SQLITE_IOERR_SEEK",
  "SQLITE_IOERR_SHMLOCK",
  "SQLITE_IOERR_SHMMAP",
  "SQLITE_IOERR_SHMOPEN",
  "SQLITE_IOERR_SHMSIZE",
  "SQLITE_IOERR_SHORT_READ",
  "SQLITE_IOERR_TRUNCATE",
  "SQLITE_IOERR_UNLOCK",
  "SQLITE_IOERR_WRITE",
  "SQLITE_READONLY_CANTINIT",
  "SQLITE_READONLY_CANTLOCK",
  "SQLITE_READONLY_DBMOVED",
  "SQLITE_READONLY_DIRECTORY",
  "SQLITE_READONLY_RECOVERY",
  "SQLITE_READONLY_ROLLBACK",
  "SQLITE_CANTOPEN_CONVPATH",
  "SQLITE_CANTOPEN_FULLPATH",
  "SQLITE_CANTOPEN_ISDIR",
  "SQLITE_CANTOPEN_NOTEMPDIR",
  "SQLITE_CANTOPEN_SYMLINK",
  "SQLITE_CORRUPT_INDEX",
  "SQLITE_CORRUPT_SEQUENCE",
  "SQLITE_CORRUPT_VTAB",
  "SQLITE_ABORT_ROLLBACK",
  "SQLITE_ERROR_MISSING_COLLSEQ",
  "SQLITE_ERROR_RETRY",
  "SQLITE_ERROR_SNAPSHOT",
  // Canonical libSQL codes
  "SQL_INPUT_ERROR",
  "HRANA_WEBSOCKET_ERROR",
  "HRANA_HTTP_ERROR",
  "SERVER_ERROR",
  "PROTOCOL_ERROR",
  "URL_INVALID",
  // Canonical POSIX / Node system errno codes
  "ENOENT",
  "EACCES",
  "EPERM",
  "EAGAIN",
  "EWOULDBLOCK",
  "EBUSY",
  "EIO",
  "ENOSPC",
  "EROFS",
  "EMFILE",
  "ENFILE",
  "ENOMEM",
  "EEXIST",
  "EISDIR",
  "ENOTDIR",
  "EINVAL",
  "ECONNREFUSED",
  "ECONNRESET",
  "ECONNABORTED",
  "EPIPE",
  "ETIMEDOUT",
  "ESHUTDOWN",
  "ENOTCONN",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "EADDRINUSE",
  "EADDRNOTAVAIL",
  "EBADF",
  "ECANCELED",
  // Canonical Node.js ERR_* codes
  "ERR_INVALID_ARG_TYPE",
  "ERR_INVALID_ARG_VALUE",
  "ERR_INVALID_STATE",
  "ERR_OUT_OF_RANGE",
  "ERR_SOCKET_CLOSED",
  "ERR_STREAM_DESTROYED",
  "ERR_STREAM_WRITE_AFTER_END",
  "ERR_STREAM_PREMATURE_CLOSE",
  "ERR_IPC_CHANNEL_CLOSED",
  "ERR_IPC_DISCONNECTED",
  "ERR_HTTP_HEADERS_SENT",
  "ERR_OPERATION_ABORTED",
  "ERR_UNHANDLED_ERROR",
  // Canonical Gateway domain codes
  "INTEGRITY_FAILURE",
  "INVALID_REQUEST",
  "INVALID_RESULT",
  "IDENTITY_MISMATCH",
  "INPUT_REJECTED",
  "PLUGIN_DB_TX_INTERLEAVED_READ",
  "PLUGIN_DB_TX_READONLY_WRITE",
  "PLUGIN_DB_TX_CLOSED",
]);

export interface SafeErrorLogContext {
  component?: string;
  operation?: string;
  table?: string;
  entityId?: string;
  seq?: number;
  fallbackClass?: SafeStatusErrorClass;
}

function isExplicitNonStorageCode(code: unknown): boolean {
  if (typeof code !== "string" || code.length === 0) return false;
  const upper = code.toUpperCase();
  return NON_STORAGE_CODE_PREFIXES.some((prefix) => upper === prefix || upper.startsWith(`${prefix}_`));
}

function classifyCode(code: unknown): TransientStorageErrorClass | null {
  if (typeof code !== "string" || code.length === 0) return null;
  const upper = code.toUpperCase();
  for (const [prefix, token] of CODE_RULES) {
    if (upper === prefix || upper.startsWith(`${prefix}_`)) return token;
  }
  return null;
}

/**
 * Normalize recognized SQLite/POSIX/domain codes strictly to a finite canonical allowlist
 * constant (never echoing arbitrary family suffixes or untrusted `error.code` strings).
 */
function normalizeAllowlistedCode(code: unknown): string | null {
  if (typeof code !== "string" || code.length === 0) return null;
  const upper = code.trim().toUpperCase();
  for (const prefix of NON_STORAGE_CODE_PREFIXES) {
    if (upper === prefix || upper.startsWith(`${prefix}_`)) return prefix;
  }
  for (const [prefix] of CODE_RULES) {
    if (upper === prefix || upper.startsWith(`${prefix}_`)) return prefix;
  }
  const lower = upper.toLowerCase() as SafeStatusErrorClass;
  if (SAFE_EXPLICIT_CODES.has(lower)) return lower;
  return null;
}

/**
 * Extract ONLY a canonical allowlisted SQLite/POSIX/domain code (never echoing arbitrary
 * untrusted `error.code` strings or family suffixes that could carry secrets).
 */
function extractAllowlistedCode(error: unknown): string | null {
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current !== undefined && current !== null; depth += 1) {
    if (seen.has(current)) break;
    seen.add(current);
    if (typeof current !== "object") break;
    const record = current as { code?: unknown; rawCode?: unknown; cause?: unknown };
    for (const candidate of [record.code, record.rawCode]) {
      const normalized = normalizeAllowlistedCode(candidate);
      if (normalized !== null) return normalized;
    }
    current = record.cause;
  }
  return null;
}

function safeContextToken(value: string | undefined, maxLen = 64): string | null {
  if (!value) return null;
  const cleaned = value.replace(/[^A-Za-z0-9_.:/-]/g, "").slice(0, maxLen);
  return cleaned.length > 0 ? cleaned : null;
}

function sanitizeErrorName(error: unknown): string | null {
  if (!error || typeof error !== "object") return null;
  const record = error as { name?: unknown };
  const candidate = typeof record.name === "string"
    ? record.name
    : (error instanceof Error ? error.constructor?.name : undefined);
  if (typeof candidate !== "string") return null;
  const trimmed = candidate.trim();
  return ALLOWED_ERROR_NAMES.has(trimmed) ? trimmed : null;
}

function sanitizeRawCode(code: unknown): string | null {
  if (typeof code !== "string") return null;
  const trimmed = code.trim();
  return ALLOWED_RAW_CODES.has(trimmed) ? trimmed : null;
}

function extractSafeRawCode(error: unknown): string | null {
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current !== undefined && current !== null; depth += 1) {
    if (seen.has(current)) break;
    seen.add(current);
    if (typeof current !== "object") break;
    const record = current as { code?: unknown; rawCode?: unknown; cause?: unknown };
    for (const candidate of [record.code, record.rawCode]) {
      const safe = sanitizeRawCode(candidate);
      if (safe !== null) return safe;
    }
    current = record.cause;
  }
  return null;
}

function extractCauseMetadata(error: unknown): {
  causeName: string | null;
  causeCode: string | null;
} {
  if (!error || typeof error !== "object") {
    return { causeName: null, causeCode: null };
  }
  const cause = (error as { cause?: unknown }).cause;
  if (!cause || typeof cause !== "object") {
    return { causeName: null, causeCode: null };
  }
  const record = cause as { code?: unknown; rawCode?: unknown };
  return {
    causeName: sanitizeErrorName(cause),
    causeCode: sanitizeRawCode(record.code) ?? sanitizeRawCode(record.rawCode),
  };
}

/**
 * Classify transient SQLite/filesystem storage errors STRICTLY by structured error code
 * (walking nested `.cause` chains), never by arbitrary message substring matching.
 * Domain, integrity, schema, and constraint errors are excluded first.
 */
export function classifyTransientStorageError(error: unknown): TransientStorageErrorClass | null {
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current !== undefined && current !== null; depth += 1) {
    if (seen.has(current)) break;
    seen.add(current);
    if (typeof current !== "object") break;
    const record = current as {
      name?: unknown;
      kind?: unknown;
      code?: unknown;
      rawCode?: unknown;
      cause?: unknown;
    };
    if (record.name === "GatewayPluginDbError" && typeof record.kind === "string") {
      if (record.kind === "rate_limited" || record.kind === "timeout") return "sqlite_busy";
      if (record.kind === "resource_exhausted") return "sqlite_full";
      if (record.kind === "transport") return "storage_io_error";
    }
    if (typeof record.name === "string" && NON_STORAGE_ERROR_NAMES.has(record.name)) {
      return null;
    }
    if (isExplicitNonStorageCode(record.code) || isExplicitNonStorageCode(record.rawCode)) {
      return null;
    }
    const byCode = classifyCode(record.code) ?? classifyCode(record.rawCode);
    if (byCode) return byCode;
    current = record.cause;
  }
  return null;
}

export function isTransientStorageError(error: unknown): boolean {
  return classifyTransientStorageError(error) !== null;
}

/**
 * Return strictly an allowlisted short snake_case error class token for public
 * status/health endpoints. Never returns raw error text, file paths, SQL, or
 * message bodies.
 */
export function sanitizeStatusErrorClass(
  error: unknown,
  fallback: SafeStatusErrorClass,
): SafeStatusErrorClass {
  const storageClass = classifyTransientStorageError(error);
  if (storageClass) return storageClass;
  if (typeof error === "string") {
    const trimmed = error.trim().toLowerCase() as SafeStatusErrorClass;
    if (SAFE_EXPLICIT_CODES.has(trimmed)) return trimmed;
    return fallback;
  }
  if (error && typeof error === "object") {
    const code = (error as { code?: unknown }).code;
    if (typeof code === "string") {
      const lower = code.trim().toLowerCase() as SafeStatusErrorClass;
      if (SAFE_EXPLICIT_CODES.has(lower)) return lower;
    }
  }
  return fallback;
}

/**
 * Bounded (<= 300 chars), secret-free diagnostic summary for stderr logging.
 * Emits ONLY safe structured metadata: error class, recognized SQLite/POSIX/domain code,
 * finite-allowlisted rawCode/errName/causeName/causeCode, caller-owned
 * component/operation/table/entityId/seq context, and fixed class description.
 * Never scrapes or echoes untrusted exception messages, names, or arbitrary error.code strings.
 */
export function formatErrorForLog(
  error: unknown,
  context: SafeErrorLogContext = {},
): string {
  const errorClass = sanitizeStatusErrorClass(
    error,
    context.fallbackClass ?? "projection_error",
  );
  const parts: string[] = [`class=${errorClass}`];
  const code = extractAllowlistedCode(error);
  if (code) parts.push(`code=${code}`);
  const rawCode = extractSafeRawCode(error);
  if (rawCode) parts.push(`rawCode=${rawCode}`);
  const errName = sanitizeErrorName(error);
  if (errName) parts.push(`errName=${errName}`);
  const { causeName, causeCode } = extractCauseMetadata(error);
  if (causeName) parts.push(`causeName=${causeName}`);
  if (causeCode && causeCode !== rawCode) parts.push(`causeCode=${causeCode}`);
  const component = safeContextToken(context.component, 32);
  if (component) parts.push(`component=${component}`);
  const operation = safeContextToken(context.operation, 48);
  if (operation) parts.push(`op=${operation}`);
  const table = safeContextToken(context.table, 48);
  if (table) parts.push(`table=${table}`);
  const entityId = safeContextToken(context.entityId, 64);
  if (entityId) parts.push(`id=${entityId}`);
  if (typeof context.seq === "number" && Number.isInteger(context.seq)) {
    parts.push(`seq=${context.seq}`);
  }
  parts.push(`detail=${CLASS_DESCRIPTIONS[errorClass]}`);
  const joined = parts.join(" ");
  return joined.length > MAX_LOG_LINE_LEN
    ? `${joined.slice(0, MAX_LOG_LINE_LEN - 3)}...`
    : joined;
}
