import { describe, expect, it } from "vitest";

import {
  classifyTransientStorageError,
  formatErrorForLog,
  isTransientStorageError,
  sanitizeStatusErrorClass,
} from "./storageErrors";

describe("shared transient storage error classifier and sanitizer", () => {
  it("classifies SQLite and POSIX transient storage errors into short allowlisted tokens", () => {
    const cases: Array<[unknown, string]> = [
      [Object.assign(new Error("SQLITE_FULL: database or disk is full"), { code: "SQLITE_FULL" }), "sqlite_full"],
      [Object.assign(new Error("SQLITE_BUSY: database is locked"), { code: "SQLITE_BUSY" }), "sqlite_busy"],
      [Object.assign(new Error("SQLITE_BUSY_SNAPSHOT"), { code: "SQLITE_BUSY_SNAPSHOT" }), "sqlite_busy"],
      [Object.assign(new Error("SQLITE_LOCKED: table is locked"), { code: "SQLITE_LOCKED" }), "sqlite_locked"],
      [Object.assign(new Error("SQLITE_IOERR_WRITE: disk I/O error"), { code: "SQLITE_IOERR_WRITE" }), "sqlite_ioerr"],
      [Object.assign(new Error("SQLITE_CANTOPEN: unable to open database file"), { code: "SQLITE_CANTOPEN" }), "sqlite_cantopen"],
      [Object.assign(new Error("SQLITE_READONLY_DBMOVED"), { code: "SQLITE_READONLY_DBMOVED" }), "sqlite_readonly"],
      [Object.assign(new Error("no space left on device"), { code: "ENOSPC" }), "disk_full"],
      [Object.assign(new Error("read-only file system"), { code: "EROFS" }), "sqlite_readonly"],
      [Object.assign(new Error("i/o error"), { code: "EIO" }), "storage_io_error"],
      [new Error("wrapped", { cause: Object.assign(new Error("disk full"), { rawCode: "SQLITE_FULL" }) }), "sqlite_full"],
    ];

    for (const [error, expected] of cases) {
      expect(isTransientStorageError(error)).toBe(true);
      expect(classifyTransientStorageError(error)).toBe(expected);
      expect(sanitizeStatusErrorClass(error, "hook_processing_error")).toBe(expected);
    }
  });

  it("excludes genuine integrity, schema, constraint, and domain errors from transient classification", () => {
    const nonTransient = [
      Object.assign(new Error("SQLITE_CORRUPT: database disk image is malformed"), { code: "SQLITE_CORRUPT" }),
      Object.assign(new Error("SQLITE_NOTADB: file is not a database"), { code: "SQLITE_NOTADB" }),
      Object.assign(new Error("SQLITE_CONSTRAINT_UNIQUE: UNIQUE constraint failed"), { code: "SQLITE_CONSTRAINT_UNIQUE" }),
      Object.assign(new Error("SQLITE_ERROR: no such table: foo"), { code: "SQLITE_ERROR" }),
      new Error("integrity_failure"),
      // Domain/validation errors whose messages quote SQLITE_* tokens must NOT be misclassified.
      new Error("Unsupported kind: SQLITE_FULL"),
      new Error("validation failed: payload contained SQLITE_BUSY"),
      new SyntaxError("Unexpected token SQLITE_FULL in JSON at position 0"),
      Object.assign(new Error("SQLITE_FULL: simulated domain wrapper"), { name: "ProcessingAdapterError", code: "invalid_request" }),
      Object.assign(new Error("SQLITE_FULL: runner exited 1"), { name: "HookRunnerFailure" }),
      Object.assign(new Error("SQLITE_BUSY: recording config invalid"), { name: "RecordingError", code: "recording_failure" }),
      Object.assign(new Error("SQLITE_FULL inside constraint"), { code: "SQLITE_CONSTRAINT" }),
      Object.assign(new Error("SQLITE_BUSY inside constraint"), { code: "SQLITE_CONSTRAINT" }),
      // Code-only rule: message text alone without a structured storage error code must NOT match.
      new Error("SQLITE_FULL: database or disk is full"),
      new Error("SQLITE_BUSY: database is locked"),
    ];

    for (const error of nonTransient) {
      expect(isTransientStorageError(error)).toBe(false);
      expect(classifyTransientStorageError(error)).toBeNull();
    }
    expect(sanitizeStatusErrorClass(new Error("Unsupported kind: SQLITE_FULL"), "hook_receipt_error")).toBe(
      "hook_receipt_error",
    );
  });

  it("never leaks file paths, SQL snippets, or message bodies in sanitized status error classes", () => {
    const leakyStorageErr = Object.assign(
      new Error(
        "SQLITE_FULL at /home/operator/.nexus/gateway.db running INSERT INTO bus_messages VALUES ('secret-user-message-body')",
      ),
      { code: "SQLITE_FULL" },
    );
    const leakyGenericErr = new Error(
      "Failed opening /etc/private/secret.key during SELECT body FROM bus_messages WHERE body = 'top-secret-chat-text'",
    );

    const storageToken = sanitizeStatusErrorClass(leakyStorageErr, "hook_receipt_error");
    expect(storageToken).toBe("sqlite_full");
    expect(storageToken).not.toContain("/home/operator");
    expect(storageToken).not.toContain("INSERT INTO");
    expect(storageToken).not.toContain("secret-user-message-body");

    const genericToken = sanitizeStatusErrorClass(leakyGenericErr, "hook_receipt_error");
    expect(genericToken).toBe("hook_receipt_error");
    expect(genericToken).not.toContain("/etc/private");
    expect(genericToken).not.toContain("SELECT body");
    expect(genericToken).not.toContain("top-secret-chat-text");
  });

  it("formats bounded (<=300 char) secret-free diagnostics for stderr without scraping untrusted SQL, paths, or arbitrary error.code", () => {
    const err = Object.assign(
      new Error(
        `SQLITE_FULL at /home/op/.nexus/gateway.db during INSERT INTO bus_messages VALUES ('SECRET_BODY_SENTINEL') Authorization: Bearer SECRET_TOKEN_SENTINEL ${"z".repeat(2500)}`,
      ),
      { code: "SQLITE_FULL" },
    );
    const formatted = formatErrorForLog(err, {
      component: "projection",
      operation: "handleFrame",
      table: "bus_messages",
      entityId: "evt_42",
      fallbackClass: "projection_error",
    });
    expect(formatted.length).toBeLessThanOrEqual(300);
    expect(formatted).toContain("class=sqlite_full");
    expect(formatted).toContain("code=SQLITE_FULL");
    expect(formatted).toContain("component=projection");
    expect(formatted).toContain("table=bus_messages");
    expect(formatted).toContain("id=evt_42");
    expect(formatted).not.toContain("SECRET_BODY_SENTINEL");
    expect(formatted).not.toContain("SECRET_TOKEN_SENTINEL");

    // N2: prompt-as-SQL, prompt-as-path, and arbitrary credential-shaped error.code MUST NOT leak.
    const adversarial = Object.assign(
      new Error(
        "Caller prompt was: SELECT SECRET_PROMPT_SENTINEL FROM notes at /home/SECRET_BODY_PATH_SENTINEL.db",
      ),
      { code: "sk-FAKE_CREDENTIAL_SENTINEL" },
    );
    const advFormatted = formatErrorForLog(adversarial, {
      component: "projection",
      operation: "handleFrame",
      entityId: "evt_99",
      fallbackClass: "projection_error",
    });
    expect(advFormatted.length).toBeLessThanOrEqual(300);
    expect(advFormatted).toContain("class=projection_error");
    expect(advFormatted).not.toContain("SECRET_PROMPT_SENTINEL");
    expect(advFormatted).not.toContain("SECRET_BODY_PATH_SENTINEL");
    expect(advFormatted).not.toContain("sk-FAKE_CREDENTIAL_SENTINEL");

    // N2 suffix residual: arbitrary family suffixes MUST NOT leak into stderr's code= field;
    // displayed codes normalize strictly to canonical allowlisted base tokens.
    const suffixCases: Array<[string, string, string]> = [
      ["SQLITE_BUSY_SECRET_PREFIX_SENTINEL", "sqlite_busy", "SQLITE_BUSY"],
      ["SQLITE_CONSTRAINT_SECRET_PREFIX_SENTINEL", "projection_error", "SQLITE_CONSTRAINT"],
      ["EIO_SECRET_PREFIX_SENTINEL", "storage_io_error", "EIO"],
    ];
    for (const [rawCode, expectedClass, expectedCode] of suffixCases) {
      const suffixed = Object.assign(new Error("opaque failure"), { code: rawCode });
      const line = formatErrorForLog(suffixed, {
        component: "projection",
        operation: "handleFrame",
        fallbackClass: "projection_error",
      });
      expect(line.length).toBeLessThanOrEqual(300);
      expect(line).toContain(`class=${expectedClass}`);
      expect(line).toContain(`code=${expectedCode}`);
      expect(line).not.toContain("SECRET_PREFIX_SENTINEL");
      expect(line).not.toContain(rawCode);
    }
  });

  it("includes errName, safe extended rawCode, cause metadata, and op/seq while remaining secret-free and <= 300 chars", () => {
    const fkCause = Object.assign(
      new Error("FOREIGN KEY constraint failed on /secret/path/db.sqlite body='SECRET_BODY_1'"),
      { name: "LibsqlError", code: "SQLITE_CONSTRAINT_FOREIGNKEY" },
    );
    const wrapped = Object.assign(
      new TypeError("Cannot read properties of undefined Bearer sk_live_SECRET_2"),
      { cause: fkCause },
    );
    const line = formatErrorForLog(wrapped, {
      component: "projection",
      operation: "afterCommit",
      entityId: "message:m_42",
      seq: 42,
      fallbackClass: "projection_error",
    });
    expect(line.length).toBeLessThanOrEqual(300);
    expect(line).toContain("class=projection_error");
    expect(line).toContain("code=SQLITE_CONSTRAINT");
    expect(line).toContain("rawCode=SQLITE_CONSTRAINT_FOREIGNKEY");
    expect(line).toContain("errName=TypeError");
    expect(line).toContain("causeName=LibsqlError");
    expect(line).toContain("op=afterCommit");
    expect(line).toContain("id=message:m_42");
    expect(line).toContain("seq=42");
    expect(line).not.toContain("SECRET_BODY_1");
    expect(line).not.toContain("SECRET_2");
    expect(line).not.toContain("/secret/path");

    const nodeErr = Object.assign(
      new TypeError("The argument must be string: SECRET_USER_INPUT"),
      { code: "ERR_INVALID_ARG_TYPE" },
    );
    const nodeLine = formatErrorForLog(nodeErr, {
      component: "projection",
      operation: "transport.ack",
      entityId: "message:m_43",
      seq: 43,
      fallbackClass: "projection_error",
    });
    expect(nodeLine.length).toBeLessThanOrEqual(300);
    expect(nodeLine).toContain("errName=TypeError");
    expect(nodeLine).toContain("rawCode=ERR_INVALID_ARG_TYPE");
    expect(nodeLine).toContain("op=transport.ack");
    expect(nodeLine).toContain("seq=43");
    expect(nodeLine).not.toContain("SECRET_USER_INPUT");

    // Adversarial error.name and nested cause.code must still be rejected.
    const adversarial = Object.assign(new Error("boom"), {
      name: "sk-FAKE_NAME_SECRET",
      cause: Object.assign(new Error("inner"), {
        name: "Bad Name With Spaces",
        code: "SQLITE_BUSY_SECRET_CAUSE_SUFFIX",
      }),
    });
    const advLine = formatErrorForLog(adversarial, {
      component: "projection",
      operation: "pump.handleFrame",
      fallbackClass: "projection_error",
    });
    expect(advLine.length).toBeLessThanOrEqual(300);
    expect(advLine).not.toContain("FAKE_NAME_SECRET");
    expect(advLine).not.toContain("SECRET_CAUSE_SUFFIX");
    expect(advLine).not.toContain("Bad Name");
  });

  it("R3: rejects regex-valid arbitrary uppercase codes and plausible error-name secret sentinels on error and nested causes", () => {
    const sentinelErr = Object.assign(new Error("not logged secret message"), {
      name: "SecretPromptSentinel",
      code: "SECRET_CREDENTIAL_SENTINEL",
      cause: {
        name: "SecretCauseSentinel",
        code: "SECRET_CAUSE_SENTINEL",
        rawCode: "SECRET_RAW_CAUSE_SENTINEL",
      },
    });
    const line = formatErrorForLog(sentinelErr, {
      component: "projection",
      operation: "handleFrame",
      entityId: "message:f2_1",
      seq: 1,
      fallbackClass: "projection_error",
    });
    expect(line.length).toBeLessThanOrEqual(300);
    expect(line).toContain("class=projection_error");
    expect(line).toContain("component=projection");
    expect(line).toContain("op=handleFrame");
    expect(line).toContain("id=message:f2_1");
    expect(line).toContain("seq=1");
    expect(line).not.toMatch(
      /SECRET_|SecretPromptSentinel|SecretCauseSentinel|rawCode=|errName=|causeName=|causeCode=/,
    );

    // Deeply nested unknown rawCode must also never leak, while legitimate known codes still emit.
    const nestedUnknown = Object.assign(new Error("outer"), {
      cause: Object.assign(new Error("mid"), {
        name: "CustomTenantLeakError",
        code: "TENANT_BEARER_TOKEN_XYZ",
        cause: Object.assign(new Error("leaf"), {
          name: "LibsqlError",
          code: "SQLITE_BUSY_SNAPSHOT",
        }),
      }),
    });
    const nestedLine = formatErrorForLog(nestedUnknown, {
      component: "projection",
      operation: "afterCommit",
      seq: 7,
      fallbackClass: "projection_error",
    });
    expect(nestedLine.length).toBeLessThanOrEqual(300);
    expect(nestedLine).toContain("class=sqlite_busy");
    expect(nestedLine).toContain("code=SQLITE_BUSY");
    expect(nestedLine).toContain("rawCode=SQLITE_BUSY_SNAPSHOT");
    expect(nestedLine).toContain("errName=Error");
    expect(nestedLine).not.toContain("CustomTenantLeakError");
    expect(nestedLine).not.toContain("TENANT_BEARER_TOKEN_XYZ");
  });
});
