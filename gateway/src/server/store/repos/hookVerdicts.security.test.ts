import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { migrateGatewayStore } from "../migrations";
import { applyGatewayDurableTestSchema } from "../tests/durableTestSchema";
import {
  buildSecretFreeDiffSummary,
  GatewayHookVerdictRepo,
  InMemoryHookVerdictRepo,
  sanitizeVerdictReason,
  sha256Hex,
  type HookVerdictDiffSummary,
  type NewHookVerdictRecord,
} from "./hookVerdicts";

function verdict(diffSummary: HookVerdictDiffSummary | null = null): NewHookVerdictRecord {
  return {
    laneKey: '["agent","session"]',
    seq: 1,
    invocationId: "invocation",
    hookId: "hook",
    verdict: "modify",
    reason: "secret123",
    timedOut: false,
    durationMs: 1,
    rawSha256: sha256Hex("original"),
    modifiedSha256: sha256Hex("modified"),
    diffSummary,
    createdMs: 1,
  };
}

const pathHash = (segments: string[]): string => `[path:${sha256Hex(JSON.stringify(segments))}]`;

describe("secret-free hook verdict diagnostics", () => {
  it("accepts only the closed diagnostic vocabulary, including the fallback", () => {
    for (const secret of ["secret123", "lowercasecredential", "dlp_denied", "policy_blocked.secret123"]) {
      expect(sanitizeVerdictReason(secret)).toBe("policy_reason_redacted");
      expect(sanitizeVerdictReason(undefined, secret)).toBe("policy_reason_redacted");
    }
    expect(sanitizeVerdictReason("hook_timeout")).toBe("hook_timeout");
    expect(sanitizeVerdictReason(undefined, "hook_error")).toBe("hook_error");
    expect(sanitizeVerdictReason(null)).toBeNull();
  });

  it("hashes syntactically harmless dynamic keys and preserves genuinely fixed schema paths", () => {
    const summary = buildSecretFreeDiffSummary(
      { document: { text: "old", secret123: "before", removedsecret456: true }, "document.text": "old" },
      { document: { text: "new", secret123: "after", addedsecret789: true }, "document.text": "new" },
      "hook",
    );
    expect(summary.changedPaths).toEqual([
      pathHash(["document", "secret123"]), "document.text", pathHash(["document.text"]),
    ]);
    expect(summary.addedPaths).toEqual([pathHash(["document", "addedsecret789"])]);
    expect(summary.removedPaths).toEqual([pathHash(["document", "removedsecret456"])]);
    for (const secret of ["secret123", "removedsecret456", "addedsecret789", '"old"', '"new"']) {
      expect(JSON.stringify(summary)).not.toContain(secret);
    }
    // Even fixed field names are dynamic below an extension map key.
    expect(buildSecretFreeDiffSummary(
      { document: { secret123: { text: "old" } } },
      { document: { secret123: { text: "new" } } },
      "hook",
    ).changedPaths).toEqual([pathHash(["document", "secret123", "text"])]);
  });

  it("sanitizes direct repository-input paths at persistence and every public read boundary", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const repo = new GatewayHookVerdictRepo(db);
      const memoryRepo = new InMemoryHookVerdictRepo();
      const summary: HookVerdictDiffSummary = {
        hookId: "hook", rawBytes: 4, modifiedBytes: 5,
        addedPaths: ["secret123", "/home/operator/repocredential456"],
        removedPaths: ["document.lowercasecredential"],
        changedPaths: ["document.text", "frame.event.data.text"],
        truncated: false,
      };
      const stored = await repo.recordVerdict(verdict(summary));
      const memory = await memoryRepo.recordVerdict(verdict(summary));
      expect(stored).toEqual(memory);
      expect(stored.reason).toBe("policy_reason_redacted");
      expect(stored.diffSummary).toMatchObject({
        addedPaths: ["secret123", "/home/operator/repocredential456"].map(path => `[path:${sha256Hex(path)}]`),
        removedPaths: [`[path:${sha256Hex("document.lowercasecredential")}]`],
        changedPaths: ["document.text", "frame.event.data.text"],
      });
      const publicRows = [
        stored,
        await repo.listRecent(), await repo.listByLane(stored.laneKey), await repo.listByHook("hook"),
        await memoryRepo.listRecent(), await memoryRepo.listByLane(stored.laneKey), await memoryRepo.listByHook("hook"),
      ];
      const persisted = (await db.execute("SELECT * FROM gateway_hook_verdicts")).rows;
      for (const secret of ["secret123", "repocredential456", "lowercasecredential"]) {
        expect(JSON.stringify(publicRows)).not.toContain(secret);
        expect(JSON.stringify(persisted)).not.toContain(secret);
      }
    } finally { db.close(); }
  });

  it("redacts unsafe historical diagnostics instead of re-exposing them from audit reads", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      const repo = new GatewayHookVerdictRepo(db);
      await repo.recordVerdict(verdict());
      const oldSummary = {
        hookId: "hook", rawBytes: 1, modifiedBytes: 2,
        addedPaths: ["secret123"], removedPaths: [], changedPaths: ["document.text"], truncated: false,
      };
      await db.execute({
        sql: "UPDATE gateway_hook_verdicts SET reason=?, diff_summary_json=?",
        args: ["secret123", JSON.stringify(oldSummary)],
      });
      for (const rows of [await repo.listRecent(), await repo.listByLane(verdict().laneKey), await repo.listByHook("hook")]) {
        expect(rows[0]?.reason).toBe("policy_reason_redacted");
        expect(rows[0]?.diffSummary?.addedPaths).toEqual([`[path:${sha256Hex("secret123")}]`]);
        expect(rows[0]?.diffSummary?.changedPaths).toEqual(["document.text"]);
        expect(JSON.stringify(rows)).not.toContain("secret123");
      }
      await db.execute("UPDATE gateway_hook_verdicts SET diff_summary_json='not-json-secret123'");
      expect((await repo.listRecent())[0]?.diffSummary).toBeNull();
    } finally { db.close(); }
  });
});
