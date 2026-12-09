import { describe, expect, it } from "vitest";

import { spawnSchema } from "./schemas";

describe("spawnSchema harness ids", () => {
  it("accepts an unknown valid harness id", () => {
    expect(spawnSchema.parse({ kind: "acme-agent" })).toEqual({
      kind: "acme-agent",
    });
  });

  it.each(["", "Codex", "1agent", "agent.plugin", `a${"b".repeat(64)}`])(
    "rejects invalid harness id %j",
    (kind) => {
      expect(spawnSchema.safeParse({ kind }).success).toBe(false);
    },
  );

  it.each(["project", "role", "unexpected"])(
    "rejects the unsupported field %s",
    (field) => {
      expect(spawnSchema.safeParse({ kind: "codex", [field]: "review" }).success)
        .toBe(false);
    },
  );
});

describe("spawnSchema launch options", () => {
  it.each(["claude", "codex", "opencode", "hermes"])(
    "keeps omitted launch options absent for %s",
    (kind) => {
      const body = { kind, name: "worker-1", cwd: "/repo" };
      const parsed = spawnSchema.parse(body);

      expect(parsed).toStrictEqual(body);
      expect(parsed).not.toHaveProperty("headless");
      expect(parsed).not.toHaveProperty("initialPrompt");
    },
  );

  it.each([false, true])("preserves explicit headless=%s without adding a prompt", (headless) => {
    const body = { kind: "codex", headless };

    expect(spawnSchema.parse(body)).toStrictEqual(body);
  });

  it.each(["", " \t\n ", "  Review <var.cwd>\nKeep this spacing.\t "])(
    "preserves initialPrompt %j exactly without adding a launch mode",
    (initialPrompt) => {
      const body = { kind: "codex", initialPrompt };

      expect(spawnSchema.parse(body)).toStrictEqual(body);
    },
  );

  it.each(
    ["claude", "codex", "opencode", "hermes"].flatMap((kind) =>
      [false, true].map((headless) => ({ kind, headless })),
    ),
  )("preserves the full $kind launch request with headless=$headless", ({ kind, headless }) => {
    const body = {
      kind,
      name: "worker-1",
      cwd: "/repo",
      headless,
      initialPrompt: "  Review <var.cwd>\nKeep this spacing.\t ",
    };

    expect(spawnSchema.parse(body)).toStrictEqual(body);
  });

  it.each([null, "false", "true", 0, 1, [], {}])("rejects non-boolean headless %j", (headless) => {
    expect(spawnSchema.safeParse({ kind: "codex", headless }).success).toBe(false);
  });

  it.each([null, false, 42, [], {}])("rejects non-string initialPrompt %j", (initialPrompt) => {
    expect(spawnSchema.safeParse({ kind: "codex", initialPrompt }).success).toBe(false);
  });
});

describe("T-1103 spawnSchema launchConfig", () => {
  it("accepts a valid bounded launchConfig v1 with settings, mcpServers, hubGrants, and skills", () => {
    const body = {
      kind: "claude",
      name: "worker-1",
      cwd: "/repo",
      launchConfig: {
        version: 1,
        settings: { promptSuggestionEnabled: false },
        mcpServers: {
          "custom-docs": {
            type: "stdio" as const,
            command: "/usr/local/bin/docs-mcp",
            args: ["--read-only"],
            env: { DOCS_MODE: "strict" },
          },
        },
        hubGrants: [
          { target: "chrome_devtools", effect: "allow" as const },
          { target: "playwright", effect: "deny" as const },
        ],
        skills: [
          {
            name: "review-helper",
            content: "---\nname: review-helper\ndescription: Review helper\n---\n# Review\n",
          },
        ],
      },
    };

    expect(spawnSchema.parse(body)).toStrictEqual(body);
  });

  it("rejects unsupported launchConfig version, reserved nexus-bus names, traversal skill names, and oversized settings", () => {
    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: { version: 2, settings: {} },
      }).success,
    ).toBe(false);

    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: {
          version: 1,
          mcpServers: { "nexus-bus": { type: "stdio", command: "/bin/false" } },
        },
      }).success,
    ).toBe(false);

    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: {
          version: 1,
          skills: [{ name: "../escape", content: "# bad" }],
        },
      }).success,
    ).toBe(false);

    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: {
          version: 1,
          skills: [{ name: "nexus-bus", content: "# reserved" }],
        },
      }).success,
    ).toBe(false);

    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: {
          version: 1,
          settings: { huge: "x".repeat(70 * 1024) },
        },
      }).success,
    ).toBe(false);

    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: {
          version: 1,
          mcpServers: {
            bad: { type: "stdio", command: "node", args: ["a\0b"] },
          },
        },
      }).success,
    ).toBe(false);

    let deep: unknown = true;
    for (let i = 0; i <= 64; i += 1) {
      deep = { n: deep };
    }
    expect(
      spawnSchema.safeParse({
        kind: "claude",
        launchConfig: {
          version: 1,
          settings: deep as Record<string, unknown>,
        },
      }).success,
    ).toBe(false);
  });
});
