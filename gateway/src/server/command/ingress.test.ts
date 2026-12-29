import { createClient } from "@libsql/client";
import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";

import {
  COMMAND_KINDS,
  enqueueCommandIntent,
  submitCommandIntent,
  daemonQueryCaller,
  type CommandIngressOptions,
} from "./ingress";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { DaemonIpcError } from "@server/daemon/ipc";
import { Kind, Locality, Tier } from "@shared/types";

it("cancels a channel-owned human boot rebind instead of holding channel shutdown", async () => {
  let release!: () => void; let started!: () => void;
  const observed = new Promise<void>(resolve => { started = resolve; });
  const controller = new AbortController();
  const caller = { name: "channel-only-human", project: "default", kind: Kind.Human, tier: Tier.Admin,
    credentialFacet: "human" as const, clientKey: "nexus_ck_cancellable_query_fixture" };
  const command = vi.fn((_kind, _params, _caller, options) => new Promise((resolve, reject) => {
    release = () => resolve({ sessionId: "s_rebound" });
    options.signal?.addEventListener("abort", () => reject(new DaemonIpcError("cancelled")), { once: true }); started();
  }));
  const pending = daemonQueryCaller(caller, { daemonBootId: async () => "query-cancel-boot", daemonCommand: command }, controller.signal);
  const outcome = pending.then(() => "success", () => "cancelled");
  try {
    await observed; controller.abort();
    expect(await Promise.race([outcome, new Promise(resolve => setTimeout(() => resolve("blocked"), 100))])).toBe("cancelled");
    expect(command).toHaveBeenCalledOnce(); expect(command.mock.calls[0]![3].signal).toBe(controller.signal);
  } finally { release(); await outcome; }
});

it("one cancelled channel rebind does not abort a separate same-human channel", async () => {
  const first = new AbortController(); const second = new AbortController();
  const releases: Array<() => void> = [];
  const command = vi.fn((_kind, _params, _caller, options) => new Promise((resolve, reject) => {
    releases.push(() => resolve({ sessionId: "s_independent_rebound" }));
    options.signal.addEventListener("abort", () => reject(new DaemonIpcError("cancelled")), { once: true });
  }));
  const caller = { name: "independent-channel-human", project: "default", kind: Kind.Human, tier: Tier.Admin,
    credentialFacet: "human" as const, clientKey: "nexus_ck_two_cancellable_query_fixture" };
  const options = { daemonBootId: async () => "independent-query-boot", daemonCommand: command };
  const a = daemonQueryCaller(caller, options, first.signal); const rejected = expect(a).rejects.toThrow();
  const b = daemonQueryCaller(caller, options, second.signal);
  try {
    await vi.waitFor(() => expect(command).toHaveBeenCalledTimes(2)); first.abort(); await rejected;
    expect(second.signal.aborted).toBe(false); releases[1]!();
    expect(await b).toMatchObject({ sessionId: "s_independent_rebound" });
  } finally { for (const release of releases) release(); await Promise.allSettled([a, b]); }
});

describe("submitCommandIntent", () => {
  it("rebinds a persisted human once per daemon boot before durable acceptance", async () => {
    const calls: Array<{
      mode: "command" | "enqueue";
      kind: string;
      request: unknown;
      caller: unknown;
    }> = [];
    let daemonBootId = "boot_2";
    let registrations = 0;
    const options = {
      daemonBootId: async () => daemonBootId,
      daemonCommand: async (kind: string, request: unknown, caller: unknown) => {
        calls.push({ mode: "command", kind, request, caller });
        registrations += 1;
        return {
          sessionId: `s_rebound_${registrations}`,
          agentId: "a_human_fixture",
        };
      },
      daemonEnqueue: async (kind: string, request: unknown, caller: unknown) => {
        calls.push({ mode: "enqueue", kind, request, caller });
        return {
          commandId: `cmd_prompt_${calls.length}`,
          status: "pending",
          createdAt: 1_000,
          revision: 1,
          sessionId: "s_target",
          seq: calls.length,
        };
      },
    } as unknown as CommandIngressOptions;
    const persistedHuman = {
      id: "human:default:nexus_ck_human",
      name: "test-user",
      project: "default",
      kind: Kind.Human,
      tier: Tier.Admin,
      credentialFacet: "human" as const,
      sessionId: "s_from_previous_boot",
      runtimeId: "s_from_previous_boot",
      clientKey: "nexus_ck_human",
    };

    await enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", agentId: "a_fable", text: "first" },
      persistedHuman,
      options,
    );
    expect(calls).toEqual([
      expect.objectContaining({
        mode: "command",
        kind: COMMAND_KINDS.identityRegister,
        request: expect.objectContaining({
          name: "test-user",
          project: "default",
          clientKey: "nexus_ck_human",
          kind: "human",
        }),
      }),
      expect.objectContaining({
        mode: "enqueue",
        kind: COMMAND_KINDS.harnessPrompt,
        request: expect.objectContaining({
          name: "fable",
          agentId: "a_fable",
        }),
        caller: expect.objectContaining({
          sessionId: "s_rebound_1",
          runtimeId: "s_rebound_1",
          clientKey: "nexus_ck_human",
          kind: "human",
        }),
      }),
    ]);
    expect(calls[1]!.caller).not.toHaveProperty("agentId");

    calls.length = 0;
    await enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", text: "same boot" },
      persistedHuman,
      options,
    );
    expect(calls).toEqual([
      expect.objectContaining({
        mode: "enqueue",
        kind: COMMAND_KINDS.harnessPrompt,
        caller: expect.objectContaining({ sessionId: "s_rebound_1" }),
      }),
    ]);

    calls.length = 0;
    daemonBootId = "boot_3";
    await enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", text: "next boot" },
      persistedHuman,
      options,
    );
    expect(calls).toEqual([
      expect.objectContaining({ mode: "command", kind: COMMAND_KINDS.identityRegister }),
      expect.objectContaining({
        mode: "enqueue",
        kind: COMMAND_KINDS.harnessPrompt,
        caller: expect.objectContaining({ sessionId: "s_rebound_2" }),
      }),
    ]);
  });

  it("coalesces concurrent first writes into one human rebind per daemon boot", async () => {
    let releaseRegistration!: () => void;
    const registrationReleased = new Promise<void>((resolve) => {
      releaseRegistration = resolve;
    });
    let registrationStarted!: () => void;
    const registrationObserved = new Promise<void>((resolve) => {
      registrationStarted = resolve;
    });
    const daemonCommand = vi.fn(async () => {
      registrationStarted();
      await registrationReleased;
      return { sessionId: "s_concurrent_human", agentId: "a_concurrent_human" };
    });
    let enqueueSeq = 0;
    const daemonEnqueue = vi.fn(async (
      _kind: string,
      _request: unknown,
      _caller: unknown,
    ) => ({
      commandId: `cmd_concurrent_${++enqueueSeq}`,
      status: "pending",
      createdAt: 1_000,
      revision: 1,
      sessionId: "s_target",
      seq: enqueueSeq,
    }));
    const options = {
      daemonBootId: async () => "boot_concurrent",
      daemonCommand,
      daemonEnqueue,
    } as unknown as CommandIngressOptions;
    const caller = {
      id: "human:default:nexus_ck_concurrent_human",
      name: "concurrent-human",
      project: "default",
      kind: Kind.Human,
      tier: Tier.Admin,
      credentialFacet: "human" as const,
      sessionId: "s_previous_boot",
      runtimeId: "s_previous_boot",
      clientKey: "nexus_ck_concurrent_human",
    };

    const first = enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", text: "first concurrent write" },
      caller,
      options,
    );
    await registrationObserved;
    const second = enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", text: "second concurrent write" },
      caller,
      options,
    );
    await vi.waitFor(() => expect(daemonCommand).toHaveBeenCalledTimes(1));
    releaseRegistration();

    await expect(Promise.all([first, second])).resolves.toHaveLength(2);
    expect(daemonCommand).toHaveBeenCalledTimes(1);
    expect(daemonEnqueue).toHaveBeenCalledTimes(2);
    for (const call of daemonEnqueue.mock.calls) {
      expect(call[2]).toEqual(expect.objectContaining({
        sessionId: "s_concurrent_human",
        runtimeId: "s_concurrent_human",
        clientKey: "nexus_ck_concurrent_human",
        kind: "human",
      }));
      expect(call[2]).not.toHaveProperty("agentId");
    }
  });

  it("fails before durable acceptance when the human rebind cannot reach the daemon", async () => {
    const daemonEnqueue = vi.fn(async () => ({
      commandId: "cmd_must_not_exist",
      status: "pending",
      createdAt: 1_000,
      revision: 1,
      seq: 1,
    }));

    await expect(enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", text: "do not accept this" },
      {
        name: "remote-human",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Admin,
        credentialFacet: "human",
        sessionId: "s_stale",
        clientKey: "nexus_ck_unreachable_human",
      },
      {
        daemonBootId: async () => {
          throw new DaemonIpcError("Nexus daemon IPC endpoint is unavailable");
        },
        daemonEnqueue,
      },
    )).rejects.toMatchObject({ code: 503 });

    expect(daemonEnqueue).not.toHaveBeenCalled();
  });

  it("maps the daemon session queue capacity rejection to typed HTTP 429", async () => {
    await expect(enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "fable", agentId: "a_fable", text: "bounded" },
      localOperatorCaller(),
      {
        daemonEnqueue: async () => {
          throw new DaemonIpcError("session command queue is full", -32010);
        },
      },
      "cm-queue-full",
    )).rejects.toMatchObject({
      code: 429,
      message: "session command queue is full",
    });
  });

  it("settles Gateway-local idempotency around daemon IPC and replays the original result", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(ingressDb);
    let calls = 0;
    const options = {
      ingressDb,
      genCommandId: () => "cmd_gateway_ingress",
      now: () => 1_000,
      daemonCommand: async () => {
        calls += 1;
        return { messageId: "m_once" };
      },
    };
    const first = await submitCommandIntent(
      COMMAND_KINDS.messagePostSend,
      { body: "once" },
      localOperatorCaller(),
      options,
      "client-once",
    );
    const replay = await submitCommandIntent(
      COMMAND_KINDS.messagePostSend,
      { body: "different retry bytes" },
      localOperatorCaller(),
      options,
      "client-once",
    );
    expect(first).toEqual({ messageId: "m_once" });
    expect(replay).toEqual(first);
    expect(calls).toBe(1);
  });

  it("persists gateway-local principal evidence around daemon IPC", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(ingressDb);
    await submitCommandIntent(
      COMMAND_KINDS.messagePostSend,
      { body: "principal evidence" },
      {
        ...localOperatorCaller(),
        principalId: "h_operator",
      },
      {
        ingressDb,
        genCommandId: () => "cmd_principal_evidence",
        now: () => 1_000,
        daemonCommand: async () => ({ messageId: "m_principal" }),
      },
      "principal-evidence",
    );

    const row = (await ingressDb.execute(
      `SELECT request_json, caller_principal_id FROM gateway_ingress
       WHERE command_id = 'cmd_principal_evidence'`,
    )).rows[0]!;
    expect(row.caller_principal_id).toBe("h_operator");
    expect(JSON.parse(String(row.request_json))).toMatchObject({
      caller: { principalId: "h_operator" },
    });
  });

  it("maps an absent daemon to an explicit transport-unavailable 503 without terminal settlement", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(ingressDb);
    await expect(submitCommandIntent(
      COMMAND_KINDS.threadCreate,
      { name: "design" },
      localOperatorCaller(),
      {
        ingressDb,
        daemonCommand: async () => {
          throw new DaemonIpcError("Nexus daemon IPC endpoint is unavailable");
        },
      },
      "daemon-down",
    )).rejects.toMatchObject({ code: 503 });
    const rows = await ingressDb.execute("SELECT status FROM gateway_ingress");
    expect(rows.rows).toMatchObject([{ status: "pending" }]);
  });

  it("has no production direct-store constructor or legacy database routing", () => {
    const source = readFileSync("src/server/command/ingress.ts", "utf8");
    expect(source).not.toMatch(
      /createClient|NEXUS_DB_URL|NEXUS_DB_PATH|NEXUS_DB_WRITE_TOKEN|getCommandIngressDbLazy/,
    );
  });

  it("uses held daemon IPC in production instead of opening the canonical store", async () => {
    const calls: unknown[][] = [];
    const result = await submitCommandIntent(
      COMMAND_KINDS.threadCreate,
      { name: "backend", members: ["blake"] },
      localOperatorCaller(),
      {
        genCommandId: () => "cmd_daemon_submit",
        timeoutMs: 750,
        daemonCommand: async (...args) => {
          calls.push(args);
          return { created: true };
        },
      },
    );

    expect(result).toEqual({ created: true });
    expect(calls).toEqual([[
      "thread.create",
      { name: "backend", members: ["blake"] },
      expect.objectContaining({
        name: localOperatorCaller().name,
        sessionId: "local-operator",
        runtimeId: "local-operator",
        kind: "human",
        tier: "admin",
      }),
      expect.objectContaining({
        commandId: "cmd_daemon_submit",
        timeoutMs: 750,
      }),
    ]]);
  });

  it("uses daemon IPC acceptance mode for the durable queue receipt", async () => {
    const calls: unknown[][] = [];
    const receipt = {
      commandId: "cmd_daemon_enqueue",
      status: "pending",
      createdAt: 1_000,
      revision: 1,
      sessionId: "s_osprey",
      seq: 7,
    };
    await expect(enqueueCommandIntent(
      COMMAND_KINDS.harnessPrompt,
      { name: "osprey", text: "hello", clientMessageId: "cm_daemon" },
      localOperatorCaller(),
      {
        genCommandId: () => "cmd_daemon_enqueue",
        daemonEnqueue: async (...args) => {
          calls.push(args);
          return receipt;
        },
      },
      "cm_daemon",
    )).resolves.toEqual(receipt);
    expect(calls[0]?.[0]).toBe("harness.prompt");
    expect(calls[0]?.[3]).toEqual(expect.objectContaining({
      commandId: "cmd_daemon_enqueue",
      idempotencyKey: "cm_daemon",
    }));
  });

  it("rejects omitted callers instead of synthesizing a local operator", async () => {
    const daemonCommand = vi.fn();

    await expect(
      submitCommandIntent(
        COMMAND_KINDS.threadCreate,
        { name: "backend", members: ["blake"] },
        undefined,
        {
          daemonCommand,
          genCommandId: () => "cmd_thread_create_missing_caller",
          now: () => 1_000,
        },
      ),
    ).rejects.toThrow(/explicit Principal/);

    expect(daemonCommand).not.toHaveBeenCalled();
  });

  it("submits explicit local-mode commands as the local operator caller", async () => {
    const calls: Array<{ kind: string; request: unknown; caller: unknown; options: unknown }> = [];

    const result = await submitCommandIntent(
      COMMAND_KINDS.threadCreate,
      { name: "backend", members: ["blake"] },
      localOperatorCaller(),
      {
        genCommandId: () => "cmd_thread_create_1",
        now: () => 1_000,
        daemonCommand: async (kind, request, caller, options) => {
          calls.push({ kind, request, caller, options });
          return null;
        },
      },
    );

    expect(result).toBeNull();

    const local = localOperatorCaller();
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({
      kind: "thread.create",
      request: {
        name: "backend",
        members: ["blake"],
      },
      caller: {
        project: "default",
        name: local.name,
        sessionId: "local-operator",
        runtimeId: "local-operator",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
      options: {
        commandId: "cmd_thread_create_1",
      },
    });
    expect(calls[0]?.caller).not.toHaveProperty("clientKey");
  });

  it("forwards dotted caller locality and parallel caller evidence over daemon IPC", async () => {
    const caller = {
      name: "outside",
      project: "default",
      kind: Kind.Human,
      locality: Locality.External,
      access: "guest",
      principalId: "x_outside",
      sessionId: "s_outside",
      clientKey: "ck_outside",
    };
    const daemonCaller = vi.fn(async () => ({ ok: true }));

    await submitCommandIntent(
      COMMAND_KINDS.threadCreate,
      { name: "outside-thread" },
      caller,
      {
        daemonCommand: daemonCaller,
        genCommandId: () => "cmd_external_daemon",
      },
    );
    expect(daemonCaller).toHaveBeenCalledWith(
      COMMAND_KINDS.threadCreate,
      { name: "outside-thread" },
      expect.objectContaining({
        kind: "human",
        locality: "external",
        access: "guest",
        principalId: "x_outside",
      }),
      expect.any(Object),
    );
  });

  it("dedupes retry-prone writes with the same idempotency key through gateway_ingress", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(ingressDb);
    await applyGatewayDurableTestSchema(ingressDb);
    const caller = {
      name: "operator",
      project: "default",
      sessionId: "s_operator",
      clientKey: "ck_operator",
    };

    let seq = 0;
    let ipcCalls = 0;
    const opts: CommandIngressOptions = {
      ingressDb,
      genCommandId: () => `cmd_retry_${++seq}`,
      now: () => 1_000,
      daemonCommand: async () => {
        ipcCalls += 1;
        return { messageId: "m_once", fanout: 1 };
      },
    };
    try {
      const first = await submitCommandIntent(
        COMMAND_KINDS.messagePostSend,
        { to: { verb: "post", thread: "backend" }, body: "hello" },
        caller,
        opts,
        "web:post:backend:client-1",
      );
      const second = await submitCommandIntent(
        COMMAND_KINDS.messagePostSend,
        { to: { verb: "post", thread: "backend" }, body: "hello" },
        caller,
        opts,
        "web:post:backend:client-1",
      );

      expect(first).toEqual({ messageId: "m_once", fanout: 1 });
      expect(second).toEqual({ messageId: "m_once", fanout: 1 });
      expect(ipcCalls).toBe(1);
    } finally {
      ingressDb.close();
    }
  });

  it("maps daemon CONFLICT (-32012) IPC error to HTTP 409 GatewayError", async () => {
    await expect(
      submitCommandIntent(
        COMMAND_KINDS.threadDelete,
        { name: "sprint-sync", expectedThreadId: "t_stale" },
        localOperatorCaller(),
        {
          daemonCommand: async () => {
            throw new DaemonIpcError("conflict: thread:sprint-sync expectedThreadId mismatch", -32012);
          },
        },
      ),
    ).rejects.toMatchObject({ code: 409 });
  });

  it("maps daemon FORBIDDEN (-32015) IPC error to HTTP 403 GatewayError preserving details", async () => {
    await expect(
      submitCommandIntent(
        COMMAND_KINDS.metadataSet,
        { entity: "agent", id: "a_1", metadata: { role: "lead" } },
        localOperatorCaller(),
        {
          daemonCommand: async () => {
            throw new DaemonIpcError(
              "agent metadata key `role` is operator-only",
              -32015,
              { code: "forbidden" },
            );
          },
        },
      ),
    ).rejects.toMatchObject({ code: 403, details: { code: "forbidden" } });
  });

  it("maps daemon PRECONDITION_FAILED (-32014) IPC error to HTTP 412 GatewayError preserving details", async () => {
    await expect(
      submitCommandIntent(
        COMMAND_KINDS.metadataSet,
        { entity: "agent", id: "a_1", metadata: { lens: { jobRole: "lead" } }, expectedRevision: 1 },
        localOperatorCaller(),
        {
          daemonCommand: async () => {
            throw new DaemonIpcError(
              "Agent metadata revision mismatch: expected 1, current 2",
              -32014,
              { code: "precondition_failed", currentRevision: 2, etag: '"2"' },
            );
          },
        },
      ),
    ).rejects.toMatchObject({
      code: 412,
      details: { code: "precondition_failed", currentRevision: 2, etag: '"2"' },
    });
  });
});

describe("operator lifecycle idempotency", () => {
  it("replays the same lifecycle request and refuses a reused key for another action or target", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(ingressDb);
    let calls = 0;
    const options: CommandIngressOptions = {
      ingressDb,
      genCommandId: () => `cmd_lc_${calls}`,
      now: () => 1_000,
      daemonEnqueue: async (_kind, _req, _caller, opts) => {
        calls += 1;
        return { commandId: opts.commandId, status: "pending", createdAt: 1_000, revision: 1, seq: 0 };
      },
    };
    const caller = localOperatorCaller();
    const first = await enqueueCommandIntent(COMMAND_KINDS.harnessStop, { sessionId: "s_a" }, caller, options, "lc-key");
    const replay = await enqueueCommandIntent(COMMAND_KINDS.harnessStop, { sessionId: "s_a" }, caller, options, "lc-key");
    expect(replay).toEqual(first);
    await expect(enqueueCommandIntent(COMMAND_KINDS.harnessRestart, { sessionId: "s_a" }, caller, options, "lc-key"))
      .rejects.toMatchObject({ code: 409 });
    await expect(enqueueCommandIntent(COMMAND_KINDS.harnessStop, { sessionId: "s_b" }, caller, options, "lc-key"))
      .rejects.toMatchObject({ code: 409 });
    expect(calls).toBe(1);
  });

  it("forwards retryFailed through ingressDb with the same commandId and clientMessageId while rejecting payload changes", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await ingressDb.execute(`CREATE TABLE IF NOT EXISTS gateway_ingress (
      idempotency_key TEXT PRIMARY KEY,
      command_id TEXT NOT NULL,
      status TEXT NOT NULL,
      request_json TEXT NOT NULL,
      result_json TEXT,
      error_json TEXT,
      caller_principal_id TEXT,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    )`);
    const seen: Array<{ commandId?: string; idempotencyKey?: string; retryFailed?: boolean }> = [];
    let rev = 0;
    const options: CommandIngressOptions = {
      ingressDb,
      genCommandId: () => "cmd_prompt_stable",
      now: () => 2_000,
      daemonEnqueue: async (_kind, _req, _caller, opts) => {
        rev += 1;
        seen.push({
          commandId: opts.commandId,
          idempotencyKey: opts.idempotencyKey,
          retryFailed: opts.retryFailed,
        });
        return { commandId: opts.commandId, status: "pending", createdAt: 2_000, revision: rev, seq: rev };
      },
    };
    const caller = localOperatorCaller();
    const payload = { name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", text: "hehllo", clientMessageId: "cm_retry_1" };

    const first = await enqueueCommandIntent(COMMAND_KINDS.harnessPrompt, payload, caller, options, "cm_retry_1", false);
    const replay = await enqueueCommandIntent(COMMAND_KINDS.harnessPrompt, payload, caller, options, "cm_retry_1", false);
    expect(replay).toEqual(first);
    expect(seen).toHaveLength(1);

    // Explicit retry forwards retryFailed=true with the SAME stable commandId and clientMessageId.
    const retried = await enqueueCommandIntent(COMMAND_KINDS.harnessPrompt, payload, caller, options, "cm_retry_1", true);
    expect(retried.commandId).toBe("cmd_prompt_stable");
    expect(retried.revision).toBe(2);
    expect(seen).toEqual([
      { commandId: "cmd_prompt_stable", idempotencyKey: "cm_retry_1", retryFailed: undefined },
      { commandId: "cmd_prompt_stable", idempotencyKey: "cm_retry_1", retryFailed: true },
    ]);

    // Retrying the same clientMessageId with different text must still fail 409.
    await expect(
      enqueueCommandIntent(
        COMMAND_KINDS.harnessPrompt,
        { ...payload, text: "tampered" },
        caller,
        options,
        "cm_retry_1",
        true,
      ),
    ).rejects.toMatchObject({ code: 409 });
  });
});

it("allows a cold launch to finish without extending other commands or overriding a caller deadline", async () => {
  const deadlines: Array<number | undefined> = [];
  const opts: CommandIngressOptions = {
    daemonCommand: async (_kind, _req, _caller, options) => {
      deadlines.push(options.timeoutMs);
      return {};
    },
  };
  const spawn = { kind: "claude", headless: true, initialPrompt: "Hello" };
  await submitCommandIntent(COMMAND_KINDS.adminSpawn, spawn, localOperatorCaller(), opts);
  await submitCommandIntent(COMMAND_KINDS.adminSpawn, spawn, localOperatorCaller(), { ...opts, timeoutMs: 500 });
  await submitCommandIntent(COMMAND_KINDS.mcpHubList, {}, localOperatorCaller(), opts);
  expect(deadlines).toEqual([120_000, 500, 10_000]);
});

it("propagates a single action/trace ID for non-message actions without reminting", async () => {
  const captured: Array<{ kind: string; req: unknown }> = [];
  const opts: CommandIngressOptions = {
    daemonCommand: async (kind, req) => {
      captured.push({ kind, req });
      return { ok: true };
    },
  };
  await submitCommandIntent(
    COMMAND_KINDS.harnessInterrupt,
    { name: "agent", actionId: "tr_single_stop_1" },
    localOperatorCaller(),
    opts,
  );
  await submitCommandIntent(
    COMMAND_KINDS.harnessModel,
    { name: "agent", modelId: "m-1", traceId: "tr_single_model_2" },
    localOperatorCaller(),
    opts,
  );
  await submitCommandIntent(
    COMMAND_KINDS.harnessClear,
    { name: "agent", actionId: "tr_single_clear_3" },
    localOperatorCaller(),
    opts,
  );
  await submitCommandIntent(
    COMMAND_KINDS.harnessSlashCommand,
    { name: "agent", commandName: "status", actionId: "tr_single_slash_4" },
    localOperatorCaller(),
    opts,
  );
  expect(captured).toEqual([
    {
      kind: "harness.interrupt",
      req: { name: "agent", actionId: "tr_single_stop_1", traceId: "tr_single_stop_1" },
    },
    {
      kind: "harness.model",
      req: { name: "agent", modelId: "m-1", actionId: "tr_single_model_2", traceId: "tr_single_model_2" },
    },
    {
      kind: "harness.clear",
      req: { name: "agent", actionId: "tr_single_clear_3", traceId: "tr_single_clear_3" },
    },
    {
      kind: "harness.slash_command",
      req: { name: "agent", commandName: "status", actionId: "tr_single_slash_4", traceId: "tr_single_slash_4" },
    },
  ]);
});
