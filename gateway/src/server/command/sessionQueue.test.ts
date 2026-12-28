import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";

import {
  handleConversationQueueGet,
  handleConversationQueuePost,
} from "./sessionQueue";
import { DaemonIpcError } from "@server/daemon/ipc";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { CommandQueueState, SteerCapability } from "@shared/types";
import { asLocalOperatorHandler } from "../../test/localOperator";
import { CREDENTIALS_SCHEMA, migrateLegacyCredentials } from "../identity/credentials";

const exactMutationRequest = (extra: Record<string, unknown> = {}) =>
  new Request("http://localhost/api/conversation/prompt", {
    method: "PATCH",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      agentId: "a_osprey",
      expectedSessionId: "s_osprey",
      action: "cancel",
      commandId: "cmd_exact",
      expectedRevision: 1,
      clientMutationId: "mut_exact",
      ...extra,
    }),
  });

describe("exact queue mutation authority", () => {
  it.each([null, "", " ", {}])(
    "rejects malformed selector before daemon mutation: %j",
    async (expectedSessionId) => {
      const daemonQueueMutation = vi.fn();
      const response = await asLocalOperatorHandler(handleConversationQueuePost)(
        exactMutationRequest({ expectedSessionId }),
        { env: { NEXUS_WEB_AUTH_MODE: "local" }, daemonQueueMutation },
      );
      expect(response.status).toBe(400);
      expect(daemonQueueMutation).not.toHaveBeenCalled();
    },
  );

  it.each(["s_osprey", "s_foreign", undefined])(
    "checks actual daemon mutation receipt session %s",
    async (sessionId) => {
      const daemonQueueMutation = vi.fn(async (_input: unknown) => ({
        status: 200,
        body: { sessionId, clientMutationId: "mut_exact" },
      }));
      const response = await asLocalOperatorHandler(handleConversationQueuePost)(exactMutationRequest(), {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueMutation,
      });
      expect(response.status).toBe(sessionId === "s_osprey" ? 200 : 502);
      expect(daemonQueueMutation.mock.calls[0]?.[0]).toMatchObject({
        request: { expectedSessionId: "s_osprey" },
      });
    },
  );
});

describe("durable session command queue", () => {
  it("sends production mutations to the daemon instead of opening a gateway transaction", async () => {
    const daemonQueueMutation = vi.fn(async () => ({
      status: 200,
      body: {
        clientMutationId: "mut_daemon",
        commandId: "cmd_daemon",
        state: "cancelled",
        steerCapability: "native_steer",
        seq: 9,
      },
    }));

    const response = await asLocalOperatorHandler(handleConversationQueuePost)(
      new Request("http://localhost/api/conversation/prompt", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "osprey",
          action: "cancel",
          clientMutationId: "mut_daemon",
          commandId: "cmd_daemon",
          expectedRevision: 1,
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueMutation,
        now: () => 9_000,
      },
    );

    expect(response.status).toBe(200);
    expect(daemonQueueMutation).toHaveBeenCalledWith({
      project: "default",
      now: 9_000,
      request: expect.objectContaining({
        name: "osprey",
        action: "cancel",
        clientMutationId: "mut_daemon",
      }),
    });
  });

  it("accepts a stable agentId as the complete production mutation target", async () => {
    const daemonQueueMutation = vi.fn(async () => ({
      status: 200,
      body: {
        clientMutationId: "mut_agent_id",
        commandId: "cmd_agent_id",
        state: "cancelled",
        steerCapability: "native_steer",
        seq: 10,
      },
    }));

    const response = await asLocalOperatorHandler(handleConversationQueuePost)(
      new Request("http://localhost/api/conversation/prompt", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          agentId: "a_osprey",
          action: "cancel",
          clientMutationId: "mut_agent_id",
          commandId: "cmd_agent_id",
          expectedRevision: 1,
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueMutation,
        now: () => 9_000,
      },
    );

    expect(response.status).toBe(200);
    expect(daemonQueueMutation).toHaveBeenCalledWith({
      project: "default",
      now: 9_000,
      request: expect.objectContaining({
        agentId: "a_osprey",
        action: "cancel",
        clientMutationId: "mut_agent_id",
      }),
    });
  });

  it("hydrates production snapshots through the typed daemon queue read", async () => {
    const daemonQueueRead = vi.fn(async () => ({
      target: "osprey",
      sessionId: "s_osprey",
      turnActive: false,
      steerCapability: SteerCapability.NativeSteer,
      seq: 12,
      revision: 12,
      commands: [],
    }));

    const response = await asLocalOperatorHandler(handleConversationQueueGet)(
      new Request(
        "http://localhost/api/conversation/prompt?agentId=a_osprey&expectedSessionId=s_osprey",
      ),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueRead,
      },
    );

    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toMatchObject({
      target: "osprey",
      sessionId: "s_osprey",
      seq: 12,
      commands: [],
    });
    expect(daemonQueueRead).toHaveBeenCalledWith({
      project: "default",
      agentId: "a_osprey",
      expectedSessionId: "s_osprey",
      requester: expect.objectContaining({
        sessionId: "local-operator",
        kind: "human",
        tier: "admin",
      }),
    });
  });

  it("forwards exact original submission lookup without enqueueing", async () => {
    const daemonQueueRead = vi.fn(async () => ({
      target: "osprey",
      sessionId: "s_osprey",
      turnActive: false,
      steerCapability: SteerCapability.None,
      seq: 12,
      revision: 12,
      commands: [],
    }));
    const response = await asLocalOperatorHandler(handleConversationQueueGet)(new Request(
      "http://localhost/api/conversation/prompt?agentId=a_osprey&expectedSessionId=s_osprey&clientMessageId=cm_original",
    ), { env: { NEXUS_WEB_AUTH_MODE: "local" }, daemonQueueRead });
    expect(response.status).toBe(200);
    expect(daemonQueueRead).toHaveBeenCalledWith(expect.objectContaining({
      agentId: "a_osprey",
      expectedSessionId: "s_osprey",
      clientMessageId: "cm_original",
      requester: expect.objectContaining({ sessionId: "local-operator" }),
    }));
  });

  it.each([
    "agentId=a_osprey&clientMessageId=cm_original",
    "agentId=a_osprey&expectedSessionId=s_osprey&clientMessageId=",
    "agentId=a_osprey&expectedSessionId=s_osprey&clientMessageId=a%0Ab",
    `agentId=a_osprey&expectedSessionId=s_osprey&clientMessageId=${"x".repeat(257)}`,
    "eventsAfter=1&clientMessageId=cm_original",
  ])("rejects unscoped or invalid submission lookup: %s", async (query) => {
    const daemonQueueRead = vi.fn();
    const response = await asLocalOperatorHandler(handleConversationQueueGet)(new Request(
      `http://localhost/api/conversation/prompt?${query}`,
    ), { env: { NEXUS_WEB_AUTH_MODE: "local" }, daemonQueueRead });
    expect(response.status).toBe(400);
    expect(daemonQueueRead).not.toHaveBeenCalled();
  });

  it("reads production reconnect transitions through the typed daemon queue read", async () => {
    const daemonQueueRead = vi.fn(async () => ({
      events: [
        {
          seq: 13,
          sessionId: "s_osprey",
          commandId: "cmd_done",
          clientMessageId: "cm_done",
          commandKind: "harness.prompt",
          callerName: "Operator",
          callerSessionId: "s_human",
          callerPrincipalId: "h_operator",
          callerKind: "human",
          state: CommandQueueState.Completed,
          mode: "queue",
          revision: 4,
        },
      ],
      nextSeq: 13,
      latestSeq: 13,
      gap: false,
    }));

    const response = await asLocalOperatorHandler(handleConversationQueueGet)(
      new Request("http://localhost/api/conversation/prompt?eventsAfter=12"),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueRead,
      },
    );

    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toMatchObject({
      events: [{
        commandId: "cmd_done",
        state: "completed",
        callerPrincipalId: "h_operator",
      }],
      latestSeq: 13,
    });
    expect(daemonQueueRead).toHaveBeenCalledWith({
      project: "default",
      eventsAfter: 12,
      requester: expect.objectContaining({ sessionId: "local-operator" }),
    });
  });

  it("maps daemon queue read failures to a bad-gateway response", async () => {
    const response = await asLocalOperatorHandler(handleConversationQueueGet)(
      new Request("http://localhost/api/conversation/prompt?name=osprey"),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueRead: vi.fn(async () => {
          throw new Error("daemon queue unavailable");
        }),
      },
    );

    expect(response.status).toBe(502);
    await expect(response.json()).resolves.toEqual({
      error: "daemon queue unavailable",
    });
  });

  it.each([
    {
      label: "structured daemon IPC error",
      error: new DaemonIpcError(
        "invalid request: exact session is not retained by this agent",
        -32602,
        { code: "session_not_retained" },
      ),
      query: "agentId=a_ghost&expectedSessionId=s_ghost",
    },
    {
      label: "exact canonical message without data",
      error: new DaemonIpcError(
        "exact session is not retained by this agent",
        -32602,
      ),
      query: "agentId=a_ghost&expectedSessionId=s_ghost",
    },
    {
      label: "legacy daemon IPC message without data",
      error: new DaemonIpcError(
        "invalid request: exact session is not retained by this agent",
        -32602,
      ),
      query: "agentId=a_ghost&expectedSessionId=s_ghost",
    },
    {
      label: "submission lookup with unretained exact session",
      error: new DaemonIpcError(
        "invalid request: exact session is not retained by this agent",
        -32602,
        { code: "session_not_retained" },
      ),
      query: "agentId=a_ghost&expectedSessionId=s_ghost&clientMessageId=cm_1",
    },
  ])(
    "maps unretained exact session daemon read errors to 410 session_not_retained ($label)",
    async ({ error, query }) => {
      const response = await asLocalOperatorHandler(handleConversationQueueGet)(
        new Request(`http://localhost/api/conversation/prompt?${query}`),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          daemonQueueRead: vi.fn(async () => {
            throw error;
          }),
        },
      );

      expect(response.status).toBe(410);
      await expect(response.json()).resolves.toEqual({
        error: {
          code: "session_not_retained",
          message: "exact session is not retained by this agent",
        },
      });
    },
  );

  it.each([
    {
      label: "eventsAfter global read even with structured session_not_retained",
      error: new DaemonIpcError(
        "invalid request: exact session is not retained by this agent",
        -32602,
        { code: "session_not_retained" },
      ),
      query: "eventsAfter=12",
      expectedError: "invalid request: exact session is not retained by this agent",
    },
    {
      label: "snapshot read without expectedSessionId even with structured session_not_retained",
      error: new DaemonIpcError(
        "invalid request: exact session is not retained by this agent",
        -32602,
        { code: "session_not_retained" },
      ),
      query: "agentId=a_osprey",
      expectedError: "invalid request: exact session is not retained by this agent",
    },
    {
      label: "exact-session read with loose substring error message",
      error: new Error(
        "upstream proxy failed: exact session is not retained by this agent",
      ),
      query: "agentId=a_ghost&expectedSessionId=s_ghost",
      expectedError:
        "upstream proxy failed: exact session is not retained by this agent",
    },
  ])(
    "keeps daemon read errors at 502 without exact-session proof ($label)",
    async ({ error, query, expectedError }) => {
      const response = await asLocalOperatorHandler(handleConversationQueueGet)(
        new Request(`http://localhost/api/conversation/prompt?${query}`),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          daemonQueueRead: vi.fn(async () => {
            throw error;
          }),
        },
      );

      expect(response.status).toBe(502);
      await expect(response.json()).resolves.toEqual({
        error: expectedError,
      });
    },
  );

  it("maps unretained exact session daemon mutation errors to 410 session_not_retained", async () => {
    const response = await asLocalOperatorHandler(handleConversationQueuePost)(
      new Request("http://localhost/api/conversation/prompt", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          agentId: "a_ghost",
          expectedSessionId: "s_ghost",
          action: "cancel",
          commandId: "cmd_1",
          expectedRevision: 1,
          clientMutationId: "mut_ghost",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        daemonQueueMutation: vi.fn(async () => {
          throw new DaemonIpcError(
            "invalid request: exact session is not retained by this agent",
            -32602,
            { code: "session_not_retained" },
          );
        }),
      },
    );

    expect(response.status).toBe(410);
    await expect(response.json()).resolves.toEqual({
      clientMutationId: "mut_ghost",
      commandId: "cmd_1",
      error: {
        code: "session_not_retained",
        message: "exact session is not retained by this agent",
      },
    });
  });

  it.each([
    {
      label: "mutation without expectedSessionId even with structured session_not_retained",
      body: {
        agentId: "a_osprey",
        action: "cancel",
        commandId: "cmd_1",
        expectedRevision: 1,
        clientMutationId: "mut_no_session",
      },
      error: new DaemonIpcError(
        "invalid request: exact session is not retained by this agent",
        -32602,
        { code: "session_not_retained" },
      ),
      expectedError: "invalid request: exact session is not retained by this agent",
    },
    {
      label: "exact-session mutation with loose substring error message",
      body: {
        agentId: "a_ghost",
        expectedSessionId: "s_ghost",
        action: "cancel",
        commandId: "cmd_1",
        expectedRevision: 1,
        clientMutationId: "mut_substring",
      },
      error: new Error(
        "upstream proxy failed: exact session is not retained by this agent",
      ),
      expectedError:
        "upstream proxy failed: exact session is not retained by this agent",
    },
  ])(
    "keeps daemon mutation errors at 502 without exact-session proof ($label)",
    async ({ body, error, expectedError }) => {
      const response = await asLocalOperatorHandler(handleConversationQueuePost)(
        new Request("http://localhost/api/conversation/prompt", {
          method: "PATCH",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          daemonQueueMutation: vi.fn(async () => {
            throw error;
          }),
        },
      );

      expect(response.status).toBe(502);
      await expect(response.json()).resolves.toEqual({
        clientMutationId: body.clientMutationId,
        commandId: body.commandId,
        error: expectedError,
      });
    },
  );

  it("keeps human-cookie identity in the gateway DB and queue truth in the daemon IPC read", async () => {
    const identityDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(identityDb);
    await applyGatewayDurableTestSchema(identityDb);
    await identityDb.execute({
      sql: `INSERT INTO gateway_human_user
            (name_key, name, password_hash, client_key, project, daemon_session_id, created_at, updated_at, human_user_id)
            VALUES ('alex', 'Alex', 'unused', 'client-1', 'default', 'human-session-1', 1, 1, 'hu_aaaaaaaaaaaaaaaaaaaaaaaa')`,
      args: [],
    });
    await identityDb.execute({
      sql: `INSERT INTO gateway_human_session
            (cookie_token, name, client_key, project, daemon_session_id, created_at, human_user_id, principal_id)
            VALUES ('cookie-1', 'Alex', 'client-1', 'default', 'human-session-1', 1, 'hu_aaaaaaaaaaaaaaaaaaaaaaaa', 'h_aaaaaaaaaaaaaaaaaaaaaaaa')`,
      args: [],
    });
    for (const statement of CREDENTIALS_SCHEMA) await identityDb.execute(statement);
    await migrateLegacyCredentials(identityDb);

    const daemonQueueRead = vi.fn(async () => ({
      target: "osprey",
      sessionId: "s_osprey",
      turnActive: false,
      steerCapability: SteerCapability.NativeSteer,
      seq: 1,
      revision: 1,
      commands: [{
        commandId: "cmd_split_store",
        kind: "harness.prompt",
        text: "text cmd_split_store",
        state: CommandQueueState.Queued,
        mode: "queue" as const,
        seq: 1,
        revision: 1,
        createdAt: 10,
        correlationOwned: true,
      }],
    }));

    const read = () => asLocalOperatorHandler(handleConversationQueueGet)(
      new Request("http://localhost/api/conversation/prompt?name=osprey", {
        headers: { cookie: "nexus_human=cookie-1" },
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "remote-human" },
        getIdentityDb: async () => identityDb,
        daemonQueueRead,
      },
    );

    const response = await read();
    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toMatchObject({
      sessionId: "s_osprey",
      commands: [{ commandId: "cmd_split_store", text: "text cmd_split_store", correlationOwned: true }],
    });
    expect(daemonQueueRead).toHaveBeenCalledWith(expect.objectContaining({
      project: "default",
      name: "osprey",
      requester: expect.objectContaining({
        name: "Alex",
        principalId: "h_aaaaaaaaaaaaaaaaaaaaaaaa",
      }),
    }));

    await identityDb.execute("UPDATE gateway_human_session SET principal_id = 'h_wrong_account'");
    expect((await read()).status).toBe(401);
    await identityDb.execute("UPDATE gateway_human_session SET principal_id = 'h_aaaaaaaaaaaaaaaaaaaaaaaa'");
    await identityDb.execute("UPDATE gateway_human_user SET project = 'other'");
    expect((await read()).status).toBe(401);
    identityDb.close();
  });
});
