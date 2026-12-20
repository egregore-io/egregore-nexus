import { describe, expect, it, vi } from "vitest";
import { handle } from "./router";
import type { ApiDeps, ApiRequest, RecentSubagentSummary } from "./http";

function req(overrides: Partial<ApiRequest> = {}): ApiRequest {
  return {
    method: "GET",
    path: "/api/v1/subagents/recent",
    query: {},
    headers: {},
    caller: { name: "operator", project: "default", sessionId: "s_operator" },
    ...overrides,
  };
}

const SAMPLE: RecentSubagentSummary[] = [
  {
    id: "sub_1",
    who: "Researcher",
    kind: "claude_subagent",
    task: "Review the strip",
    model: "claude-sonnet-4-6",
    runtimeId: "rt_timber",
    agentId: "a_timber",
    startedAt: 1700000000000,
    finishedAt: 1700000060000,
    durationMs: 60000,
    status: "completed",
    live: false,
  },
  {
    id: "sub_2",
    who: "Auditor",
    kind: "codex_thread",
    task: "Check CSS",
    runtimeId: "rt_kernel",
    agentId: "a_kernel",
    startedAt: 1700000010000,
    finishedAt: 1700000020000,
    durationMs: 10000,
    status: "stopped",
    live: false,
  },
];

describe("GET /api/v1/subagents/recent", () => {
  it("returns recently finished subagents enriched with agentName and honors limit/filters", async () => {
    const fetchRecentSubagents = vi.fn(async () => SAMPLE);
    const deps: ApiDeps = {
      db: vi.fn(),
      fetchRecentSubagents,
      nowStore: {
        bootstrapping: false,
        hydrated: true,
        waitUntilHydrated: vi.fn(),
        getMembers: () => [
          { agentId: "a_timber", name: "Timber" },
          { agentId: "a_kernel", name: "Kernel" },
        ],
      } as unknown as ApiDeps["nowStore"],
    };

    const res = await handle(
      req({ query: { agentId: "a_timber", runtimeId: "rt_timber", limit: "1" } }),
      deps,
    );
    expect(res.status).toBe(200);
    expect(fetchRecentSubagents).toHaveBeenCalledWith({
      agentId: "a_timber",
      runtimeId: "rt_timber",
      limit: 1,
    });
    const body = res.body as { subagents: RecentSubagentSummary[]; count: number };
    expect(body.count).toBe(1);
    expect(body.subagents[0]!.agentName).toBe("Timber");
    expect(body.subagents[0]!.status).toBe("completed");
  });

  it("fails open to an empty list when the daemon query throws", async () => {
    const deps: ApiDeps = {
      db: vi.fn(),
      fetchRecentSubagents: async () => {
        throw new Error("daemon offline");
      },
    };
    const res = await handle(req(), deps);
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ subagents: [], count: 0 });
  });

  it("enforces device principal agent grants", async () => {
    const deps: ApiDeps = {
      db: vi.fn(),
      fetchRecentSubagents: async () => SAMPLE,
    };
    const res = await handle(
      req({
        caller: {
          name: "device-1",
          project: "default",
          sessionId: "s_dev",
          devicePrincipal: {
            deviceId: "d1",
            ownerHumanId: "h1",
            scopes: ["agent.read"],
            resources: {
              agentIds: ["a_timber"],
              denyAgentIds: [],
              threadIds: [],
              denyThreadIds: [],
              projectIds: [],
            },
          },
        } as unknown as ApiRequest["caller"],
      }),
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as { subagents: RecentSubagentSummary[]; count: number };
    expect(body.count).toBe(1);
    expect(body.subagents[0]!.agentId).toBe("a_timber");
  });

  it("GET /api/v1/sessions/:sessionId/subagents returns finished tasks in session shape and 404 on unknown session", async () => {
    const fetchRecentSubagents = vi.fn(async () => [SAMPLE[0]!]);
    const deps: ApiDeps = {
      db: vi.fn(),
      fetchRecentSubagents,
      nowStore: {
        bootstrapping: false,
        hydrated: true,
        waitUntilHydrated: vi.fn(),
        getMembers: () => [
          {
            agentId: "a_timber",
            name: "Timber",
            sessionId: "s_timber",
            runtimeId: "rt_timber",
            harness: "codex",
          },
        ],
        getRuntimes: () => [
          {
            runtimeId: "rt_timber",
            agentId: "a_timber",
            harness: "codex",
          },
        ],
      } as unknown as ApiDeps["nowStore"],
    };

    const res = await handle(
      req({
        path: "/api/v1/sessions/s_timber/subagents",
        query: { state: "finished", limit: "20" },
      }),
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as {
      sessionId: string;
      count: number;
      subagents: Array<Record<string, unknown>>;
    };
    expect(body.sessionId).toBe("s_timber");
    expect(body.count).toBe(1);
    expect(body.subagents[0]).toMatchObject({
      id: "sub_1",
      parentSessionId: "s_timber",
      title: "Review the strip",
      summary: "Researcher",
      state: "done",
      harness: "codex",
      startedAt: new Date(1700000000000).toISOString(),
      finishedAt: new Date(1700000060000).toISOString(),
    });

    const missing = await handle(
      req({ path: "/api/v1/sessions/s_unknown/subagents" }),
      deps,
    );
    expect(missing.status).toBe(404);
  });
});
