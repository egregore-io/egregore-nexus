import { describe, it, expect } from "vitest";
import { createClient } from "@libsql/client";

import { initSchema } from "@server/conversation/store";
import { registerHuman } from "@server/identity/human";
import type { CommandIntentSender } from "@server/api/http";
import { makeProjectsHandler } from "./projects";
import { asLocalOperatorHandler, testLocalOperatorDeps } from "../../test/localOperator";

async function makeDb() {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  return db;
}

describe("GET /api/projects", () => {
  it("returns 401 when unauthenticated in remote mode", async () => {
    const db = await makeDb();
    try {
      const handler = makeProjectsHandler({
        authMode: "remote-human",
        db: async () => db,
        projectsDb: async () => db,
      });
      const res = await handler(new Request("https://node.egregorelabs.io/api/projects"));
      expect(res.status).toBe(401);
    } finally {
      db.close();
    }
  });

  it("returns 200 with projects when authenticated with a human cookie in remote mode", async () => {
    const db = await makeDb();
    try {
      let seq = 0;
      const { cookieToken } = await registerHuman(
        { name: "alice", password: "pw" },
        {
          db,
          genId: () => `proj_${++seq}`,
          now: () => Date.now(),
          commands: {
            submit: async () => ({ sessionId: "s_proj" }),
          } as unknown as CommandIntentSender,
        },
      );
      const handler = makeProjectsHandler({
        authMode: "remote-human",
        db: async () => db,
        projectsDb: async () => db,
      });
      const res = await handler(
        new Request("https://node.egregorelabs.io/api/projects", {
          headers: { cookie: `nexus_human=${cookieToken}` },
        }),
      );
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({ projects: [] });
    } finally {
      db.close();
    }
  });

  // T-1108 Part B removed the ambient loopback operator: local mode serves the local operator
  // (Lens, the CLI) by its daemon token, not any unauthenticated loopback caller.
  it("returns 200 to the local operator in local mode", async () => {
    const db = await makeDb();
    try {
      const handler = asLocalOperatorHandler(
        (request: Request) =>
          makeProjectsHandler({
            authMode: "local-operator",
            db: async () => db,
            projectsDb: async () => db,
            verifyLocalOperatorToken: testLocalOperatorDeps.verifyLocalOperatorToken,
          })(request),
      );
      const res = await handler(new Request("http://127.0.0.1:4100/api/projects"));
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({ projects: [] });
    } finally {
      db.close();
    }
  });
});
