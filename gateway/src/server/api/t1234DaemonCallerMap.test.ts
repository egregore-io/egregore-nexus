// T-1234 (ACL step 2c): the one mapping from a Gateway request caller to the daemon IPC caller.
import { describe, expect, it } from "vitest";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { GatewayError } from "./http";
import { daemonIpcCallerFor } from "./daemonQueryCaller";

const LOCAL_OPERATOR = localOperatorCaller("default", {
  env: {},
  homeDir: () => "/fixture/operator",
  readFile: () => "",
  userInfo: () => ({ username: "fixture-operator" }),
});

describe("T-1234: daemon IPC caller mapping", () => {
  it("refuses to build a daemon caller without a request caller", async () => {
    await expect(daemonIpcCallerFor(undefined)).rejects.toBeInstanceOf(GatewayError);
  });

  it("maps the local operator to the daemon's local operator", async () => {
    await expect(daemonIpcCallerFor(LOCAL_OPERATOR)).resolves.toMatchObject({
      sessionId: "local-operator",
      tier: "admin",
      kind: "human",
    });
  });
});
