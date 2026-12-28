import { describe, expect, it } from "vitest";
import { createGatewayNowStore } from "./nowStore.mjs";

describe("hydrated agent show", () => {
  it("reports the stored default approval mode and follows metadata updates", () => {
    const store = createGatewayNowStore();
    store.upsertIdentity(
      { agentId: "a_mode", name: "moded", agentMetadata: { auto_reply: "all", default_mode: "ask" } },
      1,
      false,
    );
    expect(store.getAgentShow("a_mode")?.agent).toMatchObject({ autoReply: "all", defaultMode: "ask" });

    store.updateIdentityMetadata("a_mode", { auto_reply: "all", default_mode: "skip-all" }, 2, 2, false);
    expect(store.getAgentShow("a_mode")?.agent.defaultMode).toBe("skip-all");

    store.upsertIdentity({ agentId: "a_plain", name: "plain", agentMetadata: {} }, 3, false);
    expect(store.getAgentShow("a_plain")?.agent.defaultMode).toBeUndefined();
    expect(store.getAgentShow("a_plain")?.agent.proxyEnabled).toBeUndefined();

    store.updateIdentityMetadata("a_mode", { auto_reply: "all", default_mode: "skip-all", proxyEnabled: false }, 3, 4, false);
    expect(store.getAgentShow("a_mode")?.agent.proxyEnabled).toBe(false);

    store.updateIdentityMetadata("a_mode", { auto_reply: "all", default_mode: "skip-all", proxyEnabled: true }, 4, 5, false);
    expect(store.getAgentShow("a_mode")?.agent.proxyEnabled).toBe(true);
  });
});
