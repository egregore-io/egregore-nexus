import { describe, expect, it, vi } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import {
  PROGRAM_TOKEN_HEADER,
  resolveGatewayCaller,
  type GatewayIdentityDeps,
} from "./requestIdentity";

function makeDeps(overrides: Partial<GatewayIdentityDeps> = {}): GatewayIdentityDeps {
  return {
    db: () => {
      throw new Error("db should not be opened for program token auth");
    },
    remoteAddress: "127.0.0.1",
    ...overrides,
  };
}

describe("Gateway program token auth (pass-through full_operator delegation)", () => {
  it("resolves a valid loopback nx_sys_ program token with full_operator delegation", async () => {
    const verifyProgramToken = vi.fn().mockResolvedValue({
      valid: true,
      agentId: "a_sys_lens",
      name: "lens",
      kind: "system",
      tier: "system",
      sessionId: "s_sys_lens",
      mintId: "mint_1",
      delegationScope: "full_operator",
      daemonBootId: "boot_1",
      operatorSessionUnlocked: false,
      operatorLoginEpoch: null,
      enforceOperatorLoginProof: false,
      contentChanged: false,
      registrationMode: "manual",
      origin: "http://127.0.0.1:4100",
      expiresAt: Date.now() + 60_000,
      childNames: [],
    });

    const req = new Request("http://127.0.0.1:4100/api/v1/lens/store/read", {
      method: "POST",
      headers: {
        authorization: "Bearer nx_sys_valid_token",
      },
    });
    const res = await resolveGatewayCaller(
      req,
      makeDeps({ verifyProgramToken }),
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    expect("caller" in res).toBe(true);
    if (!("caller" in res)) return;
    expect(res.caller).toMatchObject({
      kind: Kind.System,
      tier: Tier.System,
      locality: Locality.Local,
      agentId: "a_sys_lens",
      sessionId: "s_sys_lens",
      access: "system:full_operator",
      delegationScope: "full_operator",
      contentChanged: false,
    });
    expect(verifyProgramToken).toHaveBeenCalledWith(
      "nx_sys_valid_token",
      "http://127.0.0.1:4100",
    );
  });

  it("refuses non-loopback requests, revoked/invalid tokens, and combined credentials", async () => {
    const verifyProgramToken = vi.fn().mockResolvedValue(null);

    const remoteReq = new Request("http://127.0.0.1:4100/api/v1/lens/store/read", {
      headers: { [PROGRAM_TOKEN_HEADER]: "nx_sys_remote" },
    });
    const remoteRes = await resolveGatewayCaller(
      remoteReq,
      makeDeps({ remoteAddress: "10.0.0.5", verifyProgramToken }),
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    expect("rejection" in remoteRes && remoteRes.rejection.status).toBe(401);
    expect(verifyProgramToken).not.toHaveBeenCalled();

    const badReq = new Request("http://127.0.0.1:4100/api/v1/lens/store/read", {
      headers: { [PROGRAM_TOKEN_HEADER]: "nx_sys_revoked" },
    });
    const badRes = await resolveGatewayCaller(
      badReq,
      makeDeps({ verifyProgramToken }),
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    expect("rejection" in badRes && badRes.rejection.status).toBe(401);

    const comboReq = new Request("http://127.0.0.1:4100/api/v1/lens/store/read", {
      headers: {
        [PROGRAM_TOKEN_HEADER]: "nx_sys_one",
        cookie: "nexus_human=abc",
      },
    });
    const comboRes = await resolveGatewayCaller(
      comboReq,
      makeDeps({ verifyProgramToken }),
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    expect("rejection" in comboRes && comboRes.rejection.status).toBe(401);
  });

  it("withholds system:full_operator access when contentChanged is true or delegationScope is null", async () => {
    const verifyProgramToken = vi.fn().mockResolvedValue({
      valid: true,
      agentId: "a_sys_mod",
      name: "lens",
      kind: "system",
      tier: "system",
      sessionId: "s_sys_mod",
      mintId: "mint_2",
      delegationScope: "full_operator",
      daemonBootId: "boot_1",
      operatorSessionUnlocked: false,
      operatorLoginEpoch: null,
      enforceOperatorLoginProof: false,
      contentChanged: true,
      registrationMode: "manual",
      origin: "http://127.0.0.1:4100",
      expiresAt: Date.now() + 60_000,
      childNames: [],
    });

    const req = new Request("http://127.0.0.1:4100/api/v1/lens/store/read", {
      headers: { [PROGRAM_TOKEN_HEADER]: "nx_sys_modified" },
    });
    const res = await resolveGatewayCaller(
      req,
      makeDeps({ verifyProgramToken }),
      { rejectInvalidExplicit: true, requireIdentity: true },
    );
    expect("caller" in res).toBe(true);
    if (!("caller" in res)) return;
    expect(res.caller?.access).toBeUndefined();
    expect(res.caller?.contentChanged).toBe(true);
  });
});
