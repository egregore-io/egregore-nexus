import { describe, expect, it } from "vitest";
import {
  PEER_PROTOCOL_VERSION, LINK_PROTOCOL_VERSION, MIN_LINK_PROTOCOL_VERSION,
  LINK_PROTOCOL_UPDATE_MESSAGE, LINK_PROTOCOL_CLOSE_REASON,
  isCompatibleLinkProtocol, linkProtocolCompatibilityError,
  encodePeerInviteCode, decodePeerInviteCode, parsePeerFrame, parsePeerAuthFrame,
  peerInvitePayloadSchema, peerAuthFrameSchema,
} from "./protocol";

const invite = {
  v: 1 as const, node: "remote", nodeId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  url: "https://remote.example", token: "fixture-only-invite-token", mode: "owner" as const,
};
const hello = { t: "peer.hello", version: 1, node: "remote", capabilities: ["roster", "bus"] };
const welcome = { t: "peer.welcome", version: 1, node: "remote", approvalState: "approved", capabilities: ["bus"] };
const auth = { t: "peer.auth", node: "remote", token: "fixture-only-peer-token" };

describe("T1006 independent peer-link protocol floor", () => {
  it("keeps the envelope at v1 while advertising the new link floor separately", () => {
    expect(PEER_PROTOCOL_VERSION).toBe(1);
    expect(LINK_PROTOCOL_VERSION).toBe(2);
    expect(MIN_LINK_PROTOCOL_VERSION).toBe(2);
  });

  it.each([undefined, null, false, true, "2", "1", 0, -1, 1, 1.5, 2.5, NaN, Infinity, -Infinity, {}, []])(
    "refuses missing/legacy/noninteger link declaration %j", value => {
      expect(isCompatibleLinkProtocol(value)).toBe(false);
      expect(linkProtocolCompatibilityError(value)).toBe(LINK_PROTOCOL_UPDATE_MESSAGE);
    },
  );

  it.each([2, 3, 42, Number.MAX_SAFE_INTEGER])("accepts the current or future link protocol %s", version => {
    expect(isCompatibleLinkProtocol(version)).toBe(true);
    expect(linkProtocolCompatibilityError(version)).toBeNull();
  });

  it("parses old hello/welcome/auth envelopes so admission can give the upgrade instruction", () => {
    for (const legacy of [hello, welcome]) {
      const decoded = parsePeerFrame(JSON.stringify(legacy));
      expect(decoded).toMatchObject(legacy);
      expect(decoded).not.toHaveProperty("linkProtocolVersion");
      expect(isCompatibleLinkProtocol(decoded && "linkProtocolVersion" in decoded ? decoded.linkProtocolVersion : undefined)).toBe(false);
    }
    expect(parsePeerAuthFrame(Buffer.from(JSON.stringify(auth)))).toEqual(auth);
    expect(isCompatibleLinkProtocol(parsePeerAuthFrame(JSON.stringify(auth))?.linkProtocolVersion)).toBe(false);
  });

  it("decodes old portable invites as legacy instead of confusing compatibility with malformed input", () => {
    const legacy = decodePeerInviteCode(encodePeerInviteCode(invite));
    expect(legacy).toEqual(invite);
    expect(legacy).not.toHaveProperty("linkProtocolVersion");
    expect(linkProtocolCompatibilityError(legacy?.linkProtocolVersion)).toBe(LINK_PROTOCOL_UPDATE_MESSAGE);
    const explicitLegacy = decodePeerInviteCode(encodePeerInviteCode({ ...invite, linkProtocolVersion: 1 }));
    expect(explicitLegacy?.linkProtocolVersion).toBe(1);
    expect(isCompatibleLinkProtocol(explicitLegacy?.linkProtocolVersion)).toBe(false);
    expect(decodePeerInviteCode("nxinvite_" + Buffer.from("not-json").toString("base64url"))).toBeNull();
  });

  it.each([1, 2, 7])("preserves the optional negotiated linkProtocolVersion=%s on every handshake surface", version => {
    expect(decodePeerInviteCode(encodePeerInviteCode({ ...invite, linkProtocolVersion: version })))
      .toEqual({ ...invite, linkProtocolVersion: version });
    for (const frame of [hello, welcome]) expect(parsePeerFrame(Buffer.from(JSON.stringify({ ...frame, linkProtocolVersion: version }))))
      .toMatchObject({ ...frame, linkProtocolVersion: version });
    expect(parsePeerAuthFrame(JSON.stringify({ ...auth, linkProtocolVersion: version })))
      .toEqual({ ...auth, linkProtocolVersion: version });
  });

  it.each([null, 0, -1, 1.5, "2", true])("rejects malformed advertised linkProtocolVersion=%j without weakening schemas", version => {
    expect(peerInvitePayloadSchema.safeParse({ ...invite, linkProtocolVersion: version }).success).toBe(false);
    expect(peerAuthFrameSchema.safeParse({ ...auth, linkProtocolVersion: version }).success).toBe(false);
    expect(parsePeerFrame(JSON.stringify({ ...hello, linkProtocolVersion: version }))).toBeNull();
    expect(parsePeerFrame(JSON.stringify({ ...welcome, linkProtocolVersion: version }))).toBeNull();
    expect(parsePeerAuthFrame(JSON.stringify({ ...auth, linkProtocolVersion: version }))).toBeNull();
  });

  it("keeps envelope validation and ordinary ping traffic independent of link negotiation", () => {
    expect(parsePeerFrame(JSON.stringify({ ...hello, version: 2, linkProtocolVersion: 2 }))).toBeNull();
    expect(peerInvitePayloadSchema.safeParse({ ...invite, v: 2, linkProtocolVersion: 2 }).success).toBe(false);
    expect(parsePeerFrame('{"t":"peer.ping","ts":123}')).toEqual({ t: "peer.ping", ts: 123 });
  });

  it("provides fixed actionable instructions and a universal close reason within the WebSocket byte limit", () => {
    expect(LINK_PROTOCOL_UPDATE_MESSAGE).toBe("peer runs Nexus 0.2.2 or older: update to 0.2.3 and re-link");
    expect(LINK_PROTOCOL_CLOSE_REASON).toBe("Nexus 0.2.2 or older is unsupported: update to 0.2.3 and re-link");
    expect(Buffer.byteLength(LINK_PROTOCOL_CLOSE_REASON, "utf8")).toBeLessThan(123);
    expect(LINK_PROTOCOL_CLOSE_REASON).not.toMatch(/token|secret|https?:/i);
  });
});
