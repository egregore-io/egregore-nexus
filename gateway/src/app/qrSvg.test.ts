import { describe, expect, it } from "vitest";

import {
  encodeQrMatrix,
  formatInfoBitsL,
  renderQrSvg,
  versionInfoBits,
} from "./qrSvg";

function assertQrInvariants(text: string) {
  const qr = encodeQrMatrix(text);
  const n = qr.size;
  const get = (r: number, c: number) => qr.modules[r * n + c]!;

  // Finder patterns at top-left, top-right, bottom-left.
  for (const [fr, fc] of [
    [0, 0],
    [0, n - 7],
    [n - 7, 0],
  ] as const) {
    for (let r = 0; r < 7; r++) {
      for (let c = 0; c < 7; c++) {
        const expected =
          r === 0 ||
          r === 6 ||
          c === 0 ||
          c === 6 ||
          (r >= 2 && r <= 4 && c >= 2 && c <= 4);
        expect(get(fr + r, fc + c)).toBe(expected);
      }
    }
  }

  // Timing patterns along row 6 and col 6.
  for (let i = 8; i < n - 8; i++) {
    expect(get(6, i)).toBe(i % 2 === 0);
    expect(get(i, 6)).toBe(i % 2 === 0);
  }

  // Always-dark module.
  expect(get(n - 8, 8)).toBe(true);

  // Format info copy 1 vs copy 2 consistency.
  const expectedFmt = formatInfoBitsL(qr.mask);
  for (let i = 0; i <= 5; i++) {
    expect(get(8, i)).toBe(((expectedFmt >>> (14 - i)) & 1) === 1);
    expect(get(i, 8)).toBe(((expectedFmt >>> i) & 1) === 1);
  }
  expect(get(8, 7)).toBe(((expectedFmt >>> 8) & 1) === 1);
  expect(get(8, 8)).toBe(((expectedFmt >>> 7) & 1) === 1);
  expect(get(7, 8)).toBe(((expectedFmt >>> 6) & 1) === 1);
  for (let offset = 0; offset < 7; offset++) {
    expect(get(n - 1 - offset, 8)).toBe(((expectedFmt >>> (14 - offset)) & 1) === 1);
  }
  for (let offset = 0; offset < 8; offset++) {
    expect(get(8, n - 8 + offset)).toBe(((expectedFmt >>> (7 - offset)) & 1) === 1);
  }

  return qr;
}

describe("qrSvg", () => {
  it("matches ISO/IEC 18004 format and version BCH test vectors", () => {
    const expectedL = [0x77c4, 0x72f3, 0x7daa, 0x789d, 0x662f, 0x6318, 0x6c41, 0x6976];
    expectedL.forEach((expected, mask) => {
      expect(formatInfoBitsL(mask)).toBe(expected);
    });
    expect(versionInfoBits(7)).toBe(0x07c94);
    expect(versionInfoBits(10)).toBe(0x0a4d3);
  });

  it("encodes short pairing codes and full signed qrPayload JSON with valid structural invariants", () => {
    const shortQr = assertQrInvariants("nx_pair_abc123");
    expect(shortQr.version).toBe(1);
    expect(shortQr.size).toBe(21);

    const payloadJson = JSON.stringify({
      version: 1,
      nodeId: "11111111-1111-4111-8111-111111111111",
      keyEpoch: 1,
      signingFingerprint: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      publicKeySpkiB64: "MCowBQYDK2VwAyEA1234567890abcdefghijklmnopqrstuvwxyz12=",
      enrollmentId: "denr_22222222-2222-4222-8222-222222222222",
      pairingCode: "nx_pair_abcdefghijklmnopqrstuvwxyz012345",
      confirmationCode: "482-915",
      expiresAt: 1765111111000,
      publicUrl: "https://node.remote.egregorelabs.io",
      nodeSignature: "sig_abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
    });
    const fullQr = assertQrInvariants(payloadJson);
    expect(fullQr.version).toBeGreaterThanOrEqual(14);
    expect(fullQr.version).toBeLessThanOrEqual(20);
  });

  it("renders a crisp single-path SVG with quiet zone and background", () => {
    const svg = renderQrSvg("nx_pair_test_svg", { quietZone: 2, className: "h-40 w-40" });
    expect(svg).toContain('viewBox="0 0 25 25"');
    expect(svg).toContain('shape-rendering="crispEdges"');
    expect(svg).toContain('class="h-40 w-40"');
    expect(svg).toContain('<rect width="25" height="25" fill="#ffffff"/>');
    expect(svg).toMatch(/<path d="M[^"]+" fill="#000000"\/>/);
  });

  it("rejects empty or oversized payloads", () => {
    expect(() => encodeQrMatrix("")).toThrow(/empty/i);
    expect(() => encodeQrMatrix("a".repeat(1300))).toThrow(/exceeds max supported capacity/i);
  });
});
