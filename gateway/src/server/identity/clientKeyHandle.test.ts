import { describe, expect, it } from "vitest";

import {
  clientKeyLookupForms,
  clientKeyMatches,
  hashClientKey,
  storedClientKey,
} from "./clientKeyHandle";

describe("session handle hashing", () => {
  it("matches the daemon's sha256: form", () => {
    // sha256("abc")
    expect(hashClientKey("abc")).toBe(
      "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    );
  });

  it("keeps stored forms and hashes plaintext on write", () => {
    const stored = hashClientKey("k1");
    expect(storedClientKey(stored)).toBe(stored);
    expect(storedClientKey("k1")).toBe(stored);
  });

  it("matches a presented key against its hash or a pre-migration plaintext row", () => {
    expect(clientKeyMatches(hashClientKey("k1"), "k1")).toBe(true);
    expect(clientKeyMatches("k1", "k1")).toBe(true);
    expect(clientKeyMatches(hashClientKey("k1"), "k2")).toBe(false);
    expect(clientKeyMatches(null, "k1")).toBe(false);
  });

  it("never lets a leaked hash authenticate", () => {
    const stored = hashClientKey("k1");
    expect(clientKeyMatches(stored, stored)).toBe(false);
    expect(clientKeyLookupForms(stored)[1]).toBeNull();
  });
});
