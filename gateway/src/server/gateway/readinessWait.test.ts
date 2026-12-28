// @vitest-environment node
import { readFile } from "node:fs/promises";
import { runInNewContext } from "node:vm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Executes the packaged function without the script's top-level daemon startup.
async function packagedWait(fetch: (url: string) => Promise<Response>) {
  const source = await readFile(new URL("../../../scripts/gateway-serve-impl.mjs", import.meta.url), "utf8");
  const begin = source.indexOf("async function waitForGateway(");
  const end = source.indexOf("\nasync function writeGatewayDiscovery(", begin);
  expect(begin).toBeGreaterThan(0); expect(end).toBeGreaterThan(begin);
  return runInNewContext(`${source.slice(begin, end)}; waitForGateway`, {
    fetch, setTimeout, clearTimeout, Date, Error,
  }) as (port: number, controller: AbortController) => Promise<void>;
}

const migrating = () => new Response("{}", { status: 200, headers: { "x-nexus-gateway-state": "migrating" } });
const ended = (promise: Promise<void>) => promise.then(() => "ready", () => "gave up");

describe("packaged Gateway readiness wait", () => {
  beforeEach(() => { vi.useFakeTimers(); });
  afterEach(() => { vi.useRealTimers(); });

  function migratesFor(ms: number) {
    const done = Date.now() + ms;
    return async (url: string) => Date.now() >= done ? new Response("{}", { status: 200 })
      : url.endsWith("/health") ? migrating() : new Response("{}", { status: 503 });
  }

  it("keeps waiting while storage is being prepared on a first start", async () => {
    const result = ended((await packagedWait(migratesFor(60_000)))(4100, new AbortController()));
    await vi.advanceTimersByTimeAsync(61_000);
    expect(await result).toBe("ready");
  });

  it("gives up after ten seconds when the server shows no progress", async () => {
    const wait = await packagedWait(async () => { throw new Error("connection refused"); });
    const start = Date.now();
    const result = ended(wait(4100, new AbortController())).then(value => [value, Date.now() - start]);
    await vi.advanceTimersByTimeAsync(20_000);
    expect(await result).toEqual(["gave up", 10_000]);
  });

  it("does not wait for storage preparation without end", async () => {
    const result = ended((await packagedWait(migratesFor(Infinity)))(4100, new AbortController()));
    await vi.advanceTimersByTimeAsync(311_000);
    expect(await result).toBe("gave up");
  });
});
