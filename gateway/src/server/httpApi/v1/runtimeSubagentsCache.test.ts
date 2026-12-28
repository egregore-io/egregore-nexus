import { describe, expect, it, vi } from "vitest";
import { createCachedRuntimeSubagentsFetcher } from "./$";

describe("createCachedRuntimeSubagentsFetcher", () => {
  it("coalesces concurrent calls and caches successful snapshots for the TTL window", async () => {
    let now = 10_000;
    const sampleA = { rt_1: [{ agentId: "a_sub_1", status: "running" }] };
    const sampleB = { rt_1: [{ agentId: "a_sub_2", status: "running" }] };
    const fetchUncached = vi
      .fn<() => Promise<Record<string, unknown[]>>>()
      .mockResolvedValueOnce(sampleA)
      .mockResolvedValueOnce(sampleB);

    const fetchCached = createCachedRuntimeSubagentsFetcher(
      fetchUncached as unknown as Parameters<typeof createCachedRuntimeSubagentsFetcher>[0],
      1_500,
      () => now,
    );

    // 5 concurrent + sequential calls within 1.5s trigger exactly 1 daemon IPC call.
    const [firstCall, secondCall, thirdCall] = await Promise.all([fetchCached(), fetchCached(), fetchCached()]);
    now += 1_000;
    const cachedCall = await fetchCached();
    expect(firstCall).toEqual(sampleA);
    expect(secondCall).toEqual(sampleA);
    expect(thirdCall).toEqual(sampleA);
    expect(cachedCall).toEqual(sampleA);
    expect(fetchUncached).toHaveBeenCalledTimes(1);

    // After TTL expires, next call refreshes from daemon.
    now += 600;
    const refreshedCall = await fetchCached();
    expect(refreshedCall).toEqual(sampleB);
    expect(fetchUncached).toHaveBeenCalledTimes(2);
  });

  it("falls back to {} on error without caching the failure", async () => {
    let now = 20_000;
    const sampleOk = { rt_2: [{ agentId: "a_sub_ok", status: "running" }] };
    const fetchUncached = vi
      .fn<() => Promise<Record<string, unknown[]>>>()
      .mockRejectedValueOnce(new Error("ipc timeout"))
      .mockResolvedValueOnce(sampleOk);

    const fetchCached = createCachedRuntimeSubagentsFetcher(
      fetchUncached as unknown as Parameters<typeof createCachedRuntimeSubagentsFetcher>[0],
      1_500,
      () => now,
    );

    expect(await fetchCached()).toEqual({});
    expect(await fetchCached()).toEqual(sampleOk);
    expect(fetchUncached).toHaveBeenCalledTimes(2);
  });
});
