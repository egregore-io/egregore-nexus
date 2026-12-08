import type { PropsWithChildren } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { registerAuthRevokedHandler } from "@app/deviceAuth";
import { qk } from "@shared/queryKeys";
import { useDms, useRosterEvents } from "./useShellNav";

class StubEventSource {
  static instances: StubEventSource[] = [];
  readonly url: string;
  readonly init?: EventSourceInit;
  onopen: ((event: Event) => void) | null = null;
  onerror: ((event: Event) => void) | null = null;
  onmessage: ((event: MessageEvent) => void) | null = null;
  closed = false;

  constructor(url: string | URL, init?: EventSourceInit) {
    this.url = String(url);
    this.init = init;
    StubEventSource.instances.push(this);
  }

  emitOpen(): void {
    this.onopen?.(new Event("open"));
  }

  emitError(): void {
    this.onerror?.(new Event("error"));
  }

  emit(payload: unknown): void {
    const data = typeof payload === "string" ? payload : JSON.stringify(payload);
    this.onmessage?.({ data } as MessageEvent);
  }

  close(): void {
    this.closed = true;
  }
}

afterEach(() => {
  StubEventSource.instances = [];
  vi.unstubAllGlobals();
});

describe("useRosterEvents", () => {
  it("opens /api/v1/members/events, invalidates members and sharedThreads immediately on roster.changed, and closes on unmount", async () => {
    vi.stubGlobal("EventSource", StubEventSource);
    let presence = "online";
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json([
          {
            name: "claude@box2",
            sessionId: "s_box2_claude",
            agentId: "a_box2_claude",
            agent: "claude",
            kind: "trusted.agent",
            tier: "agent",
            presence,
            remote: true,
            node: "box2",
            remoteName: "claude",
          },
        ]),
      ),
    );

    const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
    const invalidateSpy = vi.spyOn(client, "invalidateQueries");
    const wrapper = ({ children }: PropsWithChildren) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );

    const { result, unmount } = renderHook(
      () => {
        useRosterEvents();
        return useDms();
      },
      { wrapper },
    );

    await waitFor(() => expect(result.current.data?.[0]?.presence).toBe("online"));
    expect(StubEventSource.instances).toHaveLength(1);
    const source = StubEventSource.instances[0]!;
    expect(source.url).toBe("/api/v1/members/events");
    expect(source.init).toEqual({ withCredentials: true });

    // Initial open + roster.ready and malformed JSON do not trigger invalidation.
    act(() => {
      source.emitOpen();
      source.emit({ type: "roster.ready", ts: 1 });
      source.emit("{not-json");
    });
    expect(invalidateSpy).not.toHaveBeenCalled();

    // `runtimes` change invalidates members immediately without touching sharedThreads.
    presence = "busy";
    act(() => {
      source.emit({ type: "roster.changed", keys: ["runtimes"], ts: 2 });
    });
    await waitFor(() => expect(result.current.data?.[0]?.presence).toBe("busy"));
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: qk.members("all") });
    expect(invalidateSpy).not.toHaveBeenCalledWith({ queryKey: qk.sharedThreads() });

    // `peer-links` / `fleet-roster` invalidates both members and sharedThreads.
    presence = "unreachable";
    act(() => {
      source.emit({ type: "roster.changed", keys: ["fleet-roster", "peer-links"], ts: 3 });
    });
    await waitFor(() => expect(result.current.data?.[0]?.presence).toBe("unreachable"));
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: qk.sharedThreads() });

    // Subsequent reconnect (error -> open -> roster.ready) catches up ONCE without double-invalidating.
    invalidateSpy.mockClear();
    presence = "online";
    act(() => {
      source.emitError();
      source.emitOpen();
      source.emit({ type: "roster.ready", ts: 4 });
    });
    await waitFor(() => expect(result.current.data?.[0]?.presence).toBe("online"));
    expect(invalidateSpy).toHaveBeenCalledTimes(2);
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: qk.members("all") });
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: qk.sharedThreads() });

    unmount();
    expect(source.closed).toBe(true);
  });

  it("also catches up once on a subsequent roster.ready if a reconnect skips onopen", () => {
    vi.stubGlobal("EventSource", StubEventSource);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
    const invalidateSpy = vi.spyOn(client, "invalidateQueries");
    const wrapper = ({ children }: PropsWithChildren) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );

    const { unmount } = renderHook(() => useRosterEvents(), { wrapper });
    const source = StubEventSource.instances[0]!;

    act(() => {
      source.emit({ type: "roster.ready", ts: 1 });
    });
    expect(invalidateSpy).not.toHaveBeenCalled();

    act(() => {
      source.emit({ type: "roster.ready", ts: 2 });
    });
    expect(invalidateSpy).toHaveBeenCalledTimes(2);
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: qk.members("all") });
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: qk.sharedThreads() });

    unmount();
  });

  it("degrades safely when EventSource is undefined", () => {
    vi.stubGlobal("EventSource", undefined);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
    const wrapper = ({ children }: PropsWithChildren) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );

    const { unmount } = renderHook(() => useRosterEvents(), { wrapper });
    unmount();
  });

  it("closes EventSource immediately and notifies auth revocation when /api/login probes 401 or 403", async () => {
    vi.stubGlobal("EventSource", StubEventSource);
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        if (String(input) === "/api/login") {
          return Response.json(
            { error: "remote access is disabled", code: "remote_access_disabled" },
            { status: 403 },
          );
        }
        return Response.json([]);
      }),
    );

    const revoked = vi.fn();
    const unregister = registerAuthRevokedHandler(revoked);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
    const wrapper = ({ children }: PropsWithChildren) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );

    const { unmount } = renderHook(() => useRosterEvents(), { wrapper });
    const source = StubEventSource.instances[0]!;

    act(() => {
      source.emitError();
    });

    await waitFor(() => expect(source.closed).toBe(true));
    expect(revoked).toHaveBeenCalledWith("remote_access_disabled");

    unregister();
    unmount();
  });
});
