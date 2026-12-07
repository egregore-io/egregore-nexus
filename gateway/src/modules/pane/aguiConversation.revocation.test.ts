import { act, renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  AguiWebSocketCloseError,
  useAgentSession,
  type AguiEventSource,
} from "./aguiConversation";

class FakeRevocableSource implements AguiEventSource {
  onmessage: ((ev: { data: string }) => void) | null = null;
  onerror: ((ev: unknown) => void) | null = null;
  closed = false;

  close(): void {
    this.closed = true;
  }

  emitError(err: unknown): void {
    this.onerror?.(err);
  }
}

describe("useAgentSession 4403/4401 live revocation resilience", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("does NOT reconnect on AguiWebSocketCloseError 4403 or 4401 and invokes onAuthRevoked with the close reason", () => {
    vi.useFakeTimers();

    for (const [code, reason] of [
      [4403, "device_revoked"],
      [4403, "remote_access_disabled"],
      [4401, "session_expired"],
    ] as const) {
      const openedSources: FakeRevocableSource[] = [];
      const onAuthRevoked = vi.fn();

      const { result, unmount } = renderHook(() =>
        useAgentSession({
          name: "iris",
          sessionId: "s_iris",
          reconnectDelayMs: 10,
          openSource: () => {
            const s = new FakeRevocableSource();
            openedSources.push(s);
            return s;
          },
          onAuthRevoked,
        }),
      );

      expect(openedSources).toHaveLength(1);
      expect(result.current.live).toBe(true);

      act(() => {
        openedSources[0]!.emitError(new AguiWebSocketCloseError(code, reason));
      });

      expect(result.current.live).toBe(false);
      expect(result.current.revokedReason).toBe(reason);
      expect(openedSources[0]!.closed).toBe(true);
      expect(onAuthRevoked).toHaveBeenCalledWith(reason, code);

      // Advancing timers well past backoff must NOT open another WebSocket.
      act(() => {
        vi.advanceTimersByTime(60_000);
      });
      expect(openedSources).toHaveLength(1);

      unmount();
    }
  });

  it("still schedules reconnect on transient non-auth close errors (e.g. 1006)", () => {
    vi.useFakeTimers();
    const openedSources: FakeRevocableSource[] = [];
    const onAuthRevoked = vi.fn();

    const { unmount } = renderHook(() =>
      useAgentSession({
        name: "iris",
        sessionId: "s_iris",
        reconnectDelayMs: 50,
        openSource: () => {
          const s = new FakeRevocableSource();
          openedSources.push(s);
          return s;
        },
        onAuthRevoked,
      }),
    );

    expect(openedSources).toHaveLength(1);
    act(() => {
      openedSources[0]!.emitError(new AguiWebSocketCloseError(1006, "network_drop"));
    });
    expect(onAuthRevoked).not.toHaveBeenCalled();

    act(() => {
      vi.advanceTimersByTime(60);
    });
    expect(openedSources).toHaveLength(2);

    unmount();
  });
});
