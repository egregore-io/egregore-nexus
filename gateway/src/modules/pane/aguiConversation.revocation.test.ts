import { act, renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { registerAuthRevokedHandler } from "@app/deviceAuth";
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
          name: "indigo",
          sessionId: "s_indigo",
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
        name: "indigo",
        sessionId: "s_indigo",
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

  it("shows local refusal on per-session 4403 resource_not_granted WITHOUT calling notifyAuthRevoked or onAuthRevoked, while revocation reasons notify", () => {
    vi.useFakeTimers();

    const authRevokedSpy = vi.fn();
    const unregister = registerAuthRevokedHandler(authRevokedSpy);
    try {
      const sources: FakeRevocableSource[] = [];
      const onAuthRevoked = vi.fn();
      const { result, unmount } = renderHook(() =>
        useAgentSession({
          name: "indigo",
          sessionId: "s_indigo",
          reconnectDelayMs: 10,
          openSource: () => {
            const s = new FakeRevocableSource();
            sources.push(s);
            return s;
          },
          onAuthRevoked,
        }),
      );

      act(() => {
        sources[0]!.emitError(new AguiWebSocketCloseError(4403, "resource_not_granted"));
      });
      expect(result.current.live).toBe(false);
      expect(result.current.revokedReason).toBe("resource_not_granted");
      expect(sources[0]!.closed).toBe(true);
      expect(onAuthRevoked).not.toHaveBeenCalled();
      expect(authRevokedSpy).not.toHaveBeenCalled();

      act(() => {
        vi.advanceTimersByTime(60_000);
      });
      expect(sources).toHaveLength(1);
      unmount();

      // Without custom onAuthRevoked, actual device/session revocation close reasons invoke notifyAuthRevoked.
      for (const reason of [
        "device_revoked",
        "remote_access_disabled",
        "device_logout",
        "device_session_expired",
        "device_session_idle_timeout",
        "device_grants_changed",
      ]) {
        const revSources: FakeRevocableSource[] = [];
        const h = renderHook(() =>
          useAgentSession({
            name: "indigo",
            sessionId: "s_indigo",
            openSource: () => {
              const s = new FakeRevocableSource();
              revSources.push(s);
              return s;
            },
          }),
        );
        act(() => {
          revSources[0]!.emitError(new AguiWebSocketCloseError(4403, reason));
        });
        h.unmount();
      }
      expect(authRevokedSpy).toHaveBeenCalledTimes(6);
    } finally {
      unregister();
    }
  });
});
