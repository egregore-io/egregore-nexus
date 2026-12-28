import { homedir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";

import {
  createStreamStoreDoorbell,
  resolveStreamStorePath,
} from "./streamStoreRelay";

describe("streamStoreRelay path and doorbell", () => {
  it("resolveStreamStorePath honors NEXUS_STREAM_DB_PATH, strips file: prefix, expands ~, and falls back to NEXUS_HOME", () => {
    expect(resolveStreamStorePath({ NEXUS_STREAM_DB_PATH: "file:///tmp/custom.db" })).toBe("/tmp/custom.db");
    expect(resolveStreamStorePath({ NEXUS_STREAM_DB_PATH: "~/alt-stream.db" })).toBe(
      join(homedir(), "alt-stream.db"),
    );
    expect(resolveStreamStorePath({ NEXUS_HOME: "/var/nexus-home" })).toBe(
      join("/var/nexus-home", "gateway-plugin", "stream.db"),
    );
    expect(resolveStreamStorePath({})).toBe(
      join(homedir(), ".nexus", "gateway-plugin", "stream.db"),
    );
  });

  it("createStreamStoreDoorbell debounces base and -wal writes, ignores unrelated files, and cancels timers on close", () => {
    vi.useFakeTimers();
    try {
      let watchListener: ((event: string, filename: string | Buffer | null) => void) | undefined;
      const closeWatcher = vi.fn();
      const watchedDirs: string[] = [];

      const doorbell = createStreamStoreDoorbell("/tmp/store-dir/stream.db", {
        debounceMs: 10,
        watch(dir, listener) {
          watchedDirs.push(dir);
          watchListener = listener;
          return { close: closeWatcher };
        },
      });
      expect(watchedDirs).toEqual(["/tmp/store-dir"]);

      const fired: number[] = [];
      const unsubscribe = doorbell.subscribe(() => fired.push(Date.now()));

      // Unrelated files in the same directory do not wake subscribers.
      watchListener?.("change", "unrelated.db");
      vi.advanceTimersByTime(25);
      expect(fired).toEqual([]);

      // Coalesced writes to base file and -wal fire once after debounce.
      watchListener?.("change", "stream.db");
      watchListener?.("change", Buffer.from("stream.db-wal"));
      vi.advanceTimersByTime(9);
      expect(fired).toEqual([]);
      vi.advanceTimersByTime(1);
      expect(fired).toHaveLength(1);

      // Unsubscribed listener receives no further notifications.
      unsubscribe();
      watchListener?.("change", "stream.db-wal");
      vi.advanceTimersByTime(20);
      expect(fired).toHaveLength(1);

      // close() cancels pending timers and closes the underlying fs.watch handle.
      const secondFired = vi.fn();
      doorbell.subscribe(secondFired);
      watchListener?.("change", null);
      doorbell.close();
      vi.advanceTimersByTime(20);
      expect(secondFired).not.toHaveBeenCalled();
      expect(closeWatcher).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });
});
