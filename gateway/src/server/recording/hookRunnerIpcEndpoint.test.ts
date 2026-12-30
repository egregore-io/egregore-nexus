// @vitest-environment node
import { createServer } from "node:http";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { PersistentProcessRunner } from "../hooks/persistentProcessRunner";
import { attachGatewayHookRecording, resolveHookRunnerDaemonIpcEndpoint } from "./hookService";
import { recordingRegistry } from "./registry";

function clearRecordingRegistry() {
  const reg = recordingRegistry();
  delete reg.owner;
  delete reg.reader;
  delete reg.error;
  delete reg.gateway;
}

const tempDirs: string[] = [];
afterEach(() => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("hook-runner NEXUS_DAEMON_IPC_ENDPOINT allowlist", () => {
  it("resolves explicit > NEXUS_DAEMON_IPC_ENDPOINT > NEXUS_HOME > ~/.nexus/daemon-ipc-endpoint.json", () => {
    expect(
      resolveHookRunnerDaemonIpcEndpoint(
        { NEXUS_DAEMON_IPC_ENDPOINT: "/env/ep.json", NEXUS_HOME: "/env/home" },
        "/explicit/ep.json",
      ),
    ).toBe("/explicit/ep.json");
    expect(
      resolveHookRunnerDaemonIpcEndpoint({
        NEXUS_DAEMON_IPC_ENDPOINT: "/env/ep.json",
        NEXUS_HOME: "/env/home",
      }),
    ).toBe("/env/ep.json");
    expect(resolveHookRunnerDaemonIpcEndpoint({ NEXUS_HOME: "/env/home" })).toBe(
      "/env/home/daemon-ipc-endpoint.json",
    );
    expect(resolveHookRunnerDaemonIpcEndpoint({})).toMatch(/\.nexus\/daemon-ipc-endpoint\.json$/);
  });

  it("spawns PersistentProcessRunner with ONLY NEXUS_DAEMON_IPC_ENDPOINT and zero ambient env", async () => {
    const dir = mkdtempSync(join(tmpdir(), "hook-runner-env-"));
    tempDirs.push(dir);
    const dumpPath = join(dir, "child-env.json");
    const scriptPath = join(dir, "probe-runner.mjs");
    writeFileSync(
      scriptPath,
      [
        `import { writeFileSync } from "node:fs";`,
        `import { createInterface } from "node:readline";`,
        `writeFileSync(${JSON.stringify(dumpPath)}, JSON.stringify(process.env));`,
        `const rl = createInterface({ input: process.stdin });`,
        `for await (const line of rl) {`,
        `  if (!line.trim()) continue;`,
        `  const req = JSON.parse(line);`,
        `  process.stdout.write(JSON.stringify({`,
        `    protocol: "nexus.processing/v1",`,
        `    requestId: req.requestId,`,
        `    invocationId: req.invocationId,`,
        `    generation: req.generation,`,
        `    result: { action: "continue" },`,
        `  }) + "\\n");`,
        `}`,
      ].join("\n"),
      "utf8",
    );

    const endpointPath = join(dir, "daemon-ipc-endpoint.json");
    const runner = new PersistentProcessRunner({
      command: [process.execPath, scriptPath],
      generation: "nexus-pact-hook-v1",
      env: { NEXUS_DAEMON_IPC_ENDPOINT: endpointPath },
    });
    try {
      await runner.invoke({
        protocol: "nexus.processing/v1",
        requestId: "req-1",
        invocationId: "inv-1",
        generation: "nexus-pact-hook-v1",
        event: "agent.output",
        binding: { agentId: "a_test", sessionId: "s_test", runtimeId: "r_test" },
        document: { kind: "text", data: { text: "ok" } },
      } as never);
    } finally {
      await runner.close("cancel");
    }

    const childEnv = JSON.parse(readFileSync(dumpPath, "utf8")) as Record<string, string>;
    expect(Object.keys(childEnv)).toEqual(["NEXUS_DAEMON_IPC_ENDPOINT"]);
    expect(childEnv.NEXUS_DAEMON_IPC_ENDPOINT).toBe(endpointPath);
    expect(childEnv.HOME).toBeUndefined();
    expect(childEnv.NEXUS_HOME).toBeUndefined();
  });

  it("attachGatewayHookRecording forwards options.env into hook-runner NEXUS_DAEMON_IPC_ENDPOINT instead of process.env", async () => {
    // Buildbox TMPDIR may have group-writable ancestors. Use the sticky system temp directory on Linux.
    const dir = mkdtempSync(join(process.platform === "linux" ? "/tmp" : tmpdir(), "hook-attach-env-"));
    tempDirs.push(dir);
    const root = join(dir, "recordings");
    mkdirSync(root, { mode: 0o700 });
    const isolatedHome = join(dir, "isolated-nexus-home");
    mkdirSync(isolatedHome, { mode: 0o700 });
    writeFileSync(join(isolatedHome, "nexus.toml"), `[recording]\nroot = ${JSON.stringify(root)}\n`);
    const dumpPath = join(dir, "attach-child-env.json");
    const fakeBin = join(dir, "fake-pact-recorder.mjs");
    writeFileSync(
      fakeBin,
      [
        `#!${process.execPath}`,
        `import { writeFileSync } from "node:fs";`,
        `import { createInterface } from "node:readline";`,
        `const mode = process.argv[2];`,
        `if (mode === "root-fence") {`,
        `  process.stdout.write("ready\\n");`,
        `  process.stdin.resume();`,
        `  process.stdin.on("end", () => process.exit(0));`,
        `} else if (mode === "hook-runner") {`,
        `  writeFileSync(${JSON.stringify(dumpPath)}, JSON.stringify(process.env));`,
        `  const rl = createInterface({ input: process.stdin });`,
        `  for await (const line of rl) {`,
        `    if (!line.trim()) continue;`,
        `    const req = JSON.parse(line);`,
        `    if (req.protocol === "nexus.processing-batch/v1") {`,
        `      process.stdout.write(JSON.stringify({`,
        `        protocol: "nexus.processing-batch/v1",`,
        `        requestId: req.requestId,`,
        `        generation: req.generation,`,
        `        results: req.requests.map((r) => ({`,
        `          protocol: "nexus.processing/v1",`,
        `          requestId: r.requestId,`,
        `          invocationId: r.invocationId,`,
        `          generation: r.generation,`,
        `          result: { action: "continue" },`,
        `        })),`,
        `      }) + "\\n");`,
        `    } else {`,
        `      process.stdout.write(JSON.stringify({`,
        `        protocol: "nexus.processing/v1",`,
        `        requestId: req.requestId,`,
        `        invocationId: req.invocationId,`,
        `        generation: req.generation,`,
        `        ...(req.checkpoint !== undefined ? { checkpoint: req.checkpoint } : {}),`,
        `        result: { action: "continue" },`,
        `      }) + "\\n");`,
        `    }`,
        `  }`,
        `} else {`,
        `  const rl = createInterface({ input: process.stdin });`,
        `  for await (const line of rl) {`,
        `    if (!line.trim()) continue;`,
        `    const req = JSON.parse(line);`,
        `    process.stdout.write(JSON.stringify({ id: req.id, ok: true, result: {} }) + "\\n");`,
        `  }`,
        `}`,
      ].join("\n"),
      "utf8",
    );
    chmodSync(fakeBin, 0o755);

    const pushRelay = await import("../agui/daemonPushRelay.mjs");
    let capturedProbeReady: (() => void) | undefined;
    let capturedRecorderEvent: ((ev: unknown) => void) | undefined;
    let capturedRecorderReady: (() => void) | undefined;
    const spy = vi.spyOn(pushRelay, "sharedDaemonPushConnector").mockReturnValue({
      registerAgentHook: (
        onEvent: (ev: unknown) => void,
        _onError: (e: unknown) => void,
        onReady: () => void,
        purpose?: string,
      ) => {
        if (purpose === "probe") {
          capturedProbeReady = onReady;
        } else {
          capturedRecorderEvent = onEvent;
          capturedRecorderReady = onReady;
        }
        return () => undefined;
      },
    } as never);

    clearRecordingRegistry();
    const server = createServer();
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const attached = attachGatewayHookRecording(server, {
      env: {
        NEXUS_HOME: isolatedHome,
        NEXUS_RECORDING_ENABLED: "1",
        NEXUS_RECORDING_BINARY: fakeBin,
      },
      cursorStore: {
        getCursor: async () => null,
        listCursors: async () => [],
        upsertCursor: async () => undefined,
        recordGap: async (gap: Record<string, unknown>) => ({ id: 1, ...gap }),
        listGaps: async () => [],
        getGapSummary: async () => ({ count: 0, oldestAt: null, newestAt: null }),
      } as never,
    });
    server.emit("listening");

    try {
      await vi.waitFor(() => {
        expect(capturedProbeReady).toBeDefined();
      }, { timeout: 5_000 });
      capturedProbeReady?.();
      await vi.waitFor(() => {
        expect(capturedRecorderEvent).toBeDefined();
      }, { timeout: 5_000 });
      capturedRecorderReady?.();
      capturedRecorderEvent?.({
        protocol: "nexus.agent-hook/v1",
        invocationId: "inv_attach_1",
        binding: { agentId: "a_test", sessionId: "s_test", runtimeId: "r_test" },
        document: { kind: "text", data: { text: "hello" } },
      });

      await vi.waitFor(() => {
        const childEnv = JSON.parse(readFileSync(dumpPath, "utf8")) as Record<string, string>;
        expect(Object.keys(childEnv)).toEqual(["NEXUS_DAEMON_IPC_ENDPOINT"]);
        expect(childEnv.NEXUS_DAEMON_IPC_ENDPOINT).toBe(
          join(isolatedHome, "daemon-ipc-endpoint.json"),
        );
      }, { timeout: 5_000 });
    } finally {
      await attached.stop().catch(() => undefined);
      await new Promise<void>((resolve) => server.close(() => resolve()));
      spy.mockRestore();
      clearRecordingRegistry();
    }
  });
});
