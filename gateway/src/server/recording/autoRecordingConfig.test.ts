// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { chmod, lstat, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:http";
import { recorderOwnsAgentHook, recordingConfig, recordingDisabledReason } from "./config";
import { attachGatewayRecording } from "./service";

const roots: string[] = [];
afterEach(async () => {
  await Promise.all(roots.splice(0).map(p => rm(p, { recursive: true, force: true })));
});

describe("bundled recording-worker auto-discovery and disabled diagnostics", () => {
  it("auto-discovers bundled recording-worker/bin/python and creates 0700 NEXUS_HOME/recordings", async () => {
    const base = await mkdtemp(join(tmpdir(), "t1701-recording-"));
    roots.push(base);
    await chmod(base, 0o755);

    const nexusHome = join(base, "nexus-home");
    await mkdir(nexusHome, { mode: 0o700 });
    const bundleRoot = join(base, "release-runtime");
    const workerBinDir = join(bundleRoot, "recording-worker", "bin");
    await mkdir(workerBinDir, { recursive: true });
    await chmod(bundleRoot, 0o755);
    await chmod(join(bundleRoot, "recording-worker"), 0o755);
    await chmod(workerBinDir, 0o755);
    const workerPython = join(workerBinDir, "python");
    await writeFile(workerPython, "#!/bin/sh\nexit 0\n", { mode: 0o755 });

    expect(await recorderOwnsAgentHook(nexusHome, { NEXUS_RECORDING_BUNDLE_ROOT: bundleRoot })).toBe(true);
    expect(
      await recorderOwnsAgentHook(nexusHome, {
        NEXUS_RECORDING_BUNDLE_ROOT: bundleRoot,
        NEXUS_DAEMON_PACT_RECORDER: "1",
      }),
    ).toBe(false);
    await expect(lstat(join(nexusHome, "recordings"))).rejects.toMatchObject({ code: "ENOENT" });
    const cfg = await recordingConfig({
      NEXUS_HOME: nexusHome,
      NEXUS_RECORDING_BUNDLE_ROOT: bundleRoot,
    });
    expect(cfg).toEqual({
      python: workerPython,
      root: join(nexusHome, "recordings"),
    });
    const stat = await lstat(join(nexusHome, "recordings"));
    expect(stat.isDirectory()).toBe(true);
    if (process.platform !== "win32") {
      expect(stat.mode & 0o777).toBe(0o700);
    }

    // Explicit kill switch disables auto-discovery cleanly.
    const disabledEnv = {
      NEXUS_HOME: nexusHome,
      NEXUS_RECORDING_BUNDLE_ROOT: bundleRoot,
      NEXUS_RECORDING_ENABLED: "0",
    };
    expect(await recorderOwnsAgentHook(nexusHome, disabledEnv)).toBe(false);
    expect(await recordingConfig(disabledEnv)).toBeNull();
    expect(recordingDisabledReason(disabledEnv)).toBe("explicitly_disabled");
    await writeFile(join(nexusHome, "nexus.toml"), `[recording]\nroot = ${JSON.stringify(cfg!.root)}\n`);
    expect(await recorderOwnsAgentHook(nexusHome, {})).toBe(false);
    await writeFile(join(nexusHome, "nexus.toml"), "[recording]\nenabled = false\n");
    expect(await recorderOwnsAgentHook(nexusHome, { NEXUS_RECORDING_PYTHON: workerPython })).toBe(false);
    expect(await recordingConfig({ NEXUS_HOME: nexusHome, NEXUS_RECORDING_PYTHON: workerPython })).toBeNull();
  });

  it("auto-discovers recording-worker under NEXUS_HOME/runtime/recording-worker/bin/python", async () => {
    const base = await mkdtemp(join(tmpdir(), "t1701-home-worker-"));
    roots.push(base);
    await chmod(base, 0o755);

    const nexusHome = join(base, "nexus-home");
    const workerBinDir = join(nexusHome, "runtime", "recording-worker", "bin");
    await mkdir(workerBinDir, { recursive: true });
    await chmod(nexusHome, 0o700);
    await chmod(join(nexusHome, "runtime"), 0o700);
    await chmod(join(nexusHome, "runtime", "recording-worker"), 0o700);
    await chmod(workerBinDir, 0o700);
    const workerPython = join(workerBinDir, "python");
    await writeFile(workerPython, "#!/bin/sh\nexit 0\n", { mode: 0o700 });

    const cfg = await recordingConfig({ NEXUS_HOME: nexusHome });
    expect(cfg).toEqual({
      python: workerPython,
      root: join(nexusHome, "recordings"),
    });
  });

  it("logs an explicit diagnostic instead of silently disabling when no worker is configured", async () => {
    const stderrSpy = vi.spyOn(process.stderr, "write").mockImplementation(() => true);
    const server = createServer((_req, res) => res.end("ok"));
    try {
      await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
      const handle = attachGatewayRecording(server, { env: {} });
      await new Promise(resolve => setTimeout(resolve, 25));
      await handle.stop();
      expect(stderrSpy).toHaveBeenCalledWith(
        expect.stringContaining("[gateway:recording] recording disabled (recording_worker_not_found)"),
      );
    } finally {
      stderrSpy.mockRestore();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });
});
