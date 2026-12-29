import { afterEach, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deriveVerifiedRecordingConfig, isContainedPath, readPrivateToken, recordingConfig } from "./config";
import { createDirectRecordingReader } from "./directReader";
import { HotCacheStore } from "./hotCacheSqlite";
import {
  buildWin32InspectScript,
  buildWin32ProtectAndVerifyScript,
  buildWin32ProtectScript,
  collectWin32Ancestors,
  clearWin32WarningsForTests,
  emitWin32Warnings,
  findWin32StrictRoot,
  formatWin32VerdictDetail,
  isValidWindowsNativePath,
  partitionWin32AncestorsAndTargets,
  setWin32SecurityRuntimeForTests,
  type Win32ProtectAndVerifyRequest,
  type Win32ProtectEntry,
  type Win32SecurityRequest,
  type Win32SecurityRuntime,
} from "./windowsPrivateFiles";
import { resolveConfiguredAndroidAppLinks } from "../devices/androidAssetLinks";
import { resolveAccountRuntimeCredentials } from "../im/runtimeCredentials";
import { PersistentProcessRunner } from "../hooks/persistentProcessRunner";

const originalPlatform = Object.getOwnPropertyDescriptor(process, "platform");

function withWin32Platform<T>(
  fn: () => T | Promise<T>,
  runtime?: Win32SecurityRuntime,
): Promise<T> {
  Object.defineProperty(process, "platform", { value: "win32", configurable: true });
  setWin32SecurityRuntimeForTests(
    runtime ?? {
      inspect: () => ({ ok: true }),
      protect: () => ({ ok: true }),
    },
  );
  return Promise.resolve().then(fn).finally(() => {
    setWin32SecurityRuntimeForTests(null);
    if (originalPlatform) Object.defineProperty(process, "platform", originalPlatform);
  });
}

const dirs: string[] = [];
async function makeTempDir(prefix: string): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), prefix));
  dirs.push(dir);
  return dir;
}

afterEach(async () => {
  setWin32SecurityRuntimeForTests(null);
  if (originalPlatform) Object.defineProperty(process, "platform", originalPlatform);
  while (dirs.length) {
    const dir = dirs.pop()!;
    await rm(dir, { recursive: true, force: true });
  }
});

describe("Windows synthesized 0o777/0o666 permissions in Gateway", () => {
  it("recordingConfig and readPrivateToken accept 0o777/0o666 on win32 while refusing symlinks and refusing 0o777/0o666 on POSIX", async () => {
    const base = await makeTempDir("gw-win32-rec-");
    const root = join(base, "recordings");
    const worker = join(base, "worker.exe");
    const tokenFile = join(base, "token.txt");
    await mkdir(root, { mode: 0o777 });
    await chmod(root, 0o777);
    await writeFile(worker, "#!/bin/sh\nexit 0\n");
    await chmod(worker, 0o777);
    await writeFile(tokenFile, "test-secret-token\n");
    await chmod(tokenFile, 0o666);

    const env: NodeJS.ProcessEnv = {
      NEXUS_HOME: base,
      NEXUS_RECORDING_BINARY: worker,
      NEXUS_RECORDING_TOKEN_FILE: tokenFile,
    };

    if (process.platform !== "win32") {
      await expect(recordingConfig(env)).rejects.toThrow("recording_permissions_invalid");
      await expect(readPrivateToken(tokenFile)).rejects.toThrow("recording_permissions_invalid");
    }

    await withWin32Platform(async () => {
      const cfg = await recordingConfig(env);
      expect(cfg?.root).toBe(root);
      expect(cfg?.binary).toBe(worker);
      expect(await readPrivateToken(tokenFile)).toBe("test-secret-token");

      const link = join(base, "root-link");
      await symlink(root, link);
      await writeFile(join(base, "nexus.toml"), `[recording]\nroot = ${JSON.stringify(link)}\n`);
      await expect(recordingConfig(env)).rejects.toThrow(
        "recording_symlink_refused",
      );
    });
  });

  it("resolveConfiguredAndroidAppLinks accepts 0o777/0o666 on win32 and rejects them on POSIX", async () => {
    const base = await makeTempDir("gw-win32-links-");
    const regDir = join(base, "android-app-links.d");
    await mkdir(regDir, { mode: 0o777 });
    await chmod(regDir, 0o777);
    const entryFile = join(regDir, "app.json");
    await writeFile(
      entryFile,
      JSON.stringify([
        {
          packageName: "io.egregore.lens",
          sha256CertFingerprint:
            "90:EF:57:C9:A5:F0:A6:E3:50:9A:82:87:C8:84:4A:71:07:A4:FF:AA:C1:0D:AC:6C:9E:5A:BC:2E:CE:24:41:0D",
        },
      ]),
    );
    await chmod(entryFile, 0o666);

    const opts = { env: { NEXUS_ANDROID_APP_LINKS_DIR: regDir } };
    if (process.platform !== "win32") {
      expect(resolveConfiguredAndroidAppLinks(opts)).toEqual([]);
    }
    await withWin32Platform(() => {
      const entries = resolveConfiguredAndroidAppLinks(opts);
      expect(entries.length).toBe(1);
      expect(entries[0]?.packageName).toBe("io.egregore.lens");
    });
  });

  it("resolveAccountRuntimeCredentials accepts 0o666 credentials file on win32 and rejects on POSIX", async () => {
    const base = await makeTempDir("gw-win32-creds-");
    const credsPath = join(base, "creds.json");
    await writeFile(credsPath, JSON.stringify({ botToken: "tok_123" }));
    await chmod(credsPath, 0o666);

    const account = {
      adapter: "telegram" as const,
      provider: "telegram",
      config: { credentialsFile: credsPath },
    };
    if (process.platform !== "win32") {
      const res = resolveAccountRuntimeCredentials(account);
      expect(res.ok).toBe(false);
      if (!res.ok) expect(res.reason).toBe("credentials_file_insecure");
    }
    await withWin32Platform(() => {
      const res = resolveAccountRuntimeCredentials(account);
      expect(res.ok).toBe(true);
      if (res.ok) expect(res.credentials.botToken).toBe("tok_123");
    });
  });

  it("createDirectRecordingReader accepts 0o777 root and binary on win32 while refusing symlinks and 0o777 on POSIX", async () => {
    const base = await makeTempDir("gw-win32-direct-");
    const root = join(base, "recordings");
    const worker = join(base, "worker.exe");
    await mkdir(root, { mode: 0o777 });
    await chmod(root, 0o777);
    await writeFile(worker, "#!/bin/sh\nexit 0\n");
    await chmod(worker, 0o777);

    const cfg = {
      python: "",
      binary: worker,
      root,
      gatewayUrl: "http://127.0.0.1:4100",
    };
    const dest = { identity: "test-gw", generation: "gen-1" };
    const health = (binding: { gateway: string; agentId: string; sessionId: string }) => ({
      binding,
      state: "active" as const,
      error: null,
    });

    if (process.platform !== "win32") {
      await expect(
        createDirectRecordingReader(cfg, dest, health, { mode: "hook" }),
      ).rejects.toThrow("recording_configuration_invalid");
    }

    await withWin32Platform(async () => {
      const reader = await createDirectRecordingReader(cfg, dest, health, { mode: "hook" });
      await reader.close();

      const link = join(base, "root-link");
      await symlink(root, link);
      await expect(
        createDirectRecordingReader({ ...cfg, root: link }, dest, health, { mode: "hook" }),
      ).rejects.toThrow("recording_configuration_invalid");
    });
  });

  it("discoverPluginRecorderBinary verifies bundled pact-recorder plugin with 0o777 dirs and OS path separator on win32", async () => {
    const nexusHome = await makeTempDir("gw-win32-plugin-");
    const pluginsDir = join(nexusHome, "plugins");
    const installDir = join(pluginsDir, "pact-recorder");
    const binDir = join(installDir, "bin");
    const binPath = join(binDir, "nexus-pact-recorder.exe");
    await mkdir(binDir, { recursive: true, mode: 0o777 });
    await chmod(nexusHome, 0o777);
    await chmod(pluginsDir, 0o777);
    await chmod(installDir, 0o777);
    await chmod(binDir, 0o777);
    const binContent = "#!/bin/sh\nexit 0\n";
    await writeFile(binPath, binContent);
    await chmod(binPath, 0o777);
    const sha = createHash("sha256").update(binContent).digest("hex");
    await writeFile(
      join(pluginsDir, "registry.json"),
      JSON.stringify({
        plugins: {
          "pact-recorder": {
            state: "enabled",
            installDir,
            manifest: {
              binary: "bin/nexus-pact-recorder.exe",
              capabilities: ["recording.pact"],
              files: { "bin/nexus-pact-recorder.exe": sha },
            },
          },
        },
      }),
    );

    await withWin32Platform(async () => {
      const cfg = await recordingConfig({ NEXUS_HOME: nexusHome });
      expect(cfg?.binary).toBe(binPath);
      expect(isContainedPath("C:\\Users\\user\\.nexus\\plugins\\pact-recorder", "C:\\Users\\user\\.nexus\\plugins", "\\")).toBe(true);
      expect(isContainedPath("C:\\Users\\user\\.nexus\\plugins-evil", "C:\\Users\\user\\.nexus\\plugins", "\\")).toBe(false);

      // Windows discovery also falls back to USERPROFILE when NEXUS_HOME and HOME are unset.
      const profileRoot = await makeTempDir("gw-win32-profile-");
      const profileNexus = join(profileRoot, ".nexus");
      const profilePlugins = join(profileNexus, "plugins");
      const profileInstall = join(profilePlugins, "pact-recorder");
      const profileBinDir = join(profileInstall, "bin");
      const profileBin = join(profileBinDir, "nexus-pact-recorder.exe");
      await mkdir(profileBinDir, { recursive: true });
      await writeFile(profileBin, binContent);
      await chmod(profileBin, 0o755);
      await writeFile(
        join(profilePlugins, "registry.json"),
        JSON.stringify({
          plugins: {
            "pact-recorder": {
              state: "enabled",
              installDir: profileInstall,
              manifest: {
                binary: "bin/nexus-pact-recorder.exe",
                capabilities: ["recording.pact"],
                files: { "bin/nexus-pact-recorder.exe": sha },
              },
            },
          },
        }),
      );
      const profileCfg = await recordingConfig({ USERPROFILE: profileRoot });
      expect(profileCfg?.binary).toBe(profileBin);
      expect(profileCfg?.root).toBe(join(profileNexus, "recordings"));
    });
  });

  it("PersistentProcessRunner accepts win32 platform without throwing invalid_request", async () => {
    await withWin32Platform(async () => {
      const runner = new PersistentProcessRunner({
        command: [process.execPath, "-e", "process.stdin.resume()"],
        generation: "win32-test-gen",
      });
      await runner.close("cancel");
    });
  });

  it("Windows recording security verifies NTFS owner/DACL and protects HotCache and recording paths fail-closed", async () => {
    const base = await makeTempDir("gw-win32-acl-");
    const hotCacheDir = join(base, "hotcache");
    const recRoot = join(base, "recordings");
    const worker = join(base, "worker.exe");
    const tokenFile = join(base, "token.txt");
    await writeFile(worker, "#!/bin/sh\nexit 0\n");
    await chmod(worker, 0o755);
    await writeFile(tokenFile, "secret-token\n");

    const inspected: Win32SecurityRequest[] = [];
    const protectedEntries: Win32ProtectEntry[] = [];

    // 1. HotCacheStore on win32 protects newly created root dir and SQLite files, verifies them,
    // and reuses the verified chunk identity across repeated read-only opens without re-spawning PowerShell.
    let inspectCountBeforeSecondRead = 0;
    let inspectCountAfterSecondRead = 0;
    await withWin32Platform(
      async () => {
        const store = new HotCacheStore({ rootDir: hotCacheDir });
        store.append({
          laneKey: JSON.stringify(["agent-1", "session-1"]),
          eventKind: "text",
          invocationId: "inv-1",
          payload: { text: "hello" },
        });
        const ro = store.openReadOnlyChunk(store.activeChunkId);
        store.closeReadOnlyChunk(store.activeChunkId, ro);
        inspectCountBeforeSecondRead = inspected.length;
        const roAgain = store.openReadOnlyChunk(store.activeChunkId);
        store.closeReadOnlyChunk(store.activeChunkId, roAgain);
        inspectCountAfterSecondRead = inspected.length;
        await store.close();
      },
      {
        inspect: (req) => {
          inspected.push(req);
          return { ok: true };
        },
        protect: (entries) => {
          protectedEntries.push(...entries);
          return { ok: true };
        },
      },
    );

    expect(inspectCountAfterSecondRead).toBe(inspectCountBeforeSecondRead);

    expect(protectedEntries.some((e) => e.path === hotCacheDir && e.isDir)).toBe(true);
    expect(protectedEntries.some((e) => !e.isDir && e.path.startsWith(hotCacheDir))).toBe(true);
    expect(inspected.some((req) => req.targets.some((t) => t.path === hotCacheDir && t.privateLeaf))).toBe(true);

    // 2. Existing HotCache dir with broad DACL fails closed on win32.
    await withWin32Platform(
      async () => {
        expect(() => new HotCacheStore({ rootDir: hotCacheDir })).toThrow(
          "recording_hotcache_permissions_invalid",
        );
      },
      {
        inspect: (req) => {
          const hit = req.targets.find((t) => t.path === hotCacheDir && t.privateLeaf);
          if (hit) return { ok: false, reason: "untrusted_ace", path: hotCacheDir, isAncestor: false };
          return { ok: true };
        },
        protect: () => ({ ok: true }),
      },
    );

    // 3. HotCache protect failure fails closed on win32.
    await withWin32Platform(
      async () => {
        expect(() => new HotCacheStore({ rootDir: join(base, "hotcache-protect-fail") })).toThrow(
          "recording_hotcache_permissions_invalid",
        );
      },
      {
        inspect: () => ({ ok: true }),
        protect: () => ({ ok: false, reason: "security_error" }),
      },
    );

    // 4. recordingConfig creates missing root with Windows ACL protection and fails closed on bad owner / untrusted ACE / reparse point.
    const configProtected: Win32ProtectEntry[] = [];
    await withWin32Platform(
      async () => {
        const cfg = await recordingConfig({
          NEXUS_HOME: base,
          NEXUS_RECORDING_BINARY: worker,
          NEXUS_RECORDING_TOKEN_FILE: tokenFile,
        });
        expect(cfg?.root).toBe(recRoot);
      },
      {
        inspect: () => ({ ok: true }),
        protect: (entries) => {
          configProtected.push(...entries);
          return { ok: true };
        },
      },
    );
    expect(configProtected).toEqual([{ path: recRoot, isDir: true }]);

    await withWin32Platform(
      async () => {
        await expect(
          recordingConfig({ NEXUS_HOME: base, NEXUS_RECORDING_BINARY: worker }),
        ).rejects.toThrow("recording_path_owner_invalid");
      },
      {
        inspect: (req) => {
          if (req.targets.some((t) => t.path === recRoot)) {
            return { ok: false, reason: "bad_owner", path: recRoot, isAncestor: false };
          }
          return { ok: true };
        },
        protect: () => ({ ok: true }),
      },
    );

    await withWin32Platform(
      async () => {
        await expect(
          recordingConfig({ NEXUS_HOME: base, NEXUS_RECORDING_BINARY: worker }),
        ).rejects.toThrow("recording_permissions_invalid");
      },
      {
        inspect: (req) => {
          if (req.targets.some((t) => t.path === recRoot)) {
            return { ok: false, reason: "untrusted_ace", path: recRoot, isAncestor: false };
          }
          return { ok: true };
        },
        protect: () => ({ ok: true }),
      },
    );

    await withWin32Platform(
      async () => {
        await expect(
          recordingConfig({ NEXUS_HOME: base, NEXUS_RECORDING_BINARY: worker }),
        ).rejects.toThrow("recording_symlink_refused");
      },
      {
        inspect: (req) => {
          if (req.targets.some((t) => t.path === recRoot)) {
            return { ok: false, reason: "reparse_point", path: recRoot, isAncestor: false };
          }
          return { ok: true };
        },
        protect: () => ({ ok: true }),
      },
    );

    // 5. createDirectRecordingReader fails closed when Windows ACL check fails.
    await withWin32Platform(
      async () => {
        await expect(
          createDirectRecordingReader(
            { python: "", binary: worker, root: recRoot, gatewayUrl: "http://127.0.0.1:4100" },
            { identity: "test-gw", generation: "gen-1" },
            (binding) => ({ binding, state: "active" as const, error: null }),
            { mode: "hook" },
          ),
        ).rejects.toThrow("recording_configuration_invalid");
      },
      {
        inspect: () => ({ ok: false, reason: "null_dacl" }),
        protect: () => ({ ok: true }),
      },
    );

    // 6. Verify PowerShell script masks, ancestor splitting, and path validation contracts.
    const inspectScript = buildWin32InspectScript();
    expect(inspectScript).toContain("F00D007F");
    expect(inspectScript).toContain("500D0046");
    expect(inspectScript).toContain("500D0042");
    expect(inspectScript).toContain("ReparsePoint");
    expect(inspectScript).toContain("DiscretionaryAclPresent");
    expect(inspectScript).toContain("InheritOnly");
    expect(inspectScript).toContain("-is [System.Array]");
    expect(inspectScript).toContain(
      "$ownerOk = ($fileOwner -eq $userSid) -or ($fileOwner -eq $ownerSid) -or ($fileOwner -eq $systemSid) -or ($fileOwner -eq $adminsSid)",
    );
    const protectScript = buildWin32ProtectScript();
    expect(protectScript).toContain("D:P(A;OICI;FA;;;$userSid)(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)");
    expect(protectScript).toContain("D:P(A;;FA;;;$userSid)(A;;FA;;;SY)(A;;FA;;;BA)");
    expect(protectScript).toContain("ReparsePoint");
    expect(protectScript).not.toContain("@($rawReq | ConvertFrom-Json)");
    expect(protectScript).toContain("-is [System.Array]");
    expect(protectScript).not.toContain("Set-Acl");
    expect(protectScript).toContain("[System.Security.AccessControl.AccessControlSections]::Access");
    expect(protectScript).toContain("[System.IO.Directory]::SetAccessControl($p, $sec)");
    expect(protectScript).toContain("[System.IO.File]::SetAccessControl($p, $sec)");
    expect(collectWin32Ancestors("C:\\Users\\operator\\.nexus\\gateway\\hotcache")).toEqual([
      { path: "C:\\", isRoot: true },
      { path: "C:\\Users", isRoot: false },
      { path: "C:\\Users\\operator", isRoot: false },
      { path: "C:\\Users\\operator\\.nexus", isRoot: false },
      { path: "C:\\Users\\operator\\.nexus\\gateway", isRoot: false },
    ]);
    expect(isValidWindowsNativePath("C:\\Users\\operator\\.nexus\\recordings")).toBe(true);
    expect(isValidWindowsNativePath("C:\\Users\\operator\\file.txt:ads")).toBe(false);
    expect(isValidWindowsNativePath("/tmp/not-windows")).toBe(false);

    const combinedScript = buildWin32ProtectAndVerifyScript();
    expect(combinedScript).toContain("F00D007F");
    expect(combinedScript).toContain("500D0046");
    expect(combinedScript).toContain("500D0042");
    expect(combinedScript).toContain("ReparsePoint");
    expect(combinedScript).toContain("DiscretionaryAclPresent");
    expect(combinedScript).toContain("-is [System.Array]");
    expect(combinedScript).not.toContain("Set-Acl");
    expect(combinedScript).toContain("[System.Security.AccessControl.AccessControlSections]::Access");
    expect(combinedScript).toContain("[System.IO.Directory]::SetAccessControl($p, $sec)");
    expect(combinedScript).toContain("[System.IO.File]::SetAccessControl($p, $sec)");
    expect(combinedScript.indexOf("$req.ancestors")).toBeLessThan(combinedScript.indexOf("$req.protect"));
    expect(combinedScript.indexOf("$req.protect")).toBeLessThan(combinedScript.indexOf("$req.targets"));
  });

  it("batches Windows startup ACL protection and verification to at most 2 PowerShell calls per subsystem without duplicate checks", async () => {
    const base = await makeTempDir("gw-win32-batched-");
    const hotCacheDir = join(base, "hotcache");
    const nexusHome = join(base, "nexus-home");
    const pluginDir = join(nexusHome, "plugins", "pact-recorder");
    await mkdir(pluginDir, { recursive: true });
    const binaryPath = join(pluginDir, "nexus-pact-recorder.exe");
    const binaryBytes = Buffer.from("#!/bin/sh\nexit 0\n");
    await writeFile(binaryPath, binaryBytes);
    await chmod(binaryPath, 0o755);
    const binarySha = createHash("sha256").update(binaryBytes).digest("hex");
    await writeFile(
      join(nexusHome, "plugins", "registry.json"),
      JSON.stringify({
        plugins: {
          "pact-recorder": {
            state: "enabled",
            installDir: pluginDir,
            manifest: {
              binary: "nexus-pact-recorder.exe",
              capabilities: ["recording.pact"],
              files: { "nexus-pact-recorder.exe": binarySha },
            },
          },
        },
      }),
    );

    const hotCacheCalls: Array<{ kind: "inspect" | "protect" | "protectAndVerify"; req: unknown }> = [];
    const hotCacheRuntime: Win32SecurityRuntime = {
      inspect: (req) => {
        hotCacheCalls.push({ kind: "inspect", req });
        return { ok: true };
      },
      protect: (entries) => {
        hotCacheCalls.push({ kind: "protect", req: entries });
        return { ok: true };
      },
      protectAndVerify: (req) => {
        hotCacheCalls.push({ kind: "protectAndVerify", req });
        return { ok: true };
      },
    };

    // Fresh HotCacheStore start: Call 1 verifies deepest existing ancestor; Call 2 protects + verifies rootDir + SQLite files.
    await withWin32Platform(async () => {
      const store = new HotCacheStore({ rootDir: hotCacheDir });
      await store.close();
    }, hotCacheRuntime);
    expect(hotCacheCalls.length).toBe(2);
    expect(hotCacheCalls[0]!.kind).toBe("inspect");
    expect(hotCacheCalls[1]!.kind).toBe("protectAndVerify");
    const hcCombined = hotCacheCalls[1]!.req as Win32ProtectAndVerifyRequest;
    expect(hcCombined.protect.some((e) => e.path === hotCacheDir && e.isDir)).toBe(true);
    expect(hcCombined.targets.some((t) => t.path === hotCacheDir && t.privateLeaf)).toBe(true);
    expect(hcCombined.ancestors.some((a) => a.path === hotCacheDir)).toBe(false);

    // Reopening existing HotCacheStore: Call 1 verifies rootDir + existing files; Call 2 protects + verifies active files.
    hotCacheCalls.length = 0;
    await withWin32Platform(async () => {
      const store = new HotCacheStore({ rootDir: hotCacheDir });
      await store.close();
    }, hotCacheRuntime);
    expect(hotCacheCalls.length).toBe(2);
    expect(hotCacheCalls[0]!.kind).toBe("inspect");
    expect(hotCacheCalls[1]!.kind).toBe("protectAndVerify");

    // Recording startup (discovery + recordings + recordings/hooks + direct reader): at most 2 calls total, zero duplicate checks.
    const recCalls: Array<{ kind: "inspect" | "protect" | "protectAndVerify"; req: unknown }> = [];
    const recRuntime: Win32SecurityRuntime = {
      inspect: (req) => {
        recCalls.push({ kind: "inspect", req });
        return { ok: true };
      },
      protect: (entries) => {
        recCalls.push({ kind: "protect", req: entries });
        return { ok: true };
      },
      protectAndVerify: (req) => {
        recCalls.push({ kind: "protectAndVerify", req });
        return { ok: true };
      },
    };
    await withWin32Platform(async () => {
      const cfg = await recordingConfig({ NEXUS_HOME: nexusHome }, { ensureSubdirs: ["hooks"] });
      expect(cfg).not.toBeNull();
      const hookCfg = deriveVerifiedRecordingConfig(cfg!, {
        root: join(cfg!.root, "hooks"),
        gatewayUrl: "http://127.0.0.1:4100",
      });
      const reader = await createDirectRecordingReader(
        hookCfg,
        { identity: "test-gw", generation: "gen-1" },
        (binding) => ({ binding, state: "active" as const, error: null }),
        { mode: "hook" },
      );
      await reader.close();
    }, recRuntime);
    expect(recCalls.length).toBe(2);
    expect(recCalls[0]!.kind).toBe("inspect");
    expect(recCalls[1]!.kind).toBe("protectAndVerify");
    const preReq = recCalls[0]!.req as Win32SecurityRequest;
    const binMatches = preReq.targets.filter((t) => t.path === binaryPath);
    expect(binMatches).toHaveLength(1);
    const postReq = recCalls[1]!.req as Win32ProtectAndVerifyRequest;
    expect(postReq.protect.map((e) => e.path)).toEqual([
      join(nexusHome, "recordings"),
      join(nexusHome, "recordings", "hooks"),
    ]);
    expect(postReq.targets.map((t) => t.path)).toEqual([
      join(nexusHome, "recordings"),
      join(nexusHome, "recordings", "hooks"),
    ]);
  });

  it("warns once on third-party ACEs above .nexus, keeps .nexus strict, refuses swap/junction and unknown ACEs inside .nexus, and logs refusal details", async () => {
    const targetFile = "C:\\Users\\operator\\.nexus\\gateway\\hotcache\\stream.db";
    expect(findWin32StrictRoot(targetFile, null)).toBe("C:\\Users\\operator\\.nexus");
    expect(
      findWin32StrictRoot(
        "C:\\Users\\operator\\custom-home\\gateway\\hotcache\\stream.db",
        "C:\\Users\\operator\\custom-home",
      ),
    ).toBe("C:\\Users\\operator\\custom-home");

    const partitioned = partitionWin32AncestorsAndTargets([
      { path: targetFile, isDir: false, privateLeaf: true },
    ], { nexusHome: null, userProfile: "C:\\Users\\operator" });
    expect(partitioned.ancestors).toEqual([
      { path: "C:\\", isRoot: true, externalAncestor: true },
      { path: "C:\\Users", isRoot: false, externalAncestor: true },
      { path: "C:\\Users\\operator", isRoot: false, externalAncestor: true },
    ]);
    // .nexus itself and every directory below it stay in the strict target set even when opening only a file below it.
    expect(partitioned.targets).toEqual([
      { path: "C:\\Users\\operator\\.nexus", isDir: true, privateLeaf: true },
      { path: "C:\\Users\\operator\\.nexus\\gateway", isDir: true, privateLeaf: true },
      { path: "C:\\Users\\operator\\.nexus\\gateway\\hotcache", isDir: true, privateLeaf: true },
      { path: targetFile, isDir: false, privateLeaf: true },
    ]);

    // Non-private bundled executable under USERPROFILE treats home/parents as external ancestors.
    const bundledExe = "C:\\Users\\operator\\AppData\\Local\\Programs\\App\\recorder.exe";
    const binPart = partitionWin32AncestorsAndTargets([
      { path: bundledExe, isDir: false, privateLeaf: false },
    ], { nexusHome: null, userProfile: "C:\\Users\\operator" });
    expect(binPart.ancestors.find((a) => a.path === "C:\\Users\\operator")?.externalAncestor).toBe(true);
    expect(binPart.ancestors.find((a) => a.path === "C:\\Users\\operator\\AppData")?.externalAncestor).toBe(false);

    // PowerShell script keeps reparse/dir/owner/null_dacl checks on external ancestors, warns on extra/object/unknown ACEs above .nexus, and refuses them inside .nexus.
    const inspectScript = buildWin32InspectScript();
    expect(inspectScript).toContain("[bool]$externalAncestor = $false");
    expect(inspectScript).toContain("-externalAncestor ([bool]$a.externalAncestor)");
    expect(inspectScript).toContain("-externalAncestor $false");
    expect(inspectScript).toContain("$warnings.Add(");
    expect(inspectScript).toContain("reason = 'unsupported_ace'");
    expect(inspectScript).toContain("reason = 'object_ace'");

    // Deduplicated warning emission for unresolvable SID full control + inheritance (0x001F01FF) and group write+delete (0x00110116).
    const stderrLines: string[] = [];
    const origError = console.error;
    clearWin32WarningsForTests();
    console.error = (...args: unknown[]) => { stderrLines.push(args.map(String).join(" ")); };
    try {
      emitWin32Warnings([
        { path: "C:\\Users\\operator", reason: "untrusted_ace", sid: "S-1-5-21-1-2-3-1002", maskHex: "0x001F01FF" },
        { path: "C:\\Users\\operator", reason: "untrusted_ace", sid: "S-1-5-21-1-2-3-1002", maskHex: "0x001F01FF" },
        { path: "C:\\Users\\operator", reason: "untrusted_ace", sid: "S-1-5-21-1-2-3-1005", maskHex: "0x00110116" },
      ]);
      // Clean / read-only home produces zero warnings.
      emitWin32Warnings([]);
    } finally {
      console.error = origError;
      clearWin32WarningsForTests();
    }
    expect(stderrLines).toHaveLength(2);
    expect(JSON.parse(stderrLines[0]!)).toMatchObject({
      level: "warn",
      event: "win32_ancestor_ace_ignored",
      path: "C:\\Users\\operator",
      sid: "S-1-5-21-1-2-3-1002",
      mask: "0x001F01FF",
      reason: "untrusted_ace",
    });

    // Refusal detail includes reason, path, SID, and mask for swap (foreign owner / junction) and untrusted ACE inside .nexus.
    expect(
      formatWin32VerdictDetail({
        ok: false,
        reason: "bad_owner",
        path: "C:\\Users\\operator\\.nexus",
        sid: "S-1-5-21-9-9-9-1009",
      }),
    ).toBe("bad_owner path=C:\\Users\\operator\\.nexus sid=S-1-5-21-9-9-9-1009");
    expect(
      formatWin32VerdictDetail({
        ok: false,
        reason: "reparse_point",
        path: "C:\\Users\\operator\\.nexus",
      }),
    ).toBe("reparse_point path=C:\\Users\\operator\\.nexus");

    const base = await makeTempDir("gw-win32-swap-");
    const nexusDir = join(base, ".nexus");
    const hotCacheDir = join(nexusDir, "gateway", "hotcache");
    await mkdir(hotCacheDir, { recursive: true });
    for (const verdict of [
      { ok: false, reason: "bad_owner", path: nexusDir, isAncestor: false, sid: "S-1-5-21-9-9-9-1009" },
      { ok: false, reason: "reparse_point", path: nexusDir, isAncestor: false },
      { ok: false, reason: "untrusted_ace", path: nexusDir, isAncestor: false, sid: "S-1-5-21-1-2-3-1002", maskHex: "0x001F01FF" },
      { ok: false, reason: "unsupported_ace", path: nexusDir, isAncestor: false, aceType: "SystemAudit" },
    ]) {
      const refusalLines: string[] = [];
      const savedErr = console.error;
      console.error = (...args: unknown[]) => { refusalLines.push(args.map(String).join(" ")); };
      try {
        await withWin32Platform(() => {
          expect(() => new HotCacheStore({ rootDir: hotCacheDir })).toThrow(
            new RegExp(`recording_hotcache_permissions_invalid: ${verdict.reason}.*${verdict.path.replace(/[\\^$.*+?()[\]{}|]/g, "\\$&")}`),
          );
        }, {
          inspect: (req) => {
            expect(req.targets.some((t) => t.path === nexusDir && t.privateLeaf === true)).toBe(true);
            return verdict;
          },
          protect: () => ({ ok: true }),
        });
      } finally {
        console.error = savedErr;
      }
      expect(refusalLines.some((l) => l.includes(`"reason":"${verdict.reason}"`))).toBe(true);
    }
  });

  it("enforces shared cross-repo Win32 ACL vectors: nested NEXUS_HOME picks outermost .nexus, raw null DACL precedes CommonSecurityDescriptor, and preCheckTargets runs before SetAccessControl", async () => {
    // 1. Nested NEXUS_HOME under `.nexus` chooses outermost `.nexus` (never demotes `.nexus` to external).
    const nestedTarget = "C:\\Users\\Me\\.nexus\\profile\\control\\auth";
    const nestedHome = "C:\\Users\\Me\\.nexus\\profile";
    expect(findWin32StrictRoot(nestedTarget, nestedHome)).toBe("C:\\Users\\Me\\.nexus");
    const nestedPart = partitionWin32AncestorsAndTargets(
      [{ path: nestedTarget, isDir: false, privateLeaf: true }],
      { nexusHome: nestedHome, userProfile: "C:\\Users\\Me" },
    );
    expect(nestedPart.ancestors).toEqual([
      { path: "C:\\", isRoot: true, externalAncestor: true },
      { path: "C:\\Users", isRoot: false, externalAncestor: true },
      { path: "C:\\Users\\Me", isRoot: false, externalAncestor: true },
    ]);
    expect(nestedPart.targets.map((t) => t.path)).toEqual([
      "C:\\Users\\Me\\.nexus",
      "C:\\Users\\Me\\.nexus\\profile",
      "C:\\Users\\Me\\.nexus\\profile\\control",
      nestedTarget,
    ]);

    // 2. RawSecurityDescriptor null-DACL check MUST appear before CommonSecurityDescriptor normalization.
    for (const script of [buildWin32InspectScript(), buildWin32ProtectAndVerifyScript()]) {
      const rawIdx = script.indexOf("RawSecurityDescriptor");
      const commonIdx = script.indexOf("CommonSecurityDescriptor");
      expect(rawIdx).toBeGreaterThan(-1);
      expect(commonIdx).toBeGreaterThan(rawIdx);
    }

    // 3. Protect-and-verify script checks existing private parents (preCheckTargets) BEFORE SetAccessControl.
    const combinedScript = buildWin32ProtectAndVerifyScript();
    expect(combinedScript.indexOf("$req.ancestors")).toBeLessThan(combinedScript.indexOf("$req.preCheckTargets"));
    expect(combinedScript.indexOf("$req.preCheckTargets")).toBeLessThan(combinedScript.indexOf("$req.protect"));
    expect(combinedScript.indexOf("$req.protect")).toBeLessThan(combinedScript.indexOf("$req.targets"));

    // 4. Fallback runtime refuses BEFORE calling protect() if an existing private parent (.nexus) fails.
    const base = await makeTempDir("gw-win32-precheck-");
    const nexusDir = join(base, ".nexus");
    const newChild = join(nexusDir, "gateway", "hotcache");
    await mkdir(newChild, { recursive: true });
    let protectCalled = false;
    await withWin32Platform(() => {
      const err = (() => {
        try {
          new HotCacheStore({ rootDir: newChild });
          return null;
        } catch (e) {
          return e;
        }
      })();
      expect(err).toBeTruthy();
      expect(String((err as Error).message)).toContain("recording_hotcache_permissions_invalid");
      expect(String((err as Error).message)).toContain("bad_owner");
      expect(protectCalled).toBe(false);
    }, {
      inspect: (req) => {
        if (req.targets.some((t) => t.path === nexusDir)) {
          return { ok: false, reason: "bad_owner", path: nexusDir, isAncestor: false };
        }
        return { ok: true };
      },
      protect: () => {
        protectCalled = true;
        return { ok: true };
      },
    });
  });

  it("HotCacheStore creates and protects a missing root directory on win32", async () => {
    const base = await makeTempDir("gw-win32-missing-root-");
    const rootDir = join(base, "hotcache");
    const protectedDirs: Win32ProtectEntry[] = [];
    await withWin32Platform(async () => {
      const store = new HotCacheStore({ rootDir });
      await store.close();
      expect(protectedDirs).toContainEqual({ path: rootDir, isDir: true });
    }, {
      inspect: () => ({ ok: true }),
      protect: (entries) => {
        protectedDirs.push(...entries);
        return { ok: true };
      },
    });
  });
});
