import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  AccountLoginManager,
  WINDOWS_BROWSER_CAPTURE_CMD,
  buildScrubbedLoginEnv,
  createBrowserCaptureShim,
  extractSafeSignInUrl,
  resolveHarnessBinary,
} from "./loginManager";
import { scrubbedPluginEnv, type AccountsProviderPort } from "./provider";

const ADDRESS =
  "https://accounts.example.test/o/oauth2/auth?client_id=x&redirect_uri=http%3A%2F%2Flocalhost%3A9%2Fcb&state=a%2Bb";

describe("account sign-in that ends without success", () => {
  let dir = "";
  let manager: AccountLoginManager | undefined;
  afterEach(async () => {
    await manager?.disposeAll();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  async function start(ending: string) {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "sign-in-end-"));
    const agy = path.join(dir, "agy");
    // The address arrives in two pieces; the ending waits for the file "go".
    fs.writeFileSync(
      agy,
      `#!/bin/sh\nprintf '%s' '${ADDRESS.slice(0, 70)}'\nsleep 0.3\nprintf '%s\\n' '${ADDRESS.slice(70)}'\nwhile [ ! -f '${dir}/go' ]; do sleep 0.05; done\n${ending}\n`,
      { mode: 0o755 },
    );
    const account = { id: "acc_1", label: "work", authRevision: 1, status: "pending_signin" };
    const provider = {
      prepareLogin: async () => ({
        account,
        created: false,
        profileMode: "isolated",
        envOverrides: { HOME: dir },
        envUnset: [],
        hostHome: dir,
      }),
      completeLogin: async () => {
        throw new Error("probe failed: You signed in as a@example.test");
      },
      abortPendingLogin: async () => ({ purged: false }),
    } as unknown as AccountsProviderPort;
    manager = new AccountLoginManager({
      env: { PATH: process.env.PATH, NEXUS_ACCOUNTS_AGY_BIN: agy },
    });
    return manager.start(provider, { harness: "antigravity", accountId: "acc_1" });
  }

  async function finish(loginId: string) {
    fs.writeFileSync(path.join(dir, "go"), "");
    for (let i = 0; i < 100; i += 1) {
      const status = await manager!.getStatus(loginId);
      if (status.state !== "pending") return status;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    throw new Error("sign-in did not end");
  }

  it("offers the unchanged address while it is open and says when it was declined", async () => {
    const started = await start("echo 'Error: access_denied' >&2; exit 1");
    expect(started.url).toBe(ADDRESS);
    expect((await manager!.getStatus(started.loginId)).url).toBe(ADDRESS);
    const ended = await finish(started.loginId);
    expect(ended.state).toBe("failed");
    expect(ended.error).toBe(
      "The Antigravity sign-in was declined in the browser. Start the sign-in again.",
    );
  });

  it("passes on what the program reported", async () => {
    const started = await start("echo 'Error: could not reach the server for a@example.test' >&2; exit 1");
    expect((await finish(started.loginId)).error).toContain(
      "could not reach the server for [address]",
    );
  });

  it("shows a refused address without technical prefixes", async () => {
    const started = await start("exit 0");
    expect((await finish(started.loginId)).error).toBe("You signed in as a@example.test");
  });

  it("says that it was cancelled", async () => {
    const started = await start("exit 1");
    expect((await manager!.cancel(started.loginId)).error).toBe("The sign-in was cancelled.");
  });
});

describe("claude browser sign-in callback address and Windows shim handling", () => {
  const cleanups: Array<() => void> = [];
  let manager: AccountLoginManager | undefined;

  afterEach(async () => {
    await manager?.disposeAll();
    manager = undefined;
    while (cleanups.length > 0) {
      cleanups.pop()?.();
    }
  });

  const PASTE_CODE_URL =
    "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&state=paste";
  const LOCALHOST_URL =
    "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=local";

  it("ignores paste-code stdout URL, waits 100ms, and captures localhost callback URL even in extra quotes", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "claude-signin-localhost-"));
    cleanups.push(() => fs.rmSync(dir, { recursive: true, force: true }));
    const claude = path.join(dir, "claude");
    fs.writeFileSync(
      claude,
      `#!/bin/sh\necho 'Paste code URL: ${PASTE_CODE_URL}'\nsleep 0.1\n"$BROWSER" '"${LOCALHOST_URL}"'\nsleep 30\n`,
      { mode: 0o755 },
    );

    const account = { id: "acc_claude", label: "Work", authRevision: 1, status: "pending_signin" };
    const provider = {
      prepareLogin: async () => ({
        account,
        created: true,
        profileMode: "isolated",
        envOverrides: {},
        envUnset: [],
        hostHome: dir,
      }),
      completeLogin: async () => ({ ...account, status: "active" }),
      abortPendingLogin: async () => ({ purged: true }),
    } as unknown as AccountsProviderPort;

    manager = new AccountLoginManager({
      env: { PATH: process.env.PATH, NEXUS_ACCOUNTS_CLAUDE_BIN: claude },
      captureTimeoutMs: 4_000,
    });
    const started = await manager.start(provider, { harness: "claude", label: "Work" });
    expect(started.url).toBe(LOCALHOST_URL);
  });

  it("fails with a clear local-callback message when Claude emits only a paste-code URL", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "claude-signin-paste-only-"));
    cleanups.push(() => fs.rmSync(dir, { recursive: true, force: true }));
    const claude = path.join(dir, "claude");
    fs.writeFileSync(
      claude,
      `#!/bin/sh\necho 'Paste code URL: ${PASTE_CODE_URL}'\nsleep 30\n`,
      { mode: 0o755 },
    );

    const account = { id: "acc_claude_paste", label: "Work", authRevision: 1, status: "pending_signin" };
    const provider = {
      prepareLogin: async () => ({
        account,
        created: true,
        profileMode: "isolated",
        envOverrides: {},
        envUnset: [],
        hostHome: dir,
      }),
      completeLogin: async () => ({ ...account, status: "active" }),
      abortPendingLogin: async () => ({ purged: true }),
    } as unknown as AccountsProviderPort;

    manager = new AccountLoginManager({
      env: { PATH: process.env.PATH, NEXUS_ACCOUNTS_CLAUDE_BIN: claude },
      captureTimeoutMs: 600,
    });
    await expect(
      manager.start(provider, { harness: "claude", label: "Work" }),
    ).rejects.toThrow(/local callback address.*paste-code/i);
  });

  it("accepts only loopback redirect_uri for Claude and extracts extra-quoted URLs", () => {
    expect(extractSafeSignInUrl(PASTE_CODE_URL, "claude")).toBeNull();
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost.evil.test%2Fcb",
        "claude",
      ),
    ).toBeNull();
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%40evil.test%2Fcb",
        "claude",
      ),
    ).toBeNull();
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcb&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback",
        "claude",
      ),
    ).toBeNull();
    const canonical =
      "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&state=s1%2Bs2";
    const sharedCases: Array<[string, string]> = [
      ["plain", canonical],
      ["quoted", `"${canonical}"`],
      ["double_quoted", `""${canonical}""`],
      ["single_quoted", `'${canonical}'`],
      ["escaped_quotes_bare", `\\"${canonical}\\"`],
      ["escaped_quotes_wrapped", `"\\"${canonical}\\""`],
      ["escaped_quotes_asymmetric_cmd", `""\\"${canonical}\\""""`],
      ["escaped_quotes_double", `\\"\\"${canonical}\\"\\"`],
      ["caret_quoted", `^"${canonical}^"`],
      [
        "cmd_caret_ampersand",
        "https://claude.ai/oauth/authorize?code=true^&client_id=abc^&redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback^&state=s1%2Bs2",
      ],
      [
        "cmd_doubled_percent",
        "https://claude.ai/oauth/authorize?code=true&client_id=abc&redirect_uri=http%%3A%%2F%%2Flocalhost%%3A54321%%2Fcallback&state=s1%%2Bs2",
      ],
      [
        "cmd_caret_percent",
        "https://claude.ai/oauth/authorize?code=true^&client_id=abc^&redirect_uri=http^%3A^%2F^%2Flocalhost^%3A54321^%2Fcallback^&state=s1^%2Bs2",
      ],
      [
        "cmd_escaped_quotes_caret_and_percent",
        `"\\"https://claude.ai/oauth/authorize?code=true^&client_id=abc^&redirect_uri=http%%3A%%2F%%2Flocalhost%%3A54321%%2Fcallback^&state=s1%%2Bs2\\""`,
      ],
      [
        "cmd_line_with_ampersands",
        `C:\\Windows\\system32\\cmd.exe /d /s /c ""C:\\Temp\\capture-browser.cmd" "${canonical}""`,
      ],
      [
        "cmd_line_with_escaped_quotes",
        `C:\\Windows\\system32\\cmd.exe /d /s /c ""C:\\Temp\\capture-browser.cmd" "\\"${canonical}\\"""`,
      ],
      ["space_before_plain", `   ${canonical}`],
      ["space_before_in_quotes", `" ${canonical}"`],
      ["space_before_in_escaped_quotes", `"\\" ${canonical}\\""`],
      ["space_after_prefix", `Visit:  " ${canonical} "`],
    ];
    for (const [name, sample] of sharedCases) {
      expect(extractSafeSignInUrl(sample, "claude"), `case '${name}'`).toBe(canonical);
    }
    for (const rejected of [
      "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&x=a\\b",
      "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&x=a^b",
      "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback^&access_token^=secret123",
      "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&access_token%%3Dsecret123",
    ]) {
      expect(extractSafeSignInUrl(rejected, "claude"), rejected).toBeNull();
    }
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F127.0.0.1%3A54321%2Fcb",
        "claude",
      ),
    ).toBe("https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F127.0.0.1%3A54321%2Fcb");
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F%5B%3A%3A1%5D%3A54321%2Fcb",
        "claude",
      ),
    ).toBe("https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F%5B%3A%3A1%5D%3A54321%2Fcb");
    // Fragment-only, percent-encoded parameter names, portless loopback, port 0, and non-127.0.0.1.
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?code=true#redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback",
        "claude",
      ),
    ).toBeNull();
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54321%2Fcallback&redirect%5Furi=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback",
        "claude",
      ),
    ).toBeNull();
    const validEncodedKey =
      "https://claude.ai/oauth/authorize?code=true&redirect%5Furi=http%3A%2F%2Flocalhost%3A54321%2Fcallback";
    expect(extractSafeSignInUrl(validEncodedKey, "claude")).toBe(validEncodedKey);
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%2Fcallback",
        "claude",
      ),
    ).toBeNull();
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A0%2Fcallback",
        "claude",
      ),
    ).toBeNull();
    expect(
      extractSafeSignInUrl(
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F127.0.0.2%3A54321%2Fcallback",
        "claude",
      ),
    ).toBeNull();
  });

  it("creates a Windows .cmd capture shim and forwards claude.cmd path to the accounts plugin", () => {
    const { shimDir, captureScript } = createBrowserCaptureShim("win32");
    cleanups.push(() => fs.rmSync(shimDir, { recursive: true, force: true }));
    expect(path.basename(captureScript)).toBe("capture-browser.cmd");
    const cmdText = fs.readFileSync(captureScript, "utf8");
    expect(cmdText).toBe(WINDOWS_BROWSER_CAPTURE_CMD);
    expect(cmdText).toContain('set "LINE=!CMDCMDLINE!"');
    expect(cmdText).toContain('set "OUT=%~dp0captured-url.txt"');

    const env = buildScrubbedLoginEnv({
      sourceEnv: {
        PATH: "C:\\Tools",
        ComSpec: "C:\\Windows\\System32\\cmd.exe",
        USERPROFILE: "C:\\Users\\operator",
      },
      harness: "claude",
      prepared: {
        account: {
          id: "acc_1",
          harness: "claude",
          label: "Work",
          profileMode: "isolated",
          expectedHandle: null,
          status: "pending_signin",
          configVersion: 0,
          configDrifted: false,
          authRevision: 1,
          attachedIdentities: [],
          sameLoginAs: [],
          usage: { windows: [], stale: false },
        },
        created: true,
        profileMode: "isolated",
        envOverrides: {},
        envUnset: [],
        hostHome: "C:\\Users\\operator",
      },
      shimDir,
      captureScript,
      platform: "win32",
    });
    expect(env.BROWSER).toBe(captureScript);
    expect(env.ComSpec).toBe("C:\\Windows\\System32\\cmd.exe");

    // Windows PATH with only claude.cmd resolves and reaches scrubbedPluginEnv.
    const winDir = fs.mkdtempSync(path.join(os.tmpdir(), "claude-win-path-"));
    cleanups.push(() => fs.rmSync(winDir, { recursive: true, force: true }));
    const claudeCmd = path.join(winDir, "claude.cmd");
    fs.writeFileSync(claudeCmd, "@echo off\r\n");

    const sourceEnv: NodeJS.ProcessEnv = {
      Path: winDir,
      USERPROFILE: winDir,
      ComSpec: "C:\\Windows\\System32\\cmd.exe",
    };
    expect(resolveHarnessBinary("claude", sourceEnv, "win32")).toBe(claudeCmd);
    const pluginEnv = scrubbedPluginEnv(winDir, sourceEnv, "win32");
    expect(pluginEnv.NEXUS_ACCOUNTS_CLAUDE_BIN).toBe(claudeCmd);
  });
});
