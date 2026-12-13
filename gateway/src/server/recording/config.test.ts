// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { chmod, link, lstat, mkdtemp, mkdir, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { recordingConfig, acquireRecordingRoot, readPrivateToken } from "./config";
const testPython = process.env.RECORDING_TEST_PYTHON ?? "python3";

const untrustedOwner = vi.hoisted(() => ({ path: "" }));
vi.mock("node:fs/promises", async importOriginal => {
  const original = await importOriginal<typeof import("node:fs/promises")>();
  return { ...original, lstat: async (...args: Parameters<typeof original.lstat>) => {
    const info = await original.lstat(...args);
    if (String(args[0]) === untrustedOwner.path) Object.assign(info, { uid: (process.getuid?.() ?? 0) + 1000 });
    return info;
  } };
});

const roots: string[] = [];
async function fixture() {
  const dir = await mkdtemp(join(tmpdir(), "gateway-recording-")); roots.push(dir);
  const python = join(dir, "python"); await writeFile(python, "qualified", { mode: 0o700 });
  const root = join(dir, "records"); await mkdir(root, { mode: 0o700 });
  return { dir, python, root, env: { NEXUS_RECORDING_PYTHON: python, NEXUS_RECORDING_ROOT: root } };
}
afterEach(async () => { untrustedOwner.path = ""; await Promise.all(roots.splice(0).map(p => rm(p, { recursive: true, force: true }))); });

describe("explicit recording ownership", () => {
  it("keeps the private recording manifest unchanged when the kernel owner is reacquired", async () => {
    const f = await fixture(); const gateway = "http://127.0.0.1:4100";
    const first = await acquireRecordingRoot(f.root, gateway, testPython);
    await first();
    const manifest = join(f.root, ".gateway-recording.json");
    const before = await lstat(manifest, { bigint: true });
    const bytes = await readFile(manifest);

    const next = await acquireRecordingRoot(f.root, gateway, testPython);
    try {
      expect(await readFile(manifest)).toEqual(bytes);
      const after = await lstat(manifest, { bigint: true });
      expect(after.ino).toBe(before.ino);
      expect(after.mtimeNs).toBe(before.mtimeNs);
      if (process.platform !== "win32") expect(after.mode & 0o777n).toBe(0o600n);
      next.assertHeld();
    } finally { await next(); }
  });
  it("waits briefly for an existing kernel owner to release without stealing its lock", async () => {
    const f = await fixture(); const gateway = "http://127.0.0.1:4100";
    const release = await acquireRecordingRoot(f.root, gateway, testPython);
    const timer = setTimeout(() => { void release(); }, 100);
    let successor: (() => Promise<void>) | undefined;
    try { successor = await acquireRecordingRoot(f.root, gateway, testPython); }
    finally { clearTimeout(timer); await release(); await successor?.(); }
  });
  it("cancels an ownership wait immediately without disturbing the existing owner", async () => {
    const f = await fixture(); const gateway = "http://127.0.0.1:4100";
    const release = await acquireRecordingRoot(f.root, gateway, testPython);
    const controller = new AbortController();
    const pending = acquireRecordingRoot(f.root, gateway, testPython, controller.signal);
    const timer = setTimeout(() => controller.abort(), 50);
    try { await expect(pending).rejects.toThrow("recording_root_lock_cancelled"); release.assertHeld(); }
    finally { clearTimeout(timer); await release(); }
  });
  it("refuses unsafe dedicated lock files and SQLite sidecars without changing their contents", async () => {
    for (const kind of ["mode", "symlink", "hardlink", "sidecar", "corrupt"] as const) {
      const f = await fixture(); const lock = join(f.root, ".gateway-owner.sqlite3");
      const original = "untrusted lock contents";
      const target = kind === "sidecar" ? `${lock}-journal` : kind === "symlink" || kind === "hardlink" ? join(f.dir, "outside") : lock;
      await writeFile(target, original, { mode: kind === "mode" || kind === "sidecar" ? 0o644 : 0o600 });
      if (kind === "symlink") await symlink(target, lock);
      if (kind === "hardlink") await link(target, lock);
      await expect(acquireRecordingRoot(f.root, "http://127.0.0.1:4100", testPython)).rejects.toThrow(
        kind === "corrupt"
          ? "recording_root_lock_invalid"
          : kind === "symlink"
            ? "recording_symlink_refused"
            : "recording_permissions_invalid",
      );
      expect(await readFile(target, "utf8")).toBe(original);
      await expect(lstat(join(f.root, ".gateway-recording.json"))).rejects.toMatchObject({ code: "ENOENT" });
      untrustedOwner.path = "";
    }
  });
  it("validates the dedicated lock owner before connecting SQLite", async () => {
    const f = await fixture(); const gateway = "http://127.0.0.1:4100";
    const release = await acquireRecordingRoot(f.root, gateway, testPython); await release();
    untrustedOwner.path = join(f.root, ".gateway-owner.sqlite3");
    let reopened: (() => Promise<void>) | undefined;
    try {
      await expect(acquireRecordingRoot(f.root, gateway, testPython).then(owner => { reopened = owner; return owner; })).rejects.toThrow("owner");
    } finally { await reopened?.(); }
  });
  it("releases the kernel root fence after the actual Gateway owner is killed", async () => {
    const f = await fixture(); const binding = "http://127.0.0.1:4100";
    const source = `import { acquireRecordingRoot } from ${JSON.stringify(new URL("./config.ts", import.meta.url).href)};
      await acquireRecordingRoot(${JSON.stringify(f.root)}, ${JSON.stringify(binding)}, ${JSON.stringify(testPython)});
      process.stdout.write('READY\\n'); setInterval(() => {}, 1000);`;
    const child = spawn(process.execPath, ["--import", "tsx", "--input-type=module", "--eval", source], { stdio: ["pipe", "pipe", "pipe"] });
    const closed = once(child, "close");
    child.stderr.on("data", () => undefined);
    try {
      await ready(child);
      await expect(acquireRecordingRoot(f.root, binding, testPython)).rejects.toThrow("owned");
      child.kill("SIGKILL"); await closed;
      const release = await acquireRecordingRoot(f.root, binding, testPython);
      await release();
      expect(JSON.parse(await readFile(join(f.root, ".gateway-recording.json"), "utf8"))).toMatchObject({ gateway: binding });
    } finally { if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL"); await closed; }
  });
  it("is disabled without opt-in and rejects partial or relative configuration", async () => {
    expect(await recordingConfig({})).toBeNull();
    await expect(recordingConfig({ NEXUS_RECORDING_ROOT: "/tmp/private" })).rejects.toThrow();
    await expect(recordingConfig({ NEXUS_RECORDING_ROOT: "relative", NEXUS_RECORDING_PYTHON: "/python" })).rejects.toThrow();
  });
  it("accepts private existing roots, rejects unsafe roots and symlinks without modifying them", async () => {
    const f = await fixture();
    expect(await recordingConfig(f.env)).toMatchObject({ root: f.root, python: f.python });
    await chmod(f.root, 0o755);
    await expect(recordingConfig(f.env)).rejects.toThrow();
    await chmod(f.root, 0o700);
    await symlink(f.root, join(f.dir, "alias"));
    await expect(recordingConfig({ ...f.env, NEXUS_RECORDING_ROOT: join(f.dir, "alias") })).rejects.toThrow();
  });
  it("fences one owner, preserves root identity, and refuses stale locks", async () => {
    const f = await fixture(); const binding = "http://127.0.0.1:4100";
    const release = await acquireRecordingRoot(f.root, binding, testPython);
    await expect(acquireRecordingRoot(f.root, binding, testPython)).rejects.toThrow("owned");
    await release();
    const releaseAgain = await acquireRecordingRoot(f.root, binding, testPython); await releaseAgain();
    await expect(acquireRecordingRoot(f.root, "http://127.0.0.1:4200", testPython)).rejects.toThrow("identity");
    await writeFile(join(f.root, ".gateway-owner.lock"), "old", { mode: 0o600 });
    await expect(acquireRecordingRoot(f.root, binding, testPython)).rejects.toThrow("owned");
    expect(await readFile(join(f.root, ".gateway-owner.lock"), "utf8")).toBe("old");
  });
  it("requires a private regular token file and never changes its contents", async () => {
    const f = await fixture(); const file = join(f.dir, "token");
    await writeFile(file, "private-token\n", { mode: 0o600 });
    expect(await readPrivateToken(file)).toBe("private-token");
    await chmod(file, 0o644); await expect(readPrivateToken(file)).rejects.toThrow();
    expect(await readFile(file, "utf8")).toBe("private-token\n");
  });
  it("preserves a trusted venv interpreter symlink and creates only an explicitly configured final root", async () => {
    const f = await fixture(); const venv = join(f.dir, "venv"); await mkdir(join(venv, "bin"), { recursive: true, mode: 0o700 });
    await writeFile(join(venv, "pyvenv.cfg"), "home = /qualified", { mode: 0o600 });
    const python = join(venv, "bin", "python"); await symlink(f.python, python);
    const root = join(f.dir, "fresh");
    expect(await recordingConfig({ NEXUS_RECORDING_PYTHON: python, NEXUS_RECORDING_ROOT: root })).toMatchObject({ python, root });
  });
  it("refuses another user's mutable venv configuration even when its mode is read-only to others", async () => {
    const f = await fixture(); const venv = join(f.dir, "venv"); await mkdir(join(venv, "bin"), { recursive: true, mode: 0o700 });
    const config = join(venv, "pyvenv.cfg"); await writeFile(config, "home = /qualified", { mode: 0o644 });
    const python = join(venv, "bin", "python"); await symlink(f.python, python);
    untrustedOwner.path = config;
    await expect(recordingConfig({ ...f.env, NEXUS_RECORDING_PYTHON: python })).rejects.toThrow("owner");
  });
  it("validates the canonical Gateway URL before any root creation", async () => {
    const f = await fixture(); const root = join(f.dir, "not-created");
    for (const url of ["", "file:///private", "http://user:secret@host", "https://@host", "https:host", "https:///host", "https://host/", "https://host?", "https://host#", "https://host/a\nb", `https://host/${"a".repeat(4096)}`]) {
      await expect(recordingConfig({ ...f.env, NEXUS_RECORDING_ROOT: root, NEXUS_RECORDING_GATEWAY_URL: url })).rejects.toThrow("recording_gateway_url_invalid");
      await expect(lstat(root)).rejects.toMatchObject({ code: "ENOENT" });
    }
    expect(await recordingConfig({ ...f.env, NEXUS_RECORDING_GATEWAY_URL: "https://gateway.example/nexus" })).toMatchObject({ gatewayUrl: "https://gateway.example/nexus" });
  });
});

async function ready(child: ChildProcess): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("disposable owner did not become ready")), 3000);
    child.once("close", () => { clearTimeout(timeout); reject(new Error("disposable owner exited before readiness")); });
    child.stdout!.once("data", data => { clearTimeout(timeout); if (String(data).trim() === "READY") resolve(); else reject(new Error("unexpected owner output")); });
  });
}
