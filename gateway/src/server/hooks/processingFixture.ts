/** Disposable test-only installed wheel; never use an operator's SDK/home/state. */
import { cpSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export const processingRepository = resolve(dirname(fileURLToPath(import.meta.url)), "../../../..");
export function installedProcessingPython() {
  const directory = mkdtempSync(join(tmpdir(), "processing-installed-wheel-"));
  try {
    cpSync(join(processingRepository, "sdk/python"), join(directory, "sdk"), { recursive: true,
      filter: source => !["build", "__pycache__"].includes(basename(source)) && !basename(source).endsWith(".egg-info") });
    const uv = process.env.NEXUS_TEST_UV?.trim() || "uv";
    const python = process.env.NEXUS_TEST_PYTHON?.trim() || "python3";
    const settings = { env: { ...process.env, UV_LINK_MODE: "copy" }, stdio: "pipe" as const };
    execFileSync(uv, ["build", "--offline", "--python", python, "--wheel", "--out-dir", join(directory, "wheels"), join(directory, "sdk")], settings);
    execFileSync(uv, ["venv", "--python", python, join(directory, "venv")], settings);
    const executable = join(directory, "venv/bin/python");
    const wheel = readdirSync(join(directory, "wheels")).find(name => name.endsWith(".whl"))!;
    execFileSync(uv, ["pip", "install", "--offline", "--no-deps", "--python", executable, join(directory, "wheels", wheel)], settings);
    const venvPythonLib = readdirSync(join(directory, "venv/lib")).find(name => name.startsWith("python"))!;
    for (const file of ["__init__.py", "hooks/__init__.py", "hooks/events.py", "hooks/runner.py", "hooks/recording_event_kinds.v1.json"]) {
      if (!readFileSync(join(directory, "venv/lib", venvPythonLib, "site-packages/egregore/nexus", file))
        .equals(readFileSync(join(processingRepository, "sdk/python/src/egregore/nexus", file)))) throw new Error("installed wheel/source mismatch");
    }
    return { executable, close: () => rmSync(directory, { recursive: true, force: true }) };
  } catch (error) { rmSync(directory, { recursive: true, force: true }); throw error; }
}
