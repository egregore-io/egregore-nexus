#!/usr/bin/env node
import { isBuiltin } from "node:module";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export const GATEWAY_NATIVE_PACKAGES = Object.freeze([
  "@libsql/linux-x64-gnu", "@libsql/linux-arm64-gnu", "@libsql/darwin-x64",
  "@libsql/darwin-arm64", "@libsql/win32-x64-msvc",
]);

const gatewayRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");

/** Two isolated entry points: workers require their own module and native binding instance. */
export function gatewayPackageBuildOptions(root = gatewayRoot) {
  return {
    absWorkingDir: root,
    entryPoints: { headless: "src/server/gateway/headless.ts", "sqlite-worker": "scripts/sqlite-worker.mjs" },
    bundle: true,
    platform: "node",
    format: "esm",
    target: "node20",
    outdir: join(root, "dist-gateway"),
    outExtension: { ".js": ".mjs" },
    splitting: false,
    sourcemap: false,
    minify: true,
    keepNames: true,
    metafile: true,
    write: false,
    // libsql's JS wrapper and all other JS dependencies are bundled. Native addons remain
    // package-owned so Node resolves the selected optional dependency's index.node normally.
    external: [...GATEWAY_NATIVE_PACKAGES],
    banner: { js: 'import { createRequire as __nexusCreateRequire } from "node:module"; const require = __nexusCreateRequire(import.meta.url);' },
    define: {
      "process.env.LIBSQL_JS_DEV": "undefined",
      "process.env.WS_NO_BUFFER_UTIL": '"1"',
      "process.env.WS_NO_UTF_8_VALIDATE": '"1"',
    },
  };
}

/** Refuse UI dependencies, unbundled JS, source workers or accidental local native outputs. */
export function validateGatewayBundle(metafile) {
  const outputs = Object.entries(metafile.outputs);
  if (outputs.length !== 2 || !outputs.every(([path]) => /(?:^|[\\/])(?:headless|sqlite-worker)\.mjs$/.test(path))) {
    throw new Error("Gateway package must contain only its headless and SQLite worker bundles");
  }
  for (const input of Object.keys(metafile.inputs)) {
    const path = input.replaceAll("\\", "/");
    if (path.includes("src/routes/") || /(?:^|\/)node_modules\/(?:react(?:-dom)?|@tanstack)\//.test(path)
        || /(?:^|\/)src\/(?:app|modules|shared\/ui)\//.test(path) || path.endsWith(".node")) {
      throw new Error(`UI or local native input crossed the headless package boundary: ${input}`);
    }
  }
  for (const [, output] of outputs) {
    for (const item of output.imports) {
      if (!item.external || !isBuiltin(item.path) && !GATEWAY_NATIVE_PACKAGES.includes(item.path)) {
        throw new Error(`Unbundled Gateway runtime import: ${item.path}`);
      }
    }
  }
}

/** Public attribution only: never include source graph paths or the build host's directories. */
export async function bundledDependencyNotices(root, metafile) {
  const packages = new Map();
  const directories = new Set();
  for (const input of Object.keys(metafile.inputs)) {
    if (!input.replaceAll("\\", "/").includes("node_modules/")) continue;
    let directory = dirname(resolve(root, input));
    while (!directories.has(directory)) {
      let manifest;
      try { manifest = JSON.parse(await readFile(join(directory, "package.json"), "utf8")); }
      catch (error) { if (error.code !== "ENOENT") throw error; }
      if (manifest?.name && manifest?.version) {
        directories.add(directory);
        const files = (await readdir(directory, { withFileTypes: true }))
          .filter(entry => entry.isFile() && /^(?:licen[cs]e|copying|notice|copyright)(?:[.-].*)?$/i.test(entry.name))
          .map(entry => entry.name).sort();
        const texts = await Promise.all(files.map(async name => `${name}\n${(await readFile(join(directory, name), "utf8")).trimEnd()}`));
        const name = `${manifest.name}@${manifest.version}`;
        const license = typeof manifest.license === "string" ? manifest.license : "See package license notices";
        const notice = `${name}\nLicense: ${license}\n${texts.join("\n\n")}\n`;
        if (packages.has(name) && packages.get(name) !== notice) {
          throw new Error(`Conflicting bundled license notices: ${name}`);
        }
        packages.set(name, notice);
        break;
      }
      const parent = dirname(directory);
      if (parent === directory) throw new Error("Bundled dependency has no named package manifest");
      directory = parent;
    }
  }
  return "Third-party notices for bundled Nexus Gateway JavaScript.\n"
    + "Inline legal headers are also retained in the JavaScript bundles.\n\n"
    + [...packages].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([, text]) => text).join("\n");
}

export async function buildGatewayPackage(root = gatewayRoot, outputDirectory = join(root, "dist-gateway")) {
  const { build } = await import("esbuild");
  const result = await build({ ...gatewayPackageBuildOptions(root), outdir: outputDirectory });
  validateGatewayBundle(result.metafile);
  const notices = await bundledDependencyNotices(root, result.metafile);
  await mkdir(outputDirectory, { recursive: true });
  for (const file of result.outputFiles) await writeFile(file.path, file.contents);
  await writeFile(join(outputDirectory, "THIRD_PARTY_NOTICES.txt"), notices);
  // Build evidence only; package.json's exact files allowlist excludes this source graph.
  await writeFile(join(outputDirectory, "build-meta.json"), JSON.stringify(result.metafile, null, 2) + "\n");
  return result.metafile;
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  await buildGatewayPackage();
}
