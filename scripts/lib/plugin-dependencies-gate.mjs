import { testSource } from "./plugin-boundary-sources.mjs";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, relative, resolve } from "node:path";

// nexus-identity implements core IdentityPort. agent-identities is its plugin peer.
const plugin = /(?:^|[/@:])(?:plugins|agent-identities|(?:egregore-)?nexus-(?:accounts|identities|proxy|mcp-hub|pact|plugin-[\w-]+)|mcp-hub|pactree|nexus-pact-recorder)(?:$|[/#?]|\.git$)/i;

function* files(dir) {
  if (!existsSync(dir) || existsSync(join(dir, "nexus-plugin.json")) ||
      existsSync(join(dir, "nexus-plugin.json.template"))) return;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (!/^(?:\..*|target|node_modules|dist(?:-gateway)?|vendor|plugins|coverage)$/.test(entry.name)) yield* files(path);
    } else if (entry.isFile()) yield path;
  }
}

function targetOf(dep) {
  return [dep.name, dep.path, dep.source, dep.git]
    .find((s) => s && plugin.test(s.replaceAll("\\", "/").replaceAll("_", "-")));
}

// Recover source locations (cargo metadata omits spans) and scan archived
// revisions offline. Cover [dependencies.alias], target cfgs and dotted keys.
function declarations(path) {
  const result = [];
  let section = "", table;
  const lines = readFileSync(path, "utf8").split("\n");
  for (const [i, raw] of lines.entries()) {
    const line = raw.replace(/#.*/, "").trim();
    if (!line) continue;
    const header = line.match(/^\[(.*)\]$/);
    if (header) {
      section = header[1].replace(/['"]/g, "");
      const alias = section.match(/(?:^|\.)(?:dev-|build-)?dependencies\.([\w-]+)$/)?.[1];
      table = alias && { alias, name: alias, line: i + 1 };
      if (table) result.push(table);
      continue;
    }
    const pair = line.match(/^["']?([\w.-]+)["']?\s*=\s*(.*)$/);
    if (!pair) continue;
    const [, key, value] = pair;
    const match = [section, key].join(".").match(/(?:^|\.)(?:dev-|build-)?dependencies\.([\w-]+)(?:\.(path|package|workspace|git))?$/);
    if (!match) continue;
    const [, alias, field] = match;
    const dep = table || { alias, name: alias, line: i + 1 };
    const attrs = field ? field + "=" + value : value;
    for (const [, k, v] of attrs.matchAll(/\b(package|path|git)\s*=\s*["']([^"']+)["']/g)) {
      dep[k === "package" ? "name" : k] = v;
    }
    if (/\bworkspace\s*=\s*true/.test(attrs)) dep.workspace = true;
    if (!table) result.push(dep);
  }
  return result;
}

function checkCargo(core, metadata, report) {
  const workspace = join(core, "Cargo.toml");
  const shared = new Map();
  const seen = new Set();
  function check(path, line, alias, target) {
    const key = path + ":" + line + ":" + alias;
    if (!target || seen.has(key)) return;
    seen.add(key);
    report(path, line, "cargo-plugin-dependency", alias + " -> " + target);
  }
  if (existsSync(workspace)) {
    for (const dep of declarations(workspace)) {
      shared.set(dep.alias, dep);
      check(workspace, dep.line, dep.alias, targetOf(dep));
    }
  }
  const packages = new Map();
  if (metadata) {
    for (const pkg of metadata.packages) {
      const local = relative(metadata.workspace_root, pkg.manifest_path);
      if (local.startsWith("crates/")) packages.set(resolve(core, local), pkg);
      else if (local.startsWith("core/crates/")) packages.set(resolve(core, "..", local), pkg);
    }
  }
  for (const path of files(join(core, "crates"))) {
    if (testSource(relative(core,path)) || !path.endsWith("/Cargo.toml")) continue;
    const deps = declarations(path);
    const pkg = packages.get(path);
    for (const dep of deps) {
      const ref = dep.workspace && shared.get(dep.alias);
      const target = targetOf(ref || dep);
      // A dev dependency on one's own feature-enabled crate is not an edge.
      if (dep.path === "." && dep.name === path.split("/").at(-2)) continue;
      check(path, dep.line, dep.alias, target);
    }
    for (const dep of pkg?.dependencies ?? []) {
      if (dep.name === pkg.name) continue;
      const alias = dep.rename || dep.name;
      const loc = deps.find((d) => d.alias === alias);
      check(path, loc?.line ?? 1, alias, targetOf(dep));
    }
  }
}

// Skip comments and unrelated string literals before matching actual import,
// export-from, dynamic import and CommonJS calls. Keep line offsets intact.
const imports = /\/\*[\s\S]*?\*\/|\/\/[^\n]*|\b(?:import|export|require)\s*(?:\(\s*|(?:[\w$*{},\s]*?\bfrom\s*)?)["'`]([^"'`\n]+)["'`]|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`/g;

export function checkDependencies(root, metadata, report) {
  checkCargo(join(root, "core"), metadata, report);
  for (const dir of ["core", "gateway", "packages"]) {
    for (const path of files(join(root, dir))) {
      if (testSource(relative(root,path)) || !/\.[cm]?[jt]sx?$/.test(path)) continue;
      const text = readFileSync(path, "utf8");
      for (const match of text.matchAll(imports)) {
        if (!match[1] || !targetOf({ name: match[1] })) continue;
        const line = text.slice(0, match.index).split("\n").length;
        report(path, line, "js-plugin-import", match[1]);
      }
    }
  }
}
