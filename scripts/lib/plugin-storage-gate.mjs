import { productionSource, testSource } from "./plugin-boundary-sources.mjs";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

function* sources(dir) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (/^(?:\..*|node_modules|target|dist|vendor|fixtures|tests?|__tests__)$/.test(entry.name)) continue;
      if (existsSync(join(path, "nexus-plugin.json")) || existsSync(join(path, "nexus-plugin.json.template"))) continue;
      yield* sources(path);
    } else if (entry.isFile() && /\.(?:rs|[cm]?[jt]sx?|py|sql)$/i.test(entry.name)
               && !/\.(?:test|spec)\./.test(entry.name)) yield path;
  }
}

// Static backstop for literal SQL and database paths. Dynamic identifiers and
// actual grant resolution remain the responsibility of the SQLite authorizer.
const database = /["'`]([\w./-]+\.(?:db|sqlite3?))["'`]/gi;
const operation = /\b(FROM|JOIN|DELETE\s+FROM|(?:INSERT|REPLACE)(?:\s+OR\s+\w+)?\s+INTO|UPDATE(?:\s+OR\s+\w+)?|(?:CREATE|DROP|ALTER)\s+(?:TEMP(?:ORARY)?\s+)?(?:TABLE|VIEW|TRIGGER)|CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?["`\[]?\w+["`\]]?\s+ON|REFERENCES)\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?(?:["`\[]?\w+["`\]]?\s*\.\s*)?["`\[]?([a-z_]\w*)/gi;
const createTable = /\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?["`\[]?([a-z_]\w*)/gi;
const sqlStart = /\b(?:select\b[\s\S]*?\bfrom|update\b[\s\S]*?\bset|delete\s+from|(?:replace|insert)\b[\s\S]*?\binto|(?:create|drop|alter)\s+(?:table|view|index|trigger|unique|temp|temporary))\b/i;

export function checkPluginStorage(pluginRoot, report) {
  const manifest = ["nexus-plugin.json", "nexus-plugin.json.template"]
    .map(name => join(pluginRoot, name)).find(file => existsSync(file));
  if (!manifest) return report(join(pluginRoot, "nexus-plugin.json"), 1, "plugin-manifest", "missing manifest");
  const json = readFileSync(manifest, "utf8");
  let spec;
  try {
    spec = JSON.parse(json).storage ?? {};
  } catch {
    return report(manifest, 1, "plugin-manifest", "invalid manifest JSON");
  }
  const own = name => typeof name === "string" && Boolean(spec.prefix) && name.startsWith(spec.prefix);
  const files = new Set((spec.ownedFiles ?? []).map(f => f.file));
  const reads = new Set((spec.consumes ?? []).filter(c => c.plugin && c.access === "read").map(c => c.name));
  for (const name of [...Object.keys(spec.tables ?? {}), ...(spec.exports ?? []).map(e => e.name)]) {
    if (!own(name)) report(manifest, json.slice(0, json.indexOf(JSON.stringify(name))).split("\n").length,
      "plugin-prefix", name + " outside declared storage prefix");
  }
  for (const path of sources(pluginRoot)) {
    if (testSource(path.slice(pluginRoot.length))) continue;
    const source = productionSource(path, readFileSync(path, "utf8"))
      .replace(/\/\*[\s\S]*?\*\//g, s => s.replace(/[^\n]/g, " "))
      .replace(/^\s*(?:\/\/|--|# ).*$/gm, s => s.replace(/[^\n]/g, " "));
    const line = i => source.slice(0, i).split("\n").length;
    let privateFile = false;
    for (const m of source.matchAll(database)) {
      if (files.has(m[1])) privateFile = true;
      else report(path, line(m.index), "plugin-file", m[1] + " absent from storage.ownedFiles");
    }
    // Owned SQLite databases have a separate schema (e.g. inbox_messages).
    // Only allow local DDL names in their own module, never across the plugin.
    const local = new Set(privateFile ? Array.from(source.matchAll(createTable), m => m[1]) : []);
    const literals = path.endsWith(".sql") ? [{ index: 0, 0: source }]
      : source.matchAll(/"(?:\\[\s\S]|[^"\\])*"|`(?:\\[\s\S]|[^`\\])*`|'(?:\\.|[^'\\\n])*'/g);
    for (const literal of literals) {
      const sql = literal[0].replace(/\\"/g, ' "');
      if (!sqlStart.test(sql)) continue;
      const ctes = new Set(Array.from(sql.matchAll(/(?:\bwith(?:\s+recursive)?|,)\s+(\w+)\s+as\s*\(/gi), m => m[1]));
      for (const m of sql.matchAll(operation)) {
        const name = m[2], read = /^(from|join)$/i.test(m[1]);
        if (/^references$/i.test(m[1]) && !/\b(?:create|alter)\s+table/i.test(sql)) continue;
        if (own(name) || local.has(name) || (/^update$/i.test(m[1]) && /^set$/i.test(name))) continue;
        if (read && (ctes.has(name) || reads.has(name) || /^(sqlite_master|sqlite_schema|pragma_table_info)$/i.test(name))) continue;
        report(path, line(literal.index + m.index), "plugin-storage",
          (read ? "undeclared read of " : "outside owned prefix: ") + name);
      }
    }
  }
}
