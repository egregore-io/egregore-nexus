#!/usr/bin/env node
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, relative, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { productionSource, testSource } from "./lib/plugin-boundary-sources.mjs";
import { checkDependencies } from "./lib/plugin-dependencies-gate.mjs";
import { checkPluginStorage } from "./lib/plugin-storage-gate.mjs";

const self = fileURLToPath(import.meta.url);
const repo = resolve(dirname(self), "..");
const registry = new Set(["core/crates/nexus/src/cli/plugin_registry.rs", "core/crates/nexus/src/daemon/plugin_manager.rs"]);
const id = /["']((?:agent-identities|nexus[-.](?:accounts|identities|proxy|mcp-hub|pact(?:-recorder)?)|mcp[-_]hub|pactree|identities|accounts|pact))["']/i;
const legacyFile = /\b((?:registry|control)\.sqlite3?)\b/i;
const file = /\b((?:gateway|inbox|accounts|identities|mcp[-_]hub|pact|proxy)\.(?:db|sqlite3?|json|toml|mjs))\b/i;
const pluginArg = /\b(?:plugin_id|pluginId|load_plugin|plugin_enabled|plugin|dispatch_to_plugin)\s*[:=(,]+\s*["'](proxy|gateway)["']/i;
const table = /\b(?:from|join|into|update|references|on|table|view|index|trigger|delete from)\s+(?:if (?:not )?exists\s+)?[`"\[]?((?:gateway|accounts|identities|mcp_hub|pact|proxy)_\w+|identity_sessions|session_bindings|native_thread_bindings)\b/i;
const migrate = /(?:migrations\/(?:identity|accounts|gateway|mcp[_-]hub|proxy|pact)\/|\b(?:migrate|apply|run)_(?:gateway|accounts|identit(?:y|ies)|mcp_hub|pact|proxy)(?:_\w*)?migrations?\b)/i;

export function audit(root = repo, plugins = [], metadata = null) {
  if (!existsSync(join(root, "core/Cargo.toml"))) throw Error("Missing core/Cargo.toml");
  const findings = [];
  const report = (path, line, rule, detail) => findings.push({file:relative(root,path),line,rule,detail});
  const packages = new Set(plugins.map(p => resolve(p)));
  checkDependencies(root, metadata, report);
  function walk(dir, inCore) {
    if (!existsSync(dir)) return;
    if (["nexus-plugin.json","nexus-plugin.json.template"].some(name => existsSync(join(dir,name)))) {
      packages.add(dir);
      return;
    }
    for (const item of readdirSync(dir,{withFileTypes:true})) {
      const path = join(dir,item.name);
      if (item.isDirectory()) {
        if (!/^(\..*|tests?|__tests__|fixtures|target|node_modules|dist.*|vendor|coverage|benches)$/.test(item.name)) walk(path,inCore);
        continue;
      }
      if (testSource(relative(root,path)) || !inCore || !item.isFile() || !/\.(rs|sql|[cm]?[jt]sx?)$/.test(item.name) || /\.(test|spec)\./.test(item.name)) continue;
      const rel = relative(root,path);
      const lines = productionSource(path,readFileSync(path,"utf8")).replace(/\/\*[\s\S]*?\*\//g, block => block.replace(/[^\n]/g, " ")).split("\n");
      for (const [i, text] of lines.entries()) {
        if (/^\s*(\/\/|--|\/\*|\*)/.test(text)) continue;
        const match = table.exec(text);
        if (migrate.test(text) || (match && /\b(create|alter|drop)\b/i.test(text))) {
          report(path,i+1,"core-migration",match?.[1] ?? text.match(migrate)[0]);
        } else if (match || !registry.has(rel)) {
          const hit = match ?? legacyFile.exec(text) ?? file.exec(text) ?? id.exec(text) ?? pluginArg.exec(text);
          if (hit) report(path,i+1,match ? "core-table" : "core-literal",hit[1]);
        }
      }
    }
  }
  for (const dir of ["core/crates","core/migrations","gateway","packages","plugins"]) walk(join(root,dir),dir !== "plugins");
  for (const dir of packages) checkPluginStorage(dir,report);
  return findings;
}

export const formatViolation = v => v.file+":"+v.line+" ["+v.rule+"] "+v.detail;
if (process.argv[1] && resolve(process.argv[1]) === self) {
  const { values } = parseArgs({ options: {
    root:{type:"string"},plugin:{type:"string",multiple:true},metadata:{type:"string"},json:{type:"boolean"}
  }});
  const results = audit(resolve(values.root ?? repo),values.plugin,values.metadata && JSON.parse(readFileSync(values.metadata,"utf8")));
  if (values.json) console.log(JSON.stringify(results));
  else for (const issue of results) console.error(formatViolation(issue));
  if (results.length) process.exitCode = 1;
}
