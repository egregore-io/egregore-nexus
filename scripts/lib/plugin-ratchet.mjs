import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, linkSync, unlinkSync, writeFileSync } from "node:fs";
import { relative, resolve, join } from "node:path";
import { homedir } from "node:os";

const ledger = new URL("./plugin-boundary-baseline.json", import.meta.url);
const hash = value => createHash("sha256").update(JSON.stringify(value)).digest("hex");

// Match source statements, never line numbers or ephemeral worktree names.
// Ordinals preserve multiplicity when the same statement is repeated.
export function identify(root, findings, plugins) {
  const sources = new Map(), occurrences = new Map();
  const scopes = new Set(["core"]);
  const paths = plugins.map(p => {
    const base = resolve(p);
    let manifest;
    for (const name of ["nexus-plugin.json", "nexus-plugin.json.template"]) {
      try { manifest = JSON.parse(readFileSync(join(base,name),"utf8")); break; }
      catch (e) { if (e.code !== "ENOENT") throw e; }
    }
    if (!manifest?.id || typeof manifest.id !== "string") throw Error("Invalid plugin manifest in "+p);
    const scope = "plugin/"+manifest.id;
    if (scopes.has(scope)) throw Error("Duplicate plugin source "+scope);
    scopes.add(scope);
    return {base,scope};
  });
  const entries = findings.map(issue => {
    const file = resolve(root,issue.file);
    const plugin = paths.find(p => file.startsWith(p.base+"/"));
    const scope = plugin?.scope ?? "core";
    const path = relative(plugin?.base ?? root,file);
    if (!sources.has(file)) sources.set(file,readFileSync(file,"utf8").split("\n"));
    const text = sources.get(file)[issue.line-1].trim();
    const key = hash([scope,path,issue.rule,issue.detail,text]);
    const nth = (occurrences.get(key) ?? 0) + 1;
    occurrences.set(key,nth);
    return {id:key+"-"+nth,scope,issue};
  });
  return {entries,scopes};
}

export function ratchet(current, {
  baseline = JSON.parse(readFileSync(ledger,"utf8")),
  directory = process.env.NEXUS_BOUNDARY_STATE ||
    join(process.env.XDG_STATE_HOME || join(homedir(),".local/state"),"nexus-release-gates","plugin-boundaries-v1"),
} = {}) {
  const known = new Map(baseline.map(row => [row.id,row]));
  if (known.size !== baseline.length) throw Error("Duplicate baseline IDs");
  // Immutable generations make concurrent release completions compare and
  // publish against the same prior state. An interrupted write is invisible.
  function snapshot() {
    let generation = 0;
    let gone = new Set();
    while (true) {
      const next = join(directory, String(generation + 1) + ".json");
      try {
        const ids = JSON.parse(readFileSync(next, "utf8"));
        if (!Array.isArray(ids) || ids.length <= gone.size || ids.some(id => !known.has(id)) ||
            [...gone].some(id => !ids.includes(id)) || new Set(ids).size !== ids.length) {
          throw Error("Invalid plugin boundary state " + next);
        }
        gone = new Set(ids);
        generation++;
      } catch (e) {
        if (e.code === "ENOENT") return {gone,next};
        throw e;
      }
    }
  }
  const seen = new Set(current.entries.map(e => e.id));
  const remaining = current.entries.filter(e => known.get(e.id)?.verdict !== "false positive");
  const removed = baseline.filter(row => row.verdict === "real" &&
    current.scopes.has(row.scope) && !seen.has(row.id));
  function check(gone = snapshot().gone) {
    return remaining.filter(e => !known.has(e.id) || gone.has(e.id)).map(e => e.issue);
  }
  return {
    check, count:remaining.length, scopes:[...current.scopes],
    // Create immutable retirement markers only after a successful release.
    // An omitted external checkout is unknown, never evidence of a fix.
    accept() {
      for (let attempt = 0; attempt <= baseline.length; attempt++) {
        const {gone,next} = snapshot();
        if (check(gone).length) throw Error("Plugin boundary regression");
        const updated = new Set([...gone, ...removed.map(row => row.id)]);
        if (updated.size === gone.size) return;
        mkdirSync(directory,{recursive:true,mode:0o700});
        const pending = join(directory, randomUUID()+".tmp");
        writeFileSync(pending,JSON.stringify([...updated]),{flag:"wx",mode:0o600,flush:true});
        try {
          linkSync(pending,next);
          return;
        } catch (e) {
          if (e.code !== "EEXIST") throw e;
        } finally {
          unlinkSync(pending);
        }
      }
      throw Error("Concurrent plugin boundary releases did not settle");
    }
  };
}
