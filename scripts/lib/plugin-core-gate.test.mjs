import { audit } from "../nexus-plugin-boundary-gate.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

test("production literals and migrations retain file and line, including migrations in loaders", t => {
  const root = mkdtempSync(join(tmpdir(),"gate-"));
  t.after(() => rmSync(root,{recursive:true,force:true}));
  const src = join(root,"core/crates/nexus/src");
  mkdirSync(join(src,"cli"),{recursive:true});
  writeFileSync(join(root,"core/Cargo.toml"),"[workspace]\n");
  writeFileSync(join(src,"cli/plugin_registry.rs"),'"accounts"\n"CREATE TABLE accounts_data(x INT)"');
  writeFileSync(join(src,"host.rs"),[
    '// "accounts"', 'let name = "identities";', 'let f = "inbox.db";',
    '"SELECT * FROM gateway_messages"', 'let plugin_id = "proxy";',
    '#[cfg(test)]','mod tests {','    "identities"','}', 'include_str!("../../migrations/identity/data.sql");'
  ].join("\n"));
  assert.deepEqual(audit(root).map(x => [x.rule,x.line]),[
    ["core-migration",2],["core-literal",2],["core-literal",3],["core-table",4],
    ["core-literal",5],["core-migration",10]
  ]);
});
