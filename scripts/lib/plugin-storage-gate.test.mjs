import { test } from "node:test";
import { deepStrictEqual, equal } from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, basename } from "node:path";
import { checkPluginStorage } from "./plugin-storage-gate.mjs";

const storage = {
  prefix: "demo_",
  ownedFiles: [{ file: "inbox.db" }],
  consumes: [{ plugin: "core", name: "core_shared_sessions_v1", access: "read" }],
};

function run(t, files, spec = storage) {
  const root = mkdtempSync(join(tmpdir(), "plugin-boundary-"));
  t.after(() => rmSync(root, { force: true, recursive: true }));
  writeFileSync(join(root, "nexus-plugin.json.template"), JSON.stringify({ storage: spec }, null, 2));
  for (const [file, body] of Object.entries(files)) writeFileSync(join(root, file), body);
  const hits = [];
  checkPluginStorage(root, (path, line, rule, detail) => hits.push([basename(path), line, rule, detail]));
  return hits;
}

test("prefixed DDL and consumed reads pass; private schema stays file-local", t => {
  const hits = run(t, {
    "inbox.rs": 'home.join("inbox.db");\nquery("CREATE TABLE inbox_local(id INT); SELECT * FROM inbox_local");',
    "init.sql": "CREATE TABLE demo_cache(id INT); CREATE INDEX idx_cache ON demo_cache(id);",
    "run.ts": "db.query('SELECT * FROM demo_cache JOIN core_shared_sessions_v1 ON 1');",
    "another.rs": 'query("SELECT * FROM inbox_local");',
    "ignored.test.js": 'db.open("nexus.db")',
  });
  deepStrictEqual(hits, [["another.rs", 1, "plugin-storage", "undeclared read of inbox_local"]]);
});

test("cross-plugin writes including read-only views, joins, DDL and file references fail", t => {
  const hits = run(t, {
    "main.mjs": '// "fake.db"\nopen("transport.db");\nq("UPDATE core_shared_sessions_v1 SET x=1");',
    "run.sql": "DELETE FROM core_shared_sessions_v1;\nSELECT * FROM demo_ok JOIN main.foreign_table ON 1;\nCREATE INDEX idx_a ON other_grants(id);",
    "run.rs": 'exec("INSERT OR REPLACE INTO accounts_items VALUES (1)");',
  });
  deepStrictEqual(hits.map(([f, l, r]) => [f, l, r]).sort(), [
    ["main.mjs", 2, "plugin-file"], ["main.mjs", 3, "plugin-storage"],
    ["run.rs", 1, "plugin-storage"], ["run.sql", 1, "plugin-storage"],
    ["run.sql", 2, "plugin-storage"], ["run.sql", 3, "plugin-storage"],
  ]);
});

test("a manifest cannot export or declare tables outside its prefix", t => {
  const hits = run(t, {}, { ...storage, tables: { wrong_name: {} }, exports: [{ name: "others" }] });
  equal(hits.length, 2);
  for (const [file, line, rule] of hits) {
    equal(file, "nexus-plugin.json.template");
    equal(rule, "plugin-prefix");
    equal(line > 1, true);
  }
});
