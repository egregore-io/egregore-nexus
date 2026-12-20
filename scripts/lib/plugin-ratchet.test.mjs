import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { audit } from "../nexus-plugin-boundary-gate.mjs";
import { identify, ratchet } from "./plugin-ratchet.mjs";

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(),"ratchet-"));
  t.after(() => rmSync(root,{recursive:true,force:true}));
  const src = join(root,"core/crates/x/src");
  mkdirSync(src,{recursive:true});
  writeFileSync(join(root,"core/Cargo.toml"),"[workspace]\n");
  function scan(text) {
    writeFileSync(join(src,"host.rs"),text);
    return identify(root,audit(root),[]);
  }
  const baseline = scan('let a = "accounts";\nlet b = "pact";').entries.map(e => ({...e,verdict:"real"}));
  const options = {baseline,directory:join(root,"state")};
  return {src, scan, options, run:text=>ratchet(scan(text),options)};
}

test("line drift passes but a different statement or duplicate fails even with fewer matches", t => {
  const {run} = fixture(t);
  assert.deepEqual(run('\nlet a = "accounts";').check(),[]);
  assert.equal(run('let different = "accounts";').check().length,1);
  assert.equal(run('let a = "accounts";\nlet a = "accounts";').check()[0].line,2);
});

test("only accepted fixes retire a finding and later reintroduction fails", t => {
  const {run} = fixture(t);
  assert.throws(()=>run('let x = "identities";').accept());
  const old = run('let a = "accounts";\nlet b = "pact";');
  old.accept();
  run('let a = "accounts";').accept();
  assert.equal(old.check().length,1);
  assert.throws(()=>old.accept());
});

test("an omitted sibling cannot retire its entries", t => {
  const {run,options} = fixture(t);
  options.baseline[0].scope = "plugin/proxy";
  run("").accept();
  assert.equal(run('let a = "accounts";').check().length,0);
});

test("test imports, inline test functions and fixtures do not hide production code", t => {
  const {src,scan} = fixture(t);
  mkdirSync(join(src,"test-fixtures"));
  writeFileSync(join(src,"test-fixtures/a.ts"),'import "nexus-accounts"');
  writeFileSync(join(src,"a.case.ts"),'import "nexus-accounts"');
  const result = scan('#[test]\nfn sample() {\n "identities"\n}\n#[cfg(test)]\nuse foo;\nlet a = "accounts";');
  assert.deepEqual(result.entries.map(e=>e.issue.line),[7]);
});

test("a competing release cannot reintroduce a finding or retire its own fixes on failure", t => {
  const {run} = fixture(t);
  const first = run('let a = "accounts";');
  const second = run('let b = "pact";');
  first.accept();
  assert.throws(()=>second.accept());
  assert.deepEqual(first.check(),[]);
});

test("release gate refuses an unlisted plugin write before loading the harness", async t => {
  const {src} = fixture(t);
  writeFileSync(join(src,"nexus-plugin.json"),JSON.stringify({id:"example",storage:{prefix:"example_"}}));
  writeFileSync(join(src,"foreign.sql"),"UPDATE foreign_rows SET value=1;");
  const proxy = join(src,"src");
  mkdirSync(proxy);
  for (const name of ["model-http","control-auth"]) writeFileSync(join(proxy,name+".mjs"),"throw Error('harness loaded')");
  const {runZeroCreditReleaseGate} = await import("../nexus-zero-credit-release-gate.mjs");
  await assert.rejects(runZeroCreditReleaseGate({proxyDir:src}),/foreign\.sql:1 .*foreign_rows/);
});
