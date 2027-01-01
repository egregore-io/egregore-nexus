import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Storage } from '@egregore/nexus-sdk/objects';

test('storage list uses a fixed local query and keeps unknown distinct from zero', async () => {
  const entry = { key:'logs', kind:'logs', label:'Logs', owner:null, bytes:null, files:null, modifiedAt:null, inUse:true, former:false };
  const entries = [entry];
  const binding = { daemonBootId:'boot', capabilities:[], signal:new AbortController().signal, current:()=>true,
    transport:{ write:async (bytes, options)=>{
      assert.equal(options.operator, true);
      assert.deepEqual(JSON.parse(new TextDecoder().decode(bytes)), { mode:'query', method:'storage.list', params:{} });
      return new TextEncoder().encode(JSON.stringify({ measuredAt:1, entries }));
    }}};
  const answer = await Storage.list(binding);
  assert.equal(answer.state, 'done');
  assert.equal(answer.value.entries[0].bytes, null);
  entries.push(entry);
  assert.equal((await Storage.list(binding)).state, 'unknown');
});
