import test from 'node:test';
import assert from 'node:assert/strict';
import { Client } from '../src/index.mjs';

test('Client.jobs calls /api/v1/jobs endpoints with bearer auth', async () => {
  const seen = [];
  const fakeFetch = async (url, init) => {
    seen.push({ method: init.method, path: new URL(url).pathname + new URL(url).search, body: init.body ? JSON.parse(init.body) : undefined });
    const pathname = new URL(url).pathname;
    let payload = {};
    if (pathname === '/api/v1/jobs' && init.method === 'GET') payload = { jobs: [{ id: 'job_1', name: 'Hourly review' }] };
    else if (pathname === '/api/v1/jobs' && init.method === 'POST') payload = { job: { id: 'job_1', name: 'Hourly review' } };
    else if (pathname === '/api/v1/jobs/job_1/runs') payload = { runs: [{ id: 'jr_1', status: 'ok' }] };
    else if (pathname === '/api/v1/jobs/job_1/run') payload = { id: 'job_1', status: 'ok' };
    else if (pathname === '/api/v1/jobs/job_1' && init.method === 'DELETE') payload = { deleted: true, id: 'job_1' };
    else payload = { job: { id: 'job_1', enabled: pathname.endsWith('/resume') } };
    const bodyBytes = new TextEncoder().encode(JSON.stringify(payload));
    return new Response(bodyBytes, { status: 200, headers: { 'content-type': 'application/json' } });
  };

  const client = new Client('http://127.0.0.1:4100', 'tok-test', { fetch: fakeFetch });
  const created = await client.jobs.create({ name: 'Hourly review', target: 'coordinator', message: 'Check queue', scheduleKind: 'interval', intervalSecs: 3600 });
  assert.equal(created.id, 'job_1');
  const listed = await client.jobs.list();
  assert.equal(listed.length, 1);
  const paused = await client.jobs.pause('job_1');
  assert.equal(paused.enabled, false);
  const resumed = await client.jobs.resume('job_1');
  assert.equal(resumed.enabled, true);
  const ran = await client.jobs.runNow('job_1');
  assert.equal(ran.status, 'ok');
  const runs = await client.jobs.runs('job_1', { limit: 10 });
  assert.equal(runs.length, 1);
  const del = await client.jobs.delete('job_1');
  assert.equal(del.deleted, true);

  assert.deepEqual(
    seen.map((s) => `${s.method} ${s.path}`),
    [
      'POST /api/v1/jobs',
      'GET /api/v1/jobs',
      'POST /api/v1/jobs/job_1/pause',
      'POST /api/v1/jobs/job_1/resume',
      'POST /api/v1/jobs/job_1/run',
      'GET /api/v1/jobs/job_1/runs?limit=10',
      'DELETE /api/v1/jobs/job_1',
    ],
  );
  await client.close();
});
