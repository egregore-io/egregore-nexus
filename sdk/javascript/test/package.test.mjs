import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile, realpath, readdir, lstat } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import * as sdk from '@egregore/nexus-sdk';
test('SDK owns the exact MIT ws dependency and exports its live and lossless surface', async () => {
  const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url)));
  const lock = JSON.parse(await readFile(new URL('../package-lock.json', import.meta.url)));
  const wsUrl = new URL('../node_modules/ws/package.json', import.meta.url);
  assert.equal((await lstat(new URL('../node_modules/', import.meta.url))).isSymbolicLink(), false);
  assert.equal((await lstat(new URL('../node_modules/ws/', import.meta.url))).isSymbolicLink(), false);
  const ws = JSON.parse(await readFile(wsUrl));
  assert.equal(pkg.dependencies.ws, '8.22.0'); assert.equal(ws.version, '8.22.0');
  assert.equal(lock.packages['node_modules/ws'].version, '8.22.0');
  assert.equal(ws.license, 'MIT'); assert.equal(pkg.engines.node, '>=20');
  assert.equal((await realpath(wsUrl)).startsWith(await realpath(new URL('../node_modules/', import.meta.url))), true);
  assert.match(await readFile(new URL('../node_modules/ws/LICENSE', import.meta.url), 'utf8'), /Permission is hereby granted/);
  const root = new URL('../node_modules/ws/', import.meta.url);
  async function files(path = '') {
    const out = [];
    for (const entry of await readdir(new URL(path, root), { withFileTypes: true })) {
      if (entry.isDirectory()) out.push(...await files(`${path}${entry.name}/`));
      else { assert.ok(entry.isFile(), 'no borrowed dependency symlinks'); out.push(path + entry.name); }
    }
    return out;
  }
  const paths = (await files()).sort(), digest = createHash('sha256');
  for (const path of paths) digest.update(path + '\0' + createHash('sha256').update(await readFile(new URL(path, root))).digest('hex') + '\n');
  assert.equal(paths.length, 19);
  assert.equal(digest.digest('hex'), '82fda3fce45378d4be16230987eaf1eb07617c437c29e0e9da524209d6f55e6f');
  for (const name of ['Client', 'AcpChannel', 'AcpChannelError', 'AcpRemoteError', 'JsonNumber', 'AcpProtocolError', 'parseAcpJson', 'parseAcpMessage', 'stringifyAcpJson', 'Messaging', 'TransportError', 'Mcp', 'McpError']) assert.equal(typeof sdk[name], 'function', name);
});
