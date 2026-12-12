import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createReadStream, lstatSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { verifiedAcp } from '../packages/nexus-cli/lib/native-package.mjs';
import { facade, gateway, nativeTargets, releasePackageNames, tarballName, umbrella, usesPlatformPackages } from './nexus-npm-release-layout.mjs';

const [directory, version] = process.argv.slice(2);
if (!directory || !/^\d+\.\d+\.\d+$/.test(version ?? '')) throw new Error('Expected a tarball directory and release version');
const names = releasePackageNames(version);
const files = names.map(name => tarballName(name, version));
const found = readdirSync(directory).filter(file => file.endsWith('.tgz')).sort();
if (JSON.stringify(found) !== JSON.stringify([...files].sort())) throw new Error('Release tarball set differs from expected inventory');

function entry(archive, file, encoding = 'utf8') {
  return execFileSync('tar', ['-xOzf', archive, `package/${file}`], { encoding, maxBuffer: 192 * 1024 * 1024 });
}

// Check the actual tarball, including reused native artifacts, against this release's pins.
function verifyAdapters(archive, expected) {
  const temp = mkdtempSync(join(tmpdir(), 'nexus-packet-'));
  try {
    execFileSync('tar', ['-xzf', archive, '-C', temp, 'package/acp']);
    const acp = join(temp, 'package/acp');
    const pinned = readFileSync(new URL('../core/crates/nexus-common/src/acp-manifest.json', import.meta.url), 'utf8');
    if (!verifiedAcp(acp, expected)
        || readFileSync(join(acp, 'manifest.json'), 'utf8').replaceAll('\r\n', '\n') !== pinned.replaceAll('\r\n', '\n')) {
      throw new Error(`${archive} has missing or mismatched ACP adapters`);
    }
  } finally {
    rmSync(temp, { recursive: true, force: true });
  }
}

const packages = [];
for (const [index, name] of names.entries()) {
  const file = files[index];
  const archive = join(directory, file);
  const stat = lstatSync(archive);
  if (!stat.isFile()) throw new Error(`${file} must be a regular file`);
  const manifest = JSON.parse(entry(archive, 'package.json'));
  if (manifest.name !== name || manifest.version !== version || manifest.private || manifest.publishConfig?.access !== 'public') {
    throw new Error(`${file} has incorrect public package identity`);
  }
  let native;
  if (usesPlatformPackages(version)) {
    if (name === umbrella && ([facade, gateway].some(dep => manifest.dependencies?.[dep] !== version)
        || [manifest.dependencies, manifest.optionalDependencies, manifest.peerDependencies].some(deps => deps?.['@anthropic-ai/claude-code']))) {
      throw new Error('Umbrella dependencies differ from the release or include Claude Code');
    }
    if (name === facade && (nativeTargets.some(target => manifest.optionalDependencies?.[`${facade}-${target}`] !== version)
        || Object.keys(manifest.optionalDependencies ?? {}).length !== nativeTargets.length || manifest.files?.includes('native'))) {
      throw new Error('CLI facade must pin all five optional packages and exclude native files');
    }
    if (name === gateway) {
      for (const path of ['headless.mjs', 'sqlite-worker.mjs', 'THIRD_PARTY_NOTICES.txt']) {
        if (!entry(archive, `dist-gateway/${path}`, null).length) throw new Error(`Gateway bundle is missing ${path}`);
      }
    }
    if (name.startsWith(`${facade}-`)) {
      const target = name.slice(facade.length + 1);
      const [os, cpu] = target.split('-');
      const executable = `bin/nexus${os === 'win32' ? '.exe' : ''}`;
      native = JSON.parse(entry(archive, 'integrity.json'));
      verifyAdapters(archive, native.acpSha256);
      const binary = entry(archive, executable, null);
      if (native.target !== target || native.version !== version || native.sha256 !== createHash('sha256').update(binary).digest('hex')
          || JSON.stringify(manifest.os) !== JSON.stringify([os]) || JSON.stringify(manifest.cpu) !== JSON.stringify([cpu])
          || JSON.stringify(manifest.libc) !== (os === 'linux' ? '["glibc"]' : undefined)) {
        throw new Error(`${file} has incorrect native binary, integrity, or platform selectors`);
      }
    }
  }
  const sha256 = createHash('sha256');
  const sha512 = createHash('sha512');
  for await (const chunk of createReadStream(archive)) {
    sha256.update(chunk);
    sha512.update(chunk);
  }
  packages.push({ name, version, file, bytes: stat.size, sha256: sha256.digest('hex'),
    integrity: `sha512-${sha512.digest('base64')}`, ...(native ? { native } : {}) });
}
console.log(JSON.stringify({ version, packages }, null, 2));
