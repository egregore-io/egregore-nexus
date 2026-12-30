// Fail-closed runtime isolation guard for the sealed-container agent lifecycle matrix.
// Refuses to execute outside a throwaway container, or whenever a real ~/.nexus directory
// or an active nexus-daemon.service is present, or when NEXUS_HOME escapes /work.

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export function isContainerEnvironment({ existsSync = fs.existsSync, readFileSync = fs.readFileSync } = {}) {
  if (existsSync('/.dockerenv') || existsSync('/run/.containerenv')) {
    return true;
  }
  try {
    const cgroup = String(readFileSync('/proc/1/cgroup', 'utf8') || '');
    if (/(?:docker|containerd|kubepods|podman|libpod|lxc)/i.test(cgroup)) {
      return true;
    }
  } catch {}
  return false;
}

export function isSystemdNexusDaemonActive({ runSync = spawnSync } = {}) {
  try {
    const res = runSync('systemctl', ['--user', 'is-active', 'nexus-daemon.service'], {
      encoding: 'utf8',
      timeout: 2_000,
    });
    const out = String(res?.stdout || '').trim().toLowerCase();
    if (out === 'active' || out === 'activating' || out === 'reloading') {
      return true;
    }
  } catch {}
  return false;
}

export function assertSealedContainerRuntime({
  env = process.env,
  nexusHome,
  existsSync = fs.existsSync,
  readFileSync = fs.readFileSync,
  homedirFn = os.homedir,
  userInfoFn = os.userInfo,
  runSync = spawnSync,
} = {}) {
  if (!isContainerEnvironment({ existsSync, readFileSync })) {
    return {
      ok: false,
      reason: 'refusing to run agent matrix outside a throwaway container (no container marker found)',
    };
  }

  const candidateHomes = new Set();
  for (const h of [
    typeof env.HOME === 'string' ? env.HOME.trim() : '',
    (() => {
      try {
        return String(homedirFn() || '').trim();
      } catch {
        return '';
      }
    })(),
    (() => {
      try {
        return String(userInfoFn()?.homedir || '').trim();
      } catch {
        return '';
      }
    })(),
  ]) {
    if (h) candidateHomes.add(path.resolve(h));
  }

  for (const homeDir of candidateHomes) {
    const realNexusDir = path.join(homeDir, '.nexus');
    if (existsSync(realNexusDir)) {
      return {
        ok: false,
        reason: `refusing to run agent matrix: real ~/.nexus detected at ${realNexusDir}`,
      };
    }
  }

  const resolvedNexusHome = path.resolve(String(nexusHome || env.NEXUS_HOME || '/work/h'));
  const allowedRoot = path.resolve('/work');
  if (
    resolvedNexusHome === allowedRoot ||
    !resolvedNexusHome.startsWith(`${allowedRoot}${path.sep}`)
  ) {
    return {
      ok: false,
      reason: `refusing to run agent matrix: NEXUS_HOME (${resolvedNexusHome}) must stay strictly inside /work/`,
    };
  }

  if (isSystemdNexusDaemonActive({ runSync })) {
    return {
      ok: false,
      reason: 'refusing to run agent matrix: active nexus-daemon.service detected',
    };
  }

  return { ok: true, reason: '', nexusHome: resolvedNexusHome };
}
