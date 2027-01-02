#!/usr/bin/env node
// Native npm installation and optional isolated runtime smoke.
import * as fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { facade, gateway, nativeTargets, releasePackageNames, releaseTarballs, tarballName, umbrella, usesPlatformPackages } from './nexus-npm-release-layout.mjs';
import { startFixtureRegistry } from './nexus-macos-update-fixture-registry.mjs';

const REGISTRY = 'https://registry.npmjs.org/';
const SEMVER = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*))?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$/;
const HELP = `Usage: node scripts/nexus-macos-npm-install-smoke.mjs
  --mode candidate|registry --version SEMVER --arch arm64|x64 --output PATH
  optional:  --runtime required|launchd-e2e
  candidate: --tarballs DIR
  registry:  --selector exact|latest

Requires native macOS of the requested architecture (no Rosetta/platform override).
Uses fresh temporary HOME, npm prefix/cache and empty npmrc files; public npm only.
Candidate installs the exact assembled packages with normal lifecycle scripts.
Registry installs only @egregore/nexus (exact version or latest), then verifies
installed package versions and public dist SHA-512s using script-free npm pack fetches.
With --runtime required, verifies the signature and starts and stops a disposable
daemon and loopback Gateway. With --runtime launchd-e2e, GitHub-hosted candidate
jobs also exercise the daemon LaunchAgent and a model-free DM/reply round trip.
Writes a JSON receipt to a new output path and removes temporary installed files.
--help performs no filesystem writes, network, installation or child execution.
`;

export function parseArgs(argv) {
  if (argv.length === 1 && ['--help', '-h'].includes(argv[0])) return { help: true };
  const options = {};
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i];
    if (!['--mode', '--version', '--arch', '--output', '--tarballs', '--selector', '--runtime'].includes(key)) throw new Error(`unknown argument: ${key}`);
    if (Object.hasOwn(options, key.slice(2))) throw new Error(`duplicate argument: ${key}`);
    if (!argv[i + 1] || argv[i + 1].startsWith('--')) throw new Error(`missing value for ${key}`);
    options[key.slice(2)] = argv[i + 1];
  }
  validateOptions(options);
  return options;
}

function validateOptions(options) {
  if (!['candidate', 'registry'].includes(options.mode)) throw new Error('--mode must be candidate or registry');
  if (typeof options.version !== 'string' || !SEMVER.test(options.version)) throw new Error('--version must be strict SemVer without a v prefix');
  if (!['arm64', 'x64'].includes(options.arch)) throw new Error('--arch must be arm64 or x64');
  if (typeof options.output !== 'string' || !options.output.trim() || options.output === '-') throw new Error('--output must name a new receipt file');
  if (options.runtime !== undefined && !['required', 'launchd-e2e'].includes(options.runtime)) {
    throw new Error('--runtime must be required or launchd-e2e');
  }
  if (options.runtime === 'launchd-e2e' && options.mode !== 'candidate') {
    throw new Error('--runtime launchd-e2e requires candidate mode');
  }
  if (options.mode === 'candidate') {
    if (typeof options.tarballs !== 'string' || !options.tarballs.trim()) throw new Error('candidate --tarballs is required');
    if (options.selector !== undefined) throw new Error('--selector is registry-only');
  } else {
    if (!['exact', 'latest'].includes(options.selector)) throw new Error('registry --selector must be exact or latest');
    if (options.tarballs !== undefined) throw new Error('--tarballs is candidate-only');
  }
}

// Deliberately built from an allowlist, never from the caller's environment.
export function cleanEnvironment(root, nodePath) {
  return {
    HOME: join(root, 'home'), TMPDIR: join(root, 'tmp'),
    PATH: [join(root, 'prefix/bin'), dirname(nodePath), '/usr/bin', '/bin', '/usr/sbin', '/sbin'].join(':'),
    LANG: 'C', LC_ALL: 'C', CI: 'true',
    npm_config_registry: REGISTRY,
    npm_config_userconfig: join(root, 'user.npmrc'),
    npm_config_globalconfig: join(root, 'global.npmrc'),
    npm_config_prefix: join(root, 'prefix'), npm_config_cache: join(root, 'cache'),
    npm_config_ignore_scripts: 'false', npm_config_audit: 'false', npm_config_fund: 'false',
    npm_config_update_notifier: 'false',
  };
}

function tarballPaths(options) {
  return releaseTarballs(options.tarballs, options.version);
}

export function installArguments(options) {
  return ['install', '--global', '--foreground-scripts', '--no-audit', '--no-fund',
    ...(options.mode === 'candidate' && !usesPlatformPackages(options.version) ? tarballPaths(options)
      : [options.mode === 'candidate' || options.selector === 'exact' ? `${umbrella}@${options.version}` : umbrella])];
}

function contained(parent, child, label) {
  const rel = relative(parent, child);
  if (!rel || rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) throw new Error(`${label} escapes required installed directory: ${child}`);
  return child;
}

function readJSON(io, path) { return JSON.parse(io.readFileSync(path, 'utf8')); }
function digest(io, path, algorithm, encoding) { return createHash(algorithm).update(io.readFileSync(path)).digest(encoding); }
function integrity(io, path) { return `sha512-${digest(io, path, 'sha512', 'base64')}`; }

function installedPackages(io, globalRoot, version, arch) {
  const umbrellaManifest = join(globalRoot, `${umbrella}/package.json`);
  const requireInstalled = createRequire(umbrellaManifest);
  const cliManifest = requireInstalled.resolve(`${facade}/package.json`);
  const requireCli = createRequire(cliManifest);
  const names = [umbrella, facade, gateway];
  const platform = `${facade}-darwin-${arch}`;
  if (usesPlatformPackages(version)) {
    names.push(platform);
    for (const target of nativeTargets.filter(target => target !== `darwin-${arch}`)) {
      const foreign = `${facade}-${target}`;
      try {
        requireCli.resolve(`${foreign}/package.json`);
        throw new Error(`Installed unexpected native package ${foreign}`);
      } catch (error) {
        if (error.code !== 'MODULE_NOT_FOUND') throw error;
      }
    }
  }
  return names.map((name) => {
    const manifest = io.realpathSync(name === umbrella ? umbrellaManifest
      : (name === platform ? requireCli : requireInstalled).resolve(`${name}/package.json`));
    contained(globalRoot, manifest, name);
    const pkg = readJSON(io, manifest);
    if (pkg.name !== name || pkg.version !== version) throw new Error(`installed package name/version mismatch: ${name}, expected ${version}, got ${pkg.name}@${pkg.version}`);
    if (name === umbrella && [facade, gateway].some((dep) => pkg.dependencies?.[dep] !== version)) throw new Error('umbrella dependency version is not exact expected version');
    const directory = dirname(manifest);
    if (name === facade) {
      const launcher = io.realpathSync(requireInstalled.resolve(`${name}/bin/nexus.mjs`));
      contained(directory, launcher, 'resolved CLI launcher');
    }
    return { name, version: pkg.version, directory, manifest, legacyIntegrity: pkg._integrity, legacyResolved: pkg._resolved };
  });
}

function compareInstalledLocks(io, globalRoot, packages, artifacts) {
  const checks = [];
  const lockPaths = [join(globalRoot, '.package-lock.json'), join(globalRoot, 'package-lock.json')];
  for (const lockPath of lockPaths) {
    if (!io.existsSync(lockPath)) continue;
    const lock = readJSON(io, lockPath);
    for (const pkg of packages) {
      // Hidden npm lock keys are relative to node_modules; standard locks use node_modules/.
      const rel = relative(globalRoot, pkg.directory).split(sep).join('/');
      const entry = lock.packages?.[rel] ?? lock.packages?.[`node_modules/${rel}`];
      if (!entry) continue;
      const artifact = artifacts.find((a) => a.name === pkg.name);
      if (entry.version && entry.version !== pkg.version) throw new Error(`installed lock version mismatch for ${pkg.name}`);
      if (entry.integrity && entry.integrity !== artifact.integrity) throw new Error(`installed lock integrity mismatch for ${pkg.name}`);
      if (entry.resolved && artifact.tarball && entry.resolved !== artifact.tarball) throw new Error(`installed lock resolved mismatch for ${pkg.name}`);
      checks.push({ name: pkg.name, lockPath, integrity: entry.integrity ?? null, resolved: entry.resolved ?? null, integrityCompared: Boolean(entry.integrity) });
    }
  }
  for (const pkg of packages) {
    if (!pkg.legacyIntegrity) continue;
    const artifact = artifacts.find((a) => a.name === pkg.name);
    if (pkg.legacyIntegrity !== artifact.integrity) throw new Error(`installed manifest integrity mismatch for ${pkg.name}`);
    checks.push({ name: pkg.name, manifest: pkg.manifest, integrity: pkg.legacyIntegrity, resolved: pkg.legacyResolved ?? null, integrityCompared: true });
  }
  return { status: checks.length ? 'available' : 'unavailable-global-install-no-lock', checks,
    note: 'npm global installs may omit locks. Exact installed package names/versions are checked; npm performs install integrity verification. No installed-byte equivalence is claimed when integrity evidence is absent.' };
}

const DAEMON_LABEL = 'io.egregore.nexus.daemon';

function waitForDaemon(io, invoke, home, target) {
  const deadline = Date.now() + 20_000;
  const sleepWord = new Int32Array(new SharedArrayBuffer(4));
  while (Date.now() < deadline) {
    const { stdout } = invoke('/bin/launchctl', ['print', target]);
    const pid = stdout.match(/^\s*pid = (\d+)\s*$/m)?.[1];
    const pidFile = join(home, 'daemon.pid');
    if (pid && io.existsSync(pidFile) && io.readFileSync(pidFile, 'utf8').trim() === pid
        && io.existsSync(join(home, 'daemon-ipc.sock'))) {
      return pid;
    }
    Atomics.wait(sleepWord, 0, 0, 200);
  }
  throw new Error('LaunchAgent did not start the daemon before the readiness deadline');
}

function smokeRuntime(io, command, env, wrapper, native, receipt, mode) {
  // macOS has a short sockaddr_un path limit. Keep the runtime independent of
  // the npm cache and the runner's launchd services.
  const home = io.mkdtempSync('/tmp/nx-mac-');
  const nexusHome = join(home, '.nexus');
  io.mkdirSync(nexusHome, { recursive: true, mode: 0o700 });
  receipt.runtime = { status: 'failed' };
  const runtimeEnv = {
    ...env,
    HOME: home, NEXUS_HOME: nexusHome, TMPDIR: home, XDG_RUNTIME_DIR: home,
    NEXUS_NO_SETUP: '1', NEXUS_REVIVE_ON_STARTUP: 'false',
    NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL: '1', NEXUS_SKIP_AGENT_HOOK_INSTALL: '1',
    NEXUS_GATEWAY_BIND: '127.0.0.1',
    NEXUS_GATEWAY_BIN: join(env.npm_config_prefix, 'bin/nexus-gateway'),
  };
  const invoke = (executable, args, statuses = [0]) => command(executable, args, statuses, runtimeEnv);
  const launchd = mode === 'launchd-e2e';
  const domain = `gui/${process.getuid?.()}`;
  const target = `${domain}/${DAEMON_LABEL}`;
  const plist = join(home, 'Library', 'LaunchAgents', `${DAEMON_LABEL}.plist`);
  const gatewayPlist = join(home, 'Library', 'LaunchAgents', 'io.egregore.nexus.gateway.plist');
  const errors = [];
  let daemonAttempted = false;
  let gatewayAttempted = false;
  try {
    invoke('/usr/bin/codesign', ['--verify', '--strict', native]);
    if (launchd) {
      // The product uses fixed launchd labels. Verify all are free before touching
      // the runner's GUI domain, even though the smoke uses a temporary HOME.
      for (const label of [DAEMON_LABEL, 'io.egregore.nexus.gateway', 'io.egregore.nexus.webconsole']) {
        invoke('/bin/launchctl', ['print', `${domain}/${label}`], [113]);
      }
      // launchd supplies its own HOME. Keep the store in the same private
      // runtime directory even when the service expands paths independently.
      io.writeFileSync(join(nexusHome, 'nexus.toml'), `db_path = ${JSON.stringify(join(nexusHome, 'nexus.db'))}\n`, { mode: 0o600 });
      daemonAttempted = true;
      // The native executable installs just the daemon. The npm umbrella
      // launcher would also install a Gateway service as a side effect.
      invoke(native, ['daemon', 'install']);
      if (!io.existsSync(plist)) throw new Error('Nexus did not install its LaunchAgent in the temporary home');
      const installedPid = waitForDaemon(io, invoke, nexusHome, target);
      invoke(wrapper, ['daemon', 'stop']);
      invoke('/bin/launchctl', ['print', target], [113]);
      invoke(wrapper, ['daemon', 'start']);
      const startedPid = waitForDaemon(io, invoke, nexusHome, target);
      if (installedPid === startedPid) throw new Error('daemon start did not produce a new LaunchAgent PID');
      receipt.runtime.launchd = { target, installedPid, startedPid };
    } else {
      daemonAttempted = true;
      invoke(wrapper, ['daemon', 'start']);
    }
    gatewayAttempted = true;
    if (launchd) {
      invoke(wrapper, ['gateway', 'install']);
      const node = invoke('/usr/bin/plutil', ['-extract', 'ProgramArguments.0', 'raw', gatewayPlist]).stdout.trim();
      if (!isAbsolute(node) || io.realpathSync(node) !== io.realpathSync(receipt.host.nodeExecutable)) {
        throw new Error('Gateway LaunchAgent must run the absolute Node executable used to install it');
      }
      const definition = io.readFileSync(gatewayPlist, 'utf8');
      const legacy = definition.replace(
        /(<key>ProgramArguments<\/key><array>)<string>[^<]+<\/string>(<string>[^<]+<\/string><\/array>)/,
        '$1$2',
      );
      if (legacy === definition) throw new Error('Gateway LaunchAgent must put its npm launcher after Node');
      invoke(wrapper, ['gateway', 'stop']);
      io.writeFileSync(gatewayPlist, legacy);
      invoke(wrapper, ['gateway', 'start']);
      if (io.readFileSync(gatewayPlist, 'utf8') !== definition) {
        throw new Error('Gateway start did not upgrade the old npm LaunchAgent to the absolute Node path');
      }
      receipt.runtime.launchd.gatewayNode = node;
      receipt.runtime.launchd.legacyGatewayDefinitionUpgraded = true;
    } else {
      invoke(wrapper, ['gateway', 'start']);
    }
    const { url } = readJSON(io, join(nexusHome, 'gateway.json'));
    if (typeof url !== 'string' || !/^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}$/.test(url)) {
      throw new Error('Gateway discovery did not report a loopback address');
    }
    invoke('/usr/bin/curl', ['--noproxy', '*', '--fail', '--silent', '--show-error', '--max-time', '5', `${url}/api/v1/health`]);
    if (launchd) {
      const echo = invoke(process.execPath, [fileURLToPath(new URL('./nexus-macos-echo-smoke.mjs', import.meta.url)), wrapper]);
      receipt.runtime.echo = JSON.parse(echo.stdout);
    }
  } catch (error) {
    errors.push(error.message);
  } finally {
    const services = [];
    if (gatewayAttempted) services.push('gateway');
    if (daemonAttempted && !launchd) services.push('daemon');
    for (const service of services) {
      try {
        invoke(wrapper, [service, 'stop', '--force']);
        if (launchd) invoke(wrapper, ['gateway', 'uninstall']);
      } catch (error) {
        errors.push(error.message);
      }
    }
    if (launchd && daemonAttempted) {
      try {
        if (invoke('/bin/launchctl', ['print', target], [0, 113]).status === 0) {
          invoke(wrapper, ['daemon', 'stop']);
        }
      } catch (error) {
        errors.push(error.message);
      }
      try {
        invoke(native, ['daemon', 'uninstall']);
        invoke('/bin/launchctl', ['print', target], [113]);
        if (io.existsSync(plist)) throw new Error('Nexus left its LaunchAgent definition installed');
      } catch (error) {
        errors.push(error.message);
      }
    }
    io.rmSync(home, { recursive: true, force: true });
  }
  if (errors.length) throw new Error(errors.join('\n'));
  receipt.runtime.status = 'passed';
}

// Ordinary dependency injection supports unit fixtures, never CLI platform/path overrides.
export function runSmoke(options, dependencies = {}) {
  validateOptions(options);
  const platform = dependencies.platform ?? process.platform;
  const arch = dependencies.arch ?? process.arch;
  if (platform !== 'darwin') throw new Error('requires native process.platform darwin; refusing before side effects');
  if (arch !== options.arch) throw new Error(`native Node architecture mismatch: requested ${options.arch}, got ${arch}`);
  const hosted = dependencies.githubHosted ?? (
    process.env.GITHUB_ACTIONS === 'true' && process.env.RUNNER_ENVIRONMENT === 'github-hosted'
  );
  if (options.runtime === 'launchd-e2e' && !hosted) {
    throw new Error('launchd-e2e requires a GitHub-hosted Actions runner');
  }
  const io = dependencies.fs ?? fs;
  const output = resolve(options.output);
  if (io.existsSync(output)) throw new Error('--output already exists; refusing to overwrite');
  const receipt = { schemaVersion: 1, status: 'failed', mode: options.mode, version: options.version, arch: options.arch,
    selector: options.selector ?? null, startedAt: new Date().toISOString(), commands: [] };
  let root;
  let registry;
  let failure;
  try {
    const candidateArtifacts = options.mode === 'candidate' ? tarballPaths(options).map((path) => {
      if (!io.existsSync(path) || !io.lstatSync(path).isFile()) throw new Error(`candidate tarball must be an existing regular file (not symlink): ${path}`);
      const name = releasePackageNames(options.version).find(n => basename(path) === tarballName(n, options.version));
      return { name, version: options.version, path, bytes: io.statSync(path).size, integrity: integrity(io, path) };
    }) : [];
    root = io.mkdtempSync(join(dependencies.tempDirectory ?? tmpdir(), 'nexus-macos-npm-install-'));
    const env = cleanEnvironment(root, dependencies.nodePath ?? process.execPath);
    for (const dir of ['home', 'tmp', 'prefix', 'cache', 'downloads']) io.mkdirSync(join(root, dir));
    for (const filename of ['user.npmrc', 'global.npmrc']) io.writeFileSync(join(root, filename), '', { mode: 0o600 });
    receipt.isolation = { root, home: env.HOME, prefix: env.npm_config_prefix, cache: env.npm_config_cache, registry: REGISTRY,
      environmentPolicy: 'explicit-allowlist-no-inherited-credentials-or-native-overrides', removedAfterRun: true };
    const run = dependencies.run ?? ((command, argv, opts) => spawnSync(command, argv, { ...opts, encoding: 'utf8', timeout: 600_000, maxBuffer: 32 * 1024 * 1024 }));
    const command = (executable, argv, acceptedStatuses = [0], commandEnv = env) => {
      const result = run(executable, argv, { env: commandEnv, cwd: root });
      const entry = { executable, argv, status: result.status ?? null, signal: result.signal ?? null, stdout: result.stdout ?? '', stderr: result.stderr ?? '' };
      receipt.commands.push(entry);
      if (result.error || !acceptedStatuses.includes(result.status) || result.signal) throw new Error(`command failed: ${executable} ${argv.join(' ')}${result.error ? `: ${result.error.message}` : ''}`);
      return entry;
    };
    const unameSystem = command('uname', ['-s']).stdout.trim();
    const unameMachine = command('uname', ['-m']).stdout.trim();
    const expectedMachine = options.arch === 'arm64' ? 'arm64' : 'x86_64';
    if (unameSystem !== 'Darwin' || unameMachine !== expectedMachine) throw new Error(`native uname architecture mismatch: ${unameSystem} ${unameMachine}`);
    receipt.host = { platform, arch, unameSystem, unameMachine };
    const translation = command('/usr/sbin/sysctl', ['-in', 'sysctl.proc_translated'], [0, 1]);
    const translationValue = translation.stdout.trim();
    if (translation.status === 0 && translationValue === '1') throw new Error('Rosetta translation is forbidden; a native architecture host is required');
    const absentKey = translationValue === '' && (translation.stderr === '' || /^sysctl: unknown oid ['"]sysctl\.proc_translated['"]\s*$/.test(translation.stderr));
    if (!(translation.status === 0 && translationValue === '0' && translation.stderr === '') && !absentKey) throw new Error('cannot establish native execution: unexpected sysctl translation probe result');
    receipt.host.translation = { ...translation, state: translationValue === '0' ? 'native' : 'absent' };
    Object.assign(receipt.host, { swVers: command('sw_vers', []).stdout,
      nodeVersion: process.version, nodeExecutable: dependencies.nodePath ?? process.execPath,
      npmVersion: command('npm', ['--version']).stdout.trim(), registry: command('npm', ['config', 'get', 'registry']).stdout.trim() });
    if (receipt.host.registry !== REGISTRY) throw new Error('npm registry is not credential-free public registry');
    if (options.mode === 'candidate' && usesPlatformPackages(options.version)) {
      registry = startFixtureRegistry(join(root, 'registry.port'), tarballPaths(options), env);
    }
    const installStarted = Date.now();
    receipt.install = command('npm', installArguments(options), [0], registry ? { ...env, npm_config_registry: registry.url } : env);
    receipt.install.elapsedMs = Date.now() - installStarted;
    const reportedRoot = command('npm', ['root', '--global']).stdout.trim();
    if (!isAbsolute(reportedRoot)) throw new Error('npm global root must be an absolute installed path');
    const globalRoot = contained(io.realpathSync(env.npm_config_prefix), io.realpathSync(reportedRoot), 'npm global root');
    receipt.packages = installedPackages(io, globalRoot, options.version, options.arch);
    const cli = receipt.packages.find((p) => p.name === facade);
    const installedUmbrella = receipt.packages.find((p) => p.name === umbrella);
    const nativePath = join(cli.directory, 'native', `darwin-${options.arch}`, 'nexus');
    const nativeRealPath = contained(cli.directory, io.realpathSync(nativePath), 'native binary');
    if (!io.lstatSync(nativePath).isFile() || !io.statSync(nativeRealPath).isFile()) throw new Error('native binary must be a packaged regular file, not a symlink');
    io.accessSync(nativeRealPath, fs.constants.X_OK);
    const magic = io.readFileSync(nativeRealPath).subarray(0, 4).toString('hex');
    if (!['cffaedfe', 'feedfacf'].includes(magic)) throw new Error(`native binary is not thin 64-bit Mach-O: ${magic}`);
    const file = command('/usr/bin/file', ['-b', nativeRealPath]).stdout;
    const lipo = command('/usr/bin/lipo', ['-archs', nativeRealPath]).stdout.trim();
    if (!file.includes('Mach-O') || !file.includes(expectedMachine) || lipo !== expectedMachine) throw new Error(`native Mach-O architecture mismatch: file=${file}, lipo=${lipo}`);
    receipt.native = { path: nativePath, realPath: nativeRealPath, magic, file, architectures: lipo.split(/\s+/), sha256: digest(io, nativeRealPath, 'sha256', 'hex') };
    const selectedNative = receipt.packages.find(pkg => pkg.name === `${facade}-darwin-${options.arch}`);
    if (selectedNative) {
      const manifest = readJSON(io, join(selectedNative.directory, 'integrity.json'));
      if (manifest.version !== options.version || manifest.target !== `darwin-${options.arch}` || manifest.sha256 !== receipt.native.sha256
        || digest(io, join(selectedNative.directory, 'bin/nexus'), 'sha256', 'hex') !== receipt.native.sha256) {
        throw new Error('Selected Mac platform binary and compatibility path must match published integrity');
      }
      receipt.native.selectedPackage = selectedNative.name;
      if (candidateArtifacts.length) {
        const installedNames = new Set(receipt.packages.map(pkg => pkg.name));
        receipt.install.nexusTarballBytes = candidateArtifacts.filter(pkg => installedNames.has(pkg.name)).reduce((total, pkg) => total + pkg.bytes, 0);
      }
    }
    const wrapper = join(env.npm_config_prefix, 'bin/nexus');
    const wrapperReal = io.realpathSync(wrapper);
    if (wrapperReal !== io.realpathSync(join(installedUmbrella.directory, 'bin/nexus.mjs'))) throw new Error('installed prefix/bin/nexus does not resolve to installed umbrella launcher');
    receipt.cliVersion = command(wrapper, ['--version']);
    const escapedVer = options.version.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    if (!new RegExp(`^nexus ${escapedVer}(?: \\([^\\s)]+\\))?\\n$`).test(receipt.cliVersion.stdout)) throw new Error('installed nexus --version stdout must match expected version (with optional build revision) plus newline');
    if (receipt.cliVersion.stderr !== '') throw new Error('installed nexus --version stderr must be empty');
    const artifacts = options.mode === 'candidate' ? candidateArtifacts : receipt.packages.map((pkg) => {
      const spec = `${pkg.name}@${pkg.version}`;
      const dist = JSON.parse(command('npm', ['view', spec, 'dist', '--json']).stdout);
      if (!/^sha512-[A-Za-z0-9+/]{86}==$/.test(dist.integrity ?? '')) throw new Error(`public dist integrity must be SHA-512 for ${spec}`);
      const url = new URL(dist.tarball);
      if (url.protocol !== 'https:' || url.hostname !== 'registry.npmjs.org' || url.username || url.password || url.port) throw new Error(`public dist tarball must be credential-free registry.npmjs.org for ${spec}`);
      const downloaded = JSON.parse(command('npm', ['pack', spec, '--ignore-scripts', '--pack-destination', join(root, 'downloads'), '--json']).stdout);
      if (!Array.isArray(downloaded) || downloaded.length !== 1 || typeof downloaded[0].filename !== 'string' || basename(downloaded[0].filename) !== downloaded[0].filename) throw new Error(`unexpected npm pack filename for ${spec}`);
      const path = join(root, 'downloads', downloaded[0].filename);
      if (!io.lstatSync(path).isFile()) throw new Error('downloaded registry tarball must be a regular file');
      const downloadIntegrity = integrity(io, path);
      if (downloadIntegrity !== dist.integrity) throw new Error(`public tarball SHA-512 integrity mismatch for ${spec}`);
      return { name: pkg.name, version: pkg.version, tarball: dist.tarball, integrity: dist.integrity, downloadIntegrity, path };
    });
    receipt.provenance = { source: options.mode === 'candidate' ? 'candidate-tarballs' : 'public-registry', artifacts,
      installedLock: compareInstalledLocks(io, globalRoot, receipt.packages, artifacts) };
    if (options.runtime) smokeRuntime(io, command, env, wrapper, nativeRealPath, receipt, options.runtime);
    receipt.status = 'passed';
  } catch (error) {
    failure = error;
    receipt.error = error.message;
  } finally {
    registry?.stop();
    if (root) io.rmSync(root, { recursive: true, force: true });
    receipt.finishedAt = new Date().toISOString();
    io.mkdirSync(dirname(output), { recursive: true });
    io.writeFileSync(output, `${JSON.stringify(receipt, null, 2)}\n`, { flag: 'wx', mode: 0o600 });
  }
  if (failure) throw failure;
  return receipt;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const options = parseArgs(process.argv.slice(2));
    if (options.help) process.stdout.write(HELP);
    else {
      runSmoke(options);
      process.stdout.write(`macOS npm install smoke passed; receipt: ${resolve(options.output)}\n`);
    }
  } catch (error) {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 1;
  }
}
