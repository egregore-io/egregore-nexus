import { resolve } from 'node:path';

export const nativeTargets = [
  'linux-x64-gnu', 'linux-arm64-gnu', 'darwin-x64', 'darwin-arm64', 'win32-x64-msvc',
];

export const umbrella = '@egregore/nexus';
export const facade = '@egregore/nexus-cli';
export const gateway = '@egregore/nexus-gateway';

export function usesPlatformPackages(version) {
  const [major, minor, patch] = version.split(/[.+-]/, 3).map(Number);
  return major > 0 || minor > 2 || (minor === 2 && patch >= 4);
}

export function releasePackageNames(version) {
  const native = usesPlatformPackages(version) ? nativeTargets.map(target => `${facade}-${target}`) : [];
  return [...native, facade, gateway, umbrella];
}

export function tarballName(name, version) {
  return `${name.slice(1).replace('/', '-')}-${version}.tgz`;
}

export function releaseTarballs(directory, version) {
  return releasePackageNames(version).map(name => resolve(directory, tarballName(name, version)));
}
