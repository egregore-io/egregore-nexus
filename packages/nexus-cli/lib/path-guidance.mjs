import { accessSync, constants as fsConstants, realpathSync, statSync } from "node:fs";
import { posix, win32 } from "node:path";

const WINDOWS_CANDIDATES = ["nexus.cmd", "nexus.exe", "nexus.ps1", "nexus"];
const UNIX_CANDIDATES = ["nexus"];

export function pathGuidance({
  platform,
  shell,
  pathValue = "",
  prefix,
  home,
  profileConfigured = false,
  probeExecutable = defaultProbeExecutable,
  resolveRealpath = defaultResolveRealpath,
}) {
  if (!prefix) return null;

  const pathImpl = platform === "win32" ? win32 : posix;
  const binDir = platform === "win32" ? prefix : pathImpl.join(prefix, "bin");
  const onPath = pathContains(pathValue, binDir, platform);
  const { preceding, trailing } = findOtherNexusBinaries({
    platform,
    pathValue,
    binDir,
    probeExecutable,
    resolveRealpath,
  });

  const sections = [];
  if (!onPath) {
    sections.push(profileConfigured
      ? `Nexus added ${binDir} to PATH for new terminals. Open a new terminal to use it.`
      : missingPathGuidance({ platform, shell, binDir, home }));
  }

  const shadowWarning = shadowedBinaryWarning({ binDir, onPath, preceding, trailing });
  if (shadowWarning) {
    sections.push(shadowWarning);
  }

  return sections.length > 0 ? sections.join("\n\n") : null;
}

export function findOtherNexusBinaries({
  platform,
  pathValue = "",
  binDir,
  probeExecutable = defaultProbeExecutable,
  resolveRealpath = defaultResolveRealpath,
}) {
  const pathImpl = platform === "win32" ? win32 : posix;
  const separator = platform === "win32" ? ";" : ":";
  const normalize = platform === "win32"
    ? (value) => trimSeparators(value).toLowerCase()
    : trimSeparators;
  const targetDirNorm = binDir ? normalize(binDir) : "";
  const candidates = platform === "win32" ? WINDOWS_CANDIDATES : UNIX_CANDIDATES;

  const targetRealpaths = new Set();
  if (binDir) {
    for (const name of candidates) {
      const candidatePath = pathImpl.join(binDir, name);
      const real = safeRealpath(candidatePath, resolveRealpath);
      if (real) targetRealpaths.add(normalize(real));
    }
  }

  const seenDirs = new Set();
  const seenFiles = new Set();
  const preceding = [];
  const trailing = [];
  let sawTargetDir = false;

  for (const rawEntry of pathValue.split(separator)) {
    const trimmed = trimSeparators(rawEntry);
    if (!trimmed) continue;
    // Ignore npm's own transient lifecycle `node_modules/.bin` entries so `npm install -g`
    // does not emit a false-positive PATH shadowing warning against itself.
    if (isNpmLifecycleBinEntry(trimmed, platform)) continue;
    const normEntry = normalize(trimmed);
    if (targetDirNorm && normEntry === targetDirNorm) {
      sawTargetDir = true;
      continue;
    }
    if (seenDirs.has(normEntry)) continue;
    seenDirs.add(normEntry);

    for (const name of candidates) {
      const candidatePath = pathImpl.join(trimmed, name);
      if (!safeProbeExecutable(candidatePath, platform, probeExecutable)) continue;
      const real = safeRealpath(candidatePath, resolveRealpath);
      const normReal = real ? normalize(real) : normalize(candidatePath);
      if (targetRealpaths.has(normReal)) continue;
      if (seenFiles.has(normReal)) continue;
      seenFiles.add(normReal);
      if (sawTargetDir) {
        trailing.push(candidatePath);
      } else {
        preceding.push(candidatePath);
      }
      break;
    }
  }

  return { preceding, trailing };
}

function isNpmLifecycleBinEntry(entry, platform) {
  const normalized = entry.replace(/\\/g, "/").replace(/\/+$/, "");
  const lower = platform === "win32" ? normalized.toLowerCase() : normalized;
  return lower.endsWith("/node_modules/.bin")
    && (lower.includes("/node_modules/@egregore/nexus/")
      || lower.includes("/node_modules/@egregore/nexus-cli/"));
}

function shadowedBinaryWarning({ binDir, onPath, preceding, trailing }) {
  if (preceding.length === 0 && trailing.length === 0) return null;

  const lines = [];
  if (preceding.length > 0) {
    lines.push(
      onPath
        ? `Warning: another \`nexus\` binary appears ahead of ${binDir} on PATH and will shadow this installation:`
        : "Warning: another `nexus` binary already exists on PATH and may be older than this installation:",
    );
    for (const entry of preceding) {
      lines.push(`  ${entry}`);
    }
  }
  if (trailing.length > 0) {
    if (lines.length > 0) lines.push("");
    lines.push(
      `Warning: older or duplicate \`nexus\` binaries remain shadowed behind ${binDir} on PATH:`,
    );
    for (const entry of trailing) {
      lines.push(`  ${entry}`);
    }
  }
  lines.push(
    "Stale `nexus` binaries on PATH can cause CLI/daemon protocol mismatches if a shell falls back to them. Check `which -a nexus` (or `where nexus` on Windows) and remove or reorder outdated installs.",
  );
  return lines.join("\n");
}

function missingPathGuidance({ platform, shell, binDir, home }) {
  const heading = [
    "Nexus installed successfully, but its command directory is not on PATH:",
    `  ${binDir}`,
    "",
  ];

  if (platform === "win32") {
    const quoted = powershellQuote(binDir);
    return [...heading,
      "Add it to your Windows user PATH in PowerShell:",
      `  $nexusBin = '${quoted}'; $userPath = [Environment]::GetEnvironmentVariable('Path', 'User'); [Environment]::SetEnvironmentVariable('Path', (($userPath + ';' + $nexusBin).Trim(';')), 'User')`,
      "Then open a new terminal and run `nexus --version`.",
    ].join("\n");
  }

  const shellName = shell?.split("/").pop();
  const quotedBin = shellQuote(binDir);
  if (shellName === "fish") {
    return [...heading,
      "Add it to Fish's universal PATH:",
      `  fish_add_path --universal ${quotedBin}`,
      "Then run `nexus --version`.",
    ].join("\n");
  }

  const profile = shellName === "zsh" ? ".zshrc" : shellName === "bash" ? ".bashrc" : ".profile";
  const homeLabel = home ? "$HOME" : "~";
  return [...heading,
    `Add it to ${profile}:`,
    `  printf '\\nexport PATH="%s:$PATH"\\n' ${quotedBin} >> "${homeLabel}/${profile}" && source "${homeLabel}/${profile}"`,
    "Then run `nexus --version`.",
  ].join("\n");
}

function defaultProbeExecutable(candidatePath, platform) {
  const stats = statSync(candidatePath);
  if (!stats.isFile()) return false;
  if (platform === "win32") return true;
  accessSync(candidatePath, fsConstants.X_OK);
  return true;
}

function safeProbeExecutable(candidatePath, platform, probeExecutable) {
  try {
    return Boolean(probeExecutable(candidatePath, platform));
  } catch {
    return false;
  }
}

function defaultResolveRealpath(candidatePath) {
  return realpathSync(candidatePath);
}

function safeRealpath(candidatePath, resolveRealpath) {
  try {
    return resolveRealpath(candidatePath) || null;
  } catch {
    return null;
  }
}

function pathContains(pathValue, expected, platform) {
  const separator = platform === "win32" ? ";" : ":";
  const normalize = platform === "win32"
    ? (value) => trimSeparators(value).toLowerCase()
    : trimSeparators;
  const target = normalize(expected);
  return pathValue.split(separator).some((entry) => normalize(entry) === target);
}

function trimSeparators(value) {
  return value.trim().replace(/[\\/]+$/, "");
}

function shellQuote(value) {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

function powershellQuote(value) {
  return value.replaceAll("'", "''");
}
