import { readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";

// npm's commands on Windows start Node, and Node cannot make way for another program there. Nexus lets
// a person start an agent only right from their shell, so each command first tries nexus.exe itself.
// npm's own lines stay below: npm reads them when it updates or removes the package, and they are the
// way in while an older daemon waits for its restart, or when nexus.exe is not there.
const MARK = "Starts nexus.exe without Node in between";
const PENDING = ".daemon-upgrade-pending.json";
const details = ({ name, root, launcher, native }) => [
  ["NEXUS_INSTALL_METHOD", "npm", false], ["NEXUS_MANAGED_PACKAGE", name, false],
  ["NEXUS_MANAGED_PACKAGE_ROOT", root, true], ["NEXUS_LAUNCHER_PATH", launcher, true], ["NEXUS_NATIVE_BIN", native, true],
];

/** Puts `lines` behind the first place where `after` ends. Null where npm writes its commands in another way. */
const insert = (text, after, lines) => {
  const at = text.indexOf(after);
  return at < 0 || text.includes(MARK) ? null : text.slice(0, at + after.length) + lines + text.slice(at + after.length);
};

export function directCmd(text, parts) {
  const back = (path) => path.replaceAll("/", "\\");
  return insert(text, "CALL :find_dp0\r\n", [
    `REM ${MARK}`,
    `SET "_nexus=%dp0%\\${back(parts.native)}"`,
    'SET "_home=%NEXUS_HOME%"',
    // The same order as in bin/nexus.mjs, or the note of a waiting daemon is looked for in the wrong place.
    'IF NOT DEFINED _home IF DEFINED HOME SET "_home=%HOME%\\.nexus"',
    'IF NOT DEFINED _home SET "_home=%USERPROFILE%\\.nexus"',
    'IF NOT EXIST "%_nexus%" GOTO npm',
    `IF EXIST "%_home%\\${PENDING}" GOTO npm`,
    ...details(parts).map(([name, value, path]) => `SET "${name}=${path ? `%dp0%\\${back(value)}` : value}"`),
    ...(parts.node ? [`SET "PATH=%PATH%;${parts.node}"`] : []),
    'SET "_home="',
    '"%_nexus%" %*',
    "EXIT /b %ERRORLEVEL%",
    ":npm",
    "",
  ].join("\r\n"));
}

export function directPs1(text, parts) {
  const first = "$basedir=Split-Path $MyInvocation.MyCommand.Definition -Parent\n";
  return insert(text, first, [
    "",
    `# ${MARK}`,
    `$nexus="$basedir/${parts.native}"`,
    '$nexusHome=if ($env:NEXUS_HOME) { $env:NEXUS_HOME } elseif ($env:HOME) { "$env:HOME/.nexus" } else { "$env:USERPROFILE/.nexus" }',
    `if ((Test-Path -LiteralPath $nexus) -and -not (Test-Path -LiteralPath "$nexusHome/${PENDING}")) {`,
    "  $set=[ordered]@{",
    ...details(parts).map(([name, value, path]) => `    ${name}=${path ? `"$basedir/${value}"` : `"${value}"`}`),
    ...(parts.node ? [`    PATH="$env:PATH;${parts.node}"`] : []),
    "  }",
    "  $before=@{}",
    "  foreach ($name in $set.Keys) {",
    "    $before[$name]=[Environment]::GetEnvironmentVariable($name)",
    "    [Environment]::SetEnvironmentVariable($name, $set[$name])",
    "  }",
    "  try {",
    "    if ($MyInvocation.ExpectingInput) { $input | & $nexus $args } else { & $nexus $args }",
    "  } finally {",
    "    foreach ($name in $before.Keys) { [Environment]::SetEnvironmentVariable($name, $before[$name]) }",
    "  }",
    "  exit $LASTEXITCODE",
    "}",
    "",
  ].join("\n"));
}

export function directSh(text, parts) {
  return insert(text, "\nesac\n", [
    "",
    `# ${MARK}`,
    `nexus="$basedir/${parts.native}"`,
    `if [ -f "$nexus" ] && [ ! -e "\${NEXUS_HOME:-$HOME/.nexus}/${PENDING}" ]; then`,
    ...details(parts).map(([name, value, path]) => `  export ${name}=${path ? `"$basedir/${value}"` : `"${value}"`}`),
    '  exec "$nexus" "$@"',
    "fi",
    "",
  ].join("\n"));
}

/** Lets the `nexus` commands npm has put into its global folder start nexus.exe themselves. */
export function startNexusDirectly({ prefix, nativeBinary, nodeBinary }) {
  const kinds = [["nexus.cmd", directCmd], ["nexus.ps1", directPs1], ["nexus", directSh]];
  const slashes = (path) => path.replaceAll("\\", "/");
  for (const [file, direct] of kinds) {
    const path = join(prefix, file);
    try {
      const text = readFileSync(path, "utf8");
      const found = /[/\\]?(node_modules[/\\]@egregore[/\\](nexus(?:-cli)?))[/\\]bin[/\\]nexus\.mjs"/.exec(text);
      if (!found) continue;
      const root = slashes(found[1]), node = dirname(nodeBinary), native = slashes(relative(prefix, nativeBinary));
      if (!native.startsWith(`${root}/`)) continue;
      const next = direct(text, {
        name: `@egregore/${found[2]}`, root, launcher: `${root}/bin/nexus.mjs`, native,
        // A command file knows no letters beyond these.
        node: /^[\w :.()\\/-]+$/.test(node) ? node : "",
      });
      if (!next) continue;
      const fresh = `${path}.${process.pid}.new`;
      try { writeFileSync(fresh, next, { mode: 0o755 }); renameSync(fresh, path); }
      finally { rmSync(fresh, { force: true }); }
    } catch {
      // npm's own command stays. It works, only starting an agent by hand does not.
    }
  }
}
