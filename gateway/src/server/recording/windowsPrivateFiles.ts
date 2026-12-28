import { execFileSync } from "node:child_process";
import { parse, posix, win32 } from "node:path";

export type Win32SecurityReason =
  | "reparse_point"
  | "not_directory"
  | "not_file"
  | "missing_owner"
  | "bad_owner"
  | "null_dacl"
  | "object_ace"
  | "unsupported_ace"
  | "untrusted_ace"
  | "invalid_path"
  | "security_error";

export interface Win32SecurityWarning {
  path: string;
  reason: string;
  sid?: string;
  maskHex?: string;
  aceType?: string;
}

export interface Win32AncestorTarget {
  path: string;
  isRoot: boolean;
  externalAncestor?: boolean;
}

export interface Win32PathTarget {
  path: string;
  isDir: boolean;
  privateLeaf: boolean;
}

export interface Win32SecurityRequest {
  ancestors: Win32AncestorTarget[];
  targets: Win32PathTarget[];
}

export interface Win32ProtectEntry {
  path: string;
  isDir: boolean;
}

export interface Win32ProtectAndVerifyRequest {
  ancestors: Win32AncestorTarget[];
  preCheckTargets?: Win32PathTarget[];
  protect: Win32ProtectEntry[];
  targets: Win32PathTarget[];
}

export interface Win32SecurityVerdict {
  ok: boolean;
  reason?: Win32SecurityReason | string;
  path?: string;
  isAncestor?: boolean;
  sid?: string;
  maskHex?: string;
  aceType?: string;
  warnings?: Win32SecurityWarning[];
}

export interface Win32SecurityRuntime {
  inspect(req: Win32SecurityRequest): Win32SecurityVerdict;
  protect(entries: Win32ProtectEntry[]): Win32SecurityVerdict;
  protectAndVerify?(req: Win32ProtectAndVerifyRequest): Win32SecurityVerdict;
}

let testRuntimeOverride: Win32SecurityRuntime | null = null;

/** Test-only hook for deterministic cross-platform unit testing of win32 ACL branches. */
export function setWin32SecurityRuntimeForTests(runtime: Win32SecurityRuntime | null): void {
  testRuntimeOverride = runtime;
}

export function windowsCanonicalForm(targetPath: string): string {
  let plain = targetPath.startsWith("\\\\?\\UNC\\")
    ? `\\\\${targetPath.slice(8)}`
    : targetPath.startsWith("\\\\?\\")
      ? targetPath.slice(4)
      : targetPath;
  plain = plain.replace(/\//gu, "\\").toLowerCase();
  while (plain.length > 3 && plain.endsWith("\\")) plain = plain.slice(0, -1);
  return plain;
}

export function isValidWindowsNativePath(targetPath: string): boolean {
  return (
    typeof targetPath === "string"
    && targetPath.length > 0
    && targetPath.length <= 4096
    && /^[A-Za-z]:\\/.test(targetPath)
    && !/[\x00-\x1f]/.test(targetPath)
    && !targetPath.slice(2).includes(":")
  );
}

/** Collect all strict ancestors of `targetPath`, from root down to `dirname(targetPath)`. */
export function collectWin32Ancestors(targetPath: string): Win32AncestorTarget[] {
  const isWinPath = /^[A-Za-z]:[\\/]/.test(targetPath);
  const impl = isWinPath ? win32 : (targetPath.startsWith("/") ? posix : { parse, join: win32.join });
  const parsedRoot = impl.parse(targetPath).root;
  if (!parsedRoot) return [];
  const rest = targetPath.slice(parsedRoot.length);
  const parts = rest.split(/[\\/]+/u).filter(Boolean);
  if (parts.length === 0) return [];
  const ancestors: Win32AncestorTarget[] = [{ path: parsedRoot, isRoot: true }];
  let current = parsedRoot;
  for (let i = 0; i < parts.length - 1; i += 1) {
    current = isWinPath ? win32.join(current, parts[i]!) : posix.join(current, parts[i]!);
    ancestors.push({ path: current, isRoot: false });
  }
  return ancestors;
}

/** Collect deduplicated strict ancestors across multiple paths, optionally excluding paths being protected in the same batch. */
export function collectWin32AncestorsForPaths(
  paths: readonly string[],
  excludeCanonical?: ReadonlySet<string>,
): Win32AncestorTarget[] {
  const seen = new Set<string>();
  const ancestors: Win32AncestorTarget[] = [];
  for (const targetPath of paths) {
    for (const ancestor of collectWin32Ancestors(targetPath)) {
      const canonical = windowsCanonicalForm(ancestor.path);
      if (excludeCanonical?.has(canonical) || seen.has(canonical)) continue;
      seen.add(canonical);
      ancestors.push(ancestor);
    }
  }
  return ancestors;
}

function isCanonicalEqualOrInside(candidate: string, parent: string): boolean {
  const c = windowsCanonicalForm(candidate);
  const p = windowsCanonicalForm(parent);
  if (c === p) return true;
  if (p.endsWith("\\")) return c.startsWith(p);
  return c.startsWith(`${p}\\`);
}

/**
 * Identify the private `.nexus` / `NEXUS_HOME` root directory governing `targetPath`.
 * Paths strictly above this boundary are external OS ancestors; the boundary itself
 * and everything inside it stay fully strict.
 */
export function findWin32StrictRoot(
  targetPath: string,
  nexusHomeHint?: string | null,
): string | null {
  const isWinPath = /^[A-Za-z]:[\\/]/.test(targetPath);
  const impl = isWinPath ? win32 : (targetPath.startsWith("/") ? posix : { parse, join: win32.join });
  let envRoot: string | null = null;
  const envHome = nexusHomeHint !== undefined ? nexusHomeHint : process.env.NEXUS_HOME;
  if (envHome && typeof envHome === "string" && envHome.trim()) {
    const trimmed = envHome.trim();
    if (isCanonicalEqualOrInside(targetPath, trimmed)) {
      envRoot = isWinPath ? trimmed.replace(/\//gu, "\\").replace(/\\+$/u, "") || trimmed : trimmed;
    }
  }
  let dotNexusRoot: string | null = null;
  const parsedRoot = impl.parse(targetPath).root;
  if (parsedRoot) {
    const rest = targetPath.slice(parsedRoot.length);
    const parts = rest.split(/[\\/]+/u).filter(Boolean);
    let current = parsedRoot;
    for (const part of parts) {
      current = isWinPath ? win32.join(current, part) : posix.join(current, part);
      if (part.toLowerCase() === ".nexus") {
        dotNexusRoot = current;
        break;
      }
    }
  }
  if (envRoot && dotNexusRoot) {
    // Always pick the outermost private root so a nested NEXUS_HOME under `.nexus`
    // never demotes the enclosing `.nexus` directory to an external ancestor.
    return windowsCanonicalForm(dotNexusRoot).length <= windowsCanonicalForm(envRoot).length
      ? dotNexusRoot
      : envRoot;
  }
  return dotNexusRoot ?? envRoot;
}

/**
 * Partition ancestors and targets so that:
 * - Directories strictly above `.nexus` / `NEXUS_HOME` (or at/above `USERPROFILE`
 *   for non-private leaves outside `.nexus`) are flagged `externalAncestor: true`.
 * - `.nexus` itself and every directory inside it are always placed in the strict
 *   `targets` set (`privateLeaf: true`), even when opening only a file deep below it.
 * - Paths with no recognized `.nexus` / `NEXUS_HOME` boundary keep strict ancestors.
 */
export function partitionWin32AncestorsAndTargets(
  inputTargets: readonly Win32PathTarget[],
  options?: {
    extraAncestorsFor?: string;
    excludeCanonical?: ReadonlySet<string>;
    nexusHome?: string | null;
    userProfile?: string | null;
  },
): { ancestors: Win32AncestorTarget[]; targets: Win32PathTarget[] } {
  const exclude = options?.excludeCanonical;
  const userProfile = options?.userProfile !== undefined ? options.userProfile : process.env.USERPROFILE;
  const ancestorMap = new Map<string, Win32AncestorTarget>();
  const targetMap = new Map<string, Win32PathTarget>();

  const recordAncestor = (entry: Win32AncestorTarget) => {
    const key = windowsCanonicalForm(entry.path);
    if (exclude?.has(key) || targetMap.has(key)) return;
    const prev = ancestorMap.get(key);
    if (!prev) {
      ancestorMap.set(key, { ...entry });
    } else if (!entry.externalAncestor && prev.externalAncestor) {
      // Never let a weaker externalAncestor classification downgrade a strict ancestor.
      prev.externalAncestor = false;
    }
  };

  const recordTarget = (entry: Win32PathTarget) => {
    const key = windowsCanonicalForm(entry.path);
    ancestorMap.delete(key);
    const prev = targetMap.get(key);
    if (!prev || (entry.privateLeaf && !prev.privateLeaf)) {
      targetMap.set(key, { ...entry });
    }
  };

  const addForPath = (targetPath: string, privateLeaf: boolean, includeSelf: boolean, isDir: boolean) => {
    const strictRoot = findWin32StrictRoot(targetPath, options?.nexusHome);
    const chain = collectWin32Ancestors(targetPath);
    for (const ancestor of chain) {
      const aCanon = windowsCanonicalForm(ancestor.path);
      if (strictRoot) {
        const rootCanon = windowsCanonicalForm(strictRoot);
        if (aCanon === rootCanon || isCanonicalEqualOrInside(aCanon, rootCanon)) {
          if (!exclude?.has(aCanon)) {
            recordTarget({ path: ancestor.path, isDir: true, privateLeaf: true });
          }
        } else {
          recordAncestor({ ...ancestor, externalAncestor: true });
        }
      } else if (!privateLeaf && userProfile && isCanonicalEqualOrInside(userProfile, ancestor.path)) {
        recordAncestor({ ...ancestor, externalAncestor: true });
      } else {
        recordAncestor({ ...ancestor, externalAncestor: false });
      }
    }
    if (includeSelf) {
      const selfStrict = Boolean(strictRoot && isCanonicalEqualOrInside(targetPath, strictRoot));
      recordTarget({ path: targetPath, isDir, privateLeaf: privateLeaf || selfStrict });
    }
  };

  for (const target of inputTargets) {
    addForPath(target.path, target.privateLeaf, true, target.isDir);
  }
  if (options?.extraAncestorsFor) {
    addForPath(options.extraAncestorsFor, true, false, true);
  }
  return {
    ancestors: [...ancestorMap.values()],
    targets: [...targetMap.values()],
  };
}

const emittedWin32Warnings = new Set<string>();

/** Clear deduplicated warning memory (for unit tests). */
export function clearWin32WarningsForTests(): void {
  emittedWin32Warnings.clear();
}

/** Log each unique ignored external-ancestor ACE warning once per process. */
export function emitWin32Warnings(warnings?: readonly Win32SecurityWarning[]): void {
  if (!Array.isArray(warnings) || warnings.length === 0) return;
  for (const w of warnings) {
    if (!w || typeof w !== "object" || !w.path || !w.reason) continue;
    const key = `${windowsCanonicalForm(w.path)}|${w.reason}|${w.sid ?? ""}|${w.maskHex ?? ""}|${w.aceType ?? ""}`;
    if (emittedWin32Warnings.has(key)) continue;
    emittedWin32Warnings.add(key);
    console.error(JSON.stringify({
      level: "warn",
      event: "win32_ancestor_ace_ignored",
      path: w.path,
      reason: w.reason,
      ...(w.sid ? { sid: w.sid } : {}),
      ...(w.maskHex ? { mask: w.maskHex } : {}),
      ...(w.aceType ? { aceType: w.aceType } : {}),
    }));
  }
}

/** Format a refusal verdict as concise loggable context without echoing file contents or secrets. */
export function formatWin32VerdictDetail(verdict: Win32SecurityVerdict): string {
  const parts = [String(verdict.reason ?? "security_error")];
  if (verdict.path) parts.push(`path=${verdict.path}`);
  if (verdict.sid) parts.push(`sid=${verdict.sid}`);
  if (verdict.maskHex) parts.push(`mask=${verdict.maskHex}`);
  if (verdict.aceType) parts.push(`aceType=${verdict.aceType}`);
  return parts.join(" ");
}

/** Write a single structured refusal line to stderr so Gateway exit logs carry path and reason. */
export function logWin32Refusal(code: string, verdict: Win32SecurityVerdict): void {
  console.error(JSON.stringify({
    level: "error",
    event: "win32_acl_refused",
    code,
    reason: verdict.reason ?? "security_error",
    ...(verdict.path ? { path: verdict.path } : {}),
    ...(verdict.isAncestor !== undefined ? { isAncestor: verdict.isAncestor } : {}),
    ...(verdict.sid ? { sid: verdict.sid } : {}),
    ...(verdict.maskHex ? { mask: verdict.maskHex } : {}),
    ...(verdict.aceType ? { aceType: verdict.aceType } : {}),
  }));
}

const WIN32_TEST_PATH_SECURITY_PS = String.raw`
$id = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$userSid = $id.User.Value
$ownerSid = if ($id.Owner) { $id.Owner.Value } else { $userSid }
$systemSid = 'S-1-5-18'
$adminsSid = 'S-1-5-32-544'
$trustedInstallerSid = 'S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464'
$privateDisallowed = [Convert]::ToUInt32('F00D007F', 16)
$ancestorDisallowed = [Convert]::ToUInt32('500D0046', 16)
$rootAncestorDisallowed = [Convert]::ToUInt32('500D0042', 16)
$warnings = New-Object System.Collections.ArrayList

function Test-PathSecurity([string]$p, [bool]$isAncestor, [bool]$isRoot, [bool]$expectDir, [bool]$privateLeaf, [bool]$externalAncestor = $false) {
  $item = Get-Item -LiteralPath $p -Force
  if (([int]$item.Attributes -band [int][IO.FileAttributes]::ReparsePoint) -ne 0) {
    return @{ ok = $false; reason = 'reparse_point'; path = $p; isAncestor = $isAncestor; warnings = @($warnings) }
  }
  $isDir = ([int]$item.Attributes -band [int][IO.FileAttributes]::Directory) -ne 0
  if ($expectDir -and -not $isDir) { return @{ ok = $false; reason = 'not_directory'; path = $p; isAncestor = $isAncestor; warnings = @($warnings) } }
  if ((-not $expectDir) -and $isDir) { return @{ ok = $false; reason = 'not_file'; path = $p; isAncestor = $isAncestor; warnings = @($warnings) } }
  $acl = Get-Acl -LiteralPath $p
  $raw = $acl.GetSecurityDescriptorBinaryForm()
  $rawSd = [System.Security.AccessControl.RawSecurityDescriptor]::new($raw, 0)
  $rawDaclPresent = (([int]$rawSd.ControlFlags -band [int][System.Security.AccessControl.ControlFlags]::DiscretionaryAclPresent) -ne 0) -and ($null -ne $rawSd.DiscretionaryAcl)
  if (-not $rawDaclPresent) { return @{ ok = $false; reason = 'null_dacl'; path = $p; isAncestor = $isAncestor; warnings = @($warnings) } }
  $sd = [System.Security.AccessControl.CommonSecurityDescriptor]::new($isDir, $false, $raw, 0)
  if (-not $sd.Owner) { return @{ ok = $false; reason = 'missing_owner'; path = $p; isAncestor = $isAncestor; warnings = @($warnings) } }
  $fileOwner = $sd.Owner.Value
  $allowSystemOwners = $isAncestor -or (-not $privateLeaf)
  $ownerOk = ($fileOwner -eq $userSid) -or ($fileOwner -eq $ownerSid) -or ($fileOwner -eq $systemSid) -or ($fileOwner -eq $adminsSid)
  if ($allowSystemOwners) {
    $ownerOk = $ownerOk -or ($fileOwner -eq $trustedInstallerSid)
  }
  if (-not $ownerOk) { return @{ ok = $false; reason = 'bad_owner'; path = $p; isAncestor = $isAncestor; sid = $fileOwner; warnings = @($warnings) } }
  $daclPresent = (([int]$sd.ControlFlags -band [int][System.Security.AccessControl.ControlFlags]::DiscretionaryAclPresent) -ne 0) -and ($null -ne $sd.DiscretionaryAcl)
  if (-not $daclPresent) { return @{ ok = $false; reason = 'null_dacl'; path = $p; isAncestor = $isAncestor; warnings = @($warnings) } }
  $maskLimit = if ($isAncestor) {
    if ($isRoot) { $rootAncestorDisallowed } else { $ancestorDisallowed }
  } elseif ($privateLeaf) {
    $privateDisallowed
  } else {
    $ancestorDisallowed
  }
  foreach ($ace in $sd.DiscretionaryAcl) {
    if (([int]$ace.AceFlags -band [int][System.Security.AccessControl.AceFlags]::InheritOnly) -ne 0) { continue }
    $t = $ace.AceType
    if ($t -eq [System.Security.AccessControl.AceType]::AccessDenied -or
        $t -eq [System.Security.AccessControl.AceType]::AccessDeniedCallback -or
        $t -eq [System.Security.AccessControl.AceType]::AccessDeniedObject -or
        $t -eq [System.Security.AccessControl.AceType]::AccessDeniedCallbackObject) {
      continue
    }
    if ($t -eq [System.Security.AccessControl.AceType]::AccessAllowedObject -or
        $t -eq [System.Security.AccessControl.AceType]::AccessAllowedCallbackObject) {
      $objAce = $ace -as [System.Security.AccessControl.ObjectAce]
      $objSid = if ($null -ne $objAce -and $null -ne $objAce.SecurityIdentifier) { $objAce.SecurityIdentifier.Value } else { '' }
      $objMaskHex = if ($null -ne $objAce) { '0x{0:X8}' -f [BitConverter]::ToUInt32([BitConverter]::GetBytes([int32]$objAce.AccessMask), 0) } else { '' }
      if ($externalAncestor) {
        [void]$warnings.Add(@{ path = $p; reason = 'object_ace'; sid = $objSid; maskHex = $objMaskHex })
        continue
      }
      return @{ ok = $false; reason = 'object_ace'; path = $p; isAncestor = $isAncestor; sid = $objSid; maskHex = $objMaskHex; warnings = @($warnings) }
    }
    if ($t -ne [System.Security.AccessControl.AceType]::AccessAllowed -and
        $t -ne [System.Security.AccessControl.AceType]::AccessAllowedCallback) {
      if ($externalAncestor) {
        [void]$warnings.Add(@{ path = $p; reason = 'unsupported_ace'; aceType = [string]$t })
        continue
      }
      return @{ ok = $false; reason = 'unsupported_ace'; path = $p; isAncestor = $isAncestor; aceType = [string]$t; warnings = @($warnings) }
    }
    $common = $ace -as [System.Security.AccessControl.CommonAce]
    if ($null -eq $common -or $null -eq $common.SecurityIdentifier) {
      if ($externalAncestor) {
        [void]$warnings.Add(@{ path = $p; reason = 'unsupported_ace'; aceType = [string]$t })
        continue
      }
      return @{ ok = $false; reason = 'unsupported_ace'; path = $p; isAncestor = $isAncestor; aceType = [string]$t; warnings = @($warnings) }
    }
    $mask = [BitConverter]::ToUInt32([BitConverter]::GetBytes([int32]$common.AccessMask), 0)
    if (($mask -band $maskLimit) -eq 0) { continue }
    $sid = $common.SecurityIdentifier.Value
    $aceOk = ($sid -eq $userSid) -or ($sid -eq $systemSid) -or ($sid -eq $adminsSid)
    if ($allowSystemOwners) { $aceOk = $aceOk -or ($sid -eq $trustedInstallerSid) }
    if (-not $aceOk) {
      $maskHex = '0x{0:X8}' -f $mask
      if ($externalAncestor) {
        [void]$warnings.Add(@{ path = $p; reason = 'untrusted_ace'; sid = $sid; maskHex = $maskHex })
        continue
      }
      return @{ ok = $false; reason = 'untrusted_ace'; path = $p; isAncestor = $isAncestor; sid = $sid; maskHex = $maskHex; warnings = @($warnings) }
    }
  }
  return @{ ok = $true }
}
`.trim();

/**
 * Static PowerShell security verifier matching the proxy's `src/private-files.mjs`
 * owner and DACL bitmasks. Paths arrive strictly as JSON on stdin, never interpolated.
 */
export function buildWin32InspectScript(): string {
  return [
    "$ErrorActionPreference = 'Stop'",
    "$ProgressPreference = 'SilentlyContinue'",
    "$rawReq = [Console]::In.ReadToEnd()",
    "$req = $rawReq | ConvertFrom-Json",
    WIN32_TEST_PATH_SECURITY_PS,
    "$ancestors = if ($req.ancestors -is [System.Array]) { $req.ancestors } elseif ($null -ne $req.ancestors) { @($req.ancestors) } else { @() }",
    "foreach ($a in $ancestors) {",
    "  $r = Test-PathSecurity -p ([string]$a.path) -isAncestor $true -isRoot ([bool]$a.isRoot) -expectDir $true -privateLeaf $false -externalAncestor ([bool]$a.externalAncestor)",
    "  if (-not $r.ok) { Write-Output ($r | ConvertTo-Json -Compress); exit 0 }",
    "}",
    "$targets = if ($req.targets -is [System.Array]) { $req.targets } elseif ($null -ne $req.targets) { @($req.targets) } else { @() }",
    "foreach ($t in $targets) {",
    "  $r = Test-PathSecurity -p ([string]$t.path) -isAncestor $false -isRoot $false -expectDir ([bool]$t.isDir) -privateLeaf ([bool]$t.privateLeaf) -externalAncestor $false",
    "  if (-not $r.ok) { Write-Output ($r | ConvertTo-Json -Compress); exit 0 }",
    "}",
    "Write-Output (@{ ok = $true; warnings = @($warnings) } | ConvertTo-Json -Compress)",
  ].join("\n");
}

/**
 * Static PowerShell combined protector + verifier: checks pre-existing ancestors first,
 * applies protected owner-private DACLs to `protect` entries, then verifies all `targets`
 * in a single PowerShell process.
 */
export function buildWin32ProtectAndVerifyScript(): string {
  return [
    "$ErrorActionPreference = 'Stop'",
    "$ProgressPreference = 'SilentlyContinue'",
    "$rawReq = [Console]::In.ReadToEnd()",
    "$req = $rawReq | ConvertFrom-Json",
    WIN32_TEST_PATH_SECURITY_PS,
    "$dirSddl = \"D:P(A;OICI;FA;;;$userSid)(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)\"",
    "$fileSddl = \"D:P(A;;FA;;;$userSid)(A;;FA;;;SY)(A;;FA;;;BA)\"",
    "$ancestors = if ($req.ancestors -is [System.Array]) { $req.ancestors } elseif ($null -ne $req.ancestors) { @($req.ancestors) } else { @() }",
    "foreach ($a in $ancestors) {",
    "  $r = Test-PathSecurity -p ([string]$a.path) -isAncestor $true -isRoot ([bool]$a.isRoot) -expectDir $true -privateLeaf $false -externalAncestor ([bool]$a.externalAncestor)",
    "  if (-not $r.ok) { Write-Output ($r | ConvertTo-Json -Compress); exit 0 }",
    "}",
    "$preCheckTargets = if ($req.preCheckTargets -is [System.Array]) { $req.preCheckTargets } elseif ($null -ne $req.preCheckTargets) { @($req.preCheckTargets) } else { @() }",
    "foreach ($t in $preCheckTargets) {",
    "  $r = Test-PathSecurity -p ([string]$t.path) -isAncestor $false -isRoot $false -expectDir ([bool]$t.isDir) -privateLeaf ([bool]$t.privateLeaf) -externalAncestor $false",
    "  if (-not $r.ok) { Write-Output ($r | ConvertTo-Json -Compress); exit 0 }",
    "}",
    "$protectEntries = if ($req.protect -is [System.Array]) { $req.protect } elseif ($null -ne $req.protect) { @($req.protect) } else { @() }",
    "foreach ($entry in $protectEntries) {",
    "  $p = [string]$entry.path",
    "  $expectDir = [bool]$entry.isDir",
    "  $item = Get-Item -LiteralPath $p -Force",
    "  if (([int]$item.Attributes -band [int][IO.FileAttributes]::ReparsePoint) -ne 0) {",
    "    Write-Output (@{ ok = $false; reason = 'reparse_point'; path = $p; isAncestor = $false; warnings = @($warnings) } | ConvertTo-Json -Compress); exit 0",
    "  }",
    "  $isDir = ([int]$item.Attributes -band [int][IO.FileAttributes]::Directory) -ne 0",
    "  if ($expectDir -and -not $isDir) {",
    "    Write-Output (@{ ok = $false; reason = 'not_directory'; path = $p; isAncestor = $false; warnings = @($warnings) } | ConvertTo-Json -Compress); exit 0",
    "  }",
    "  if ((-not $expectDir) -and $isDir) {",
    "    Write-Output (@{ ok = $false; reason = 'not_file'; path = $p; isAncestor = $false; warnings = @($warnings) } | ConvertTo-Json -Compress); exit 0",
    "  }",
    "  if ($expectDir) {",
    "    $sec = [System.Security.AccessControl.DirectorySecurity]::new()",
    "    $sec.SetSecurityDescriptorSddlForm($dirSddl, [System.Security.AccessControl.AccessControlSections]::Access)",
    "    [System.IO.Directory]::SetAccessControl($p, $sec)",
    "  } else {",
    "    $sec = [System.Security.AccessControl.FileSecurity]::new()",
    "    $sec.SetSecurityDescriptorSddlForm($fileSddl, [System.Security.AccessControl.AccessControlSections]::Access)",
    "    [System.IO.File]::SetAccessControl($p, $sec)",
    "  }",
    "}",
    "$targets = if ($req.targets -is [System.Array]) { $req.targets } elseif ($null -ne $req.targets) { @($req.targets) } else { @() }",
    "foreach ($t in $targets) {",
    "  $r = Test-PathSecurity -p ([string]$t.path) -isAncestor $false -isRoot $false -expectDir ([bool]$t.isDir) -privateLeaf ([bool]$t.privateLeaf) -externalAncestor $false",
    "  if (-not $r.ok) { Write-Output ($r | ConvertTo-Json -Compress); exit 0 }",
    "}",
    "Write-Output (@{ ok = $true; warnings = @($warnings) } | ConvertTo-Json -Compress)",
  ].join("\n");
}

/**
 * Static PowerShell ACL protector that applies a protected private DACL
 * (current user + SYSTEM + Administrators, stripping broad inherited ACEs)
 * and fails closed on reparse points or type mismatches.
 */
export function buildWin32ProtectScript(): string {
  return String.raw`
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$rawReq = [Console]::In.ReadToEnd()
$parsedEntries = $rawReq | ConvertFrom-Json
$entries = if ($parsedEntries -is [System.Array]) { $parsedEntries } elseif ($null -ne $parsedEntries) { @($parsedEntries) } else { @() }
$userSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$dirSddl = "D:P(A;OICI;FA;;;$userSid)(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)"
$fileSddl = "D:P(A;;FA;;;$userSid)(A;;FA;;;SY)(A;;FA;;;BA)"

foreach ($entry in $entries) {
  $p = [string]$entry.path
  $expectDir = [bool]$entry.isDir
  $item = Get-Item -LiteralPath $p -Force
  if (([int]$item.Attributes -band [int][IO.FileAttributes]::ReparsePoint) -ne 0) {
    Write-Output (@{ ok = $false; reason = 'reparse_point'; path = $p } | ConvertTo-Json -Compress)
    exit 0
  }
  $isDir = ([int]$item.Attributes -band [int][IO.FileAttributes]::Directory) -ne 0
  if ($expectDir -and -not $isDir) {
    Write-Output (@{ ok = $false; reason = 'not_directory'; path = $p } | ConvertTo-Json -Compress)
    exit 0
  }
  if ((-not $expectDir) -and $isDir) {
    Write-Output (@{ ok = $false; reason = 'not_file'; path = $p } | ConvertTo-Json -Compress)
    exit 0
  }
  if ($expectDir) {
    $sec = [System.Security.AccessControl.DirectorySecurity]::new()
    $sec.SetSecurityDescriptorSddlForm($dirSddl, [System.Security.AccessControl.AccessControlSections]::Access)
    [System.IO.Directory]::SetAccessControl($p, $sec)
  } else {
    $sec = [System.Security.AccessControl.FileSecurity]::new()
    $sec.SetSecurityDescriptorSddlForm($fileSddl, [System.Security.AccessControl.AccessControlSections]::Access)
    [System.IO.File]::SetAccessControl($p, $sec)
  }
}
Write-Output '{"ok":true}'
`.trim();
}

function resolveWindowsPowerShell(): { command: string; systemRoot: string } {
  const systemRoot = process.env.SystemRoot ?? process.env.SYSTEMROOT ?? "C:\\Windows";
  if (!/^[A-Za-z]:\\/.test(systemRoot)) {
    throw new Error("invalid Windows system directory");
  }
  return {
    command: win32.join(systemRoot, "System32", "WindowsPowerShell", "v1.0", "powershell.exe"),
    systemRoot,
  };
}

function runWin32PowerShellJson(script: string, payload: unknown): Win32SecurityVerdict {
  const { command, systemRoot } = resolveWindowsPowerShell();
  const encoded = Buffer.from(script, "utf16le").toString("base64");
  const out = execFileSync(
    command,
    ["-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
    {
      input: JSON.stringify(payload),
      encoding: "utf8",
      timeout: 15_000,
      maxBuffer: 2 * 1024 * 1024,
      windowsHide: true,
      env: { SystemRoot: systemRoot },
      stdio: ["pipe", "pipe", "pipe"],
    },
  );
  const parsed = JSON.parse(String(out).trim()) as Win32SecurityVerdict;
  if (!parsed || typeof parsed !== "object" || typeof parsed.ok !== "boolean") {
    return { ok: false, reason: "security_error" };
  }
  emitWin32Warnings(parsed.warnings);
  return parsed;
}

function inspectWin32SecurityDefault(req: Win32SecurityRequest): Win32SecurityVerdict {
  for (const ancestor of req.ancestors) {
    if (!isValidWindowsNativePath(ancestor.path)) {
      return { ok: false, reason: "invalid_path", path: ancestor.path, isAncestor: true };
    }
  }
  for (const target of req.targets) {
    if (!isValidWindowsNativePath(target.path)) {
      return { ok: false, reason: "invalid_path", path: target.path, isAncestor: false };
    }
  }
  try {
    return runWin32PowerShellJson(buildWin32InspectScript(), req);
  } catch {
    return { ok: false, reason: "security_error" };
  }
}

function protectWin32PathsDefault(entries: Win32ProtectEntry[]): Win32SecurityVerdict {
  if (entries.length === 0) return { ok: true };
  for (const entry of entries) {
    if (!isValidWindowsNativePath(entry.path)) {
      return { ok: false, reason: "invalid_path", path: entry.path };
    }
  }
  try {
    return runWin32PowerShellJson(buildWin32ProtectScript(), entries);
  } catch {
    return { ok: false, reason: "security_error" };
  }
}

function protectAndVerifyWin32PathsDefault(req: Win32ProtectAndVerifyRequest): Win32SecurityVerdict {
  for (const ancestor of req.ancestors) {
    if (!isValidWindowsNativePath(ancestor.path)) {
      return { ok: false, reason: "invalid_path", path: ancestor.path, isAncestor: true };
    }
  }
  for (const entry of req.protect) {
    if (!isValidWindowsNativePath(entry.path)) {
      return { ok: false, reason: "invalid_path", path: entry.path, isAncestor: false };
    }
  }
  for (const target of req.targets) {
    if (!isValidWindowsNativePath(target.path)) {
      return { ok: false, reason: "invalid_path", path: target.path, isAncestor: false };
    }
  }
  try {
    return runWin32PowerShellJson(buildWin32ProtectAndVerifyScript(), req);
  } catch {
    return { ok: false, reason: "security_error" };
  }
}

function activeRuntime(): Win32SecurityRuntime {
  return testRuntimeOverride ?? {
    inspect: inspectWin32SecurityDefault,
    protect: protectWin32PathsDefault,
    protectAndVerify: protectAndVerifyWin32PathsDefault,
  };
}

/** Verify owner, reparse-point safety, and NTFS DACL for `targetPath` and its ancestor chain. */
export function verifyWin32PathSecurity(
  targetPath: string,
  options: { isDir: boolean; privateLeaf: boolean },
): Win32SecurityVerdict {
  const { ancestors, targets } = partitionWin32AncestorsAndTargets([
    { path: targetPath, isDir: options.isDir, privateLeaf: options.privateLeaf },
  ]);
  const verdict = activeRuntime().inspect({ ancestors, targets });
  emitWin32Warnings(verdict.warnings);
  return verdict;
}

/** Verify multiple sibling targets (e.g. SQLite chunk + `-wal` + `-shm`) in a single native call. */
export function verifyWin32BatchSecurity(
  ancestorsFor: string,
  targets: Win32PathTarget[],
): Win32SecurityVerdict {
  if (targets.length === 0) return { ok: true };
  const partitioned = partitionWin32AncestorsAndTargets(targets, { extraAncestorsFor: ancestorsFor });
  const verdict = activeRuntime().inspect(partitioned);
  emitWin32Warnings(verdict.warnings);
  return verdict;
}

/** Verify multiple targets across distinct directories in a single native call with deduplicated ancestors. */
export function verifyWin32TargetsSecurity(targets: Win32PathTarget[]): Win32SecurityVerdict {
  if (targets.length === 0) return { ok: true };
  const partitioned = partitionWin32AncestorsAndTargets(targets);
  const verdict = activeRuntime().inspect(partitioned);
  emitWin32Warnings(verdict.warnings);
  return verdict;
}

/** Apply a protected owner-private NTFS DACL to one or more newly created paths. */
export function protectWin32Paths(entries: Win32ProtectEntry[]): Win32SecurityVerdict {
  if (entries.length === 0) return { ok: true };
  const verdict = activeRuntime().protect(entries);
  emitWin32Warnings(verdict.warnings);
  return verdict;
}

/**
 * Protect newly created paths and verify ancestors + targets in a single native PowerShell call.
 * Strict ancestors exclude paths being protected in this batch (which are verified in `targets`
 * immediately after their protected DACL is applied).
 */
export function protectAndVerifyWin32Paths(
  protect: Win32ProtectEntry[],
  targets: Win32PathTarget[],
): Win32SecurityVerdict {
  if (protect.length === 0 && targets.length === 0) return { ok: true };
  const excludeCanonical = new Set(protect.map((entry) => windowsCanonicalForm(entry.path)));
  const protectAsTargets: Win32PathTarget[] = protect.map((entry) => ({
    path: entry.path,
    isDir: entry.isDir,
    privateLeaf: true,
  }));
  const partitioned = partitionWin32AncestorsAndTargets(
    [...protectAsTargets, ...targets],
    { excludeCanonical },
  );
  // Existing strict private parents (not being protected in this batch) must pass BEFORE any SetAccessControl write.
  const preCheckTargets = partitioned.targets.filter(
    (t) => !excludeCanonical.has(windowsCanonicalForm(t.path)),
  );
  // Keep caller-supplied targets that are being protected in this batch verified after protect.
  const verifyTargets = [...partitioned.targets];
  const seenTargets = new Set(verifyTargets.map((t) => windowsCanonicalForm(t.path)));
  for (const t of targets) {
    const key = windowsCanonicalForm(t.path);
    if (!seenTargets.has(key)) {
      seenTargets.add(key);
      verifyTargets.push(t);
    }
  }
  const runtime = activeRuntime();
  if (runtime.protectAndVerify) {
    const verdict = runtime.protectAndVerify({
      ancestors: partitioned.ancestors,
      preCheckTargets,
      protect,
      targets: verifyTargets,
    });
    emitWin32Warnings(verdict.warnings);
    return verdict;
  }
  if (partitioned.ancestors.length > 0 || preCheckTargets.length > 0) {
    const preVerdict = runtime.inspect({ ancestors: partitioned.ancestors, targets: preCheckTargets });
    emitWin32Warnings(preVerdict.warnings);
    if (!preVerdict.ok) return preVerdict;
  }
  if (protect.length > 0) {
    const protectVerdict = runtime.protect(protect);
    emitWin32Warnings(protectVerdict.warnings);
    if (!protectVerdict.ok) return protectVerdict;
  }
  if (verifyTargets.length > 0) {
    const targetVerdict = runtime.inspect({ ancestors: partitioned.ancestors, targets: verifyTargets });
    emitWin32Warnings(targetVerdict.warnings);
    return targetVerdict;
  }
  return { ok: true };
}
