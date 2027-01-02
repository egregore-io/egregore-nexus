#!/usr/bin/env bash
set -euo pipefail

# Assemble a Linux x64 staged Nexus runtime from a base stage plus freshly built
# glibc-floor-checked artifacts. Fail closed: every Nexus-owned binary (nexus,
# nexus-tray, nexus-mcp-hub) and gateway archive must be supplied freshly built
# and report the exact named commit in `--version`. Each shipped part gets its
# own 40-character commit file (never combining daemon and Gateway on one line).
#
# Required env vars:
#   BASE_STAGE          Existing base runtime directory
#   OUT_STAGE           Destination directory (must not exist)
#   NEXUS_VERSION       Target semver string (e.g. 0.3.10)
#   NEXUS_SRC_SHA       Full 40-char git commit SHA in NEXUS_REPO for bin/nexus
#   NEXUS_BIN           Path to built nexus-linux-x64 binary
#   TRAY_BIN            Path to built nexus-tray-linux-x64 binary
#   MCP_HUB_BIN         Path to built nexus-mcp-hub-linux-x64 binary
#   GATEWAY_TGZ         Path to built gateway.tgz archive
# Optional env vars:
#   NEXUS_REPO          Path to egregore-nexus git repo (default: repo root)
#   GATEWAY_SRC_SHA     Full 40-char git commit SHA for gateway/ (default: NEXUS_SRC_SHA)
#   TRAY_SHA            Full 40-char git commit SHA for bin/nexus-tray (default: NEXUS_SRC_SHA)
#   MCP_HUB_SHA         Full 40-char git commit SHA for nexus-mcp-hub (default: NEXUS_SRC_SHA)
#   ACCOUNTS_BIN        Path to built nexus-accounts-linux-x64 binary (requires ACCOUNTS_SHA)
#   ACCOUNTS_SHA        Full 40-char commit SHA stamp for accounts plugin
#   MAX_GLIBC           Maximum allowed GLIBC symbol version (default: 2.35)
#   EXPECTED_GW_TABLE   Required table in gateway plugin template (optional)
#   FORBIDDEN_GW_VER    Stale gateway template version to reject (optional)

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"

BASE_STAGE="${BASE_STAGE:?set BASE_STAGE}"
OUT_STAGE="${OUT_STAGE:?set OUT_STAGE}"
NEXUS_VERSION="${NEXUS_VERSION:?set NEXUS_VERSION}"
NEXUS_SRC_SHA="${NEXUS_SRC_SHA:?set NEXUS_SRC_SHA}"
NEXUS_BIN="${NEXUS_BIN:?set NEXUS_BIN}"
TRAY_BIN="${TRAY_BIN:?set TRAY_BIN}"
MCP_HUB_BIN="${MCP_HUB_BIN:?set MCP_HUB_BIN}"
GATEWAY_TGZ="${GATEWAY_TGZ:?set GATEWAY_TGZ}"
NEXUS_REPO="${NEXUS_REPO:-${REPO_ROOT}}"
GATEWAY_SRC_SHA="${GATEWAY_SRC_SHA:-${NEXUS_SRC_SHA}}"
TRAY_SHA="${TRAY_SHA:-${NEXUS_SRC_SHA}}"
MCP_HUB_SHA="${MCP_HUB_SHA:-${NEXUS_SRC_SHA}}"
ACCOUNTS_BIN="${ACCOUNTS_BIN:-}"
ACCOUNTS_SHA="${ACCOUNTS_SHA:-}"
MAX_GLIBC="${MAX_GLIBC:-2.35}"
EXPECTED_GW_TABLE="${EXPECTED_GW_TABLE:-}"
FORBIDDEN_GW_VER="${FORBIDDEN_GW_VER:-}"

require_sha40() {
  local name="$1"
  local val="$2"
  [[ "$val" =~ ^[0-9a-fA-F]{40}$ ]] || {
    echo "ERROR: ${name} must be a full 40-char hex commit SHA, got '${val}'" >&2
    exit 1
  }
}

require_sha40 NEXUS_SRC_SHA "$NEXUS_SRC_SHA"
require_sha40 GATEWAY_SRC_SHA "$GATEWAY_SRC_SHA"
require_sha40 TRAY_SHA "$TRAY_SHA"
require_sha40 MCP_HUB_SHA "$MCP_HUB_SHA"
NEXUS_SRC_SHA="${NEXUS_SRC_SHA,,}"
GATEWAY_SRC_SHA="${GATEWAY_SRC_SHA,,}"
TRAY_SHA="${TRAY_SHA,,}"
MCP_HUB_SHA="${MCP_HUB_SHA,,}"

for f in "$NEXUS_BIN" "$TRAY_BIN" "$MCP_HUB_BIN" "$GATEWAY_TGZ"; do
  [[ -f "$f" ]] || { echo "ERROR: missing artifact $f" >&2; exit 1; }
done
if [[ -n "$ACCOUNTS_BIN" ]]; then
  [[ -f "$ACCOUNTS_BIN" ]] || { echo "ERROR: missing accounts binary $ACCOUNTS_BIN" >&2; exit 1; }
  require_sha40 ACCOUNTS_SHA "$ACCOUNTS_SHA"
  ACCOUNTS_SHA="${ACCOUNTS_SHA,,}"
fi
[[ -d "$BASE_STAGE" ]] || { echo "ERROR: missing base stage $BASE_STAGE" >&2; exit 1; }
[[ ! -e "$OUT_STAGE" ]] || { echo "ERROR: output stage already exists: $OUT_STAGE" >&2; exit 1; }

update_plugin_manifest_digest() {
  local stage_dir="$1"
  local plugin_name="$2"
  local bin_rel="$3"
  python3 - "$stage_dir" "$plugin_name" "$bin_rel" <<'PY'
import hashlib, json, sys
from pathlib import Path
stage = Path(sys.argv[1])
plugin_name, bin_rel = sys.argv[2], sys.argv[3]
mpath = stage / "plugins" / plugin_name / "nexus-plugin.json"
if not mpath.is_file():
    sys.exit(f"ERROR: missing plugin manifest {mpath}")
m = json.loads(mpath.read_text())
old_digest = hashlib.sha256(json.dumps(m, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
bin_path = stage / "plugins" / plugin_name / bin_rel
new_sha = hashlib.sha256(bin_path.read_bytes()).hexdigest()
m.setdefault("files", {})[bin_rel] = new_sha
mpath.write_text(json.dumps(m, indent=2) + "\n")
new_digest = hashlib.sha256(json.dumps(m, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

kpath = stage / "plugins" / "known-bundled-digests.json"
k = json.loads(kpath.read_text())
lst = k["digests"].setdefault(plugin_name, [])
for d in (old_digest, new_digest):
    if d not in lst:
        lst.append(d)
lst.sort()
kpath.write_text(json.dumps(k, indent=2) + "\n")
print(f"Updated {plugin_name} {bin_rel} sha256={new_sha} manifest_digest={new_digest}")
PY
}

echo "=== Copying base stage -> $OUT_STAGE ==="
cp -a "$BASE_STAGE" "$OUT_STAGE"

echo "=== Replacing bin/nexus, bin/nexus-tray, and nexus-mcp-hub ==="
install -m 755 "$NEXUS_BIN" "$OUT_STAGE/bin/nexus"
install -m 755 "$TRAY_BIN" "$OUT_STAGE/bin/nexus-tray"
install -m 755 "$MCP_HUB_BIN" "$OUT_STAGE/bin/nexus-mcp-hub"
mkdir -p "$OUT_STAGE/plugins/mcp-hub/bin"
install -m 755 "$MCP_HUB_BIN" "$OUT_STAGE/plugins/mcp-hub/bin/nexus-mcp-hub"
update_plugin_manifest_digest "$OUT_STAGE" "mcp-hub" "bin/nexus-mcp-hub"

if [[ -n "$ACCOUNTS_BIN" ]]; then
  echo "=== Replacing plugins/accounts/bin/nexus-accounts ==="
  mkdir -p "$OUT_STAGE/plugins/accounts/bin"
  install -m 755 "$ACCOUNTS_BIN" "$OUT_STAGE/plugins/accounts/bin/nexus-accounts"
  update_plugin_manifest_digest "$OUT_STAGE" "accounts" "bin/nexus-accounts"
fi

echo "=== Updating gateway/ from gateway.tgz (keeping node_modules) ==="
TMP_GW="$(mktemp -d)"
trap 'rm -rf "$TMP_GW"' EXIT
tar -xzf "$GATEWAY_TGZ" -C "$TMP_GW"
for item in LICENSE package.json config dist-gateway scripts webconsole; do
  rm -rf "$OUT_STAGE/gateway/$item"
  cp -a "$TMP_GW/$item" "$OUT_STAGE/gateway/$item"
done

echo "=== Refreshing gateway/nexus-plugin.json.template from ${GATEWAY_SRC_SHA} ==="
git -C "$NEXUS_REPO" show "${GATEWAY_SRC_SHA}:gateway/nexus-plugin.json.template" > "$OUT_STAGE/gateway/nexus-plugin.json.template"
python3 - "$OUT_STAGE/gateway/nexus-plugin.json.template" "$FORBIDDEN_GW_VER" "$EXPECTED_GW_TABLE" <<'PY'
import json, sys
from pathlib import Path
p, forbidden_ver, expected_table = sys.argv[1:]
doc = json.loads(Path(p).read_text())
ver = doc.get("version")
assert ver, "gateway plugin template missing version"
if forbidden_ver:
    assert ver != forbidden_ver, f"unexpected stale gateway plugin template version: {ver!r}"
tables = doc.get("storage", {}).get("tables", {})
if expected_table:
    assert expected_table in tables, f"gateway template missing required table {expected_table!r}"
print(f"  gateway plugin template version={ver} tables={len(tables)}")
PY

echo "=== Verifying every shipped Nexus binary --version against its named commit ==="
verify_binary_version_commit() {
  local bin_path="$1"
  local expected_prefix="$2"
  local expected_sha="$3"
  local actual
  actual="$("$bin_path" --version)"
  echo "  $(basename "$bin_path"): $actual"
  if [[ -n "$expected_prefix" ]]; then
    [[ "$actual" == "${expected_prefix} (${expected_sha})" ]] || {
      echo "ERROR: $bin_path --version expected '${expected_prefix} (${expected_sha})', got '${actual}'" >&2
      exit 1
    }
  else
    [[ "$actual" == *" (${expected_sha})" ]] || {
      echo "ERROR: $bin_path --version expected commit '(${expected_sha})', got '${actual}'" >&2
      exit 1
    }
  fi
}

verify_binary_version_commit "$OUT_STAGE/bin/nexus" "nexus ${NEXUS_VERSION}" "$NEXUS_SRC_SHA"
verify_binary_version_commit "$OUT_STAGE/bin/nexus-tray" "nexus-tray ${NEXUS_VERSION}" "$TRAY_SHA"
verify_binary_version_commit "$OUT_STAGE/bin/nexus-mcp-hub" "" "$MCP_HUB_SHA"
verify_binary_version_commit "$OUT_STAGE/plugins/mcp-hub/bin/nexus-mcp-hub" "" "$MCP_HUB_SHA"
cmp -s "$OUT_STAGE/bin/nexus-mcp-hub" "$OUT_STAGE/plugins/mcp-hub/bin/nexus-mcp-hub" || {
  echo "ERROR: bin/nexus-mcp-hub and plugins/mcp-hub/bin/nexus-mcp-hub differ" >&2
  exit 1
}

echo "=== Updating version & per-part commit stamps ==="
printf '%s\n' "$NEXUS_VERSION" > "$OUT_STAGE/NEXUS-VERSION"
printf '%s\n' "$NEXUS_SRC_SHA" > "$OUT_STAGE/SOURCE-COMMIT"
printf '%s\n' "$GATEWAY_SRC_SHA" > "$OUT_STAGE/GATEWAY-COMMIT"
printf '%s\n' "$TRAY_SHA" > "$OUT_STAGE/TRAY-COMMIT"
printf '%s\n' "$MCP_HUB_SHA" > "$OUT_STAGE/MCP-HUB-COMMIT"
if [[ -n "$ACCOUNTS_SHA" ]]; then
  printf '%s\n' "$ACCOUNTS_SHA" > "$OUT_STAGE/ACCOUNTS-PLUGIN-COMMIT"
fi

echo "=== GLIBC floor check (<= ${MAX_GLIBC}) across all staged ELF binaries ==="
while IFS= read -r -d '' bin; do
  if [[ -x "$bin" ]] && head -c 4 "$bin" 2>/dev/null | grep -q $'\x7fELF'; then
    max_glibc="$(readelf --version-info "$bin" 2>/dev/null | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sort -Vu | tail -1 || true)"
    if [[ -n "$max_glibc" ]]; then
      echo "  ${bin#"$OUT_STAGE/"}: max $max_glibc"
      dpkg --compare-versions "$(printf %s "$max_glibc" | cut -d_ -f2)" le "$MAX_GLIBC" || {
        echo "ERROR: ${bin#"$OUT_STAGE/"} requires ${max_glibc} > GLIBC_${MAX_GLIBC}" >&2
        exit 1
      }
    fi
  fi
done < <(find "$OUT_STAGE/bin" "$OUT_STAGE/plugins" -maxdepth 3 -type f -print0 2>/dev/null)

echo "=== Regenerating SHA256SUMS ==="
(
  cd "$OUT_STAGE"
  rm -f SHA256SUMS
  find . -type f ! -name SHA256SUMS | sort | sed 's|^\./||' | xargs sha256sum > SHA256SUMS
  sha256sum --check --strict --quiet SHA256SUMS
)
echo "STAGE_READY $OUT_STAGE"
