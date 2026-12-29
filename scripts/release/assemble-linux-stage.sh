#!/usr/bin/env bash
set -euo pipefail

# Assemble a Linux x64 staged Nexus runtime from a base stage plus freshly built
# glibc-floor-checked artifacts. Refreshes `gateway/nexus-plugin.json.template`
# from git so daemon plugin migration metadata always matches the built gateway.
#
# Required env vars:
#   BASE_STAGE          Existing base runtime directory
#   OUT_STAGE           Destination directory (must not exist)
#   NEXUS_VERSION       Target semver string (e.g. 0.3.9)
#   NEXUS_SRC_SHA       Full git commit SHA in NEXUS_REPO
#   NEXUS_BIN           Path to built nexus-linux-x64 binary
#   GATEWAY_TGZ         Path to built gateway.tgz archive
# Optional env vars:
#   NEXUS_REPO          Path to egregore-nexus git repo (default: repo root)
#   ACCOUNTS_BIN        Path to built nexus-accounts-linux-x64 binary
#   ACCOUNTS_SHA        Commit SHA stamp for accounts plugin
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
GATEWAY_TGZ="${GATEWAY_TGZ:?set GATEWAY_TGZ}"
NEXUS_REPO="${NEXUS_REPO:-${REPO_ROOT}}"
ACCOUNTS_BIN="${ACCOUNTS_BIN:-}"
ACCOUNTS_SHA="${ACCOUNTS_SHA:-}"
MAX_GLIBC="${MAX_GLIBC:-2.35}"
EXPECTED_GW_TABLE="${EXPECTED_GW_TABLE:-}"
FORBIDDEN_GW_VER="${FORBIDDEN_GW_VER:-}"

for f in "$NEXUS_BIN" "$GATEWAY_TGZ"; do
  [[ -f "$f" ]] || { echo "ERROR: missing artifact $f" >&2; exit 1; }
done
if [[ -n "$ACCOUNTS_BIN" && ! -f "$ACCOUNTS_BIN" ]]; then
  echo "ERROR: missing accounts binary $ACCOUNTS_BIN" >&2
  exit 1
fi
[[ -d "$BASE_STAGE" ]] || { echo "ERROR: missing base stage $BASE_STAGE" >&2; exit 1; }
[[ ! -e "$OUT_STAGE" ]] || { echo "ERROR: output stage already exists: $OUT_STAGE" >&2; exit 1; }

echo "=== Copying base stage -> $OUT_STAGE ==="
cp -a "$BASE_STAGE" "$OUT_STAGE"

echo "=== Replacing bin/nexus ==="
install -m 755 "$NEXUS_BIN" "$OUT_STAGE/bin/nexus"

if [[ -n "$ACCOUNTS_BIN" ]]; then
  echo "=== Replacing plugins/accounts/bin/nexus-accounts ==="
  install -m 755 "$ACCOUNTS_BIN" "$OUT_STAGE/plugins/accounts/bin/nexus-accounts"
  python3 - "$OUT_STAGE" <<'PY'
import hashlib, json, sys
from pathlib import Path
stage = Path(sys.argv[1])
mpath = stage / "plugins/accounts/nexus-plugin.json"
m = json.loads(mpath.read_text())
old_digest = hashlib.sha256(json.dumps(m, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
acct_bin = stage / "plugins/accounts/bin/nexus-accounts"
new_sha = hashlib.sha256(acct_bin.read_bytes()).hexdigest()
m["files"]["bin/nexus-accounts"] = new_sha
mpath.write_text(json.dumps(m, indent=2) + "\n")
new_digest = hashlib.sha256(json.dumps(m, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

kpath = stage / "plugins/known-bundled-digests.json"
k = json.loads(kpath.read_text())
lst = k["digests"].setdefault("accounts", [])
for d in (old_digest, new_digest):
    if d not in lst:
        lst.append(d)
lst.sort()
kpath.write_text(json.dumps(k, indent=2) + "\n")
print(f"Updated accounts binary sha256={new_sha} manifest_digest={new_digest}")
PY
fi

echo "=== Updating gateway/ from gateway.tgz (keeping node_modules) ==="
TMP_GW="$(mktemp -d)"
trap 'rm -rf "$TMP_GW"' EXIT
tar -xzf "$GATEWAY_TGZ" -C "$TMP_GW"
for item in LICENSE package.json config dist-gateway scripts webconsole; do
  rm -rf "$OUT_STAGE/gateway/$item"
  cp -a "$TMP_GW/$item" "$OUT_STAGE/gateway/$item"
done

echo "=== Refreshing gateway/nexus-plugin.json.template from ${NEXUS_SRC_SHA} ==="
git -C "$NEXUS_REPO" show "${NEXUS_SRC_SHA}:gateway/nexus-plugin.json.template" > "$OUT_STAGE/gateway/nexus-plugin.json.template"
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

echo "=== Updating version & commit stamps ==="
printf '%s\n' "$NEXUS_VERSION" > "$OUT_STAGE/NEXUS-VERSION"
printf '%s (gateway: %s)\n' "$NEXUS_SRC_SHA" "$NEXUS_SRC_SHA" > "$OUT_STAGE/SOURCE-COMMIT"
if [[ -n "$ACCOUNTS_SHA" ]]; then
  printf '%s\n' "$ACCOUNTS_SHA" > "$OUT_STAGE/ACCOUNTS-PLUGIN-COMMIT"
fi

echo "=== Regenerating SHA256SUMS ==="
(
  cd "$OUT_STAGE"
  rm -f SHA256SUMS
  find . -type f ! -name SHA256SUMS | sort | sed 's|^\./||' | xargs sha256sum > SHA256SUMS
  sha256sum --check --strict --quiet SHA256SUMS
)

VER="$("$OUT_STAGE/bin/nexus" --version)"
echo "=== Verified version: $VER ==="
[[ "$VER" == "nexus ${NEXUS_VERSION}" ]] || {
  echo "ERROR: expected 'nexus ${NEXUS_VERSION}', got '$VER'" >&2
  exit 1
}

echo "=== GLIBC floor check (<= ${MAX_GLIBC}) ==="
CHECK_BINS=("$OUT_STAGE/bin/nexus")
if [[ -n "$ACCOUNTS_BIN" ]]; then
  CHECK_BINS+=("$OUT_STAGE/plugins/accounts/bin/nexus-accounts")
fi
for bin in "${CHECK_BINS[@]}"; do
  max_glibc="$(readelf --version-info "$bin" | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sort -Vu | tail -1)"
  echo "  $(basename "$bin"): max $max_glibc"
  dpkg --compare-versions "$(printf %s "$max_glibc" | cut -d_ -f2)" le "$MAX_GLIBC"
done
echo "STAGE_READY $OUT_STAGE"
