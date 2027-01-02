#!/usr/bin/env bash
set -euo pipefail

# Assemble a Linux x64 Nexus release stage, generate its install/rollback script,
# run isolated upgrade/rollback verification, and emit the Lens version lock patch.
#
# Usage:
#   build-linux-release.sh [--check-only] [git_ref]
#
# Required env vars:
#   RELEASE_DIR         Output directory for stage, installer, and lock patch
#   BASE_STAGE          Existing baseline stage directory (rollback target)
#   ROLLBACK_ID         Installed release identifier for the baseline stage
#   NEXUS_VERSION       Target semver string (e.g. 0.3.9)
#   NEXUS_BIN           Path to built nexus-linux-x64 binary
#   TRAY_BIN            Path to built nexus-tray-linux-x64 binary
#   MCP_HUB_BIN         Path to built nexus-mcp-hub-linux-x64 binary
#   GATEWAY_TGZ         Path to built gateway.tgz archive
# Optional env vars:
#   NEXUS_REPO          Path to egregore-nexus git repo (default: repo root)
#   GATEWAY_SRC_SHA     Full commit SHA for gateway/ (default: FULL_SHA)
#   TRAY_SHA            Full commit SHA for bin/nexus-tray (default: FULL_SHA)
#   MCP_HUB_SHA         Full commit SHA for nexus-mcp-hub (default: FULL_SHA)
#   ACCOUNTS_BIN        Path to built nexus-accounts-linux-x64 binary (requires ACCOUNTS_SHA)
#   ACCOUNTS_SHA        Commit SHA stamp for accounts plugin
#   MAX_GLIBC           Maximum allowed GLIBC version (default: 2.35)
#   FROM_GW_VERSION     Baseline gateway plugin template version (e.g. 0.3.4)
#   FROM_GW_SCHEMA      Baseline gateway schema version (e.g. 14)
#   TO_GW_VERSION       Target gateway plugin template version (e.g. 0.3.5)
#   TO_GW_SCHEMA        Target gateway schema version (e.g. 15)
#   EXPECTED_GW_TABLE   Required table in target gateway plugin template
#   SKIP_VERIFY         Set to 1 to skip isolated daemon/gateway round-trip test

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"

ASSEMBLE_SCRIPT="${SCRIPT_DIR}/assemble-linux-stage.sh"
INSTALL_TEMPLATE="${SCRIPT_DIR}/install-nexus-linux.sh"
VERIFY_SCRIPT="${SCRIPT_DIR}/verify-upgrade-rollback.sh"

NEXUS_REPO="${NEXUS_REPO:-${REPO_ROOT}}"
RELEASE_DIR="${RELEASE_DIR:?set RELEASE_DIR}"
BASE_STAGE="${BASE_STAGE:?set BASE_STAGE}"
ROLLBACK_ID="${ROLLBACK_ID:?set ROLLBACK_ID}"
NEXUS_VERSION="${NEXUS_VERSION:?set NEXUS_VERSION}"
NEXUS_BIN="${NEXUS_BIN:?set NEXUS_BIN}"
TRAY_BIN="${TRAY_BIN:?set TRAY_BIN}"
MCP_HUB_BIN="${MCP_HUB_BIN:?set MCP_HUB_BIN}"
GATEWAY_TGZ="${GATEWAY_TGZ:?set GATEWAY_TGZ}"
GATEWAY_SRC_SHA="${GATEWAY_SRC_SHA:-}"
TRAY_SHA="${TRAY_SHA:-}"
MCP_HUB_SHA="${MCP_HUB_SHA:-}"
ACCOUNTS_BIN="${ACCOUNTS_BIN:-}"
ACCOUNTS_SHA="${ACCOUNTS_SHA:-}"
MAX_GLIBC="${MAX_GLIBC:-2.35}"
FROM_GW_VERSION="${FROM_GW_VERSION:-}"
FROM_GW_SCHEMA="${FROM_GW_SCHEMA:-}"
TO_GW_VERSION="${TO_GW_VERSION:-}"
TO_GW_SCHEMA="${TO_GW_SCHEMA:-}"
EXPECTED_GW_TABLE="${EXPECTED_GW_TABLE:-}"
SKIP_VERIFY="${SKIP_VERIFY:-0}"

CHECK_ONLY=0
if [[ "${1:-}" == "--check-only" ]]; then
  CHECK_ONLY=1
  shift
fi

REF="${1:-HEAD}"
FULL_SHA="$(git -C "$NEXUS_REPO" rev-parse --verify "${REF}^{commit}")"
SHORT_SHA="${FULL_SHA:0:9}"
SOURCE_TREE="$(git -C "$NEXUS_REPO" rev-parse --verify "${FULL_SHA}^{tree}")"
RELEASE_ID="desktop-${NEXUS_VERSION//./}-next-${SHORT_SHA}"

for req in "$ASSEMBLE_SCRIPT" "$VERIFY_SCRIPT" "$INSTALL_TEMPLATE" \
           "$NEXUS_BIN" "$TRAY_BIN" "$MCP_HUB_BIN" "$GATEWAY_TGZ" "${BASE_STAGE}/bin/nexus"; do
  [[ -e "$req" ]] || { echo "ERROR: missing required file: $req" >&2; exit 1; }
done
command -v readelf >/dev/null || { echo "ERROR: readelf not found in PATH" >&2; exit 1; }
python3 -c "import sqlite3" >/dev/null || { echo "ERROR: python3 sqlite3 module unavailable" >&2; exit 1; }

if [[ "$CHECK_ONLY" -eq 1 ]]; then
  echo "CHECK_OK version=${NEXUS_VERSION} target=${FULL_SHA} short=${SHORT_SHA} release_id=${RELEASE_ID}"
  exit 0
fi

OUT_STAGE="${RELEASE_DIR}/stage-${NEXUS_VERSION}-${SHORT_SHA}"
OUT_INSTALL="${RELEASE_DIR}/install-nexus-${NEXUS_VERSION}-${SHORT_SHA}.sh"
OUT_LOCK="${RELEASE_DIR}/nexus-version-lock-${NEXUS_VERSION}-${SHORT_SHA}.json"
mkdir -p "$RELEASE_DIR"

[[ ! -e "$OUT_STAGE" ]] || { echo "ERROR: stage already exists: $OUT_STAGE" >&2; exit 1; }

echo "=== 1. Assembling stage + SHA256SUMS + GLIBC <= ${MAX_GLIBC} check ==="
BASE_STAGE="$BASE_STAGE" \
OUT_STAGE="$OUT_STAGE" \
NEXUS_VERSION="$NEXUS_VERSION" \
NEXUS_SRC_SHA="$FULL_SHA" \
GATEWAY_SRC_SHA="${GATEWAY_SRC_SHA:-$FULL_SHA}" \
TRAY_SHA="${TRAY_SHA:-$FULL_SHA}" \
MCP_HUB_SHA="${MCP_HUB_SHA:-$FULL_SHA}" \
NEXUS_REPO="$NEXUS_REPO" \
NEXUS_BIN="$NEXUS_BIN" \
TRAY_BIN="$TRAY_BIN" \
MCP_HUB_BIN="$MCP_HUB_BIN" \
GATEWAY_TGZ="$GATEWAY_TGZ" \
ACCOUNTS_BIN="$ACCOUNTS_BIN" \
ACCOUNTS_SHA="$ACCOUNTS_SHA" \
MAX_GLIBC="$MAX_GLIBC" \
EXPECTED_GW_TABLE="$EXPECTED_GW_TABLE" \
FORBIDDEN_GW_VER="$FROM_GW_VERSION" \
  "$ASSEMBLE_SCRIPT"

if [[ "$SKIP_VERIFY" != "1" ]]; then
  echo "=== 2. Running isolated upgrade/rollback verification ==="
  VERIFY_ARGS=(
    --from-stage "$BASE_STAGE"
    --to-stage "$OUT_STAGE"
  )
  [[ -n "$FROM_GW_VERSION" ]] && VERIFY_ARGS+=(--from-gw-version "$FROM_GW_VERSION")
  [[ -n "$FROM_GW_SCHEMA" ]] && VERIFY_ARGS+=(--from-gw-schema "$FROM_GW_SCHEMA")
  [[ -n "$TO_GW_VERSION" ]] && VERIFY_ARGS+=(--to-gw-version "$TO_GW_VERSION")
  [[ -n "$TO_GW_SCHEMA" ]] && VERIFY_ARGS+=(--to-gw-schema "$TO_GW_SCHEMA")
  [[ -n "$EXPECTED_GW_TABLE" ]] && VERIFY_ARGS+=(--expect-table "$EXPECTED_GW_TABLE")
  "$VERIFY_SCRIPT" "${VERIFY_ARGS[@]}"
fi

echo "=== 3. Generating install/rollback script ${OUT_INSTALL} ==="
python3 - "$INSTALL_TEMPLATE" "$OUT_INSTALL" \
  "$NEXUS_VERSION" "$RELEASE_ID" "$ROLLBACK_ID" \
  "$FULL_SHA" "$SHORT_SHA" "$SOURCE_TREE" "$TO_GW_VERSION" "$EXPECTED_GW_TABLE" <<'PY'
import sys
from pathlib import Path
src, dst, ver, rel_id, rb_id, full_sha, short_sha, tree, gw_ver, gw_tbl = sys.argv[1:]
text = Path(src).read_text()
replacements = {
    "__NEXUS_VERSION__": ver,
    "__RELEASE_ID__": rel_id,
    "__ROLLBACK_ID__": rb_id,
    "__SOURCE_COMMIT__": full_sha,
    "__GATEWAY_COMMIT__": full_sha,
    "__SHORT_SHA__": short_sha,
    "__SOURCE_TREE__": tree,
    "__GATEWAY_PLUGIN_VERSION__": gw_ver or "0.3.5",
    "__EXPECTED_GW_TABLE__": gw_tbl or "gateway_peer_removed_links",
}
for k, v in replacements.items():
    text = text.replace(k, v)
out = Path(dst)
out.write_text(text)
out.chmod(0o755)
PY
bash -n "$OUT_INSTALL"

echo "=== 4. Computing Lens nexus-version-lock.json patch (${OUT_LOCK}) ==="
python3 - "$NEXUS_REPO" "$FULL_SHA" "$OUT_STAGE" "$OUT_LOCK" "$NEXUS_VERSION" <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path

repo, full_sha, stage_dir, out_path, ver = sys.argv[1:]
stage = Path(stage_dir)

def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()

files = sorted(
    subprocess.check_output(
        ["git", "-C", repo, "ls-tree", "-r", "--name-only", full_sha, "sdk/python/src", "sdk/python/LICENSE"],
        text=True,
    ).splitlines()
)
sdk_digest = hashlib.sha256()
for name in files:
    data = subprocess.check_output(["git", "-C", repo, "show", f"{full_sha}:{name}"])
    sdk_digest.update(name.encode() + b"\0" + hashlib.sha256(data).digest())

lock_patch = {
    "nexusVersion": ver,
    "pythonSdk": {
        "sourceCommit": full_sha,
        "contentsSha256": sdk_digest.hexdigest(),
    },
    "linuxX64Release": {
        "sourceCommit": full_sha,
        "gatewaySourceCommit": (stage / "GATEWAY-COMMIT").read_text().strip(),
        "traySourceCommit": (stage / "TRAY-COMMIT").read_text().strip(),
        "mcpHubSourceCommit": (stage / "MCP-HUB-COMMIT").read_text().strip(),
        "checksumsSha256": sha256_file(stage / "SHA256SUMS"),
        "acpChecksumsSha256": sha256_file(stage / "acp" / "SHA256SUMS"),
    },
}
Path(out_path).write_text(json.dumps(lock_patch, indent=2) + "\n")
print(json.dumps(lock_patch, indent=2))
PY

echo "=== RELEASE_READY ==="
echo "  commit:  ${FULL_SHA}"
echo "  stage:   ${OUT_STAGE}"
echo "  install: ${OUT_INSTALL} (--install | --rollback | --status | --dry-run)"
echo "  lock:    ${OUT_LOCK}"
