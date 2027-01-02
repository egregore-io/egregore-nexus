#!/usr/bin/env bash
set -euo pipefail

# Regression tests for scripts/release/assemble-linux-stage.sh:
# - fails closed when TRAY_BIN or MCP_HUB_BIN is omitted (no carry-over from BASE_STAGE)
# - fails closed when any binary --version does not match its named commit
# - fails closed when ACCOUNTS_BIN is supplied without ACCOUNTS_SHA
# - emits separate per-part commit files (SOURCE-COMMIT, GATEWAY-COMMIT, TRAY-COMMIT, MCP-HUB-COMMIT),
#   updates mcp-hub plugin manifest & known-bundled-digests, and verifies SHA256SUMS.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"
ASSEMBLE="${SCRIPT_DIR}/assemble-linux-stage.sh"

TMP_ROOT="$(mktemp -d)"
trap 'rm -rf "$TMP_ROOT"' EXIT

HEAD_SHA="$(git -C "$REPO_ROOT" rev-parse HEAD)"
OTHER_SHA="1111111111111111111111111111111111111111"
ACCOUNTS_SHA_VAL="2222222222222222222222222222222222222222"
VER="$(tr -d '\r\n' < "$REPO_ROOT/VERSION")"

BASE_STAGE="$TMP_ROOT/base-stage"
mkdir -p "$BASE_STAGE/bin" \
  "$BASE_STAGE/gateway/node_modules/keep" \
  "$BASE_STAGE/plugins/mcp-hub/bin" \
  "$BASE_STAGE/plugins/accounts/bin"

printf '#!/bin/sh\necho "stale"\n' > "$BASE_STAGE/bin/nexus"
printf '#!/bin/sh\necho "stale"\n' > "$BASE_STAGE/bin/nexus-tray"
printf '#!/bin/sh\necho "stale"\n' > "$BASE_STAGE/bin/nexus-mcp-hub"
printf '#!/bin/sh\necho "stale"\n' > "$BASE_STAGE/plugins/mcp-hub/bin/nexus-mcp-hub"
printf '#!/bin/sh\necho "stale"\n' > "$BASE_STAGE/plugins/accounts/bin/nexus-accounts"
chmod +x "$BASE_STAGE/bin/"* "$BASE_STAGE/plugins/mcp-hub/bin/nexus-mcp-hub" "$BASE_STAGE/plugins/accounts/bin/nexus-accounts"
printf 'keep\n' > "$BASE_STAGE/gateway/node_modules/keep/index.js"

cat > "$BASE_STAGE/plugins/mcp-hub/nexus-plugin.json" <<'JSON'
{
  "name": "mcp-hub",
  "version": "0.3.0",
  "files": {
    "bin/nexus-mcp-hub": "0000000000000000000000000000000000000000000000000000000000000000"
  }
}
JSON

cat > "$BASE_STAGE/plugins/accounts/nexus-plugin.json" <<'JSON'
{
  "name": "accounts",
  "version": "0.3.0",
  "files": {
    "bin/nexus-accounts": "0000000000000000000000000000000000000000000000000000000000000000"
  }
}
JSON

cat > "$BASE_STAGE/plugins/known-bundled-digests.json" <<'JSON'
{
  "schemaVersion": 1,
  "digests": {
    "mcp-hub": [],
    "accounts": []
  }
}
JSON

GW_SRC="$TMP_ROOT/gw-src"
mkdir -p "$GW_SRC/config" "$GW_SRC/dist-gateway" "$GW_SRC/scripts" "$GW_SRC/webconsole"
printf 'MIT\n' > "$GW_SRC/LICENSE"
printf '{"name":"nexus-gateway","version":"%s"}\n' "$VER" > "$GW_SRC/package.json"
printf 'ok\n' > "$GW_SRC/config/default.json"
printf 'ok\n' > "$GW_SRC/dist-gateway/index.mjs"
printf 'ok\n' > "$GW_SRC/scripts/nexus-gateway.mjs"
printf 'ok\n' > "$GW_SRC/webconsole/index.html"
GW_TGZ="$TMP_ROOT/gateway.tgz"
tar -czf "$GW_TGZ" -C "$GW_SRC" LICENSE package.json config dist-gateway scripts webconsole

make_fake_bin() {
  local dest="$1"
  local line="$2"
  printf '#!/bin/sh\nif [ "$1" = "--version" ]; then\n  echo "%s"\n  exit 0\nfi\nexit 1\n' "$line" > "$dest"
  chmod +x "$dest"
}

NEXUS_GOOD="$TMP_ROOT/nexus-good"
TRAY_GOOD="$TMP_ROOT/tray-good"
HUB_GOOD="$TMP_ROOT/hub-good"
HUB_STALE="$TMP_ROOT/hub-stale"
ACCOUNTS_GOOD="$TMP_ROOT/accounts-good"

make_fake_bin "$NEXUS_GOOD" "nexus ${VER} (${HEAD_SHA})"
make_fake_bin "$TRAY_GOOD" "nexus-tray ${VER} (${HEAD_SHA})"
make_fake_bin "$HUB_GOOD" "nexus-mcp-hub 0.3.0 (${HEAD_SHA})"
make_fake_bin "$HUB_STALE" "nexus-mcp-hub 0.3.0 (${OTHER_SHA})"
make_fake_bin "$ACCOUNTS_GOOD" "nexus-accounts 0.3.0 (${ACCOUNTS_SHA_VAL})"

# 1. Fail closed when MCP_HUB_BIN is omitted.
if BASE_STAGE="$BASE_STAGE" OUT_STAGE="$TMP_ROOT/out-no-hub" NEXUS_VERSION="$VER" \
   NEXUS_SRC_SHA="$HEAD_SHA" NEXUS_REPO="$REPO_ROOT" NEXUS_BIN="$NEXUS_GOOD" \
   TRAY_BIN="$TRAY_GOOD" GATEWAY_TGZ="$GW_TGZ" "$ASSEMBLE" >/dev/null 2>&1; then
  echo "FAIL: assemble succeeded without MCP_HUB_BIN" >&2
  exit 1
fi
echo "PASS 1: missing MCP_HUB_BIN rejected"

# 2. Fail closed when TRAY_BIN is omitted.
if BASE_STAGE="$BASE_STAGE" OUT_STAGE="$TMP_ROOT/out-no-tray" NEXUS_VERSION="$VER" \
   NEXUS_SRC_SHA="$HEAD_SHA" NEXUS_REPO="$REPO_ROOT" NEXUS_BIN="$NEXUS_GOOD" \
   MCP_HUB_BIN="$HUB_GOOD" GATEWAY_TGZ="$GW_TGZ" "$ASSEMBLE" >/dev/null 2>&1; then
  echo "FAIL: assemble succeeded without TRAY_BIN" >&2
  exit 1
fi
echo "PASS 2: missing TRAY_BIN rejected"

# 3. Fail closed when nexus-mcp-hub --version reports a stale commit.
if BASE_STAGE="$BASE_STAGE" OUT_STAGE="$TMP_ROOT/out-stale-hub" NEXUS_VERSION="$VER" \
   NEXUS_SRC_SHA="$HEAD_SHA" NEXUS_REPO="$REPO_ROOT" NEXUS_BIN="$NEXUS_GOOD" \
   TRAY_BIN="$TRAY_GOOD" MCP_HUB_BIN="$HUB_STALE" GATEWAY_TGZ="$GW_TGZ" "$ASSEMBLE" >/dev/null 2>&1; then
  echo "FAIL: assemble accepted stale nexus-mcp-hub --version commit" >&2
  exit 1
fi
echo "PASS 3: stale nexus-mcp-hub --version commit rejected"

# 4. Fail closed when ACCOUNTS_BIN is supplied without ACCOUNTS_SHA.
if BASE_STAGE="$BASE_STAGE" OUT_STAGE="$TMP_ROOT/out-no-acct-sha" NEXUS_VERSION="$VER" \
   NEXUS_SRC_SHA="$HEAD_SHA" NEXUS_REPO="$REPO_ROOT" NEXUS_BIN="$NEXUS_GOOD" \
   TRAY_BIN="$TRAY_GOOD" MCP_HUB_BIN="$HUB_GOOD" GATEWAY_TGZ="$GW_TGZ" \
   ACCOUNTS_BIN="$ACCOUNTS_GOOD" "$ASSEMBLE" >/dev/null 2>&1; then
  echo "FAIL: assemble accepted ACCOUNTS_BIN without ACCOUNTS_SHA" >&2
  exit 1
fi
echo "PASS 4: ACCOUNTS_BIN without ACCOUNTS_SHA rejected"

# 5. Succeed with all freshly built matching binaries and separate per-part commit files.
OUT_OK="$TMP_ROOT/out-ok"
BASE_STAGE="$BASE_STAGE" OUT_STAGE="$OUT_OK" NEXUS_VERSION="$VER" \
  NEXUS_SRC_SHA="$HEAD_SHA" GATEWAY_SRC_SHA="$HEAD_SHA" \
  TRAY_SHA="$HEAD_SHA" MCP_HUB_SHA="$HEAD_SHA" \
  NEXUS_REPO="$REPO_ROOT" NEXUS_BIN="$NEXUS_GOOD" \
  TRAY_BIN="$TRAY_GOOD" MCP_HUB_BIN="$HUB_GOOD" GATEWAY_TGZ="$GW_TGZ" \
  ACCOUNTS_BIN="$ACCOUNTS_GOOD" ACCOUNTS_SHA="$ACCOUNTS_SHA_VAL" \
  "$ASSEMBLE"

[[ "$(cat "$OUT_OK/SOURCE-COMMIT")" == "$HEAD_SHA" ]] || { echo "FAIL: SOURCE-COMMIT not pure 40-char SHA" >&2; exit 1; }
[[ "$(cat "$OUT_OK/GATEWAY-COMMIT")" == "$HEAD_SHA" ]] || { echo "FAIL: GATEWAY-COMMIT mismatch" >&2; exit 1; }
[[ "$(cat "$OUT_OK/TRAY-COMMIT")" == "$HEAD_SHA" ]] || { echo "FAIL: TRAY-COMMIT mismatch" >&2; exit 1; }
[[ "$(cat "$OUT_OK/MCP-HUB-COMMIT")" == "$HEAD_SHA" ]] || { echo "FAIL: MCP-HUB-COMMIT mismatch" >&2; exit 1; }
[[ "$(cat "$OUT_OK/ACCOUNTS-PLUGIN-COMMIT")" == "$ACCOUNTS_SHA_VAL" ]] || { echo "FAIL: ACCOUNTS-PLUGIN-COMMIT mismatch" >&2; exit 1; }
cmp -s "$OUT_OK/bin/nexus-mcp-hub" "$OUT_OK/plugins/mcp-hub/bin/nexus-mcp-hub" || { echo "FAIL: mcp-hub copies differ" >&2; exit 1; }
[[ -f "$OUT_OK/gateway/node_modules/keep/index.js" ]] || { echo "FAIL: gateway node_modules lost" >&2; exit 1; }
(cd "$OUT_OK" && sha256sum --check --strict --quiet SHA256SUMS)
echo "PASS 5: full stage assembly with per-part commit files and checksums succeeded"
