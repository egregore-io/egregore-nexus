#!/usr/bin/env bash
set -euo pipefail

# Verify an upgrade -> rollback round-trip across daemon DB schema, agent identity
# preservation, and Gateway plugin.db migration using an isolated temp NEXUS_HOME.
#
# Usage:
#   verify-upgrade-rollback.sh --from-stage <dir> --to-stage <dir> \
#     [--from-gw-version <ver>] [--from-gw-schema <n>] \
#     [--to-gw-version <ver>] [--to-gw-schema <n>] \
#     [--expect-table <name>]...

FROM_STAGE=""
TO_STAGE=""
FROM_GW_VERSION=""
FROM_GW_SCHEMA=""
TO_GW_VERSION=""
TO_GW_SCHEMA=""
EXPECT_TABLES=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --from-stage) FROM_STAGE="$2"; shift 2 ;;
    --to-stage) TO_STAGE="$2"; shift 2 ;;
    --from-gw-version) FROM_GW_VERSION="$2"; shift 2 ;;
    --from-gw-schema) FROM_GW_SCHEMA="$2"; shift 2 ;;
    --to-gw-version) TO_GW_VERSION="$2"; shift 2 ;;
    --to-gw-schema) TO_GW_SCHEMA="$2"; shift 2 ;;
    --expect-table) EXPECT_TABLES+=("$2"); shift 2 ;;
    -h|--help)
      sed -n '4,10p' "$0"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

[[ -n "$FROM_STAGE" && -n "$TO_STAGE" ]] || {
  echo "ERROR: --from-stage and --to-stage are required" >&2
  exit 2
}

BIN_FROM="$FROM_STAGE/bin/nexus"
BIN_TO="$TO_STAGE/bin/nexus"
GW_FROM="$FROM_STAGE/gateway/dist-gateway/headless.mjs"
GW_TO="$TO_STAGE/gateway/dist-gateway/headless.mjs"
[[ -x "$BIN_FROM" && -x "$BIN_TO" && -f "$GW_FROM" && -f "$GW_TO" ]] || {
  echo "ERROR: missing binaries or gateway headless.mjs" >&2
  exit 1
}
command -v node >/dev/null || { echo "ERROR: node not found in PATH" >&2; exit 1; }

WORK="$(mktemp -d /tmp/nexus-upgrade-verify-XXXXXX)"
unset NEXUS_CLIENT_KEY NEXUS_SESSION_ID NEXUS_NAME NEXUS_AGENT_ID NEXUS_RUNTIME_ID NEXUS_KIND NEXUS_AGENT NEXUS_PROJECT NEXUS_SESSION_KEY_FILE
export NEXUS_HOME="$WORK/nexus-home"
export XDG_CONFIG_HOME="$WORK/config"
export XDG_CACHE_HOME="$WORK/cache"
export XDG_DATA_HOME="$WORK/data"
export NEXUS_NO_AUTOSTART=1
export DBUS_SESSION_BUS_ADDRESS="unix:path=$WORK/no-bus"
export NEXUS_GATEWAY_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
mkdir -p "$NEXUS_HOME" "$XDG_CONFIG_HOME" "$XDG_CACHE_HOME" "$XDG_DATA_HOME"

GW_PID=""
stop_gw() {
  if [[ -n "$GW_PID" ]]; then
    kill "$GW_PID" >/dev/null 2>&1 || true
    wait "$GW_PID" >/dev/null 2>&1 || true
    GW_PID=""
  fi
}

cleanup() {
  local rc=$?
  stop_gw
  if [[ $rc -ne 0 ]]; then
    if [[ -f "$WORK/gateway.log" ]]; then
      echo "=== gateway.log tail ==="
      tail -n 30 "$WORK/gateway.log"
    fi
    if [[ -f "$NEXUS_HOME/daemon.log" ]]; then
      echo "=== daemon.log tail ==="
      tail -n 40 "$NEXUS_HOME/daemon.log"
    fi
  fi
  NEXUS_HOME="$NEXUS_HOME" "$BIN_TO" daemon stop >/dev/null 2>&1 || true
  NEXUS_HOME="$NEXUS_HOME" "$BIN_FROM" daemon stop >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

wait_up() {
  local bin="$1"
  local i
  for i in $(seq 1 30); do
    if "$bin" --json agents list >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: $bin daemon did not start" >&2
  return 1
}

wait_gw_migration() {
  local expected_ver="$1"
  local expected_schema="$2"
  [[ -n "$expected_ver" && -n "$expected_schema" ]] || return 0
  local i res m s
  for i in $(seq 1 45); do
    res="$(python3 - "$NEXUS_HOME/nexus.db" <<'PY'
import sqlite3, sys
try:
    con = sqlite3.connect(sys.argv[1])
    marker = con.execute("SELECT value FROM daemon_state WHERE key='plugin.migration.completed.gateway'").fetchone()
    schema = None
    has_tbl = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='gateway_schema_migrations'").fetchone()[0]
    if has_tbl:
        row = con.execute("SELECT MAX(version) FROM gateway_schema_migrations").fetchone()
        schema = row[0] if row else None
    con.close()
    print(f"{marker[0] if marker else ''}|{schema if schema is not None else ''}")
except Exception:
    print("|")
PY
    )"
    m="${res%%|*}"
    s="${res#*|}"
    if [[ "$m" == "$expected_ver" && -n "$s" && "$s" -ge "$expected_schema" ]]; then
      echo "  gateway migration verified: marker=${m} schema=${s}"
      return 0
    fi
    sleep 1
  done
  echo "ERROR: gateway migration did not reach marker=${expected_ver} schema>=${expected_schema} (last=${res:-none})" >&2
  return 1
}

start_and_check_gw() {
  local stage="$1"
  local label="$2"
  stop_gw
  : > "$WORK/gateway.log"
  NEXUS_HOME="$NEXUS_HOME" \
  NEXUS_GATEWAY_PACKAGE_DIR="$stage/gateway" \
  NEXUS_GATEWAY_HOST="127.0.0.1" \
  NEXUS_GATEWAY_PORT="$NEXUS_GATEWAY_PORT" \
  node "$stage/gateway/dist-gateway/headless.mjs" >"$WORK/gateway.log" 2>&1 &
  GW_PID=$!
  local i
  for i in $(seq 1 30); do
    if ! kill -0 "$GW_PID" >/dev/null 2>&1; then
      echo "ERROR: ${label} gateway exited early" >&2
      return 1
    fi
    if python3 - "$NEXUS_GATEWAY_PORT" <<'PY' >/dev/null 2>&1
import json, sys, urllib.request
with urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/api/v1/health", timeout=2) as r:
    data = json.loads(r.read().decode())
    assert data.get("status") == "ok", data
PY
    then
      echo "  ${label} gateway /api/v1/health OK"
      return 0
    fi
    sleep 1
  done
  echo "ERROR: ${label} gateway did not become healthy" >&2
  return 1
}

snapshot_identities() {
  local out="$1"
  python3 - "$NEXUS_HOME/nexus.db" "$out" <<'PY'
import sqlite3, sys
db_path, out_path = sys.argv[1:]
con = sqlite3.connect(db_path)
rows = con.execute(
    "SELECT agent_id, name FROM agents WHERE name IN ('synth-alpha', 'synth-beta') OR agent_id LIKE 'h_%' ORDER BY agent_id;"
).fetchall()
con.close()
with open(out_path, "w") as f:
    for aid, name in rows:
        f.write(f"{aid}|{name}\n")
PY
}

echo "=== 1. Start baseline daemon + gateway and seed two synthetic agents ==="
NEXUS_GATEWAY_PACKAGE_DIR="$FROM_STAGE/gateway" "$BIN_FROM" daemon start
wait_up "$BIN_FROM"
wait_gw_migration "$FROM_GW_VERSION" "$FROM_GW_SCHEMA"
start_and_check_gw "$FROM_STAGE" "baseline"
"$BIN_FROM" agents create synth-alpha --harness codex
"$BIN_FROM" agents create synth-beta --harness opencode
snapshot_identities "$WORK/ids-from.txt"
cat "$WORK/ids-from.txt"
[[ "$(grep -c '^a_' "$WORK/ids-from.txt")" -eq 2 ]] || { echo "ERROR: expected 2 seeded agents" >&2; exit 1; }
stop_gw
"$BIN_FROM" daemon stop
sleep 1

echo "=== 2. Upgrade to target daemon + gateway ==="
NEXUS_GATEWAY_PACKAGE_DIR="$TO_STAGE/gateway" "$BIN_TO" daemon start
wait_up "$BIN_TO"
wait_gw_migration "$TO_GW_VERSION" "$TO_GW_SCHEMA"
start_and_check_gw "$TO_STAGE" "target"
snapshot_identities "$WORK/ids-to.txt"
diff -u "$WORK/ids-from.txt" "$WORK/ids-to.txt"

if [[ "${#EXPECT_TABLES[@]}" -gt 0 ]]; then
  IDENTITY_DB="$NEXUS_HOME/nexus.db"
  [[ -f "$NEXUS_HOME/identity.db" ]] && IDENTITY_DB="$NEXUS_HOME/identity.db"
  FOUND_TABLES="$(python3 - "$NEXUS_HOME/nexus.db" "$IDENTITY_DB" "${EXPECT_TABLES[@]}" <<'PY'
import sqlite3, sys
db1, db2, *wanted = sys.argv[1:]
placeholders = ",".join("?" for _ in wanted)
found = set()
for p in (db1, db2):
    con = sqlite3.connect(p)
    for (name,) in con.execute(
        f"SELECT name FROM sqlite_master WHERE type='table' AND name IN ({placeholders})",
        wanted,
    ).fetchall():
        found.add(name)
    con.close()
for name in sorted(found):
    print(name)
PY
)"
  echo "  Verified tables: ${FOUND_TABLES}"
  for tbl in "${EXPECT_TABLES[@]}"; do
    grep -qx "$tbl" <<<"$FOUND_TABLES" || { echo "ERROR: required table missing: $tbl" >&2; exit 1; }
  done
fi

"$BIN_TO" --json agents list > "$WORK/agents-to-pre-status.json"
"$BIN_TO" daemon status >/dev/null
"$BIN_TO" --json agents list > "$WORK/agents-to-post-status.json"
diff -u "$WORK/agents-to-pre-status.json" "$WORK/agents-to-post-status.json"
snapshot_identities "$WORK/ids-to-post-status.txt"
diff -u "$WORK/ids-from.txt" "$WORK/ids-to-post-status.txt"
stop_gw
"$BIN_TO" daemon stop
sleep 1

echo "=== 3. Roll back to baseline daemon + gateway ==="
NEXUS_GATEWAY_PACKAGE_DIR="$FROM_STAGE/gateway" "$BIN_FROM" daemon start
wait_up "$BIN_FROM"
snapshot_identities "$WORK/ids-rollback.txt"
diff -u "$WORK/ids-from.txt" "$WORK/ids-rollback.txt"
start_and_check_gw "$FROM_STAGE" "rollback"
stop_gw
"$BIN_FROM" daemon stop

echo "UPGRADE_ROLLBACK_VERIFY_PASS"
