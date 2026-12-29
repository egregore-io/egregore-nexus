#!/usr/bin/env bash
set -euo pipefail

# Mocked failure-path tests for scripts/release/install-nexus-linux.sh:
#   1. Auto-rollback reports degraded (never healthy) when plugin restore fails.
#   2. Auto-rollback reports degraded (never healthy) when post-switch verify fails.
#   3. Manual --rollback recovers previous services if backup_pre_switch_state fails.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
INSTALLER="${SCRIPT_DIR}/install-nexus-linux.sh"

TMP="$(mktemp -d /tmp/nexus-installer-test-XXXXXX)"
trap 'rm -rf "$TMP"' EXIT

make_fixture() {
  local name="$1"
  local base="$TMP/$name"
  mkdir -p "$base/state/rel-new/runtime" "$base/state/rel-old/runtime" "$base/home" "$base/stage" "$base/bin"
  printf '0.3.9\n' > "$base/stage/NEXUS-VERSION"
  (cd "$base/stage" && sha256sum NEXUS-VERSION > SHA256SUMS)
  ln -sfnT "$base/state/rel-new" "$base/state/current"
  printf '#!/usr/bin/env bash\necho "%s" >> "%s/systemctl.log"\nexit 0\n' '$*' "$base" > "$base/bin/systemctl"
  chmod +x "$base/bin/systemctl"
  echo "$base"
}

run_harness() {
  local case_name="$1"
  local base="$2"
  local body="$3"
  local out_log="$base/output.log"
  local rc=0
  set +e
  (
    set -euo pipefail
    export PATH="$base/bin:$PATH"
    export NEXUS_RELEASE_ID="rel-new"
    export NEXUS_ROLLBACK_ID="rel-old"
    export NEXUS_TARGET_VERSION="0.3.9"
    export NEXUS_STATE_ROOT="$base/state"
    export NEXUS_HOME="$base/home"
    export NEXUS_STAGED_RUNTIME="$base/stage"
    export NEXUS_WAIT_TIMEOUT_SECS="5"
    # Source only function definitions from installer (skip trailing case dispatch).
    set --
    eval "$(sed '/^case "\${MODE}" in$/,$d' "$INSTALLER")"
    MODE="--test"
    ASSUME_YES=1
    eval "$body"
  ) >"$out_log" 2>&1
  rc=$?
  set -e
  echo "$rc"
}

# Case 1: Auto-rollback with failing plugin restore must NOT claim healthy.
B1="$(make_fixture case1)"
RC1="$(run_harness case1 "$B1" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_lens_plugin() { :; }
  cp_calls=0
  mkdir -p "$RELEASE_DIR/runtime.staging"
  start_and_wait_stack() {
    cp_calls=$((cp_calls + 1))
    if [[ "$cp_calls" -eq 1 ]]; then
      set_last_failure "install_health" "simulated failure"
      return 1
    fi
    return 0
  }
  upgrade_proxy_plugin_with_retry() { set_last_failure "proxy_restore" "boom"; return 1; }
  upgrade_accounts_plugin_with_retry() { return 0; }
  upgrade_mcp_hub_plugin_with_retry() { return 0; }
  upgrade_bundled_plugin_with_retry() { return 0; }
  upgrade_lens_plugin_with_retry() { return 0; }
  verify_post_switch_with_retry() { return 0; }
  do_install
')"
[[ "$RC1" -eq 1 ]] || { echo "FAIL case1: expected rc=1, got $RC1"; cat "$B1/output.log"; exit 1; }
grep -q 'auto_rollback_degraded' "$B1/output.log" || { echo "FAIL case1: missing auto_rollback_degraded"; cat "$B1/output.log"; exit 1; }
grep -q 'failed=proxy' "$B1/output.log" || { echo "FAIL case1: missing failed=proxy"; cat "$B1/output.log"; exit 1; }
! grep -q 'healthy rel-old' "$B1/output.log" || { echo "FAIL case1: falsely claimed healthy"; cat "$B1/output.log"; exit 1; }
echo "PASS case1: auto-rollback flags failed plugin restore"

# Case 2: Auto-rollback with failing verification must NOT claim healthy.
B2="$(make_fixture case2)"
RC2="$(run_harness case2 "$B2" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_lens_plugin() { :; }
  cp_calls=0
  mkdir -p "$RELEASE_DIR/runtime.staging"
  start_and_wait_stack() {
    cp_calls=$((cp_calls + 1))
    if [[ "$cp_calls" -eq 1 ]]; then
      set_last_failure "install_health" "simulated failure"
      return 1
    fi
    return 0
  }
  upgrade_proxy_plugin_with_retry() { return 0; }
  upgrade_accounts_plugin_with_retry() { return 0; }
  upgrade_mcp_hub_plugin_with_retry() { return 0; }
  upgrade_bundled_plugin_with_retry() { return 0; }
  upgrade_lens_plugin_with_retry() { return 0; }
  verify_post_switch_with_retry() { set_last_failure "verify" "mismatch"; return 1; }
  do_install
')"
[[ "$RC2" -eq 1 ]] || { echo "FAIL case2: expected rc=1, got $RC2"; cat "$B2/output.log"; exit 1; }
grep -q 'auto_rollback_degraded' "$B2/output.log" || { echo "FAIL case2: missing auto_rollback_degraded"; cat "$B2/output.log"; exit 1; }
grep -q 'failed=verify' "$B2/output.log" || { echo "FAIL case2: missing failed=verify"; cat "$B2/output.log"; exit 1; }
! grep -q 'healthy rel-old' "$B2/output.log" || { echo "FAIL case2: falsely claimed healthy"; cat "$B2/output.log"; exit 1; }
echo "PASS case2: auto-rollback flags failed verification"

# Case 3: Manual --rollback backup failure (exit 42) recovers previous services.
B3="$(make_fixture case3)"
RC3="$(run_harness case3 "$B3" '
  confirm_warning() { :; }
  backup_pre_switch_state() { return 42; }
  start_and_wait_stack() { echo "RECOVERED:$1"; return 0; }
  do_rollback
')"
[[ "$RC3" -eq 42 ]] || { echo "FAIL case3: expected rc=42, got $RC3"; cat "$B3/output.log"; exit 1; }
grep -q 'critical_abort_recover_start' "$B3/output.log" || { echo "FAIL case3: missing critical_abort_recover_start"; cat "$B3/output.log"; exit 1; }
grep -q 'RECOVERED:rel-new' "$B3/output.log" || { echo "FAIL case3: did not recover previous target rel-new"; cat "$B3/output.log"; exit 1; }
echo "PASS case3: manual rollback backup failure recovers previous services"

# Case 4: Manual --rollback using REAL backup_pre_switch_state when cp fails (exit 42)
# only on nexus.db-wal must abort before switching current symlink and recover previous services.
B4="$(make_fixture case4)"
printf 'db\n' > "$B4/home/nexus.db"
printf 'wal\n' > "$B4/home/nexus.db-wal"
printf 'shm\n' > "$B4/home/nexus.db-shm"
cat > "$B4/bin/cp" <<'EOF'
#!/usr/bin/env bash
for a in "$@"; do
  case "$a" in
    *nexus.db-wal) echo "mock cp failure on $a" >&2; exit 42 ;;
  esac
done
exec /bin/cp "$@"
EOF
chmod +x "$B4/bin/cp"
RC4="$(run_harness case4 "$B4" '
  confirm_warning() { :; }
  start_and_wait_stack() { echo "RECOVERED:$1"; return 0; }
  do_rollback
')"
[[ "$RC4" -eq 42 ]] || { echo "FAIL case4: expected rc=42, got $RC4"; cat "$B4/output.log"; exit 1; }
[[ "$(readlink -f -- "$B4/state/current")" == "$B4/state/rel-new" ]] || {
  echo "FAIL case4: current symlink switched despite WAL copy failure: $(readlink -f -- "$B4/state/current")"
  cat "$B4/output.log"
  exit 1
}
grep -q 'critical_abort_recover_start' "$B4/output.log" || { echo "FAIL case4: missing critical_abort_recover_start"; cat "$B4/output.log"; exit 1; }
grep -q 'RECOVERED:rel-new' "$B4/output.log" || { echo "FAIL case4: did not recover previous target rel-new"; cat "$B4/output.log"; exit 1; }
echo "PASS case4: real backup_pre_switch_state WAL copy failure aborts switch and recovers services"

# Case 5: Migrates NEXUS_RECORDING_ROOT from nexus-gateway.service + drop-in override
# into mode-0600 recording-root.json BEFORE systemctl stop.
B5="$(make_fixture case5)"
mkdir -p "$B5/xdg/systemd/user/nexus-gateway.service.d"
cat > "$B5/xdg/systemd/user/nexus-gateway.service" <<'EOF'
[Service]
Environment="NEXUS_RECORDING_ROOT=/custom/base-recordings"
EOF
cat > "$B5/xdg/systemd/user/nexus-gateway.service.d/10-override.conf" <<'EOF'
[Service]
Environment="NEXUS_RECORDING_ROOT=/custom/override recordings"
EOF
RC5="$(run_harness case5 "$B5" '
  export XDG_CONFIG_HOME="'"$B5"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_lens_plugin() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  start_and_wait_stack() { return 0; }
  upgrade_proxy_plugin_with_retry() { return 0; }
  upgrade_accounts_plugin_with_retry() { return 0; }
  upgrade_mcp_hub_plugin_with_retry() { return 0; }
  upgrade_bundled_plugin_with_retry() { return 0; }
  upgrade_lens_plugin_with_retry() { return 0; }
  wait_daemon_ready() { return 0; }
  wait_gateway_health() { return 0; }
  verify_post_switch_with_retry() { return 0; }
  do_install
')"
[[ "$RC5" -eq 0 ]] || { echo "FAIL case5: expected rc=0, got $RC5"; cat "$B5/output.log"; exit 1; }
[[ "$(stat -c '%a' "$B5/home/recording-root.json")" == "600" ]] || { echo "FAIL case5: expected mode 600"; exit 1; }
[[ "$(cat "$B5/home/recording-root.json")" == '{"root":"/custom/override recordings"}' ]] || {
  echo "FAIL case5: unexpected recording-root.json: $(cat "$B5/home/recording-root.json")"
  exit 1
}
python3 - "$B5/output.log" <<'PY'
import sys
text = open(sys.argv[1], encoding="utf-8").read()
assert "recording_root_migrated:gateway_unit:/custom/override recordings" in text, text
PY
echo "PASS case5: migrates Gateway unit + drop-in override to mode-0600 recording-root.json"

# Case 6: Respects systemd Environment= reset and EnvironmentFile=.
B6="$(make_fixture case6)"
mkdir -p "$B6/xdg/systemd/user/nexus-gateway.service.d"
printf 'NEXUS_RECORDING_ROOT="/from/envfile"\n' > "$B6/gw.env"
cat > "$B6/xdg/systemd/user/nexus-gateway.service" <<'EOF'
[Service]
Environment="NEXUS_RECORDING_ROOT=/stale/base"
EOF
cat > "$B6/xdg/systemd/user/nexus-gateway.service.d/20-reset.conf" <<EOF
[Service]
Environment=
EnvironmentFile=${B6}/gw.env
EnvironmentFile=-${B6}/missing-optional.env
EOF
RC6="$(run_harness case6 "$B6" '
  export XDG_CONFIG_HOME="'"$B6"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC6" -eq 0 ]] || { echo "FAIL case6: expected rc=0, got $RC6"; cat "$B6/output.log"; exit 1; }
[[ "$(cat "$B6/home/recording-root.json")" == '{"root":"/from/envfile"}' ]] || {
  echo "FAIL case6: unexpected recording-root.json: $(cat "$B6/home/recording-root.json")"
  exit 1
}
echo "PASS case6: respects Environment= reset and EnvironmentFile="

# Case 7: Preserves existing recording-root.json verbatim.
B7="$(make_fixture case7)"
mkdir -p "$B7/xdg/systemd/user"
cat > "$B7/xdg/systemd/user/nexus-gateway.service" <<'EOF'
[Service]
Environment="NEXUS_RECORDING_ROOT=/other/root"
EOF
printf '{"root":"/existing/keep"}\n' > "$B7/home/recording-root.json"
chmod 600 "$B7/home/recording-root.json"
RC7="$(run_harness case7 "$B7" '
  export XDG_CONFIG_HOME="'"$B7"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC7" -eq 0 ]] || { echo "FAIL case7: expected rc=0, got $RC7"; cat "$B7/output.log"; exit 1; }
[[ "$(cat "$B7/home/recording-root.json")" == '{"root":"/existing/keep"}' ]] || {
  echo "FAIL case7: overwrote existing recording-root.json"
  exit 1
}
echo "PASS case7: preserves existing recording-root.json"

# Case 8: Defaults to $NEXUS_HOME/recordings when Gateway has no NEXUS_RECORDING_ROOT.
B8="$(make_fixture case8)"
mkdir -p "$B8/xdg/systemd/user"
cat > "$B8/xdg/systemd/user/nexus-gateway.service" <<'EOF'
[Service]
Environment="OTHER_VAR=1"
EOF
RC8="$(run_harness case8 "$B8" '
  export XDG_CONFIG_HOME="'"$B8"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC8" -eq 0 ]] || { echo "FAIL case8: expected rc=0, got $RC8"; cat "$B8/output.log"; exit 1; }
[[ "$(stat -c '%a' "$B8/home/recording-root.json")" == "600" ]] || { echo "FAIL case8: expected mode 600"; exit 1; }
[[ "$(cat "$B8/home/recording-root.json")" == "{\"root\":\"$B8/home/recordings\"}" ]] || {
  echo "FAIL case8: unexpected default recording-root.json: $(cat "$B8/home/recording-root.json")"
  exit 1
}
echo "PASS case8: defaults to NEXUS_HOME/recordings"

# Case 9: Refuses symlink recording-root.json and never stops services.
B9="$(make_fixture case9)"
printf '{"root":"/target"}\n' > "$B9/outside.json"
ln -s "$B9/outside.json" "$B9/home/recording-root.json"
RC9="$(run_harness case9 "$B9" '
  export XDG_CONFIG_HOME="'"$B9"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC9" -ne 0 ]] || { echo "FAIL case9: expected non-zero rc for symlink"; exit 1; }
! grep -q '^--user stop' "$B9/systemctl.log" 2>/dev/null || { echo "FAIL case9: stopped services despite symlink error"; exit 1; }
echo "PASS case9: refuses symlink recording-root.json before stopping services"

# Case 10: Refuses relative NEXUS_RECORDING_ROOT and never stops services.
B10="$(make_fixture case10)"
mkdir -p "$B10/xdg/systemd/user"
cat > "$B10/xdg/systemd/user/nexus-gateway.service" <<'EOF'
[Service]
Environment="NEXUS_RECORDING_ROOT=relative/recordings"
EOF
RC10="$(run_harness case10 "$B10" '
  export XDG_CONFIG_HOME="'"$B10"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC10" -ne 0 ]] || { echo "FAIL case10: expected non-zero rc for relative root"; exit 1; }
! grep -q '^--user stop' "$B10/systemctl.log" 2>/dev/null || { echo "FAIL case10: stopped services despite invalid root"; exit 1; }
[[ ! -e "$B10/home/recording-root.json" ]] || { echo "FAIL case10: wrote invalid recording-root.json"; exit 1; }
echo "PASS case10: refuses relative NEXUS_RECORDING_ROOT before stopping services"

echo "INSTALLER_FAILURE_PATH_TESTS_PASS"
