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

echo "INSTALLER_FAILURE_PATH_TESTS_PASS"
