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
# into mode-0600 nexus.toml [recording].root BEFORE systemctl stop, preserving existing settings
# and leaving the Gateway unit intact for rollback.
B5="$(make_fixture case5)"
mkdir -p "$B5/xdg/systemd/user/nexus-gateway.service.d" "$B5/custom/base-recordings" "$B5/custom/override recordings"
cat > "$B5/home/nexus.toml" <<'EOF'
# existing operator setting
[peer]
allow_talk_links = true
EOF
cat > "$B5/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B5}/custom/base-recordings"
EOF
cat > "$B5/xdg/systemd/user/nexus-gateway.service.d/10-override.conf" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B5}/custom/override recordings"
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
[[ ! -e "$B5/home/recording-root.json" ]] || { echo "FAIL case5: must not write recording-root.json"; exit 1; }
[[ "$(stat -c '%a' "$B5/home/nexus.toml")" == "600" ]] || { echo "FAIL case5: expected mode 600"; exit 1; }
grep -q 'allow_talk_links = true' "$B5/home/nexus.toml" || { echo "FAIL case5: lost existing nexus.toml setting"; exit 1; }
grep -q '^\[recording\]$' "$B5/home/nexus.toml" || { echo "FAIL case5: missing [recording] section"; exit 1; }
grep -Fq "root = \"${B5}/custom/override recordings\"" "$B5/home/nexus.toml" || {
  echo "FAIL case5: unexpected nexus.toml:"
  cat "$B5/home/nexus.toml"
  exit 1
}
grep -Fq "NEXUS_RECORDING_ROOT=${B5}/custom/override recordings" "$B5/xdg/systemd/user/nexus-gateway.service.d/10-override.conf" || {
  echo "FAIL case5: modified Gateway drop-in"
  exit 1
}
echo "PASS case5: migrates Gateway unit + drop-in override to mode-0600 nexus.toml [recording].root"

# Case 6: Per systemd.exec(5), EnvironmentFile= overrides Environment=, and empty resets clear
# pending files BEFORE reading them.
B6="$(make_fixture case6)"
mkdir -p "$B6/xdg/systemd/user/nexus-gateway.service.d" "$B6/from/envfile"
printf 'NEXUS_RECORDING_ROOT="%s/from/envfile"\n' "$B6" > "$B6/gw.env"
cat > "$B6/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B6}/inline"
EnvironmentFile=${B6}/missing-cleared-later.env
EOF
cat > "$B6/xdg/systemd/user/nexus-gateway.service.d/20-override.conf" <<EOF
[Service]
EnvironmentFile=
EnvironmentFile=${B6}/gw.env
EnvironmentFile=-${B6}/missing-optional.env
EOF
RC6="$(run_harness case6 "$B6" '
  export XDG_CONFIG_HOME="'"$B6"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC6" -eq 0 ]] || { echo "FAIL case6: expected rc=0, got $RC6"; cat "$B6/output.log"; exit 1; }
grep -Fq "root = \"${B6}/from/envfile\"" "$B6/home/nexus.toml" || {
  echo "FAIL case6: EnvironmentFile= did not override Environment=:"
  cat "$B6/home/nexus.toml"
  exit 1
}
echo "PASS case6: EnvironmentFile= overrides Environment= and reset skips cleared missing file"

# Case 7: UnsetEnvironment=NEXUS_RECORDING_ROOT ignores inline and stale live systemctl env.
B7="$(make_fixture case7)"
mkdir -p "$B7/xdg/systemd/user/nexus-gateway.service.d" "$B7/home/recordings"
printf '#!/usr/bin/env bash\necho "NEXUS_RECORDING_ROOT=%s/stale-live"\nexit 0\n' "$B7" > "$B7/bin/systemctl"
chmod +x "$B7/bin/systemctl"
cat > "$B7/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B7}/inline"
EOF
cat > "$B7/xdg/systemd/user/nexus-gateway.service.d/10-unset.conf" <<'EOF'
[Service]
UnsetEnvironment=NEXUS_RECORDING_ROOT
EOF
RC7="$(run_harness case7 "$B7" '
  export XDG_CONFIG_HOME="'"$B7"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC7" -eq 0 ]] || { echo "FAIL case7: expected rc=0, got $RC7"; cat "$B7/output.log"; exit 1; }
B7_DEFAULT="${B7}/home"
B7_DEFAULT="${B7_DEFAULT}/recordings"
grep -Fq "root = \"${B7_DEFAULT}\"" "$B7/home/nexus.toml" || {
  echo "FAIL case7: UnsetEnvironment= did not fall back to default:"
  cat "$B7/home/nexus.toml"
  exit 1
}
echo "PASS case7: UnsetEnvironment= clears inline and does not fall back to stale live env"

# Case 8: Preserves existing [recording].root in nexus.toml verbatim.
B8="$(make_fixture case8)"
mkdir -p "$B8/xdg/systemd/user" "$B8/other/root"
cat > "$B8/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B8}/other/root"
EOF
printf '[recording]\nroot = "/existing/keep"\n' > "$B8/home/nexus.toml"
chmod 600 "$B8/home/nexus.toml"
RC8="$(run_harness case8 "$B8" '
  export XDG_CONFIG_HOME="'"$B8"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC8" -eq 0 ]] || { echo "FAIL case8: expected rc=0, got $RC8"; cat "$B8/output.log"; exit 1; }
[[ "$(cat "$B8/home/nexus.toml")" == $'[recording]\nroot = "/existing/keep"' ]] || {
  echo "FAIL case8: overwrote existing nexus.toml:"
  cat "$B8/home/nexus.toml"
  exit 1
}
echo "PASS case8: preserves existing [recording].root"

# Case 9: Missing non-default custom Gateway archive fails closed before stopping services
# (no-write/no-create), while missing default directory skips cleanly (no-write/no-create).
B9="$(make_fixture case9)"
mkdir -p "$B9/xdg/systemd/user"
cat > "$B9/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B9}/does-not-exist"
EOF
RC9="$(run_harness case9 "$B9" '
  export XDG_CONFIG_HOME="'"$B9"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC9" -ne 0 ]] || { echo "FAIL case9: expected non-zero rc for missing custom archive"; cat "$B9/output.log"; exit 1; }
! grep -q '^--user stop' "$B9/systemctl.log" 2>/dev/null || { echo "FAIL case9: stopped services despite missing custom archive"; exit 1; }
[[ ! -e "$B9/home/nexus.toml" ]] || { echo "FAIL case9: wrote missing custom root into nexus.toml"; exit 1; }
[[ ! -e "$B9/does-not-exist" ]] || { echo "FAIL case9: created missing custom directory"; exit 1; }
B9B="$(make_fixture case9b)"
mkdir -p "$B9B/xdg/systemd/user"
RC9B="$(run_harness case9b "$B9B" '
  export XDG_CONFIG_HOME="'"$B9B"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC9B" -eq 0 ]] || { echo "FAIL case9b: expected rc=0, got $RC9B"; cat "$B9B/output.log"; exit 1; }
[[ ! -e "$B9B/home/nexus.toml" ]] || { echo "FAIL case9b: wrote missing default root into nexus.toml"; exit 1; }
[[ ! -e "$B9B/home/recordings" ]] || { echo "FAIL case9b: created missing default recordings dir"; exit 1; }
echo "PASS case9: missing custom archive fails closed before stop; missing default skips cleanly"

# Case 10: Refuses symlink nexus.toml and never stops services.
B10="$(make_fixture case10)"
printf '[recording]\nroot = "/target"\n' > "$B10/outside.toml"
ln -s "$B10/outside.toml" "$B10/home/nexus.toml"
RC10="$(run_harness case10 "$B10" '
  export XDG_CONFIG_HOME="'"$B10"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC10" -ne 0 ]] || { echo "FAIL case10: expected non-zero rc for symlink"; exit 1; }
! grep -q '^--user stop' "$B10/systemctl.log" 2>/dev/null || { echo "FAIL case10: stopped services despite symlink error"; exit 1; }
echo "PASS case10: refuses symlink nexus.toml before stopping services"

# Case 11: Refuses relative NEXUS_RECORDING_ROOT and never stops services.
B11="$(make_fixture case11)"
mkdir -p "$B11/xdg/systemd/user"
cat > "$B11/xdg/systemd/user/nexus-gateway.service" <<'EOF'
[Service]
Environment="NEXUS_RECORDING_ROOT=relative/recordings"
EOF
RC11="$(run_harness case11 "$B11" '
  export XDG_CONFIG_HOME="'"$B11"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC11" -ne 0 ]] || { echo "FAIL case11: expected non-zero rc for relative root"; exit 1; }
! grep -q '^--user stop' "$B11/systemctl.log" 2>/dev/null || { echo "FAIL case11: stopped services despite invalid root"; exit 1; }
[[ ! -e "$B11/home/nexus.toml" ]] || { echo "FAIL case11: wrote invalid nexus.toml"; exit 1; }
echo "PASS case11: refuses relative NEXUS_RECORDING_ROOT before stopping services"

# Case 12: EnvironmentFile=/missing then EnvironmentFile= reset succeeds.
B12="$(make_fixture case12)"
mkdir -p "$B12/xdg/systemd/user/nexus-gateway.service.d" "$B12/home/recordings"
cat > "$B12/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
EnvironmentFile=${B12}/missing-required.env
EOF
cat > "$B12/xdg/systemd/user/nexus-gateway.service.d/10-clear.conf" <<'EOF'
[Service]
EnvironmentFile=
EOF
RC12="$(run_harness case12 "$B12" '
  export XDG_CONFIG_HOME="'"$B12"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC12" -eq 0 ]] || { echo "FAIL case12: expected rc=0, got $RC12"; cat "$B12/output.log"; exit 1; }
B12_DEFAULT="${B12}/home"
B12_DEFAULT="${B12_DEFAULT}/recordings"
grep -Fq "root = \"${B12_DEFAULT}\"" "$B12/home/nexus.toml" || {
  echo "FAIL case12: unexpected nexus.toml:"
  cat "$B12/home/nexus.toml"
  exit 1
}
echo "PASS case12: EnvironmentFile=/missing followed by EnvironmentFile= reset succeeds"

# Case 13: Upgrade -> rollback -> upgrade preserves [recording].root and Gateway unit.
B13="$(make_fixture case13)"
mkdir -p "$B13/xdg/systemd/user" "$B13/custom/rec"
cat > "$B13/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${B13}/custom/rec"
EOF
RC13="$(run_harness case13 "$B13" '
  export XDG_CONFIG_HOME="'"$B13"'/xdg"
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
  do_rollback
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC13" -eq 0 ]] || { echo "FAIL case13: expected rc=0, got $RC13"; cat "$B13/output.log"; exit 1; }
[[ "$(grep -c '^root = ' "$B13/home/nexus.toml")" -eq 1 ]] || {
  echo "FAIL case13: duplicate root entries after upgrade->rollback->upgrade:"
  cat "$B13/home/nexus.toml"
  exit 1
}
grep -Fq "root = \"${B13}/custom/rec\"" "$B13/home/nexus.toml" || {
  echo "FAIL case13: lost [recording].root:"
  cat "$B13/home/nexus.toml"
  exit 1
}
grep -Fq "NEXUS_RECORDING_ROOT=${B13}/custom/rec" "$B13/xdg/systemd/user/nexus-gateway.service" || {
  echo "FAIL case13: Gateway unit modified:"
  cat "$B13/xdg/systemd/user/nexus-gateway.service"
  exit 1
}
echo "PASS case13: upgrade -> rollback -> upgrade preserves [recording].root and Gateway unit"

# Case 14: Quoted ["recording"] with existing root is preserved (no duplicate table).
B14="$(make_fixture case14)"
mkdir -p "$B14/xdg/systemd/user" "$B14/home/recordings"
cat > "$B14/home/nexus.toml" <<'EOF'
["recording"]
root = "/keep"
EOF
chmod 600 "$B14/home/nexus.toml"
RC14="$(run_harness case14 "$B14" '
  export XDG_CONFIG_HOME="'"$B14"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC14" -eq 0 ]] || { echo "FAIL case14: expected rc=0, got $RC14"; cat "$B14/output.log"; exit 1; }
python3 - "$B14/home/nexus.toml" <<'PY'
import sys
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
doc = tomllib.loads(text)
assert doc == {"recording": {"root": "/keep"}}, doc
assert text.count("recording") == 1, text
PY
echo "PASS case14: quoted [\"recording\"] root preserved without duplicate table"

# Case 15: A line [recording] inside a multiline string is NOT treated as a table header.
B15="$(make_fixture case15)"
mkdir -p "$B15/xdg/systemd/user" "$B15/home/recordings"
cat > "$B15/home/nexus.toml" <<'EOF'
note = """
[recording]
not a header
"""
EOF
chmod 600 "$B15/home/nexus.toml"
RC15="$(run_harness case15 "$B15" '
  export XDG_CONFIG_HOME="'"$B15"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC15" -eq 0 ]] || { echo "FAIL case15: expected rc=0, got $RC15"; cat "$B15/output.log"; exit 1; }
python3 - "$B15/home/nexus.toml" "$B15/home" <<'PY'
import os, sys
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
expected_root = os.path.join(sys.argv[2], "recordings")
doc = tomllib.loads(text)
assert doc["note"] == "[recording]\nnot a header\n", repr(doc["note"])
assert doc["recording"]["root"] == expected_root, doc
PY
echo "PASS case15: [recording] inside multiline string left intact and real table appended"

# Case 16: Quoted ['recording'] without root inserts root inside that table (no duplicate).
B16="$(make_fixture case16)"
mkdir -p "$B16/xdg/systemd/user" "$B16/home/recordings"
cat > "$B16/home/nexus.toml" <<'EOF'
['recording']
enabled = true
EOF
chmod 600 "$B16/home/nexus.toml"
RC16="$(run_harness case16 "$B16" '
  export XDG_CONFIG_HOME="'"$B16"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC16" -eq 0 ]] || { echo "FAIL case16: expected rc=0, got $RC16"; cat "$B16/output.log"; exit 1; }
python3 - "$B16/home/nexus.toml" "$B16/home" <<'PY'
import os, sys
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
expected_root = os.path.join(sys.argv[2], "recordings")
doc = tomllib.loads(text)
assert doc == {"recording": {"enabled": True, "root": expected_root}}, doc
PY
echo "PASS case16: quoted ['recording'] without root updated cleanly"

# Case 17: Invalid existing nexus.toml fails closed before stopping services.
B17="$(make_fixture case17)"
mkdir -p "$B17/xdg/systemd/user" "$B17/home/recordings"
printf '[recording\nbroken = true\n' > "$B17/home/nexus.toml"
RC17="$(run_harness case17 "$B17" '
  export XDG_CONFIG_HOME="'"$B17"'/xdg"
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC17" -ne 0 ]] || { echo "FAIL case17: expected non-zero rc for invalid TOML"; exit 1; }
! grep -q '^--user stop' "$B17/systemctl.log" 2>/dev/null || { echo "FAIL case17: stopped services despite invalid TOML"; exit 1; }
echo "PASS case17: invalid existing nexus.toml fails closed before stopping services"

# Case 18: Dotted recording.note multiline string inserts recording.root BEFORE the statement.
B18="$(make_fixture case18)"
mkdir -p "$B18/xdg/systemd/user" "$B18/home/recordings"
cat > "$B18/home/nexus.toml" <<'EOF'
recording.note = """
text
"""
EOF
chmod 600 "$B18/home/nexus.toml"
RC18="$(run_harness case18 "$B18" '
  export XDG_CONFIG_HOME="'"$B18"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC18" -eq 0 ]] || { echo "FAIL case18: expected rc=0, got $RC18"; cat "$B18/output.log"; exit 1; }
python3 - "$B18/home/nexus.toml" "$B18/home" <<'PY'
import os, sys
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
expected_root = os.path.join(sys.argv[2], "recordings")
doc = tomllib.loads(text)
assert doc == {"recording": {"note": "text\n", "root": expected_root}}, doc
PY
echo "PASS case18: dotted recording.note multiline string handled cleanly"

# Case 19: Unicode-escaped quoted ["recor\u0064ing"] with existing root is preserved.
B19="$(make_fixture case19)"
mkdir -p "$B19/xdg/systemd/user" "$B19/home/recordings"
cat > "$B19/home/nexus.toml" <<'EOF'
["recor\u0064ing"]
root = "/keep-unicode"
EOF
chmod 600 "$B19/home/nexus.toml"
RC19="$(run_harness case19 "$B19" '
  export XDG_CONFIG_HOME="'"$B19"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC19" -eq 0 ]] || { echo "FAIL case19: expected rc=0, got $RC19"; cat "$B19/output.log"; exit 1; }
python3 - "$B19/home/nexus.toml" <<'PY'
import sys
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
doc = tomllib.loads(text)
assert doc == {"recording": {"root": "/keep-unicode"}}, doc
PY
echo "PASS case19: unicode-escaped quoted [\"recor\\u0064ing\"] preserved"

# Case 20: Without tomllib/tomli (Python 3.10 + PYTHONNOUSERSITE=1), fail closed before stop.
if python3 -c 'import tomllib' 2>/dev/null; then
  echo "SKIP case20: stdlib tomllib is present on this Python"
elif PYTHONNOUSERSITE=1 python3 -c 'import tomli' 2>/dev/null; then
  echo "SKIP case20: system tomli is installed on this Python"
else
  B20="$(make_fixture case20)"
  mkdir -p "$B20/xdg/systemd/user" "$B20/home/recordings"
  printf 'port = broken\n' > "$B20/home/nexus.toml"
  RC20="$(run_harness case20 "$B20" '
    export PYTHONNOUSERSITE=1
    export XDG_CONFIG_HOME="'"$B20"'/xdg"
    verify_staged_runtime() { :; }
    confirm_warning() { :; }
    mkdir -p "$RELEASE_DIR/runtime.staging"
    do_install
  ')"
  [[ "$RC20" -ne 0 ]] || { echo "FAIL case20: expected fail-closed rc without tomllib/tomli"; cat "$B20/output.log"; exit 1; }
  ! grep -q '^--user stop' "$B20/systemctl.log" 2>/dev/null || { echo "FAIL case20: stopped services without TOML parser"; exit 1; }
  echo "PASS case20: fails closed without tomllib/tomli before stopping services"
fi

echo "INSTALLER_FAILURE_PATH_TESTS_PASS"
