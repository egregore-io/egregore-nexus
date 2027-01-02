#!/usr/bin/env bash
set -euo pipefail

# Mocked failure-path tests for scripts/release/install-nexus-linux.sh:
#   1. Auto-rollback reports degraded (never healthy) when plugin restore fails.
#   2. Auto-rollback reports degraded (never healthy) when post-switch verify fails.
#   3. Manual --rollback recovers previous services if backup_pre_switch_state fails.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
INSTALLER="${SCRIPT_DIR}/install-nexus-linux.sh"

# Do not inherit the desktop Gateway unit, recording roots, or user bus.
export PATH=/usr/bin:/bin
readonly original_home="$(realpath -m -- "$HOME")"
readonly account_home="$(realpath -m -- "$(getent passwd "$(id -u)" | cut -d: -f6)")"
unset DBUS_SESSION_BUS_ADDRESS NEXUS_RECORDING_ROOT NEXUS_HOTCACHE_ROOT NEXUS_HOME
unset XDG_CONFIG_DIRS PYTHONPATH PYTHONHOME BASH_ENV
export PYTHONNOUSERSITE=1
require_fixture_path() {
  local path resolved
  for path in "$@"; do
    resolved="$(realpath -m -- "$path")" || exit 97
    if [[ "$resolved" != "$TMP" && "$resolved" != "$TMP/"* ||
          "$resolved" == "$original_home" || "$resolved" == "$original_home/"* ||
          "$resolved" == "$account_home" || "$resolved" == "$account_home/"* ]]; then
      echo "Unsafe installer fixture path: $path" | tee "$TMP/.unsafe" >&2
      exit 97
    fi
  done
}
isolate_fixture() {
  export HOME="$1/user" XDG_CONFIG_HOME="$1/xdg" XDG_STATE_HOME="$1/user-state"
  export XDG_RUNTIME_DIR="$1/run" NEXUS_HOME="$1/home" TMPDIR="$1/tmp"
  require_fixture_path "$HOME" "$XDG_CONFIG_HOME" "$XDG_STATE_HOME" "$XDG_RUNTIME_DIR" "$NEXUS_HOME" "$TMPDIR"
  mkdir -pm700 "$HOME" "$XDG_CONFIG_HOME" "$XDG_STATE_HOME" "$XDG_RUNTIME_DIR" "$NEXUS_HOME" "$TMPDIR"
}

TMP="$(mktemp -d /tmp/nexus-installer-test-XXXXXX)"
require_fixture_path "$TMP"
isolate_fixture "$TMP"
trap 'rm -rf "$TMP"' EXIT

make_fixture() {
  local name="$1"
  local base="$TMP/$name"
  mkdir -p "$base/state/rel-new/runtime" "$base/state/rel-old/runtime" "$base/home" "$base/stage" "$base/bin"
  printf '0.3.9\n' > "$base/stage/NEXUS-VERSION"
  (cd "$base/stage" && sha256sum NEXUS-VERSION > SHA256SUMS)
  local selected=rel-old
  case "$name" in case3|case4) selected=rel-new ;; esac
  ln -sfnT "$base/state/$selected" "$base/state/current"
  printf '#!/usr/bin/env bash\necho "%s" >> "%s/systemctl.log"\nif [[ "$2" == show ]]; then if [[ "$*" == *--property=MainPID*--value* ]]; then echo 0; elif [[ "$*" == *--property=Environment*--value* ]]; then :; else echo ActiveState=inactive; echo MainPID=0; echo ControlPID=0; echo ControlGroup=; fi; fi\nexit 0\n' '$*' "$base" > "$base/bin/systemctl"
  chmod +x "$base/bin/systemctl"
  echo "$base"
}

# Check fixture inputs synchronously before migration, service stop or backup.
# No traversal of a configured recording directory happens during this check.
check_recording_inputs() {
  python3 -I - "$base" "$NEXUS_HOME" "$XDG_CONFIG_HOME" "$HOME" <<'PY'
from pathlib import Path
import sys, shlex
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
base, home, config, user = map(Path, sys.argv[1:])
def check(path):
    if not Path(path).resolve().is_relative_to(base.resolve()):
        raise SystemExit(f"Recording path outside disposable fixture: {path}")
def expand(value):
    value = value.replace("%%", "\x00").replace("%h", str(user))
    if "%" in value:
        raise SystemExit("Unsupported unit specifier in fixture")
    return value.replace("\x00", "%")

def unquote(value):
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    if "'" in value or '"' in value:
        raise SystemExit("Unsupported quoting in fixture")
    return value

def check_unit(line):
    key, _, value = line.strip().partition("=")
    key, value = key.strip(), value.strip()
    if line.endswith(chr(92)):
        raise SystemExit("Unsupported unit continuation in fixture")
    if key == "EnvironmentFile" and value:
        name = expand(unquote(value.removeprefix("-")).strip())
        path = Path(name)
        if not path.is_absolute():
            raise SystemExit("Expected absolute fixture EnvironmentFile")
        check(path)
        if path.is_file():
            for entry in path.read_text().splitlines():
                var, _, raw = entry.partition("=")
                if var.strip() == "NEXUS_RECORDING_ROOT":
                    check(unquote(raw.strip()).strip())
    elif key == "Environment":
        for assignment in shlex.split(value):
            if assignment.startswith("NEXUS_RECORDING_ROOT="):
                check(expand(assignment.split("=", 1)[1]).strip())
for unit in (config / "systemd/user").glob("nexus-gateway.service*"):
    for path in (unit.glob("*.conf") if unit.is_dir() else [unit]):
        for line in path.read_text().splitlines():
            check_unit(line)
file = home / "nexus.toml"
if file.is_file() and not file.is_symlink():
    try:
        doc = tomllib.loads(file.read_text())
    except tomllib.TOMLDecodeError:
        # Invalid-input cases exercise the installer parser itself.
        sys.exit(0)
    root = doc.get("recording", {}).get("root")
    if root:
        check(root)
PY
}

run_harness() {
  local case_name="$1"
  local base="$2"
  local body="$3"
  require_fixture_path "$base" "$base/output.log"
  local link
  while IFS= read -r -d "" link; do
    require_fixture_path "$link"
  done < <(find "$base" -type l -print0)
  local out_log="$base/output.log"
  local rc=0
  set +e
  (
    set -euo pipefail
    isolate_fixture "$base"
    export PATH="$base/bin:$PATH"
    export NEXUS_RELEASE_ID="rel-new"
    export NEXUS_ROLLBACK_ID="rel-old"
    export NEXUS_TARGET_VERSION="0.3.9"
    export NEXUS_STATE_ROOT="$base/state"
    export NEXUS_HOME="$base/home"
    export NEXUS_STAGED_RUNTIME="$base/stage"
    export NEXUS_WAIT_TIMEOUT_SECS="5"
    require_fixture_path "$NEXUS_STATE_ROOT" "$NEXUS_HOME" "$NEXUS_STAGED_RUNTIME"
    # The backup also searches the recording root parsed from nexus.toml.
    find() { require_fixture_path "$1"; command find "$@"; }
    cp() {
      local arg
      for arg in "$@"; do
        if [[ "$arg" == /* ]]; then require_fixture_path "$arg"; fi
      done
      command cp "$@"
    }
    # Source only function definitions from installer (skip trailing case dispatch).
    set --
    eval "$(sed '/^case "\${MODE}" in$/,$d' "$INSTALLER")"
    cd "$base"
    check_recording_inputs || exit 97
    eval "$(declare -f migrate_recording_root_config | sed '1s/migrate_recording_root_config/checked_migration/')"
    migrate_recording_root_config() {
      check_recording_inputs || exit 97
      checked_migration "$@" || return $?
      check_recording_inputs || exit 97
    }
    eval "$(declare -f backup_pre_switch_state | sed '1s/backup_pre_switch_state/checked_backup/')"
    backup_pre_switch_state() {
      check_recording_inputs || exit 97
      checked_backup "$@"
    }
    MODE="--test"
    ASSUME_YES=1
    eval "$body"
  ) >"$out_log" 2>&1
  rc=$?
  set -e
  if [[ -f "$TMP/.unsafe" ]]; then cat "$TMP/.unsafe" >&2; exit 97; fi
  if [[ "$rc" == 97 ]]; then cat "$out_log" >&2; exit 97; fi
  echo "$rc"
}

outside="$(make_fixture external_home)"
guarded="$(make_fixture guarded)"
mkdir -p "$outside/archive"
printf '[recording]\nroot = "%s/archive"\n' "$outside" > "$guarded/home/nexus.toml"
if (run_harness outside "$guarded" 'touch "$base/entered"; do_install'); then
  echo "FAIL accepted a recording root in another home"; exit 1
else
  [[ "$?" == 97 && ! -e "$guarded/entered" && ! -e "$guarded/systemctl.log" ]]
fi
guarded="$(make_fixture guarded_unit)"
mkdir -p "$guarded/xdg/systemd/user"
printf '[Service]\nEnvironmentFile = %%h/../../external_home/outside.env\n' > "$guarded/xdg/systemd/user/nexus-gateway.service"
printf 'NEXUS_RECORDING_ROOT = %s/archive\n' "$outside" > "$outside/outside.env"
if (run_harness outside_unit "$guarded" 'touch "$base/entered"; do_install'); then
  echo "FAIL accepted external Gateway EnvironmentFile"; exit 1
else
  [[ "$?" == 97 && ! -e "$guarded/entered" && ! -e "$guarded/systemctl.log" ]]
fi
echo "PASS reject external recording home before running any installer step"

# Case 1: Auto-rollback with failing plugin restore must NOT claim healthy.
B1="$(make_fixture case1)"
RC1="$(run_harness case1 "$B1" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_plugins() { :; }
  cp_calls=0
  mkdir -p "$RELEASE_DIR/runtime.staging"
  start_and_wait_stack() {
    cp_calls=$((cp_calls + 1))
    if [[ "$cp_calls" -eq 1 ]]; then
      echo damaged > "$ROLLBACK_DIR/installed/plugins/changed"
      set_last_failure "install_health" "simulated failure"
      return 1
    fi
    return 0
  }
  upgrade_bundled_plugin_with_retry() { return 0; }
  upgrade_lens_plugin_with_retry() { return 0; }
  verify_post_switch_with_retry() { return 0; }
  do_install
')"
[[ "$RC1" -eq 1 ]] || { echo "FAIL case1: expected rc=1, got $RC1"; cat "$B1/output.log"; exit 1; }
grep -q 'auto_rollback_degraded' "$B1/output.log" || { echo "FAIL case1: missing auto_rollback_degraded"; cat "$B1/output.log"; exit 1; }
grep -q 'failed=plugins' "$B1/output.log" || { echo "FAIL case1: missing failed=plugins"; cat "$B1/output.log"; exit 1; }
! grep -q 'healthy rel-old' "$B1/output.log" || { echo "FAIL case1: falsely claimed healthy"; cat "$B1/output.log"; exit 1; }
echo "PASS case1: auto-rollback flags failed plugin restore"

# Case 2: Auto-rollback with failing verification must NOT claim healthy.
B2="$(make_fixture case2)"
RC2="$(run_harness case2 "$B2" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_plugins() { :; }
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
  snapshot_pre_switch_plugins() { :; }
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
printf '[recording]\nroot = "%s/existing/keep"\n' "$B8" > "$B8/home/nexus.toml"
cp "$B8/home/nexus.toml" "$B8/expected"
chmod 600 "$B8/home/nexus.toml"
RC8="$(run_harness case8 "$B8" '
  export XDG_CONFIG_HOME="'"$B8"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC8" -eq 0 ]] || { echo "FAIL case8: expected rc=0, got $RC8"; cat "$B8/output.log"; exit 1; }
cmp "$B8/expected" "$B8/home/nexus.toml" || {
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
  snapshot_pre_switch_plugins() { :; }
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
cat > "$B14/home/nexus.toml" <<EOF
["recording"]
root = "$B14/keep"
EOF
chmod 600 "$B14/home/nexus.toml"
RC14="$(run_harness case14 "$B14" '
  export XDG_CONFIG_HOME="'"$B14"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC14" -eq 0 ]] || { echo "FAIL case14: expected rc=0, got $RC14"; cat "$B14/output.log"; exit 1; }
python3 - "$B14/home/nexus.toml" <<'PY'
import sys
from pathlib import Path
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
doc = tomllib.loads(text)
assert doc == {"recording": {"root": str(Path(sys.argv[1]).parents[1] / "keep")}}, doc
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
cat > "$B19/home/nexus.toml" <<EOF
["recor\u0064ing"]
root = "$B19/keep-unicode"
EOF
chmod 600 "$B19/home/nexus.toml"
RC19="$(run_harness case19 "$B19" '
  export XDG_CONFIG_HOME="'"$B19"'/xdg"
  migrate_recording_root_config
')"
[[ "$RC19" -eq 0 ]] || { echo "FAIL case19: expected rc=0, got $RC19"; cat "$B19/output.log"; exit 1; }
python3 - "$B19/home/nexus.toml" <<'PY'
import sys
from pathlib import Path
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
text = open(sys.argv[1], encoding="utf-8").read()
doc = tomllib.loads(text)
assert doc == {"recording": {"root": str(Path(sys.argv[1]).parents[1] / "keep-unicode")}}, doc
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

# Case 21: Unconfirmed stop / failing stop refuses offline writes and never touches current or registry.json.
B21="$(make_fixture case21)"
mkdir -p "$B21/home/plugins"
printf '{"plugins":{"proxy":{"id":"proxy","state":"enabled"}}}\n' > "$B21/home/plugins/registry.json"
cat > "$B21/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
if [[ "$1" == "--user" && "$2" == "show" ]]; then
  printf 'ActiveState=active\nSubState=running\nMainPID=4242\n'
  exit 0
fi
if [[ "$1" == "--user" && "$2" == "stop" ]]; then
  exit 0
fi
exit 0
EOF
chmod +x "$B21/bin/systemctl"
RC21="$(run_harness case21 "$B21" '
  STOP_TIMEOUT_SECS=1
  verify_staged_runtime() { :; }
  preflight_running_gateway() { return 0; }
  confirm_warning() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  do_install
')"
[[ "$RC21" -ne 0 ]] || { echo "FAIL case21: expected non-zero rc when service stays active"; cat "$B21/output.log"; exit 1; }
grep -q 'timed out' "$B21/output.log" || { echo "FAIL case21: missing stop timeout message"; cat "$B21/output.log"; exit 1; }
grep -q PREPARING "$B21/state/rel-new/switch-journal.json" || { echo "FAIL case21: advanced past preparation despite unconfirmed stop"; exit 1; }
grep -q '"proxy"' "$B21/home/plugins/registry.json" || { echo "FAIL case21: mutated registry.json"; exit 1; }
echo "PASS case21: unconfirmed stop aborts with zero offline writes"

# Case 22: sync_gateway_plugin_registration requires exact key/id/manifest id == "gateway" and managed path.
B22="$(make_fixture case22)"
mkdir -p "$B22/home/plugins" "$B22/state/rel-new/runtime/gateway/scripts" "$B22/state/rel-new/runtime/gateway/dist-gateway" "$B22/state/rel-old/runtime/gateway" "$B22/unmanaged/gateway"
printf 'console.log("gw-new")\n' > "$B22/state/rel-new/runtime/gateway/scripts/nexus-gateway.mjs"
printf 'console.log("hd-new")\n' > "$B22/state/rel-new/runtime/gateway/dist-gateway/headless.mjs"
cat > "$B22/state/rel-new/runtime/gateway/nexus-plugin.json.template" <<'EOF'
{"id":"gateway","version":"0.3.10","binary":"scripts/nexus-gateway.mjs","tier":"privileged","capabilities":["gateway.remote"]}
EOF
# 22a: impostor key "other-gw" must NOT be selected.
cat > "$B22/home/plugins/registry.json" <<EOF
{"plugins":{"other-gw":{"id":"other-gw","state":"enabled","installDir":"${B22}/state/rel-old/runtime/gateway","manifest":{"id":"other-gw","tier":"privileged","capabilities":["gateway.remote"]}}}}
EOF
RC22A="$(run_harness case22a "$B22" '
  sync_gateway_plugin_registration "$RELEASE_DIR/runtime" "test_gw"
')"
[[ "$RC22A" -eq 0 ]] || { echo "FAIL case22a: rc=$RC22A"; cat "$B22/output.log"; exit 1; }
grep -q "SKIP:no exact 'gateway' plugin record" "$B22/output.log" || { echo "FAIL case22a: selected non-gateway plugin!"; cat "$B22/output.log"; exit 1; }
# 22b: exact "gateway" with unmanaged installDir must be skipped.
cat > "$B22/home/plugins/registry.json" <<EOF
{"plugins":{"gateway":{"id":"gateway","state":"enabled","installDir":"${B22}/unmanaged/gateway","manifest":{"id":"gateway","tier":"privileged","capabilities":["gateway.remote"]}}}}
EOF
RC22B="$(run_harness case22b "$B22" '
  sync_gateway_plugin_registration "$RELEASE_DIR/runtime" "test_gw"
')"
[[ "$RC22B" -eq 0 ]] || { echo "FAIL case22b: rc=$RC22B"; cat "$B22/output.log"; exit 1; }
grep -q "SKIP:unmanaged gateway installDir" "$B22/output.log" || { echo "FAIL case22b: updated unmanaged gateway!"; cat "$B22/output.log"; exit 1; }
# 22c: exact "gateway" with managed path under STATE_ROOT updates cleanly with SHA-256.
cat > "$B22/home/plugins/registry.json" <<EOF
{"plugins":{"gateway":{"id":"gateway","state":"enabled","installDir":"${B22}/state/rel-old/runtime/gateway","manifest":{"id":"gateway","tier":"privileged","capabilities":["gateway.remote"]}}}}
EOF
RC22C="$(run_harness case22c "$B22" '
  sync_gateway_plugin_registration "$RELEASE_DIR/runtime" "test_gw"
')"
[[ "$RC22C" -eq 0 ]] || { echo "FAIL case22c: rc=$RC22C"; cat "$B22/output.log"; exit 1; }
grep -q "UPDATED:gateway:" "$B22/output.log" || { echo "FAIL case22c: did not update managed gateway"; cat "$B22/output.log"; exit 1; }
grep -q "${B22}/state/rel-new/runtime/gateway" "$B22/home/plugins/registry.json" || { echo "FAIL case22c: wrong installDir"; cat "$B22/home/plugins/registry.json"; exit 1; }
echo "PASS case22: gateway registration enforces exact id=='gateway' and managed path"

# Case 23: Rollback never removes lens/pact unless custom-path check passes AND installer-ownership marker matches.
B23="$(make_fixture case23)"
mkdir -p "$B23/home/plugins/lens" "$B23/home/plugins/pact" "$B23/custom/lens"
printf '1\n' > "$B23/state/rel-new/pre-switch-lens-absent"
printf '1\n' > "$B23/state/rel-new/pre-switch-pact-absent"
printf '{"id":"lens","version":"0.2.2"}\n' > "$B23/home/plugins/lens/nexus-plugin.json"
printf '{"id":"pact","version":"0.1.0"}\n' > "$B23/home/plugins/pact/nexus-plugin.json"
# lens has NO installer marker (installed later by Lens app!) -> MUST be kept.
# pact has matching installer marker -> MUST be removed on rollback.
B23_HOME="${B23}/home"
cat > "$B23/home/plugins/registry.json" <<EOF
{"plugins":{"lens":{"id":"lens","state":"enabled","installDir":"${B23_HOME}/plugins/lens","manifest":{"id":"lens","version":"0.2.2"}},"pact":{"id":"pact","state":"enabled","installDir":"${B23_HOME}/plugins/pact","manifest":{"id":"pact","version":"0.1.0"}}}}
EOF
mkdir -p "$B23/state/rel-new/runtime/plugins"
cp -a "$B23/home/plugins/pact" "$B23/state/rel-new/runtime/plugins/"
rc="$(run_harness ownership "$B23" '
  sync_bundled_plugins_offline "$RELEASE_DIR/runtime" install 0
')"
[[ "$rc" == 0 ]]
echo extra > "$B23/home/plugins/pact/added.txt"
rc="$(run_harness modified "$B23" '
  sync_bundled_plugins_offline "$ROLLBACK_DIR/runtime" rollback 1
')"
[[ "$rc" == 0 && -f "$B23/home/plugins/pact/added.txt" ]]
rm "$B23/home/plugins/pact/added.txt"
RC23="$(run_harness case23 "$B23" '
  sync_bundled_plugins_offline "$ROLLBACK_DIR/runtime" "test_rb" 1
')"
[[ "$RC23" -eq 0 ]] || { echo "FAIL case23: rc=$RC23"; cat "$B23/output.log"; exit 1; }
[[ -f "$B23/home/plugins/lens/nexus-plugin.json" ]] || { echo "FAIL case23: deleted non-installer-owned lens!"; exit 1; }
[[ ! -d "$B23/home/plugins/pact" ]] || { echo "FAIL case23: failed to remove installer-owned pact"; exit 1; }
grep -q 'lens=kept_not_installer_owned' "$B23/output.log" || { echo "FAIL case23: missing kept_not_installer_owned"; cat "$B23/output.log"; exit 1; }
# 23b: modified pact (Lens upgraded it) must be kept even with marker; custom path must be skipped first.
mkdir -p "$B23/home/plugins/pact"
printf '{"id":"pact","version":"0.9.9"}\n' > "$B23/home/plugins/pact/nexus-plugin.json"
cat > "$B23/home/plugins/registry.json" <<EOF
{"plugins":{"lens":{"id":"lens","state":"enabled","installDir":"${B23}/custom/lens","manifest":{"id":"lens","version":"0.2.2"}},"pact":{"id":"pact","state":"enabled","installDir":"${B23_HOME}/plugins/pact","manifest":{"id":"pact","version":"0.9.9"}}}}
EOF
RC23B="$(run_harness case23b "$B23" '
  sync_bundled_plugins_offline "$ROLLBACK_DIR/runtime" "test_rb2" 1
')"
[[ "$RC23B" -eq 0 ]] || { echo "FAIL case23b: rc=$RC23B"; cat "$B23/output.log"; exit 1; }
[[ -f "$B23/home/plugins/pact/nexus-plugin.json" ]] || { echo "FAIL case23b: deleted modified pact!"; exit 1; }
grep -q 'lens=skipped_custom_path' "$B23/output.log" || { echo "FAIL case23b: custom path check did not run first"; cat "$B23/output.log"; exit 1; }
grep -q 'pact=kept_modified_since_install' "$B23/output.log" || { echo "FAIL case23b: missing kept_modified_since_install"; cat "$B23/output.log"; exit 1; }
echo "PASS case23: rollback preserves later-installed, modified, and custom-path plugins"

# Case 24: Snapshot + journal restores plugin dir, registry.json, and current symlink on mid-switch abort.
B24="$(make_fixture case24)"
mkdir -p "$B24/home/plugins/proxy"
printf 'old-proxy\n' > "$B24/home/plugins/proxy/data.txt"
printf '{"plugins":{"proxy":{"id":"proxy","state":"enabled","manifest":{"version":"old"}}}}\n' > "$B24/home/plugins/registry.json"
ln -sfnT "$B24/state/rel-old" "$B24/state/current"
RC24="$(run_harness case24 "$B24" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_plugins() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  sync_bundled_plugins_offline() {
    echo "new-proxy" > "$NEXUS_HOME_DIR/plugins/proxy/data.txt"
    printf "{\"plugins\":{\"proxy\":{\"id\":\"proxy\",\"state\":\"enabled\",\"manifest\":{\"version\":\"new\"}}}}\n" > "$NEXUS_HOME_DIR/plugins/registry.json"
    return 0
  }
  sync_gateway_plugin_registration() {
    set_last_failure "gw_reg" "boom"
    return 1
  }
  start_and_wait_stack() { echo "RESTARTED:$1"; return 0; }
  verify_post_switch_with_retry() { :; }
  do_install
')"
[[ "$RC24" -ne 0 ]] || { echo "FAIL case24: expected non-zero rc"; cat "$B24/output.log"; exit 1; }
[[ "$(cat "$B24/home/plugins/proxy/data.txt")" == "old-proxy" ]] || { echo "FAIL case24: plugin dir not restored!"; cat "$B24/home/plugins/proxy/data.txt"; exit 1; }
grep -q '"old"' "$B24/home/plugins/registry.json" || { echo "FAIL case24: registry.json not restored!"; cat "$B24/home/plugins/registry.json"; exit 1; }
[[ "$(readlink -f -- "$B24/state/current")" == "$B24/state/rel-old" ]] || { echo "FAIL case24: current symlink not restored!"; exit 1; }
grep -q '"ROLLED_BACK"' "$B24/state/rel-new/switch-journal.json" || { echo "FAIL case24: journal not marked ROLLED_BACK"; cat "$B24/state/rel-new/switch-journal.json"; exit 1; }
grep -q 'RESTARTED:rel-old' "$B24/output.log" || { echo "FAIL case24: did not restart rel-old after restore"; cat "$B24/output.log"; exit 1; }
echo "PASS case24: mid-switch abort restores plugin snapshot, registry.json, and current symlink"

# Case 25: Re-running installer after crash/power cut (journal phase=SWAPPING) recovers snapshot first,
# and refuses restart if snapshot is missing/corrupt.
B25="$(make_fixture case25)"
mkdir -p "$B25/home/plugins/proxy" "$B25/state/rel-new/switch-snap-old"
printf 'old-proxy\n' > "$B25/home/plugins/proxy/data.txt"
printf '{"plugins":{"proxy":{"id":"proxy","state":"enabled","manifest":{"version":"old"}}}}\n' > "$B25/home/plugins/registry.json"
ln -sfnT "$B25/state/rel-old" "$B25/state/current"
# Take a clean snapshot, then simulate crash with mutated live files and SWAPPING journal.
RC25S="$(run_harness case25s "$B25" '
  bind_plugin_root "$ROLLBACK_DIR"
  cp -a "$ROLLBACK_DIR/installed" "$RELEASE_DIR/installed"
  write_switch_journal SWAPPING install "$ROLLBACK_DIR" "$RELEASE_DIR" "$(generation_digest "$ROLLBACK_DIR")"
  select_generation "$RELEASE_DIR"
  echo "half-written" > "$NEXUS_HOME_DIR/plugins/proxy/data.txt"
')"
[[ "$RC25S" -eq 0 ]] || { echo "FAIL case25 setup: rc=$RC25S"; cat "$B25/output.log"; exit 1; }
RC25="$(run_harness case25 "$B25" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_plugins() { :; }
  sync_bundled_plugins_offline() { return 0; }
  sync_gateway_plugin_registration() { return 0; }
  start_and_wait_stack() { return 0; }
  wait_daemon_ready() { return 0; }
  wait_gateway_health() { return 0; }
  verify_post_switch_with_retry() { return 0; }
  do_install
')"
[[ "$RC25" -eq 0 ]] || { echo "FAIL case25: expected rc=0 after journal recovery"; cat "$B25/output.log"; exit 1; }
grep -q 'interrupted_journal_recovered' "$B25/output.log" || { echo "FAIL case25: did not log recovery"; cat "$B25/output.log"; exit 1; }
[[ "$(cat "$B25/home/plugins/proxy/data.txt")" == "old-proxy" ]] || { echo "FAIL case25: crash state not recovered!"; exit 1; }
grep -q '"COMMITTED"' "$B25/state/rel-new/switch-journal.json" || { echo "FAIL case25: journal not committed after rerun"; exit 1; }
# 25b: Corrupt/missing snapshot refuses restart.
printf '{"version":1,"phase":"SWAPPING","mode":"install","prevCurrentTarget":"%s/state/rel-old","targetDir":"%s/state/rel-new","snapshotDir":"%s/state/rel-new/missing-snap"}\n' "$B25" "$B25" "$B25" > "$B25/state/rel-new/switch-journal.json"
RC25B="$(run_harness case25b "$B25" '
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  do_install
')"
[[ "$RC25B" -ne 0 ]] || { echo "FAIL case25b: expected fail-closed rc on missing snapshot"; exit 1; }
grep -q 'missing snapshot' "$B25/output.log" || { echo "FAIL case25b: missing error text"; cat "$B25/output.log"; exit 1; }
echo "PASS case25: crash-journal recovery restores snapshot on rerun and fails closed on missing snapshot"

# Case 26: backup_pre_switch_state copies .pact files alongside DBs and prints size + duration.
B26="$(make_fixture case26)"
mkdir -p "$B26/home/recordings/a" "$B26/custom-rec/b" "$B26/home/plugins"
printf 'db-data\n' > "$B26/home/nexus.db"
printf 'pact-default\n' > "$B26/home/recordings/a/one.pact"
printf 'pact-custom\n' > "$B26/custom-rec/b/two.pact"
printf '[recording]\nroot = "%s/custom-rec"\n' "$B26" > "$B26/home/nexus.toml"
RC26="$(run_harness case26 "$B26" '
  backup_pre_switch_state
')"
[[ "$RC26" -eq 0 ]] || { echo "FAIL case26: rc=$RC26"; cat "$B26/output.log"; exit 1; }
grep -q 'pre_switch_backup:files=3:' "$B26/output.log" || { echo "FAIL case26: expected 3 files backed up"; cat "$B26/output.log"; exit 1; }
grep -q 'duration=' "$B26/output.log" || { echo "FAIL case26: missing duration in log"; cat "$B26/output.log"; exit 1; }
BDIR="$(find "$B26/state/rel-new" -maxdepth 1 -type d -name 'pre-switch-backup-*' | head -n 1)"
[[ -f "$BDIR/recordings/a/one.pact" && -f "$BDIR/recording-root/b/two.pact" && -f "$BDIR/SHA256SUMS" ]] || {
  echo "FAIL case26: missing backed up .pact files or SHA256SUMS in $BDIR"
  find "$BDIR" -type f
  exit 1
}
(cd "$BDIR" && sha256sum --check --strict --quiet SHA256SUMS)
echo "PASS case26: backup_pre_switch_state copies DBs and .pact files with size, duration, and SHA256SUMS"

# Run the actual installer in separate shells, observing both sides of each
# publication and recovery boundary. No fault injection in the shipped script.
health_setup='
  verify_staged_runtime() { :; }
  confirm_warning() { :; }
  start_and_wait_stack() { echo "START $1"; }
  wait_daemon_ready() { :; }
  wait_gateway_health() { :; }
  verify_post_switch_with_retry() { :; }
'
# A sparse chat exceeds the destination without consuming the test volume.
truncate -s "$(( $(stat -f -c '%a * %S' "$B26/state") + 107374182400 ))" "$B26/custom-rec/full.pact"
space_rc="$(run_harness space "$B26" "$health_setup do_install")"
if [[ "$space_rc" -eq 0 ]] || grep -q -- "--user stop" "$B26/systemctl.log" ||
    ! grep -q "Backup needs" "$B26/output.log"; then
  cat "$B26/output.log" "$B26/systemctl.log" >&2
  exit 1
fi
echo "PASS insufficient backup space leaves services untouched"

# A sparse chat takes two thirds of the available bytes. Never copy it even
# on a regressed installer: stop at the first attempt to take services down.
for action in do_install do_rollback; do
  b="$(make_fixture "reserve-$action")"
  if [[ "$action" == do_rollback ]]; then
    ln -sfnT "$b/state/rel-new" "$b/state/current"
  fi
  truncate -s "$(( $(stat -f -c '%a * %S' "$b/state") * 2 / 3 ))" "$b/home/large.pact"
  rc="$(run_harness reserve "$b" "$health_setup"'
    stop_services_and_confirm_stopped() { touch "$base/stopped"; exit 42; }
  '"$action")"
  if [[ "$rc" -eq 0 || -e "$b/stopped" ]] || ! grep -q 'Backup needs' "$b/output.log"; then
    echo "FAIL $action with space for only one and a half backups"
    cat "$b/output.log"
    exit 1
  fi
  echo "PASS $action refuses before stop with space for only one and a half backups"
done

# Return a complete list and then fail, or successfully return a short list.
# Neither enumeration can certify the chat backup.
for fault in failed_scan short_scan; do
  b="$(make_fixture "$fault")"
  mkdir "$b/home/recordings"
  printf 'nested\n' > "$b/home/recordings/chat.pact"
  printf 'home\n' > "$b/home/root.pact"
  rc="$(run_harness "$fault" "$b" '
    find() {
      require_fixture_path "$1"
      if [[ "${!#}" == -print0 ]]; then
        if [[ "$base" == */failed_scan && "$1" == "$NEXUS_HOME/recordings" ]]; then
          command find "$@"
          return 1
        fi
        if [[ "$base" == */short_scan && "$1" == "$NEXUS_HOME" ]]; then
          return 0
        fi
      fi
      command find "$@"
    }
    backup_pre_switch_state
  ')"
  if [[ "$rc" -eq 0 ]] || grep -q 'pre_switch_backup:files=' "$b/output.log"; then
    echo "FAIL backup accepted $fault"
    cat "$b/output.log"
    exit 1
  fi
  echo "PASS backup rejects $fault"
done

trial_setup="$health_setup"'
  snapshot_pre_switch_plugins() { :; }
  sync_bundled_plugins_offline() {
    local version=new
    if [[ "$3" == 1 ]]; then version=old; fi
    echo "$version" > "$NEXUS_HOME/plugins/pact/version"
    echo "{\"version\":\"$version\"}" > "$NEXUS_HOME/plugins/registry.json"
  }
  sync_gateway_plugin_registration() { :; }
'
trial_fixture() {
  local base
  base="$(make_fixture "$1")"
  mkdir -p "$base/home/plugins/pact"
  local grant="$base/home/plugins/egregore.proxy/grants/active"
  mkdir -p "$grant"
  echo secret > "$grant/control.key"
  ln "$grant/control.key" "$base/original-key"
  echo old > "$base/home/plugins/pact/version"
  echo '{"version":"old"}' > "$base/home/plugins/registry.json"
  echo old > "$base/state/rel-old/runtime/value"
  echo new > "$base/stage/value"
  (cd "$base/stage" && sha256sum value >> SHA256SUMS)
  echo "$base"
}
assert_selected() {
  local base="$1" value="$2"
  [[ ! -L "$base/home/plugins" &&
     "$base/home/plugins/egregore.proxy/grants/active/control.key" -ef "$base/original-key" &&
     "$(readlink "$base/state/current")" == "$base/state/rel-$value" &&
     "$(cat "$base/state/current/runtime/value")" == "$value" &&
     "$(cat "$base/home/plugins/pact/version")" == "$value" &&
     "$(cat "$base/home/plugins/registry.json")" == "{\"version\":\"$value\"}" ]] || {
    cat "$base/output.log"; echo "FAIL mixed selection: $base ($value)"; exit 1
  }
}

# Real SQLite files, two recording segments, and a later unrelated push.
b="$(trial_fixture recording)"
cache="$b/home/gateway/hotcache"
mkdir -p "$cache"
python3 - "$b/home" <<'PY'
import sqlite3, sys
from pathlib import Path
home = Path(sys.argv[1])
cache = home / "gateway/hotcache"
with sqlite3.connect(home / "nexus.db") as db:
    db.execute("CREATE TABLE gateway_hotcache_gaps(id,consumer_id)")
    db.execute("CREATE TABLE gateway_hotcache_cursors(consumer_id,epoch,last_seq)")
    db.execute("INSERT INTO gateway_hotcache_cursors VALUES ('pact-recorder','0123456789abcdef',4)")
for index, seq, lane in [(1,5,'["session","agent"]'),(2,6,'fanout:push')]:
    with sqlite3.connect(cache / f"gateway-cache-0123456789abcdef-{index:06}.sqlite") as db:
        db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY, lane_key TEXT)")
        db.execute("INSERT INTO events VALUES (?,?)",(seq,lane))
with sqlite3.connect(cache / "stream.db") as db:
    db.execute("CREATE TABLE gateway_hotcache_batch_journal(consumer_id,epoch,last_seq,status)")
    db.execute("CREATE TABLE gateway_hotcache_pending_gaps(consumer_id)")
PY
rc="$(run_harness replay "$b" "$trial_setup"'
  start_and_wait_stack() {
    echo "START $1"
    if [[ "$1" == rel-old ]]; then
      python3 -c "import sqlite3,sys; db=sqlite3.connect(sys.argv[1]); db.execute(\"UPDATE gateway_hotcache_cursors SET last_seq=5\"); db.commit()" "$NEXUS_HOME/nexus.db"
    fi
  }
  do_install
')"
[[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
assert_selected "$b" new
grep -q recording_caught_up "$b/output.log"
cmp "$cache/stream.db" "$b"/state/rel-new/pre-switch-backup-*/gateway/hotcache/stream.db
cmp "$cache/gateway-cache-0123456789abcdef-000001.sqlite" "$b"/state/rel-new/pre-switch-backup-*/gateway/hotcache/gateway-cache-0123456789abcdef-000001.sqlite
python3 - "$cache/stream.db" <<'PY'
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    db.execute("INSERT INTO gateway_hotcache_batch_journal VALUES ('pact-recorder','0123456789abcdef',5,'inflight')")
PY
rc="$(run_harness pending "$b" "$trial_setup do_rollback")"
[[ "$rc" != 0 && "$(grep -c 'step=recording_replay ' "$b/output.log")" == 3 ]] || { cat "$b/output.log"; exit 1; }
assert_selected "$b" new
grep -q 'ROLLED_BACK: restored healthy rel-new' "$b/output.log"
echo "PASS recording replay before install and unresolved journal prevents rollback"

# A smaller live segment or a cursor advanced by roll-off cannot prove replay.
python3 - "$cache" <<'PY'
from pathlib import Path
import sqlite3, sys
root = Path(sys.argv[1])
with sqlite3.connect(root / "stream.db") as db:
    db.execute("DELETE FROM gateway_hotcache_batch_journal")
with sqlite3.connect(root / "gateway-cache-0123456789abcdef-000001.sqlite") as db:
    db.execute("UPDATE events SET seq=9")
PY
rc="$(run_harness high "$b" '[[ "$(recording_progress "$cache")" == pending ]]')"
[[ "$rc" == 0 ]]
python3 - "$cache" <<'PY'
from pathlib import Path
import sqlite3, sys
with sqlite3.connect(Path(sys.argv[1]) / "gateway-cache-0123456789abcdef-000001.sqlite") as db:
    db.execute("UPDATE events SET seq=6")
PY
rc="$(run_harness lower "$b" 'recording_progress "$cache"')"
[[ "$rc" != 0 ]]
python3 - "$b/home/nexus.db" <<'PY'
import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
    db.execute("UPDATE gateway_hotcache_cursors SET last_seq=9")
    db.execute("INSERT INTO gateway_hotcache_gaps VALUES (1,'pact-recorder')")
PY
rc="$(run_harness gap "$b" 'recording_progress "$cache"')"
[[ "$rc" != 0 ]]
echo "PASS shrinking recording target and cursor advanced by a gap both block switching"

b="$(trial_fixture unknown)"
rc="$(run_harness unknown "$b" '
  STOP_TIMEOUT_SECS=0
  systemctl() { [[ "$2" != show ]]; }
  stop_services_and_confirm_stopped 0 quiet
')"
[[ "$rc" != 0 ]]
assert_selected "$b" old
echo "PASS failed show after stop blocks offline writes"

# A failed Gateway exit is safe to clear only after all processes left.
b="$(trial_fixture failed_exit)"
failed_setup='
  systemctl() {
    local svc="${!#}"
    case "$2" in
      stop) return 0 ;;
      show)
        if [[ "$svc" == nexus-gateway.service && ! -f "$base/reset" ]]; then
          echo ActiveState=failed; echo SubState=failed
          echo MainPID="${main:-0}"; echo ControlPID="${control_pid:-0}"; echo ControlGroup="${unit_group:-}"
        else
          echo ActiveState=inactive; echo SubState=dead; echo MainPID=0; echo ControlPID=0; echo ControlGroup=
        fi ;;
      reset-failed) [[ "$svc" == nexus-gateway.service ]] && touch "$base/reset" ;;
    esac
  }
'
for evidence in main=42 control_pid=42 unit_group=/; do
  rc="$(run_harness busy "$b" "$failed_setup STOP_TIMEOUT_SECS=0 $evidence stop_services_and_confirm_stopped")"
  [[ "$rc" != 0 && ! -e "$b/reset" ]] || exit 1
done
rc="$(run_harness exited "$b" "$failed_setup stop_services_and_confirm_stopped")"
[[ "$rc" == 0 && -f "$b/reset" ]] || { cat "$b/output.log"; exit 1; }
echo "PASS reset a failed Gateway only after verified stop and empty cgroup"

b="$(trial_fixture reload)"
rc="$(run_harness reload "$b" "$trial_setup"'
  systemctl() {
    if [[ "$2" == daemon-reload ]]; then return 1; fi
    if [[ "$*" == *--property=MainPID*--value* ]]; then echo 0; return 0; fi
    if [[ "$*" == *--property=Environment*--value* ]]; then return 0; fi
    echo ActiveState=inactive; echo MainPID=0; echo ControlPID=0; echo ControlGroup=
  }
  do_install
')"
[[ "$rc" != 0 ]]
assert_selected "$b" old
grep -q RESTARTING "$b/state/rel-new/switch-journal.json"
rc="$(run_harness interrupted_restart "$b" "$trial_setup"'
  start_and_wait_stack() {
    echo "{\"version\":\"changed\"}" > "$NEXUS_HOME/plugins/registry.json"
    kill -KILL "$BASHPID"
  }
  do_rollback
')"
[[ "$rc" == 137 ]]
rc="$(run_harness retry "$b" "$trial_setup"'
  verify_post_switch_with_retry() { echo VERIFIED; }
  do_rollback
')"
[[ "$rc" == 0 ]]
grep -q "START rel-old" "$b/output.log"
grep -q VERIFIED "$b/output.log"
grep -q ROLLED_BACK "$b/state/rel-new/switch-journal.json"
echo "PASS daemon-reload failure and interrupted recovery retry old startup and verification"

b="$(trial_fixture alias)"
mkdir "$b/state/rel-old/installed"
mv "$b/home/plugins" "$b/state/rel-old/installed/plugins"
ln -s "$b/state/current/installed/plugins" "$b/home/plugins"
rc="$(run_harness alias "$b" "$trial_setup"'
  write_switch_journal RESTARTING install "$ROLLBACK_DIR" "$RELEASE_DIR" stale
  do_rollback
')"
[[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
assert_selected "$b" old
grep -q "START rel-old" "$b/output.log"
echo "PASS restore original directory and active grant before restarting prior daemon"

b="$(make_fixture registered)"
mkdir -p "$b/home/plugins/pact" "$b/stage/plugins/pact"
echo program > "$b/stage/plugins/pact/worker"
digest="$(sha256sum "$b/stage/plugins/pact/worker" | cut -d" " -f1)"
cat > "$b/stage/plugins/pact/nexus-plugin.json" <<EOF
{"id":"pact","version":"new","binary":"worker","files":{"worker":"$digest"}}
EOF
cat > "$b/home/plugins/registry.json" <<EOF
{"plugins":{"pact":{"id":"pact","state":"enabled","installDir":"$b/home/plugins/pact"}}}
EOF
rc="$(run_harness registered "$b" "$health_setup do_install")"
[[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
mv "$b/home/plugins/pact" "$b/held"
rc="$(run_harness retry "$b" "$health_setup do_install")"
[[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
cmp "$b/held/worker" "$b/home/plugins/pact/worker"
grep -q "START rel-new" "$b/output.log"
mv "$b/home/plugins/pact" "$b/recovered"
echo '{"plugins":{}}' > "$b/home/plugins/registry.json"
rc="$(run_harness removed "$b" "$health_setup do_install")"
[[ "$rc" == 0 && ! -e "$b/home/plugins/pact" ]]
echo "PASS retry restores only a missing registered package"

b="$(trial_fixture terminal)"
rc="$(run_harness terminal "$b" "$trial_setup do_install")"
[[ "$rc" == 0 ]]
mv "$b/state/rel-new/installed/plugins" "$b/state/rel-new/installed/saved"
rc="$(run_harness retry "$b" "$trial_setup do_install")"
[[ "$rc" != 0 ]]
echo "PASS missing committed plugin tree blocks success"

b="$(trial_fixture partial)"
mkdir -p "$b/home/plugins/lens" "$b/state/rel-new/pre-switch-lens-plugin"
echo '{}' > "$b/home/plugins/lens/nexus-plugin.json"
echo complete > "$b/home/plugins/lens/proof"
rc="$(run_harness partial "$b" 'snapshot_pre_switch_plugins')"
[[ "$rc" == 0 && -e "$b/state/rel-new/pre-switch-lens-plugin/proof" ]]
echo "PASS incomplete Lens backup replaced from intact source"

b="$(make_fixture retry)"
rc="$(run_harness interrupted "$b" "$health_setup"'
  bind_plugin_root() { exit 42; }
  do_install
')"
[[ "$rc" == 42 ]]
for plugin in lens pact; do
  mkdir -p "$b/home/plugins/$plugin" "$b/stage/plugins/$plugin"
  printf '{"id":"%s","version":"old"}\n' "$plugin" > "$b/home/plugins/$plugin/nexus-plugin.json"
  printf '{"id":"%s","version":"new"}\n' "$plugin" > "$b/stage/plugins/$plugin/nexus-plugin.json"
done
cat > "$b/home/plugins/registry.json" <<EOF
{"plugins":{"lens":{"id":"lens","installDir":"$b/home/plugins/lens"},"pact":{"id":"pact","installDir":"$b/home/plugins/pact"}}}
EOF
for action in do_install do_rollback; do
  rc="$(run_harness retry "$b" "$health_setup $action")"
  [[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
  version=new
  if [[ "$action" == do_rollback ]]; then version=old; fi
  for plugin in lens pact; do
    grep -q "$version" "$b/home/plugins/$plugin/nexus-plugin.json"
    grep -q "$b/home/plugins/$plugin" "$b/home/plugins/registry.json"
  done
done
echo "PASS rollback preserves operator plugins installed between attempts"

# The previous release can provide its own bundle too. Neither direction
# may strand the user or discard a file added to a live plugin.
for plugin in lens pact; do
  mkdir -p "$b/state/rel-old/runtime/plugins/$plugin"
  cp "$b/home/plugins/$plugin/nexus-plugin.json" "$b/state/rel-old/runtime/plugins/$plugin/"
done
for action in do_install do_rollback; do
  for plugin in lens pact; do
    echo "$action" > "$b/home/plugins/$plugin/added.txt"
  done
  rc="$(run_harness bundled "$b" "$health_setup $action")"
  [[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
  kept="$(cat "$b/state/current/installed/preserved-path")"
  [[ "$kept" == "$b/state/rel-new/preserved-plugins-"* ]]
  grep -Fq "$kept" "$b/output.log"
  for plugin in lens pact; do
    grep -qx "$action" "$kept/$plugin/added.txt"
    [[ ! -e "$b/home/plugins/$plugin/added.txt" ]]
    cmp "$b/state/current/runtime/plugins/$plugin/nexus-plugin.json" "$b/home/plugins/$plugin/nexus-plugin.json"
  done
done
echo "PASS bundled replacements preserve operator files in both directions"

faults='
  driver=$BASHPID
  after() {
    if [[ "$point" == "$1" ]]; then kill -KILL "$driver"; fi
  }
  for fun in write_switch_journal select_generation bind_plugin_root stage_plugins stop_services_and_confirm_stopped; do
    eval "$(declare -f "$fun" | sed "1s/^$fun/original_$fun/")"
  done
  write_switch_journal() { original_write_switch_journal "$@"; after "$1"; }
  select_generation() { original_select_generation "$@"; after "select-${1##*/}"; }
  bind_plugin_root() { original_bind_plugin_root "$@"; after bind; }
  stage_plugins() { original_stage_plugins "$@"; after staged; }
  stop_services_and_confirm_stopped() { original_stop_services_and_confirm_stopped "$@"; after stopped; }
  mv() {
    command mv "$@"
    case "${!#}" in
      */.switch.*/pact) after save-program ;;
      */.switch.*/registry.json) after save-registry ;;
      "$NEXUS_HOME_DIR/plugins/pact") after publish-program ;;
      "$NEXUS_HOME_DIR/plugins/registry.json") after publish-registry ;;
      *.previous) after moved ;;
      */runtime) after runtime ;;
    esac
  }
  systemctl() { command systemctl "$@"; after "$2"; }
  start_and_wait_stack() { after start; }
  verify_post_switch_with_retry() { after verified; }
'
for point in moved runtime PREPARING stopped bind SWAPPING staged save-program publish-program save-registry publish-registry select-rel-new daemon-reload start verified COMMITTED; do
  b="$(trial_fixture "interrupt-$point")"
  rc="$(run_harness crash "$b" "$trial_setup$faults do_install")"
  [[ "$rc" == 137 ]] || { echo "missed $point ($rc)"; cat "$b/output.log"; exit 1; }
  case "$point" in
    save-*|publish-*) [[ ! -L "$b/home/plugins" && "$b/home/plugins/egregore.proxy/grants/active/control.key" -ef "$b/original-key" ]] ;;
    select-rel-new|daemon-reload|start|verified|COMMITTED) assert_selected "$b" new ;;
    *) assert_selected "$b" old ;;
  esac
  if [[ "$point" == start ]]; then
    rc="$(run_harness interrupted_restore "$b" "$trial_setup$faults point=select-rel-old; do_install")"
    [[ "$rc" == 137 ]]
    assert_selected "$b" old
  fi
  rc="$(run_harness restart "$b" "$trial_setup do_install")"
  [[ "$rc" == 0 ]] || { cat "$b/output.log"; exit 1; }
  assert_selected "$b" new
  grep -q COMMITTED "$b/state/rel-new/switch-journal.json"
  echo "PASS restart after $point"
done
point=select-rel-old
rc="$(run_harness rollback "$b" "$trial_setup$faults do_rollback")"
[[ "$rc" == 137 ]]
assert_selected "$b" old
rc="$(run_harness retry "$b" "$trial_setup do_rollback")"
[[ "$rc" == 0 ]]
assert_selected "$b" old
echo "PASS interrupted manual rollback"

b="$(trial_fixture missing_cache)"
point=select-rel-new
rc="$(run_harness missing_cache "$b" "$trial_setup$faults do_install")"
[[ "$rc" == 137 ]]
echo '{"highs":{"0123456789abcdef":9},"gaps":[]}' > "$b/state/rel-new/switch-journal.json.recording"
rc="$(run_harness recovery "$b" "$trial_setup do_rollback")"
[[ "$rc" != 0 ]]
grep -q SWAPPING "$b/state/rel-new/switch-journal.json"
assert_selected "$b" new
echo "PASS missing recording cache with outstanding replay targets blocks recovery"

b="$(trial_fixture missing)"
point=select-rel-new
rc="$(run_harness missing "$b" "$trial_setup$faults do_install")"
[[ "$rc" == 137 ]]
mv "$b/state/rel-old/runtime" "$b/missing"
rc="$(run_harness retry "$b" "$trial_setup do_install")"
[[ "$rc" != 0 ]]
grep -q SWAPPING "$b/state/rel-new/switch-journal.json"
! grep -q START "$b/output.log" || exit 1
echo "PASS missing previous runtime blocks restart"

# Case: default recordings has chats while Gateway unit names an empty external root.
b="$(make_fixture root-conflict-default-vs-empty)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings/hooks/s1" "$b/home/recordings/hooks/s2" "$b/external"
: > "$b/home/recordings/hooks/s1/agent.pact"
: > "$b/home/recordings/hooks/s2/agent.pact"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_conflict_empty "$b" '
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  verify_staged_runtime() { :; }
  preflight_running_gateway() { return 0; }
  confirm_warning() { :; }
  do_install
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-conflict-empty: expected refusal"; cat "$b/output.log"; exit 1; }
local_home="${b}/home"
grep -Fq "${local_home}/recordings (2 chat(s))" "$b/output.log" || { echo "FAIL root-conflict-empty: missing default path/count"; cat "$b/output.log"; exit 1; }
grep -Fq "${b}/external (0 chat(s))" "$b/output.log" || { echo "FAIL root-conflict-empty: missing external path/count"; cat "$b/output.log"; exit 1; }
grep -Fq "No recordings were moved, merged, or deleted." "$b/output.log" || { echo "FAIL root-conflict-empty: missing safety assurance"; cat "$b/output.log"; exit 1; }
! grep -q '^--user stop' "$b/systemctl.log" 2>/dev/null || { echo "FAIL root-conflict-empty: stopped services"; exit 1; }
[[ ! -e "$b/home/nexus.toml" ]] || { echo "FAIL root-conflict-empty: wrote nexus.toml"; exit 1; }
[[ -f "$b/home/recordings/hooks/s1/agent.pact" && -f "$b/home/recordings/hooks/s2/agent.pact" ]] || { echo "FAIL root-conflict-empty: modified recordings"; exit 1; }
echo "PASS default chats vs empty Gateway recording root refused before stop/write"

# Case: both default recordings and Gateway unit external root contain chats.
b="$(make_fixture root-conflict-both)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings/hooks/a1" "$b/home/recordings/hooks/a2" \
  "$b/external/hooks/e1" "$b/external/hooks/e2" "$b/external/hooks/e3"
: > "$b/home/recordings/hooks/a1/agent.pact"
: > "$b/home/recordings/hooks/a2/agent.pact"
: > "$b/external/hooks/e1/agent.pact"
: > "$b/external/hooks/e2/agent.pact"
: > "$b/external/hooks/e3/agent.pact"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_conflict_both "$b" '
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  verify_staged_runtime() { :; }
  preflight_running_gateway() { return 0; }
  confirm_warning() { :; }
  do_install
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-conflict-both: expected refusal"; cat "$b/output.log"; exit 1; }
local_home="${b}/home"
grep -Fq "${local_home}/recordings (2 chat(s))" "$b/output.log" || { echo "FAIL root-conflict-both: missing default path/count"; cat "$b/output.log"; exit 1; }
grep -Fq "${b}/external (3 chat(s))" "$b/output.log" || { echo "FAIL root-conflict-both: missing external path/count"; cat "$b/output.log"; exit 1; }
grep -Fq "Both the default recordings folder and the Gateway NEXUS_RECORDING_ROOT folder contain chats." "$b/output.log" || { echo "FAIL root-conflict-both: missing dual-root reason"; cat "$b/output.log"; exit 1; }
! grep -q '^--user stop' "$b/systemctl.log" 2>/dev/null || { echo "FAIL root-conflict-both: stopped services"; exit 1; }
[[ ! -e "$b/home/nexus.toml" ]] || { echo "FAIL root-conflict-both: wrote nexus.toml"; exit 1; }
echo "PASS both recording roots populated refused before stop/write"

# Case: empty default recordings with populated Gateway unit root migrates cleanly and passes visibility check.
b="$(make_fixture root-single-external)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" \
  "$b/external/hooks/e1" "$b/external/hooks/e2" "$b/external/hooks/e3"
: > "$b/external/hooks/e1/agent.pact"
: > "$b/external/hooks/e2/agent.pact"
: > "$b/external/hooks/e3/agent.pact"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_single_external "$b" '
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  verify_staged_runtime() { :; }
  preflight_running_gateway() { return 0; }
  confirm_warning() { :; }
  backup_pre_switch_state() { :; }
  snapshot_pre_switch_plugins() { :; }
  mkdir -p "$RELEASE_DIR/runtime.staging"
  start_and_wait_stack() { return 0; }
  wait_daemon_ready() { return 0; }
  wait_gateway_health() { return 0; }
  verify_post_switch_with_retry() { return 0; }
  do_install
')"
[[ "$rc" -eq 0 ]] || { echo "FAIL root-single-external: expected rc=0, got $rc"; cat "$b/output.log"; exit 1; }
grep -Fq "chats:    3 visible in ${b}/external (>= 3 before switch)" "$b/output.log" || { echo "FAIL root-single-external: missing visibility output"; cat "$b/output.log"; exit 1; }
grep -Fq "root = \"${b}/external\"" "$b/home/nexus.toml" || { echo "FAIL root-single-external: missing migrated root"; exit 1; }
echo "PASS sole populated Gateway recording root migrates cleanly and passes visibility check"

# Case: existing [recording].root conflicts with populated Gateway unit root.
b="$(make_fixture root-conflict-existing-toml)"
mkdir -p "$b/xdg/systemd/user" "$b/toml-root/hooks/t1" "$b/external/hooks/e1" "$b/external/hooks/e2"
: > "$b/toml-root/hooks/t1/agent.pact"
: > "$b/external/hooks/e1/agent.pact"
: > "$b/external/hooks/e2/agent.pact"
printf '[recording]\nroot = "%s/toml-root"\n' "$b" > "$b/home/nexus.toml"
chmod 600 "$b/home/nexus.toml"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_conflict_toml_unit "$b" '
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  preflight_recording_roots
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-conflict-toml-unit: expected refusal"; cat "$b/output.log"; exit 1; }
grep -Fq "${b}/toml-root (1 chat(s))" "$b/output.log" && grep -Fq "${b}/external (2 chat(s))" "$b/output.log" || { echo "FAIL root-conflict-toml-unit: missing paths/counts"; cat "$b/output.log"; exit 1; }
echo "PASS existing [recording].root conflicts with populated Gateway unit root"

# Case: post-switch visible chat drop rolls back automatically and restores nexus.toml.
b="$(trial_fixture root-visibility-rollback)"
mkdir -p "$b/home/recordings/hooks/c1" "$b/home/recordings/hooks/c2"
: > "$b/home/recordings/hooks/c1/agent.pact"
: > "$b/home/recordings/hooks/c2/agent.pact"
rc="$(run_harness root_visibility_rollback "$b" "$trial_setup"'
  verify_post_switch_with_retry() {
    rm -f "$NEXUS_HOME_DIR/recordings/hooks/c2/agent.pact"
    return 0
  }
  do_install
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-visibility-rollback: expected rollback on dropped chat count"; cat "$b/output.log"; exit 1; }
grep -Fq "fewer than 2 before the switch" "$b/output.log" || { echo "FAIL root-visibility-rollback: missing drop message"; cat "$b/output.log"; exit 1; }
assert_selected "$b" old
[[ ! -e "$b/home/nexus.toml" ]] || { echo "FAIL root-visibility-rollback: did not restore absent nexus.toml"; exit 1; }
! ls "$b/home"/.nexus.toml.pre-switch.* >/dev/null 2>&1 || { echo "FAIL root-visibility-rollback: leaked temp backup"; exit 1; }
! ls "$b/state/rel-new"/switch-journal.json.nexus-toml.* >/dev/null 2>&1 || { echo "FAIL root-visibility-rollback: leaked migration marker"; exit 1; }
echo "PASS post-switch visible chat drop triggers automatic rollback and restores nexus.toml"

# Case: final .pact appearing in default root during stop/drain is caught before writing nexus.toml.
b="$(trial_fixture root-late-default-chat)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_late_default_chat "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  stop_services_and_confirm_stopped() {
    mkdir -p "$NEXUS_HOME_DIR/recordings/hooks/late"
    : > "$NEXUS_HOME_DIR/recordings/hooks/late/agent.pact"
    return 0
  }
  do_install
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-late-default-chat: expected refusal"; cat "$b/output.log"; exit 1; }
local_home="${b}/home"
grep -Fq "${local_home}/recordings (1 chat(s))" "$b/output.log" || { echo "FAIL root-late-default-chat: missing late default chat count"; cat "$b/output.log"; exit 1; }
grep -Fq "${b}/external (0 chat(s))" "$b/output.log" || { echo "FAIL root-late-default-chat: missing external count"; cat "$b/output.log"; exit 1; }
[[ ! -e "$b/home/nexus.toml" ]] || { echo "FAIL root-late-default-chat: wrote nexus.toml despite late default chat"; exit 1; }
assert_selected "$b" old
grep -q ROLLED_BACK "$b/state/rel-new/switch-journal.json" || { echo "FAIL root-late-default-chat: did not recover old generation"; exit 1; }
echo "PASS late default chat during stop/drain refused before writing nexus.toml"

# Case: check_backup_space failure leaves no installer-written nexus.toml on old generation.
b="$(trial_fixture root-space-fail-no-toml)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_space_fail_no_toml "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  check_backup_space() { echo "forced space failure" >&2; return 1; }
  do_install
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-space-fail-no-toml: expected failure"; cat "$b/output.log"; exit 1; }
[[ ! -e "$b/home/nexus.toml" ]] || { echo "FAIL root-space-fail-no-toml: left new nexus.toml on old generation"; exit 1; }
! ls "$b/state/rel-new"/switch-journal.json.nexus-toml.* >/dev/null 2>&1 || { echo "FAIL root-space-fail-no-toml: leaked migration marker"; exit 1; }
assert_selected "$b" old
echo "PASS backup space failure leaves nexus.toml untouched on old generation"

# Case: interruption after migration restores installer-written nexus.toml, but preserves user edits.
b="$(trial_fixture root-interrupt-restore)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_interrupt_kill "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  bind_plugin_root() { kill -KILL "$BASHPID"; }
  do_install
')"
[[ "$rc" == 137 ]] || { echo "FAIL root-interrupt-kill: expected 137, got $rc"; cat "$b/output.log"; exit 1; }
[[ -f "$b/home/nexus.toml" ]] || { echo "FAIL root-interrupt-kill: expected migrated nexus.toml before recovery"; exit 1; }
rc="$(run_harness root_interrupt_recover "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  do_install
')"
[[ "$rc" -eq 0 ]] || { echo "FAIL root-interrupt-recover: expected rc=0, got $rc"; cat "$b/output.log"; exit 1; }
assert_selected "$b" new
grep -Fq "root = \"${b}/external\"" "$b/home/nexus.toml" || { echo "FAIL root-interrupt-recover: missing migrated root after retry"; exit 1; }
! ls "$b/state/rel-new"/switch-journal.json.nexus-toml.* >/dev/null 2>&1 || { echo "FAIL root-interrupt-recover: leaked migration marker"; exit 1; }

b="$(trial_fixture root-interrupt-preserve-edit)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_interrupt_edit_kill "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  bind_plugin_root() { kill -KILL "$BASHPID"; }
  do_install
')"
[[ "$rc" == 137 ]] || { echo "FAIL root-interrupt-edit-kill: expected 137, got $rc"; exit 1; }
printf '# operator edit\n[peer]\nallow_talk_links = true\n' > "$b/home/nexus.toml"
rc="$(run_harness root_interrupt_edit_recover "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  do_install
')"
[[ "$rc" -eq 0 ]] || { echo "FAIL root-interrupt-edit-recover: expected rc=0, got $rc"; cat "$b/output.log"; exit 1; }
grep -Fq '# operator edit' "$b/home/nexus.toml" || { echo "FAIL root-interrupt-edit-recover: overwrote operator edit"; exit 1; }
grep -Fq "root = \"${b}/external\"" "$b/home/nexus.toml" || { echo "FAIL root-interrupt-edit-recover: missing migrated root after retry"; exit 1; }

b="$(trial_fixture root-interrupt-rollback-clean)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_interrupt_clean_kill "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  bind_plugin_root() { kill -KILL "$BASHPID"; }
  do_install
')"
[[ "$rc" == 137 ]] || { echo "FAIL root-interrupt-clean-kill: expected 137, got $rc"; exit 1; }
rc="$(run_harness root_interrupt_clean_recover "$b" "$trial_setup"'
  recover_interrupted_journal_if_any
')"
[[ "$rc" -eq 0 ]] || { echo "FAIL root-interrupt-clean-recover: expected rc=0, got $rc"; cat "$b/output.log"; exit 1; }
assert_selected "$b" old
[[ ! -e "$b/home/nexus.toml" ]] || { echo "FAIL root-interrupt-clean-recover: left installer-written nexus.toml after recovery"; exit 1; }
! ls "$b/state/rel-new"/switch-journal.json.nexus-toml.* >/dev/null 2>&1 || { echo "FAIL root-interrupt-clean-recover: leaked migration marker"; exit 1; }
echo "PASS interruption recovery restores only installer-written nexus.toml and preserves operator edits"

# Case: visibility failure followed by recovery stop failure leaves rel-new config and markers intact.
b="$(trial_fixture root-visibility-stop-fail)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external/hooks/e1" "$b/external/hooks/e2"
: > "$b/external/hooks/e1/agent.pact"
: > "$b/external/hooks/e2/agent.pact"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_visibility_stop_fail "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  stop_calls=0
  stop_services_and_confirm_stopped() {
    stop_calls=$((stop_calls + 1))
    if [[ "$stop_calls" -ge 2 ]]; then return 1; fi
    return 0
  }
  verify_post_switch_with_retry() {
    rm -f "'"$b"'/external/hooks/e2/agent.pact"
    return 0
  }
  do_install
')"
[[ "$rc" -ne 0 ]] || { echo "FAIL root-visibility-stop-fail: expected failure"; cat "$b/output.log"; exit 1; }
assert_selected "$b" new
[[ -f "$b/home/nexus.toml" ]] || { echo "FAIL root-visibility-stop-fail: restored nexus.toml before recovery stop succeeded"; exit 1; }
grep -Fq "root = \"${b}/external\"" "$b/home/nexus.toml" || { echo "FAIL root-visibility-stop-fail: altered nexus.toml on rel-new"; exit 1; }
[[ -f "$b/state/rel-new/switch-journal.json.nexus-toml.written" ]] || { echo "FAIL root-visibility-stop-fail: removed markers before recovery stop succeeded"; exit 1; }
echo "PASS visibility failure leaves new generation config and markers intact when recovery stop fails"

# Case: empty existing nexus.toml is restored empty with its original mode after interruption recovery.
b="$(trial_fixture root-interrupt-empty-toml)"
mkdir -p "$b/xdg/systemd/user" "$b/home/recordings" "$b/external"
: > "$b/home/nexus.toml"
chmod 640 "$b/home/nexus.toml"
cat > "$b/xdg/systemd/user/nexus-gateway.service" <<EOF
[Service]
Environment="NEXUS_RECORDING_ROOT=${b}/external"
EOF
rc="$(run_harness root_interrupt_empty_kill "$b" "$trial_setup"'
  export XDG_CONFIG_HOME="'"$b"'/xdg"
  bind_plugin_root() { kill -KILL "$BASHPID"; }
  do_install
')"
[[ "$rc" == 137 ]] || { echo "FAIL root-interrupt-empty-kill: expected 137, got $rc"; cat "$b/output.log"; exit 1; }
rc="$(run_harness root_interrupt_empty_recover "$b" "$trial_setup"'
  recover_interrupted_journal_if_any
')"
[[ "$rc" -eq 0 ]] || { echo "FAIL root-interrupt-empty-recover: expected rc=0, got $rc"; cat "$b/output.log"; exit 1; }
assert_selected "$b" old
[[ -f "$b/home/nexus.toml" && ! -s "$b/home/nexus.toml" ]] || { echo "FAIL root-interrupt-empty-recover: did not restore empty nexus.toml"; exit 1; }
[[ "$(stat -c '%a' "$b/home/nexus.toml")" == "640" ]] || { echo "FAIL root-interrupt-empty-recover: lost original mode 640"; exit 1; }
! ls "$b/state/rel-new"/switch-journal.json.nexus-toml.* >/dev/null 2>&1 || { echo "FAIL root-interrupt-empty-recover: leaked migration marker"; exit 1; }
echo "PASS empty existing nexus.toml restored empty with original mode after interruption recovery"

echo "INSTALLER_FAILURE_PATH_TESTS_PASS"
