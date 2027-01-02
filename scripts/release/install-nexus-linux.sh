#!/usr/bin/env bash
set -euo pipefail

RELEASE_ID="${NEXUS_RELEASE_ID:-__RELEASE_ID__}"
ROLLBACK_ID="${NEXUS_ROLLBACK_ID:-__ROLLBACK_ID__}"
SOURCE_COMMIT="${NEXUS_SOURCE_COMMIT:-__SOURCE_COMMIT__}"
GATEWAY_COMMIT="${NEXUS_GATEWAY_COMMIT:-__GATEWAY_COMMIT__}"
SOURCE_TREE="${NEXUS_SOURCE_TREE:-__SOURCE_TREE__}"
PROXY_COMMIT="${NEXUS_PROXY_COMMIT:-bundled}"
BRIDGE_COMMIT="${NEXUS_BRIDGE_COMMIT:-bundled}"

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
NEXUS_VERSION="${NEXUS_TARGET_VERSION:-__NEXUS_VERSION__}"
GATEWAY_PLUGIN_VERSION="${NEXUS_GATEWAY_PLUGIN_VERSION:-__GATEWAY_PLUGIN_VERSION__}"
EXPECTED_GW_TABLE="${NEXUS_EXPECTED_GW_TABLE:-__EXPECTED_GW_TABLE__}"
STAGED_RUNTIME="${NEXUS_STAGED_RUNTIME:-${SCRIPT_DIR}/stage-${NEXUS_VERSION}-__SHORT_SHA__}"
STATE_ROOT="${NEXUS_STATE_ROOT:-${HOME}/.local/state/nexus}"
NEXUS_HOME_DIR="${NEXUS_HOME:-${HOME}/.nexus}"
RELEASE_DIR="${STATE_ROOT}/${RELEASE_ID}"
ROLLBACK_DIR="${STATE_ROOT}/${ROLLBACK_ID}"
CURRENT_LINK="${STATE_ROOT}/current"
LOCK_FILE="${STATE_ROOT}/operator.lock"
LOG_FILE="${RELEASE_DIR}/installer.log"
HEALTH_URL="${NEXUS_GATEWAY_HEALTH_URL:-http://127.0.0.1:4100/api/v1/health}"
CAPABILITIES_URL="${NEXUS_GATEWAY_CAPABILITIES_URL:-http://127.0.0.1:4100/api/v1/capabilities}"
WAIT_TIMEOUT_SECS="${NEXUS_WAIT_TIMEOUT_SECS:-180}"
STOP_TIMEOUT_SECS="${NEXUS_STOP_TIMEOUT_SECS:-30}"
PROGRESS_INTERVAL_SECS="${NEXUS_PROGRESS_INTERVAL_SECS:-10}"
JOURNAL_FILE="${RELEASE_DIR}/switch-journal.json"

LAST_FAIL_CHECK=""
LAST_FAIL_DETAIL=""
DAEMON_BOOT_ID=""
MCP_HUB_WAS_ACTIVE=0
PROGRAM_BACKUP=""

MODE=""
ASSUME_YES=0
for arg in "$@"; do
  case "${arg}" in
    --install|--rollback|--status|--dry-run|-h|--help)
      if [[ -n "${MODE}" ]]; then
        echo "ERROR: specify only one action flag" >&2
        exit 2
      fi
      MODE="${arg}"
      ;;
    --yes)
      ASSUME_YES=1
      ;;
    *)
      echo "ERROR: unknown argument: ${arg}" >&2
      exit 2
      ;;
  esac
done
MODE="${MODE:---help}"

usage() {
  cat <<EOF
Usage: $(basename -- "$0") [--dry-run | --install [--yes] | --rollback [--yes] | --status]

Nexus ${NEXUS_VERSION} (${RELEASE_ID}, core @ ${SOURCE_COMMIT:0:12}, gateway @ ${GATEWAY_COMMIT:0:12}, bridge @ ${BRIDGE_COMMIT:0:12}, proxy @ ${PROXY_COMMIT:0:12}):
  - Direct local Core + Lens bridge surfaces (agents roster, PACT + SQLite session history, signed sending & lifecycle, channels/threads/unread, jobs, daemon status & RAM settings, accounts & sign-in)
  - Includes joined nexus-lens 0.2.2 bridge plugin, updated pact-recorder and identities plugins, with rollback to ${ROLLBACK_ID}

Safety:
  - Keeps the ${ROLLBACK_ID} runtime untouched in ${ROLLBACK_DIR}.
  - Warns and asks for confirmation before stopping nexus-gateway.service, nexus-daemon.service, and (if active) nexus-mcp-hub.service.
  - Copies nexus.db, transport.db, gateway.db (with -wal/-shm), accounts/registry.sqlite3, lens-bridge/lens.db,
    gateway/hotcache, plugins/registry.json, and .pact files into ${RELEASE_DIR}/pre-switch-backup-<UTC>/ after services stop and
    before switching (prints size and duration; last-resort insurance; existing backups are preserved; never
    auto-restored by --rollback).
  - Renames program folders and registry.json inside the real plugins directory with a switch journal (${JOURNAL_FILE}) before offline edits so
    abort, crash, or power cut recovers cleanly on re-run without restarting into an inconsistent state.
  - Waits up to ${WAIT_TIMEOUT_SECS}s for the new daemon's own IPC socket to answer a real call and Gateway health
    to reach status=ok (never accepting migrating), printing progress every ${PROGRESS_INTERVAL_SECS}s.
  - Upgrades bundled proxy plugin and verifies plugins, accounts, agents, and capabilities within the same budget;
    proxy upgrade failure fails the install and triggers automatic rollback.
EOF
}

sanitize_detail() {
  python3 -c '
import re, sys
raw = " ".join(sys.argv[1].split())
raw = re.sub(r"\bnx_(?:op|sys|ck|plg)_[A-Za-z0-9._-]+\b", "<redacted>", raw)
raw = re.sub(r"(?i)\b(bearer|token|api[_-]?key|authorization)\s*[:=]\s*[^\s,\"\x27}]+", r"\1=<redacted>", raw)
raw = re.sub(r"(?i)\"(token|access_token|refresh_token|api_key|apiKey|clientKey|secret)\"\s*:\s*\"[^\"]*\"", r"\"\1\":\"<redacted>\"", raw)
raw = re.sub(r"\bsk-[A-Za-z0-9._-]{8,}\b", "<redacted>", raw)
if len(raw) > 240:
    raw = raw[:237] + "..."
print(raw)
' "${1:-}"
}

log_step() {
  local step="$1"
  local rc="${2:-0}"
  local detail="${3:-}"
  local ts
  ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  local line="${ts} mode=${MODE} step=${step} rc=${rc}"
  if [[ -n "${detail}" ]]; then
    local safe_detail
    safe_detail="$(sanitize_detail "${detail}")"
    line="${line} detail=\"${safe_detail}\""
  fi
  echo "${line}"
  if [[ -d "$(dirname -- "${LOG_FILE}")" ]]; then
    echo "${line}" >> "${LOG_FILE}"
  fi
}

set_last_failure() {
  LAST_FAIL_CHECK="$1"
  LAST_FAIL_DETAIL="$(sanitize_detail "${2:-unknown}")"
}

report_last_failure() {
  local context="$1"
  local chk="${LAST_FAIL_CHECK:-unknown}"
  local det="${LAST_FAIL_DETAIL:-no details captured}"
  echo "ERROR (${context}): check '${chk}' failed — last answer: ${det}" >&2
  log_step "${context}_failed:check=${chk}" 1 "${det}"
}

confirm_warning() {
  local action_desc="$1"
  cat <<EOF

WARNING — about to ${action_desc}:
  - nexus-gateway.service, nexus-daemon.service, and (if active) nexus-mcp-hub.service will be stopped and restarted.
  - Running agent turns may be interrupted briefly; headed mux sessions are adopted or resumable.
  - Keeps ${ROLLBACK_DIR}/runtime in place. Program folders and registry.json are renamed inside
    ${NEXUS_HOME_DIR}/plugins. Grants and other plugin data remain in the real home.
  - Existing ${NEXUS_HOME_DIR}/nexus.db and accounts registry are preserved in place (bundled plugins including lens, pact-recorder, and identities are updated, and restored on --rollback).
  - On --install, after services stop and before switching, a last-resort backup of nexus.db, transport.db,
    gateway.db (+ -wal/-shm), accounts/registry.sqlite3, lens-bridge/lens.db, plugins/registry.json, and .pact
    files is saved under ${RELEASE_DIR}/ (any existing backups under ${RELEASE_DIR}/ are preserved untouched).
EOF
  if [[ "${ASSUME_YES}" == "1" ]]; then
    echo "Proceeding (--yes passed)."
    return 0
  fi
  if [[ ! -t 0 ]]; then
    echo "ERROR: non-interactive stdin without --yes; refusing to restart services." >&2
    exit 1
  fi
  local reply=""
  read -r -p "Type 'yes' to continue: " reply
  if [[ "${reply}" != "yes" ]]; then
    echo "Aborted by operator; nothing was changed."
    exit 1
  fi
}

# Read ActiveState, SubState, MainPID for a systemd user service.
read_service_state() {
  local svc="$1"
  local active="" sub="" pid="" line="" fields
  local control=unknown group=unknown
  local -a extra=()
  if [[ "${2:-}" == stop ]]; then
    extra=(--all -p ControlPID -p ControlGroup)
  fi
  if ! fields="$(systemctl --user show -p ActiveState -p SubState -p MainPID "${extra[@]}" "${svc}" 2>/dev/null)"; then
    fields=""
  fi
  while IFS= read -r line; do
    case "${line}" in
      ActiveState=*) active="${line#ActiveState=}" ;;
      SubState=*)    sub="${line#SubState=}" ;;
      MainPID=*)     pid="${line#MainPID=}" ;;
      ControlPID=*)  control="${line#ControlPID=}" ;;
      ControlGroup=*) group="${line#ControlGroup=}" ;;
    esac
  done <<< "$fields"
  printf '%s\t%s\t%s' "${active:-unknown}" "${sub:-unknown}" "${pid:-unknown}"
  if [[ "${2:-}" == stop ]]; then
    printf '\t%s\t%s' "${control:-unknown}" "${group:-none}"
  fi
  printf '\n'
}

# Probe live daemon IPC endpoint: verify SO_PEERCRED pid == daemon MainPID and run
# `nexus daemon status` (maintenance_query: local.daemon.storeStatus, allowed even
# when invoked from a non-interactive installer shell without disabling any check).
# On success prints daemonBootId to stdout and exits 0; on failure prints sanitized reason to stdout and exits 1.
probe_daemon_ipc_once() {
  local expected_pid="$1"
  local peer_out=""
  if ! peer_out="$(python3 - "${NEXUS_HOME_DIR}" "${expected_pid}" <<'PY'
import json, os, socket, struct, sys

nexus_home = sys.argv[1]
expected_pid = int(sys.argv[2])
ep_path = os.path.join(nexus_home, "daemon-ipc-endpoint.json")
if not os.path.isfile(ep_path):
    print("waiting for daemon-ipc-endpoint.json")
    sys.exit(1)
try:
    with open(ep_path, "r", encoding="utf-8") as f:
        ep = json.load(f)
except Exception as exc:
    print(f"unreadable daemon-ipc-endpoint.json: {type(exc).__name__}")
    sys.exit(1)

sock_path = ep.get("path") or ep.get("socketPath")
boot_id = ep.get("daemonBootId") or ""
if not sock_path:
    print("daemon-ipc-endpoint.json missing socket path")
    sys.exit(1)

s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.settimeout(2.5)
try:
    s.connect(sock_path)
    if expected_pid > 0 and hasattr(socket, "SO_PEERCRED"):
        ucred = s.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        peer_pid, _peer_uid, _peer_gid = struct.unpack("3i", ucred)
        if peer_pid != expected_pid:
            print(f"IPC socket belongs to pid {peer_pid}, expected new daemon pid {expected_pid}")
            sys.exit(1)
    print(boot_id)
except Exception as exc:
    print(f"IPC connect failed: {type(exc).__name__}: {exc}")
    sys.exit(1)
finally:
    s.close()
PY
)"; then
    printf '%s\n' "${peer_out}"
    return 1
  fi
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"
  if [[ -x "${nexus_bin}" ]]; then
    local status_out=""
    if ! status_out="$(NEXUS_HOME="${NEXUS_HOME_DIR}" "${nexus_bin}" daemon status 2>&1)"; then
      printf 'nexus daemon status failed: %s\n' "$(sanitize_detail "${status_out}")"
      return 1
    fi
  fi
  printf '%s\n' "${peer_out}"
  return 0
}

# Probe Gateway health once. Requires status=="ok" (never migrating) and healthy projection.
# Exits 0 on healthy, 1 otherwise (printing sanitized reason to stdout).
probe_gateway_health_once() {
  local expected_boot_id="${1:-}"
  python3 - "${HEALTH_URL}" "${expected_boot_id}" <<'PY'
import json, sys, urllib.error, urllib.request

url = sys.argv[1]
expected_boot = sys.argv[2]
try:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=3) as resp:
        code = resp.status
        body = resp.read().decode("utf-8", errors="replace")
except urllib.error.HTTPError as exc:
    print(f"HTTP {exc.code} from /api/v1/health")
    sys.exit(1)
except Exception as exc:
    print(f"/api/v1/health unreachable: {type(exc).__name__}: {exc}")
    sys.exit(1)

if code != 200:
    print(f"HTTP {code} from /api/v1/health")
    sys.exit(1)

try:
    d = json.loads(body)
except Exception:
    print(f"non-JSON /api/v1/health body: {body[:120]}")
    sys.exit(1)

status = d.get("status")
if status != "ok":
    print(f"/api/v1/health status={status!r} (waiting for 'ok')")
    sys.exit(1)

proj = d.get("projection")
if isinstance(proj, dict):
    pstatus = proj.get("status")
    if pstatus is not None and pstatus != "ok":
        print(f"/api/v1/health projection.status={pstatus!r} (waiting for 'ok')")
        sys.exit(1)
    pepoch = proj.get("daemonEpoch")
    if expected_boot and pepoch and pepoch != expected_boot:
        print(f"/api/v1/health projection.daemonEpoch={pepoch} != daemonBootId={expected_boot}")
        sys.exit(1)

print("ok")
sys.exit(0)
PY
}

wait_daemon_ready() {
  local target_label="$1"
  local deadline="$2"
  local start_s="$3"
  local expected_dir
  expected_dir="$(readlink -f -- "${STATE_ROOT}/${target_label}")"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))
  DAEMON_BOOT_ID=""

  while true; do
    local active sub dpid
    IFS=$'\t' read -r active sub dpid < <(read_service_state nexus-daemon.service)
    if [[ "${active}" == "failed" || "${sub}" == "failed" ]]; then
      set_last_failure "daemon_service" "nexus-daemon.service failed (ActiveState=${active} SubState=${sub} MainPID=${dpid})"
      return 1
    fi

    local reason=""
    if [[ "${active}" != "active" ]]; then
      reason="nexus-daemon.service state=${active}/${sub}"
    elif ! [[ "${dpid}" =~ ^[1-9][0-9]*$ ]]; then
      reason="nexus-daemon.service active without valid MainPID (${dpid})"
    else
      local exe_ok=1
      if [[ -r "/proc/${dpid}/exe" ]]; then
        local dexe
        dexe="$(readlink -f -- "/proc/${dpid}/exe" || true)"
        if [[ "${dexe}" != "${expected_dir}/runtime/bin/nexus" ]]; then
          exe_ok=0
          reason="daemon pid ${dpid} exe='${dexe}', expected '${expected_dir}/runtime/bin/nexus'"
        fi
      fi
      if [[ "${exe_ok}" == "1" ]]; then
        local probe_out=""
        if probe_out="$(probe_daemon_ipc_once "${dpid}")"; then
          DAEMON_BOOT_ID="${probe_out}"
          return 0
        fi
        reason="${probe_out}"
      fi
    fi

    set_last_failure "daemon_ready" "${reason}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): daemon_ready — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 1
  done
}

wait_gateway_health() {
  local target_label="$1"
  local deadline="$2"
  local start_s="$3"
  local expected_dir
  expected_dir="$(readlink -f -- "${STATE_ROOT}/${target_label}")"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    local active sub gpid
    IFS=$'\t' read -r active sub gpid < <(read_service_state nexus-gateway.service)
    if [[ "${active}" == "failed" || "${sub}" == "failed" ]]; then
      set_last_failure "gateway_service" "nexus-gateway.service failed (ActiveState=${active} SubState=${sub} MainPID=${gpid})"
      return 1
    fi

    # Also fail early if daemon crashed while waiting for Gateway.
    local dactive dsub dpid
    IFS=$'\t' read -r dactive dsub dpid < <(read_service_state nexus-daemon.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" ]]; then
      set_last_failure "daemon_service" "nexus-daemon.service failed while waiting for gateway (ActiveState=${dactive} SubState=${dsub})"
      return 1
    fi

    local reason=""
    if [[ "${active}" != "active" ]]; then
      reason="nexus-gateway.service state=${active}/${sub}"
    elif ! [[ "${gpid}" =~ ^[1-9][0-9]*$ ]]; then
      reason="nexus-gateway.service active without valid MainPID (${gpid})"
    else
      local cmd_ok=1
      if [[ -r "/proc/${gpid}/cmdline" ]]; then
        local gcmd
        gcmd="$(tr '\0' ' ' < "/proc/${gpid}/cmdline" || true)"
        if [[ "${gcmd}" != *"${expected_dir}"* && "${gcmd}" != *"${CURRENT_LINK}"* ]]; then
          cmd_ok=0
          reason="gateway pid ${gpid} cmdline does not reference '${expected_dir}' or '${CURRENT_LINK}'"
        fi
      fi
      if [[ "${cmd_ok}" == "1" ]]; then
        local h_out=""
        if h_out="$(probe_gateway_health_once "${DAEMON_BOOT_ID}")"; then
          return 0
        fi
        reason="${h_out}"
      fi
    fi

    set_last_failure "gateway_health" "${reason}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): gateway_health — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 1
  done
}

upgrade_proxy_plugin_with_retry() {
  local plugin_src="$1"
  local deadline="$2"
  local start_s="$3"
  local step_name="$4"
  if [[ ! -d "${NEXUS_HOME_DIR}/plugins/proxy" || ! -d "${plugin_src}" ]]; then
    return 0
  fi
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    local dactive dsub _dpid
    IFS=$'\t' read -r dactive dsub _dpid < <(read_service_state nexus-daemon.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" ]]; then
      set_last_failure "${step_name}" "nexus-daemon.service failed before proxy plugin upgrade"
      return 1
    fi

    local out=""
    if out="$("${nexus_bin}" plugins upgrade proxy "${plugin_src}" --yes --json 2>&1)"; then
      log_step "${step_name}" 0
      return 0
    fi
    set_last_failure "${step_name}" "${out}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): ${step_name} — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 2
  done
}

snapshot_pre_switch_plugins() {
  # An operator may install either plugin between a failed attempt and retry.
  # Only markers from this stopped baseline may influence a later rollback.
  local pid prefix source staged marker
  for pid in lens pact; do
    prefix="$RELEASE_DIR/pre-switch-$pid"
    source="$NEXUS_HOME_DIR/plugins/$pid"
    rm -f -- "$prefix-absent" "$prefix-present" "$prefix-installer-installed"
    if plugin_present_in_home "$pid" || [[ -L "$source" ]]; then
      marker="$prefix-present"
      if [[ -f "$source/nexus-plugin.json" && ! -L "$source" ]]; then
        staged="$(mktemp -d "$RELEASE_DIR/.$pid.XXXXXXXX")"
        cp -a "$source/." "$staged/"
        sync -f "$staged"
        if [[ -d "$prefix-plugin" ]]; then
          mv -T "$prefix-plugin" "$staged.previous"
        fi
        mv -T "$staged" "$prefix-plugin"
      elif [[ -e "$prefix-plugin" ]]; then
        staged="$(mktemp -d "$RELEASE_DIR/.$pid.XXXXXXXX")"
        mv -T "$prefix-plugin" "$staged/previous"
      fi
    else
      marker="$prefix-absent"
    fi
    printf '1\n' > "$marker"
    chmod 600 "$marker"
  done
  sync -f "$RELEASE_DIR"
}

plugin_present_in_home() {
  local pid="$1"
  if [[ -d "${NEXUS_HOME_DIR}/plugins/${pid}" ]]; then
    return 0
  fi
  if [[ -f "${NEXUS_HOME_DIR}/plugins/registry.json" ]] && python3 -I -c 'import json,sys; d=json.load(open(sys.argv[2])); sys.exit(0 if sys.argv[1] in (d.get("plugins") or {}) else 1)' "${pid}" "${NEXUS_HOME_DIR}/plugins/registry.json" 2>/dev/null; then
    return 0
  fi
  return 1
}

# systemd clears ControlGroup when it releases the unit. On cgroup v2,
# populated also covers processes in descendant groups.
unit_group_empty() {
  local group="$1"
  [[ "$group" == none ]] && return 0
  [[ "$group" == /* && "$group" != *..* && -f /sys/fs/cgroup/cgroup.controllers ]] || return 1
  grep -qx 'populated 0' "/sys/fs/cgroup$group/cgroup.events" 2>/dev/null
}

# Stop gateway, daemon, and (if active) mcp-hub, then confirm every unit is fully stopped
# before any offline write touches registry.json, plugins/, or runtime/.
# Returns 1 without performing any offline write if a stop command fails or a unit remains active.
stop_services_and_confirm_stopped() {
  local record_hub="${1:-0}"
  local step_name="${2:-quiet_stop}"
  if [[ "${record_hub}" == "1" ]]; then
    MCP_HUB_WAS_ACTIVE=0
    local h_a="" h_s="" h_p="0"
    IFS=$'\t' read -r h_a h_s h_p < <(read_service_state nexus-mcp-hub.service)
    if [[ "${h_a}" == "active" || "${h_a}" == "activating" || "${h_a}" == "reloading" ]]; then
      MCP_HUB_WAS_ACTIVE=1
    fi
  fi

  local svc stop_out="" load_state=""
  local -a to_stop=("nexus-gateway.service" "nexus-daemon.service")
  if [[ "${MCP_HUB_WAS_ACTIVE}" == "1" ]]; then
    to_stop+=("nexus-mcp-hub.service")
  else
    # If mcp-hub happens to be active during recovery/re-run, stop it too.
    local ha="" hs="" hp="0"
    IFS=$'\t' read -r ha hs hp < <(read_service_state nexus-mcp-hub.service)
    if [[ "${ha}" == "active" || "${ha}" == "activating" || "${ha}" == "reloading" || "${ha}" == "deactivating" || "${ha}/${hs}" == "failed/failed" ]]; then
      to_stop+=("nexus-mcp-hub.service")
    fi
  fi

  local -A stopped=() reset=()
  echo "Waiting for Gateway recording drain (up to 60s) and systemd service shutdown"
  for svc in "${to_stop[@]}"; do
    if ! stop_out="$(systemctl --user stop "${svc}" 2>&1)"; then
      load_state="$(systemctl --user show -p LoadState --value "${svc}" 2>/dev/null)" || load_state=unknown
      if [[ "$load_state" != not-found ]]; then
        set_last_failure "${step_name}" "failed to stop ${svc}: ${stop_out}"
        log_step "${step_name}" 1 "failed to stop ${svc}: ${stop_out}"
        return 1
      fi
    else
      stopped[$svc]=1
    fi
  done

  local deadline=$((SECONDS + STOP_TIMEOUT_SECS))
  local svc_list=("nexus-gateway.service" "nexus-daemon.service" "nexus-mcp-hub.service")
  while true; do
    local busy=""
    for svc in "${svc_list[@]}"; do
      local act sub pid control group
      IFS=$'\t' read -r act sub pid control group < <(read_service_state "$svc" stop)
      if [[ "$pid" != 0 || "$control" != 0 ]] || ! unit_group_empty "$group"; then
        busy="$svc($act/$sub,pid=$pid,control=$control,group=$group)"
        break
      fi
      if [[ "$act/$sub" == failed/failed && -n "${stopped[$svc]:-}" && -z "${reset[$svc]:-}" ]]; then
        # A crash here re-enters the journalled stop. Never clear a failure
        # until its stop succeeded and the entire unit is quiescent.
        log_step "$step_name:failed_exit" 0 "$svc confirmed empty after failed exit"
        if ! systemctl --user reset-failed "$svc"; then
          log_step "$step_name:reset-failed" 1 "$svc"
          return 1
        fi
        log_step "$step_name:reset-failed" 0 "$svc"
        reset[$svc]=1
        busy="$svc awaiting inactive after reset"
        break
      fi
      if [[ "$act" != inactive ]]; then
        busy="$svc($act/$sub,pid=$pid)"
        break
      fi
    done
    if [[ -z "${busy}" ]]; then
      log_step "${step_name}" 0 "confirmed stopped: ${svc_list[*]}"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      set_last_failure "${step_name}" "timed out after ${STOP_TIMEOUT_SECS}s waiting for ${busy} to stop"
      log_step "${step_name}" 1 "timed out waiting for ${busy} to stop"
      return 1
    fi
    sleep 0.5
  done
}

# Atomically write and fsync the switch journal (mode 0600) so abort, crash, or power cut
# leaves a durable recovery record.
write_switch_journal() {
  local phase="$1"
  local jmode="$2"
  local prev_dir="$3"
  local target_dir="$4"
  local digest="${5:-}"
  mkdir -p "${RELEASE_DIR}" || return $?
  chmod 700 "${RELEASE_DIR}" || return $?
  python3 - "${JOURNAL_FILE}" "${phase}" "${jmode}" "${prev_dir}" "${target_dir}" "$digest" "$MCP_HUB_WAS_ACTIVE" "$PROGRAM_BACKUP" <<'PY'
import json, os, sys, tempfile, time

journal_path, phase, jmode, prev_dir, target_dir, digest, hub, saved = sys.argv[1:]
doc = {
    "version": 1,
    "phase": phase,
    "mode": jmode,
    "prevCurrentTarget": prev_dir,
    "targetDir": target_dir,
    "previousDigest": digest,
    "programBackup": saved,
    "restartHub": hub == "1",
    "updatedAt": int(time.time() * 1000),
}
parent = os.path.dirname(os.path.abspath(journal_path))
fd, tmp_path = tempfile.mkstemp(dir=parent, prefix=".switch-journal.")
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=2)
        fh.write("\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, journal_path)
    dir_fd = os.open(parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
except BaseException:
    if os.path.exists(tmp_path):
        os.unlink(tmp_path)
    raise
PY
}

# Share the same deterministic tree description between ownership and recovery.
# Never follow links, skip unreadable entries or hash only a manifest.
plugin_python() {
  {
    cat <<'PY'
import hashlib, json, os, stat, sys
from pathlib import Path

def tree_digest(root):
    if root.is_symlink() or not root.is_dir():
        raise SystemExit(f"missing or linked tree: {root}")
    h = hashlib.sha256()
    def visit(p):
        mode = p.lstat().st_mode
        payload = ""
        if stat.S_ISLNK(mode):
            payload = os.readlink(p)
        elif stat.S_ISREG(mode):
            digest = hashlib.sha256()
            with p.open("rb") as src:
                for block in iter(lambda: src.read(1024 * 1024), b""):
                    digest.update(block)
            payload = digest.hexdigest()
        elif not stat.S_ISDIR(mode):
            raise SystemExit(f"unsupported entry: {p}")
        h.update(json.dumps([str(p.relative_to(root)), mode, payload]).encode())
        if stat.S_ISDIR(mode):
            for child in sorted(p.iterdir()):
                visit(child)
    visit(root)
    return h.hexdigest()
PY
    cat
  } | python3 - "$@"
}

# Never move the plugin data namespace (including egregore.proxy/grants).
# Only reverse the exact alias created by the previous installer, while stopped.
repair_plugin_root() {
  local live="$NEXUS_HOME_DIR/plugins"
  [[ -L "$live" ]] || return 0
  python3 - "$live" "$CURRENT_LINK" "$1" <<'PY' || return 1
import ctypes, os, sys
from pathlib import Path
live, current, selected = map(Path, sys.argv[1:])
slot = selected / "installed" / "plugins"
if (os.readlink(live) != str(current / "installed" / "plugins")
        or selected.is_symlink() or current.resolve(strict=True) != selected
        or slot.parent.is_symlink() or slot.is_symlink() or not slot.is_dir()):
    raise SystemExit("unexpected plugin root or missing original tree")
rename = ctypes.CDLL(None, use_errno=True).renameat2
if rename(-100, os.fsencode(slot), -100, os.fsencode(live), 2):
    raise OSError(ctypes.get_errno(), "cannot restore real plugin directory")
slot.unlink()
PY
  sync -f "$live" || return 1
}

# These are package names, not a scan of plugin-owned storage. Publish the
# registry last. A complete immutable copy remains available for repeated undo.
program_entries=(proxy accounts mcp-hub pact-recorder identities pact lens gateway registry.json)
bind_plugin_root() {
  local live="$NEXUS_HOME_DIR/plugins" slot="$1/installed" tmp name
  [[ ! -L "$live" && ! -L "$slot" ]] || return 1
  mkdir -pm700 "$live"
  tmp="$(mktemp -d "$1/.snapshot.XXXXXXXX")"
  mkdir -m700 "$tmp/plugins"
  for name in "${program_entries[@]}"; do
    [[ ! -L "$live/$name" ]] || return 1
    if [[ -e "$live/$name" ]]; then
      cp -a "$live/$name" "$tmp/plugins/"
    fi
  done
  if [[ -e "$slot" ]]; then
    mv -T "$slot" "$tmp.previous"
  fi
  mv -T "$tmp" "$slot"
  sync -f "$1"
}

publish_programs() {
  local source="$1/installed/plugins" live="$NEXUS_HOME_DIR/plugins" saved name changes
  [[ -d "$source" && ! -L "$source" && ! -L "$1/installed" &&
     -d "$live" && ! -L "$live" ]] || return 1
  changes="$(plugin_python "$source" "$live" "${program_entries[@]}" <<'PY'
def identity(path):
    if path.is_symlink():
        raise SystemExit(f"unexpected symlink: {path}")
    if not path.exists():
        return None
    if path.name == "registry.json" and path.is_file():
        return hashlib.sha256(path.read_bytes()).hexdigest()
    return tree_digest(path)

source, live = map(Path, sys.argv[1:3])
for name in sys.argv[3:]:
    if identity(source / name) != identity(live / name):
        print(name)
PY
)" || return 1
  [[ -n "$changes" ]] || return 0
  saved="$PROGRAM_BACKUP"
  if [[ -z "$saved" ]]; then
    saved="$(mktemp -d "$live/.switch.XXXXXXXX")" || return 1
  fi
  log_step saved_programs 0 "$saved"
  while IFS= read -r name; do
    [[ ! -L "$source/$name" && ! -L "$live/$name" ]] || return 1
    if [[ -e "$source/$name" ]]; then
      cp -a "$source/$name" "$saved/new" || return 1
    fi
    if [[ -e "$live/$name" ]]; then
      mv -T "$live/$name" "$saved/$name" || return 1
    fi
    if [[ -e "$saved/new" ]]; then
      mv -T "$saved/new" "$live/$name" || return 1
    fi
  done <<< "$changes"
  sync -f "$live"
}

generation_digest() {
  plugin_python "$1" <<'PY'
root = Path(sys.argv[1])
print(tree_digest(root / "runtime") + ":" + tree_digest(root / "installed" / "plugins"))
PY
}

select_generation() {
  python3 - "$CURRENT_LINK" "$1" <<'PY'
import os, sys
link, target = sys.argv[1:]
tmp = link + ".next." + str(os.getpid())
os.symlink(target, tmp)
os.replace(tmp, link)
os.fsync(os.open(os.path.dirname(link), os.O_DIRECTORY))
PY
}

# Keep an already-enabled managed `gateway` plugin record aligned with the target release's
# scripts/nexus-gateway.mjs and dist-gateway/headless.mjs path and SHA-256 digests so
# handle_binding::is_verified_standalone_gateway_candidate accepts plugin.db.capability_token
# on both upgrade and rollback (prevents Gateway staying stuck on "migrating" with -32015).
# Requires exact plugin key/id/manifest id == "gateway", state == "enabled", tier == "privileged",
# "gateway.remote" capability, and a managed path under STATE_ROOT (named "gateway") or
# NEXUS_HOME_DIR/plugins/gateway.
sync_gateway_plugin_registration() {
  local target_runtime="$1"
  local step_name="$2"
  local reg_path="${NEXUS_HOME_DIR}/plugins/registry.json"
  local gw_pkg="${target_runtime}/gateway"
  [[ -f "${reg_path}" && -d "${gw_pkg}" ]] || return 0

  local out=""
  if ! out="$(python3 - "${reg_path}" "${gw_pkg}" "${STATE_ROOT}" "${NEXUS_HOME_DIR}" "${LOGICAL_HOME:-$NEXUS_HOME_DIR}" <<'PY'
import hashlib, json, os, shutil, sys, tempfile, time
from pathlib import Path

reg_path = Path(sys.argv[1])
gw_pkg = Path(sys.argv[2]).resolve()
state_root = Path(sys.argv[3]).resolve()
nexus_home = Path(sys.argv[4]).resolve()
logical_home = Path(sys.argv[5])
plugins_gw_dir = logical_home / "plugins" / "gateway"

def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

if reg_path.is_symlink():
    raise SystemExit(f"ERROR: refusing symlinked {reg_path}")
reg = json.loads(reg_path.read_text(encoding="utf-8"))
plugins = reg.get("plugins") or {}
rec = plugins.get("gateway")
if not isinstance(rec, dict):
    print("SKIP:no exact 'gateway' plugin record")
    sys.exit(0)

rec_manifest = rec.get("manifest") or {}
caps = rec_manifest.get("capabilities") or []
if (
    rec.get("id") != "gateway"
    or rec_manifest.get("id") != "gateway"
    or rec.get("state") != "enabled"
    or rec_manifest.get("tier") != "privileged"
    or "gateway.remote" not in caps
):
    print("SKIP:gateway record is not an exact enabled privileged gateway.remote plugin")
    sys.exit(0)

existing_dir_raw = str(rec.get("installDir") or "")
if not existing_dir_raw:
    print("SKIP:gateway record missing installDir")
    sys.exit(0)
existing_dir_path = Path(existing_dir_raw)
if existing_dir_path.is_symlink():
    print(f"SKIP:refusing symlinked gateway installDir {existing_dir_path}")
    sys.exit(0)
existing_dir = existing_dir_path.resolve()
is_in_state_root = state_root in existing_dir.parents and existing_dir.name == "gateway"
is_plugins_copy = existing_dir == plugins_gw_dir.resolve()
if not (is_in_state_root or is_plugins_copy):
    print(f"SKIP:unmanaged gateway installDir {existing_dir}")
    sys.exit(0)

tpl_path = gw_pkg / "nexus-plugin.json"
if not tpl_path.is_file():
    tpl_path = gw_pkg / "nexus-plugin.json.template"
if not tpl_path.is_file():
    raise SystemExit(f"ERROR: missing gateway manifest template in {gw_pkg}")

manifest = json.loads(tpl_path.read_text(encoding="utf-8"))
if manifest.get("id") != "gateway":
    raise SystemExit(f"ERROR: gateway manifest template id={manifest.get('id')!r}, expected 'gateway'")
bin_rel = str(manifest.get("binary") or "scripts/nexus-gateway.mjs").replace("\\", "/")
headless_rel = "dist-gateway/headless.mjs"
bin_src = gw_pkg / bin_rel
headless_src = gw_pkg / headless_rel
for p in (bin_src, headless_src):
    if not p.is_file() or p.is_symlink():
        raise SystemExit(f"ERROR: missing or symlinked gateway file {p}")

staging_dir = None
backup_old = None
moved_in = False
try:
    if is_plugins_copy:
        raw_gw_dir = nexus_home / "plugins" / "gateway"
        if raw_gw_dir.is_symlink():
            raise SystemExit(f"ERROR: refusing symlinked {raw_gw_dir}")
        (nexus_home / "plugins").mkdir(parents=True, exist_ok=True)
        staging_dir = Path(tempfile.mkdtemp(dir=str(nexus_home / "plugins"), prefix=".gateway.staging."))
        for item in ("LICENSE", "package.json", "config", "dist-gateway", "scripts", "webconsole", "nexus-plugin.json.template"):
            src = gw_pkg / item
            dst = staging_dir / item
            if not src.exists():
                continue
            if src.is_dir():
                shutil.copytree(src, dst, symlinks=False)
            else:
                shutil.copy2(src, dst)
        target_dir = plugins_gw_dir
        files = {
            bin_rel: sha256_file(staging_dir / bin_rel),
            headless_rel: sha256_file(staging_dir / headless_rel),
        }
        manifest["files"] = files
        m_tmp_fd, m_tmp_path = tempfile.mkstemp(dir=str(staging_dir), prefix=".nexus-plugin.json.")
        try:
            with os.fdopen(m_tmp_fd, "w", encoding="utf-8") as mf:
                json.dump(manifest, mf, indent=2)
                mf.write("\n")
                mf.flush()
                os.fsync(mf.fileno())
            os.chmod(m_tmp_path, 0o600)
            os.replace(m_tmp_path, staging_dir / "nexus-plugin.json")
        except BaseException:
            if os.path.exists(m_tmp_path):
                os.unlink(m_tmp_path)
            raise
        if raw_gw_dir.exists():
            backup_old = nexus_home / "plugins" / f".gateway.prev.{os.getpid()}"
            if backup_old.exists():
                shutil.rmtree(backup_old)
            raw_gw_dir.rename(backup_old)
        staging_dir.rename(raw_gw_dir)
        staging_dir = None
        moved_in = True
    else:
        target_dir = gw_pkg
        files = {
            bin_rel: sha256_file(bin_src),
            headless_rel: sha256_file(headless_src),
        }
        manifest["files"] = files

    rec["installDir"] = str(target_dir)
    rec["manifest"] = manifest
    rec["updatedAt"] = int(time.time() * 1000)
    rec["lastFailure"] = None
    plugins["gateway"] = rec
    reg["plugins"] = plugins

    fd, tmp_path = tempfile.mkstemp(dir=str(reg_path.parent), prefix=".registry.json.")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(reg, f, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, reg_path)
        dir_fd = os.open(str(reg_path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except BaseException:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise
except BaseException:
    if staging_dir is not None and staging_dir.exists():
        shutil.rmtree(staging_dir, ignore_errors=True)
    if moved_in:
        raw_gw_dir = nexus_home / "plugins" / "gateway"
        if raw_gw_dir.exists() and not raw_gw_dir.is_symlink():
            shutil.rmtree(raw_gw_dir, ignore_errors=True)
    if backup_old is not None and backup_old.exists():
        raw_gw_dir = nexus_home / "plugins" / "gateway"
        if not raw_gw_dir.exists():
            backup_old.rename(raw_gw_dir)
    raise

if backup_old is not None and backup_old.exists():
    shutil.rmtree(backup_old)
print(f"UPDATED:gateway:dir={target_dir}:sha={files[bin_rel][:16]}")
PY
)"; then
    set_last_failure "${step_name}" "${out}"
    log_step "${step_name}" 1 "${out}"
    return 1
  fi
  log_step "${step_name}" 0 "${out}"
  return 0
}

# Upgrade or roll back already-enabled bundled plugins directly on disk while services are
# stopped, avoiding `nexus plugins upgrade/remove` calls that strict 0.3.10 checks refuse
# under a non-interactive installer shell parent (zero checks weakened or disabled).
# Keeps .prev directories until registry.json is atomically committed.
# Never removes a pact or lens copy unless:
#   1. custom-path check passes (installDir is empty or resolves to plugins/<pid>),
#   2. pre-switch-<pid>-absent existed before install,
#   3. pre-switch-<pid>-installer-installed proves this installer installed that exact copy,
#   4. its current binary/manifest digest still matches the installer marker (never modified/replaced).
sync_bundled_plugins_offline() {
  local target_runtime="$1"
  local step_name="$2"
  local is_rollback="${3:-0}"
  local reg_path="${NEXUS_HOME_DIR}/plugins/registry.json"
  [[ -f "${reg_path}" ]] || return 0

  local out=""
  if ! out="$(plugin_python "${reg_path}" "${target_runtime}" "${NEXUS_HOME_DIR}" "${RELEASE_DIR}" "${is_rollback}" "${LOGICAL_HOME:-$NEXUS_HOME_DIR}" "${KEPT_RECEIPT:-}" <<'PY'
import hashlib, json, os, shutil, sys, tempfile, time
from pathlib import Path

reg_path = Path(sys.argv[1])
target_runtime = Path(sys.argv[2]).resolve()
nexus_home = Path(sys.argv[3]).resolve()
release_dir = Path(sys.argv[4]).resolve()
is_rollback = sys.argv[5] == "1"
logical_home = Path(sys.argv[6])
receipt = sys.argv[7]
plugins_root = nexus_home / "plugins"
plugins_root.mkdir(parents=True, exist_ok=True)

def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

def verify_manifest_files(pkg_dir: Path, manifest: dict) -> None:
    files = manifest.get("files") or {}
    for rel, expected in files.items():
        if not isinstance(expected, str) or len(expected) != 64:
            continue
        p = pkg_dir / rel
        if not p.is_file() or p.is_symlink():
            raise SystemExit(f"ERROR: missing/symlinked plugin file {p}")
        actual = sha256_file(p)
        if actual.lower() != expected.lower():
            raise SystemExit(f"ERROR: SHA-256 mismatch for {p}: {actual} != {expected}")

if reg_path.is_symlink():
    raise SystemExit(f"ERROR: refusing symlinked {reg_path}")
reg = json.loads(reg_path.read_text(encoding="utf-8"))
plugins = reg.get("plugins") or {}
changed = []
now_ms = int(time.time() * 1000)

staged_items = []     # (pid, staging_dir, dst, manifest, rec_copy, record_marker)
prev_backups = []     # (dst, backup_old)
removed_backups = []  # (dst, backup_old)
pending_markers = []  # (pid, marker_doc)

plugin_order = ["proxy", "accounts", "mcp-hub", "pact-recorder", "identities", "pact", "lens"]
try:
    for pid in plugin_order:
        src = target_runtime / "plugins" / pid
        restore_backup = False
        if is_rollback and pid in ("lens", "pact") and not src.is_dir():
            backup = release_dir / f"pre-switch-{pid}-plugin"
            present = release_dir / f"pre-switch-{pid}-present"
            if present.is_file() and (backup / "nexus-plugin.json").is_file():
                src = backup
                restore_backup = True
        dst = plugins_root / pid
        expected_dst = (logical_home / "plugins" / pid).resolve()

        # Check custom-path ownership FIRST before any removal or replacement decision.
        rec = plugins.get(pid)
        if isinstance(rec, dict):
            existing_install = str(rec.get("installDir") or "")
            if existing_install and Path(existing_install).resolve() != expected_dst:
                changed.append(f"{pid}=skipped_custom_path")
                continue

        absent_marker = release_dir / f"pre-switch-{pid}-absent"
        owner_marker = release_dir / f"pre-switch-{pid}-installer-installed"
        want_remove = (
            is_rollback
            and pid in ("pact", "lens")
            and absent_marker.is_file()
            and not src.is_dir()
        )
        if want_remove or restore_backup:
            if not owner_marker.is_file() or owner_marker.is_symlink():
                changed.append(f"{pid}=kept_not_installer_owned")
                continue
            try:
                owner_doc = json.loads(owner_marker.read_text(encoding="utf-8"))
            except Exception:
                changed.append(f"{pid}=kept_unreadable_owner_marker")
                continue
            if not isinstance(owner_doc, dict):
                changed.append(f"{pid}=kept_unreadable_owner_marker")
                continue
            expected_manifest_sha = str(owner_doc.get("manifestSha256") or "")
            cur_manifest_path = dst / "nexus-plugin.json"
            if (owner_doc.get("plugin") != pid or not expected_manifest_sha
                    or not isinstance(rec, dict) or rec.get("id") != pid
                    or dst.is_symlink() or not dst.is_dir()
                    or owner_doc.get("treeSha256") != tree_digest(dst)):
                changed.append(f"{pid}=kept_modified_since_install")
                continue
            if not cur_manifest_path.is_file() or cur_manifest_path.is_symlink():
                changed.append(f"{pid}=kept_missing_manifest")
                continue
            if sha256_file(cur_manifest_path).lower() != expected_manifest_sha.lower():
                changed.append(f"{pid}=kept_modified_since_install")
                continue
        if want_remove:
            if pid in plugins:
                del plugins[pid]
                changed.append(f"{pid}=removed")
            if dst.is_dir():
                bak = plugins_root / f".{pid}.prev.{os.getpid()}"
                if bak.exists():
                    shutil.rmtree(bak)
                dst.rename(bak)
                removed_backups.append((dst, bak))
            continue

        if pid not in plugins:
            continue
        if not (src / "nexus-plugin.json").is_file():
            continue
        if dst.is_symlink():
            raise SystemExit(f"ERROR: refusing symlinked plugin dir {dst}")

        manifest_path = src / "nexus-plugin.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        verify_manifest_files(src, manifest)

        staging = Path(tempfile.mkdtemp(dir=str(plugins_root), prefix=f".{pid}.staging."))
        try:
            shutil.copytree(src, staging, dirs_exist_ok=True, symlinks=True)
            for root_d, _dirs, files in os.walk(staging):
                for fn in files:
                    fp = Path(root_d) / fn
                    if not restore_backup and not fp.is_symlink() and "/bin/" in str(fp).replace("\\", "/"):
                        fp.chmod(0o755)
            verify_manifest_files(staging, manifest)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise

        manifest_sha = sha256_file(staging / "nexus-plugin.json")
        record_marker = None
        if not is_rollback and pid in ("pact", "lens"):
            record_marker = {
                "plugin": pid,
                "version": manifest.get("version"),
                "manifestSha256": manifest_sha,
                "treeSha256": tree_digest(staging),
            }
        staged_items.append((pid, staging, dst, manifest, rec, record_marker))

    # Move all old directories to .prev (keeping them intact until registry.json commits)
    # and move staged replacements into place.
    for pid, staging, dst, manifest, rec, record_marker in staged_items:
        backup_old = plugins_root / f".{pid}.prev.{os.getpid()}"
        if dst.exists():
            if backup_old.exists():
                shutil.rmtree(backup_old)
            dst.rename(backup_old)
            prev_backups.append((dst, backup_old))
        staging.rename(dst)
        rec["installDir"] = str(logical_home / "plugins" / pid)
        rec["manifest"] = manifest
        rec["updatedAt"] = now_ms
        rec["lastFailure"] = None
        plugins[pid] = rec
        changed.append(f"{pid}={manifest.get('version', 'ok')}")
        if record_marker is not None:
            pending_markers.append((pid, record_marker))

    if any(not item.endswith(("=skipped_custom_path", "=kept_not_installer_owned", "=kept_unreadable_owner_marker", "=kept_missing_manifest", "=kept_modified_since_install", "=kept_symlink")) for item in changed):
        reg["plugins"] = plugins
        fd, tmp_path = tempfile.mkstemp(dir=str(reg_path.parent), prefix=".registry.json.")
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(reg, f, indent=2)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, reg_path)
            dir_fd = os.open(str(reg_path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    # Persist installer-ownership markers only after registry.json committed.
    for pid, mdoc in pending_markers:
        mpath = release_dir / f"pre-switch-{pid}-installer-installed"
        fd, tmp_m = tempfile.mkstemp(dir=str(release_dir), prefix=f".marker-{pid}.")
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(mdoc, fh, indent=2)
                fh.write("\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_m, mpath)
        except BaseException:
            if os.path.exists(tmp_m):
                os.unlink(tmp_m)
            raise
except BaseException:
    for _pid, staging, _dst, _m, _r, _rm in staged_items:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
    for dst, bak in reversed(removed_backups):
        if bak.exists() and not dst.exists():
            bak.rename(dst)
    for dst, bak in reversed(prev_backups):
        if dst.exists() and not dst.is_symlink():
            shutil.rmtree(dst, ignore_errors=True)
        if bak.exists():
            bak.rename(dst)
    raise

# Keep both bundled replacements even when we cannot prove ownership.
# These are the complete trees moved aside in the inactive candidate. The
# live copies are only displaced after the switch journal is durable.
kept = None
for dst, bak in prev_backups:
    if dst.name in ("lens", "pact") and (target_runtime / "plugins" / dst.name).is_dir():
        if kept is None:
            kept = Path(tempfile.mkdtemp(dir=release_dir, prefix="preserved-plugins-"))
        saved = kept / dst.name
        bak.rename(saved)
        if receipt and tree_digest(saved) != tree_digest(logical_home / "plugins" / dst.name):
            raise SystemExit(f"ERROR: incomplete preserved plugin at {saved}")
    else:
        shutil.rmtree(bak)
for _, bak in removed_backups:
    shutil.rmtree(bak)
if kept:
    if receipt:
        Path(receipt).write_text(str(kept), encoding="utf-8")
    changed.append(f"preserved={kept}")

print(",".join(changed) if changed else "none")
PY
)"; then
    set_last_failure "${step_name}" "${out}"
    log_step "${step_name}" 1 "${out}"
    return 1
  fi
  log_step "${step_name}" 0 "${out}"
  return 0
}

upgrade_bundled_plugin_with_retry() {
  local plugin_id="$1"
  local plugin_src="$2"
  local deadline="$3"
  local start_s="$4"
  local step_name="$5"
  local is_rollback="${6:-0}"
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"
  local remove_on_rollback=0

  if [[ "${is_rollback}" == "1" && "${plugin_id}" == "pact" && -f "${RELEASE_DIR}/pre-switch-pact-absent" ]]; then
    if plugin_present_in_home "pact"; then
      remove_on_rollback=1
    else
      return 0
    fi
  elif ! plugin_present_in_home "${plugin_id}" || [[ ! -d "${plugin_src}" ]]; then
    return 0
  fi
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    local dactive dsub _dpid
    IFS=$'\t' read -r dactive dsub _dpid < <(read_service_state nexus-daemon.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" ]]; then
      set_last_failure "${step_name}" "nexus-daemon.service failed before ${plugin_id} plugin upgrade"
      return 1
    fi

    local out=""
    if [[ "${remove_on_rollback}" == "1" ]]; then
      if out="$("${nexus_bin}" plugins remove "${plugin_id}" --yes --json 2>&1)"; then
        log_step "${step_name}" 0
        return 0
      fi
    elif out="$("${nexus_bin}" plugins upgrade "${plugin_id}" "${plugin_src}" --yes --json 2>&1)"; then
      log_step "${step_name}" 0
      return 0
    fi
    set_last_failure "${step_name}" "${out}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): ${step_name} — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 2
  done
}

upgrade_lens_plugin_with_retry() {
  local plugin_src="$1"
  local deadline="$2"
  local start_s="$3"
  local step_name="$4"
  local is_rollback="${5:-0}"
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"
  local backup_dir="${RELEASE_DIR}/pre-switch-lens-plugin"
  local absent_marker="${RELEASE_DIR}/pre-switch-lens-absent"
  local remove_on_rollback=0

  if [[ "${is_rollback}" == "1" ]]; then
    if [[ ! -d "${plugin_src}" ]]; then
      if [[ -f "${backup_dir}/nexus-plugin.json" ]]; then
        plugin_src="${backup_dir}"
      elif [[ -f "${absent_marker}" || ! -d "${backup_dir}" ]]; then
        if plugin_present_in_home "lens"; then
          remove_on_rollback=1
        else
          return 0
        fi
      else
        return 0
      fi
    fi
  else
    if [[ ! -d "${plugin_src}" ]]; then
      return 0
    fi
  fi

  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))
  while true; do
    local dactive dsub _dpid
    IFS=$'\t' read -r dactive dsub _dpid < <(read_service_state nexus-daemon.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" ]]; then
      set_last_failure "${step_name}" "nexus-daemon.service failed before lens plugin upgrade"
      return 1
    fi

    local out=""
    if [[ "${remove_on_rollback}" == "1" ]]; then
      if out="$("${nexus_bin}" plugins remove lens --yes --json 2>&1)"; then
        log_step "${step_name}" 0
        return 0
      fi
    elif [[ -d "${NEXUS_HOME_DIR}/plugins/lens" ]]; then
      if out="$("${nexus_bin}" plugins upgrade lens "${plugin_src}" --yes --json 2>&1)"; then
        log_step "${step_name}" 0
        return 0
      fi
    else
      if out="$("${nexus_bin}" plugins add "${plugin_src}" --yes --json 2>&1)"; then
        log_step "${step_name}" 0
        return 0
      fi
    fi
    set_last_failure "${step_name}" "${out}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): ${step_name} — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 2
  done
}

upgrade_accounts_plugin_with_retry() {
  local plugin_src="$1"
  local deadline="$2"
  local start_s="$3"
  local step_name="$4"
  if [[ ! -d "${NEXUS_HOME_DIR}/plugins/accounts" || ! -d "${plugin_src}" ]]; then
    return 0
  fi
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    local dactive dsub _dpid
    IFS=$'\t' read -r dactive dsub _dpid < <(read_service_state nexus-daemon.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" ]]; then
      set_last_failure "${step_name}" "nexus-daemon.service failed before accounts plugin upgrade"
      return 1
    fi

    local out=""
    if out="$("${nexus_bin}" plugins upgrade accounts "${plugin_src}" --yes --json 2>&1)"; then
      log_step "${step_name}" 0
      return 0
    fi
    set_last_failure "${step_name}" "${out}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): ${step_name} — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 2
  done
}

# Probe live MCP Hub socket (if present) and prove its peer PID matches the running service MainPID.
probe_mcp_hub_once() {
  local expected_pid="$1"
  local hub_sock="${NEXUS_HOME_DIR}/mcp-hub/hub.sock"
  python3 - "${hub_sock}" "${expected_pid}" <<'PY'
import os, socket, struct, sys

sock_path = sys.argv[1]
expected_pid = int(sys.argv[2])
if not os.path.exists(sock_path):
    print("waiting for mcp-hub/hub.sock")
    sys.exit(1)

s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.settimeout(2.0)
try:
    s.connect(sock_path)
    if expected_pid > 0 and hasattr(socket, "SO_PEERCRED"):
        ucred = s.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        peer_pid, _peer_uid, _peer_gid = struct.unpack("3i", ucred)
        if peer_pid != expected_pid:
            print(f"hub.sock belongs to pid {peer_pid}, expected new mcp-hub pid {expected_pid}")
            sys.exit(1)
    print("ok")
    sys.exit(0)
except Exception as exc:
    print(f"hub.sock connect failed: {type(exc).__name__}: {exc}")
    sys.exit(1)
finally:
    s.close()
PY
}

verify_mcp_hub_exe_matches() {
  local hpid="$1"
  local expected_dir="$2"
  local expected_plugin_bin="${expected_dir}/runtime/plugins/mcp-hub/bin/nexus-mcp-hub"
  local expected_top_bin="${expected_dir}/runtime/bin/nexus-mcp-hub"
  if [[ ! -r "/proc/${hpid}/exe" ]]; then
    echo "cannot read /proc/${hpid}/exe for mcp-hub pid ${hpid}"
    return 1
  fi
  local raw_link
  raw_link="$(readlink -- "/proc/${hpid}/exe" || true)"
  if [[ "${raw_link}" == *" (deleted)" ]]; then
    echo "mcp-hub pid ${hpid} is running a deleted binary (${raw_link})"
    return 1
  fi
  local hexe
  hexe="$(readlink -f -- "/proc/${hpid}/exe" || true)"
  if [[ "${hexe}" != "${expected_plugin_bin}" && "${hexe}" != "${expected_top_bin}" ]]; then
    echo "mcp-hub pid ${hpid} exe='${hexe}', expected '${expected_plugin_bin}' or '${expected_top_bin}'"
    return 1
  fi
  local expected_sha actual_sha
  expected_sha="$(sha256sum "${expected_plugin_bin}" | cut -d' ' -f1)"
  actual_sha="$(sha256sum "${hexe}" | cut -d' ' -f1)"
  if [[ "${actual_sha}" != "${expected_sha}" ]]; then
    echo "mcp-hub pid ${hpid} exe sha256=${actual_sha} != staged ${expected_sha}"
    return 1
  fi
  echo "${hexe}"
  return 0
}

wait_mcp_hub_ready() {
  if [[ "${MCP_HUB_WAS_ACTIVE}" != "1" ]]; then
    return 0
  fi
  local target_label="$1"
  local deadline="$2"
  local start_s="$3"
  local expected_dir
  expected_dir="$(readlink -f -- "${STATE_ROOT}/${target_label}")"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    local active sub hpid
    IFS=$'\t' read -r active sub hpid < <(read_service_state nexus-mcp-hub.service)
    if [[ "${active}" == "failed" || "${sub}" == "failed" ]]; then
      set_last_failure "mcp_hub_service" "nexus-mcp-hub.service failed (ActiveState=${active} SubState=${sub} MainPID=${hpid})"
      return 1
    fi

    local reason=""
    if [[ "${active}" != "active" ]]; then
      reason="nexus-mcp-hub.service state=${active}/${sub}"
    elif ! [[ "${hpid}" =~ ^[1-9][0-9]*$ ]]; then
      reason="nexus-mcp-hub.service active without valid MainPID (${hpid})"
    else
      local exe_out=""
      if exe_out="$(verify_mcp_hub_exe_matches "${hpid}" "${expected_dir}")"; then
        local sock_out=""
        if sock_out="$(probe_mcp_hub_once "${hpid}")"; then
          return 0
        fi
        reason="${sock_out}"
      else
        reason="${exe_out}"
      fi
    fi

    set_last_failure "mcp_hub_ready" "${reason}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): mcp_hub_ready — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 1
  done
}

upgrade_mcp_hub_plugin_with_retry() {
  local plugin_src="$1"
  local deadline="$2"
  local start_s="$3"
  local step_name="$4"
  if [[ ! -d "${NEXUS_HOME_DIR}/plugins/mcp-hub" || ! -d "${plugin_src}" ]]; then
    return 0
  fi
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    local dactive dsub _dpid
    IFS=$'\t' read -r dactive dsub _dpid < <(read_service_state nexus-daemon.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" ]]; then
      set_last_failure "${step_name}" "nexus-daemon.service failed before mcp-hub plugin upgrade"
      return 1
    fi

    local out=""
    if out="$("${nexus_bin}" plugins upgrade mcp-hub "${plugin_src}" --yes --json 2>&1)"; then
      log_step "${step_name}" 0
      return 0
    fi
    set_last_failure "${step_name}" "${out}"
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): ${step_name} — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 2
  done
}

verify_staged_runtime() {
  [[ -d "${STAGED_RUNTIME}" ]] || { echo "ERROR: missing staged runtime at ${STAGED_RUNTIME}" >&2; exit 1; }
  [[ -f "${STAGED_RUNTIME}/SHA256SUMS" ]] || { echo "ERROR: missing SHA256SUMS" >&2; exit 1; }
  [[ -x "${STAGED_RUNTIME}/bin/nexus" ]] || { echo "ERROR: missing executable bin/nexus" >&2; exit 1; }
  [[ -x "${STAGED_RUNTIME}/bin/nexus-mcp-hub" ]] || { echo "ERROR: missing executable bin/nexus-mcp-hub" >&2; exit 1; }
  [[ -x "${STAGED_RUNTIME}/plugins/mcp-hub/bin/nexus-mcp-hub" ]] || { echo "ERROR: missing executable plugins/mcp-hub/bin/nexus-mcp-hub" >&2; exit 1; }
  [[ -x "${STAGED_RUNTIME}/plugins/pact-recorder/bin/nexus-pact-recorder" ]] || { echo "ERROR: missing executable nexus-pact-recorder" >&2; exit 1; }
  [[ -f "${STAGED_RUNTIME}/plugins/proxy/package.json" && -f "${STAGED_RUNTIME}/plugins/proxy/nexus-plugin.json" ]] || { echo "ERROR: missing nexus-proxy package metadata" >&2; exit 1; }
  [[ -x "${STAGED_RUNTIME}/plugins/lens/bin/nexus-lens" ]] || { echo "ERROR: missing executable plugins/lens/bin/nexus-lens" >&2; exit 1; }
  (cd "${STAGED_RUNTIME}" && sha256sum --check --strict --quiet SHA256SUMS)
  python3 -I - "${STAGED_RUNTIME}" <<'VERIFY_MANIFESTS'
import hashlib, json, sys
from pathlib import Path
stage = Path(sys.argv[1])
for mpath in sorted((stage / "plugins").glob("*/nexus-plugin.json")):
    pdir = mpath.parent
    m = json.loads(mpath.read_text())
    files_map = m.get("files") or {}
    if not files_map:
        print(f"ERROR: {mpath} has empty files map", file=sys.stderr)
        sys.exit(1)
    for rel, expected in files_map.items():
        fpath = pdir / rel
        if not fpath.is_file():
            print(f"ERROR: {mpath} lists missing file {rel}", file=sys.stderr)
            sys.exit(1)
        actual = hashlib.sha256(fpath.read_bytes()).hexdigest()
        if actual != expected:
            print(f"ERROR: {mpath} checksum mismatch for {rel}: manifest={expected} actual={actual}", file=sys.stderr)
            sys.exit(1)
VERIFY_MANIFESTS
  local ver
  ver="$("${STAGED_RUNTIME}/bin/nexus" --version)"
  [[ "${ver}" == "nexus ${NEXUS_VERSION}" ]] || { echo "ERROR: expected 'nexus ${NEXUS_VERSION}', got '${ver}'" >&2; exit 1; }
  [[ -f "${STAGED_RUNTIME}/plugins/known-bundled-digests.json" ]] || { echo "ERROR: missing plugins/known-bundled-digests.json" >&2; exit 1; }
  grep -q 'chosen_at' "${STAGED_RUNTIME}/gateway/dist-gateway/headless.mjs" || { echo "ERROR: headless.mjs missing chosen_at migration" >&2; exit 1; }
  grep -q '"version": "'"${GATEWAY_PLUGIN_VERSION}"'"' "${STAGED_RUNTIME}/gateway/nexus-plugin.json.template" || { echo "ERROR: gateway manifest template missing ${GATEWAY_PLUGIN_VERSION} version" >&2; exit 1; }
  grep -q "${EXPECTED_GW_TABLE}" "${STAGED_RUNTIME}/gateway/nexus-plugin.json.template" || { echo "ERROR: gateway manifest template missing ${EXPECTED_GW_TABLE}" >&2; exit 1; }
  grep -q 'liveTextPreview' "${STAGED_RUNTIME}/gateway/dist-gateway/headless.mjs" \
    || { echo "ERROR: headless.mjs missing liveTextPreview surface" >&2; exit 1; }
  grep -q 'harnessModels' "${STAGED_RUNTIME}/gateway/dist-gateway/headless.mjs" \
    || { echo "ERROR: headless.mjs missing harnessModels surface" >&2; exit 1; }
  grep -q 'accounts/opencode/keys' "${STAGED_RUNTIME}/gateway/dist-gateway/headless.mjs" \
    || { echo "ERROR: headless.mjs missing OpenCode BYOK key routes" >&2; exit 1; }
  grep -q 'serverNoContextTakeover' "${STAGED_RUNTIME}/gateway/dist-gateway/headless.mjs" \
    || { echo "ERROR: headless.mjs missing Lens permessage-deflate hotfix" >&2; exit 1; }
  local proxy_bin_entry
  proxy_bin_entry="$(python3 -I - "${STAGED_RUNTIME}" <<'VERIFY_PROXY_ENTRY'
import json, os, sys
from pathlib import Path

def normalize_proxy_rel(raw: str) -> str:
    if (
        not isinstance(raw, str)
        or not raw
        or len(raw) > 4096
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw)
        or raw.startswith(("/", "\\"))
        or (len(raw) >= 2 and raw[0].isascii() and raw[0].isalpha() and raw[1] == ":")
    ):
        raise ValueError(f"invalid relative proxy package path: {raw!r}")
    parts = []
    saw_real = False
    for segment in raw.replace("\\", "/").split("/"):
        if segment == "." and not saw_real:
            continue
        if segment in ("", ".", ".."):
            raise ValueError(f"invalid relative proxy package path: {raw!r}")
        saw_real = True
        parts.append(segment)
    if not parts:
        raise ValueError(f"invalid relative proxy package path: {raw!r}")
    return "/".join(parts)

proxy_dir = Path(sys.argv[1]) / "plugins" / "proxy"
pkg = json.loads((proxy_dir / "package.json").read_text())
manifest = json.loads((proxy_dir / "nexus-plugin.json").read_text())
pkg_bin = (pkg.get("bin") or {}).get("nexus-proxy")
manifest_bin = manifest.get("binary")
files_map = manifest.get("files") or {}
try:
    pkg_norm = normalize_proxy_rel(pkg_bin)
    manifest_norm = normalize_proxy_rel(manifest_bin)
except ValueError as exc:
    print(f"ERROR: {exc}", file=sys.stderr)
    sys.exit(1)
if pkg_norm not in ("bin/nexus-proxy", "bin/nexus-proxy.mjs"):
    print(f"ERROR: unexpected proxy entry {pkg_norm!r} (expected 'bin/nexus-proxy' or 'bin/nexus-proxy.mjs')", file=sys.stderr)
    sys.exit(1)
if pkg_norm != manifest_norm:
    print(f"ERROR: proxy entry mismatch: package.json={pkg_norm} nexus-plugin.json={manifest_norm}", file=sys.stderr)
    sys.exit(1)
if pkg_norm not in files_map:
    print(f"ERROR: declared proxy entry {pkg_norm!r} is missing from nexus-plugin.json files", file=sys.stderr)
    sys.exit(1)
entry_path = (proxy_dir / pkg_norm).resolve()
if not entry_path.is_file() or proxy_dir.resolve() not in entry_path.parents:
    print(f"ERROR: declared proxy entry missing or escapes package dir: {pkg_norm}", file=sys.stderr)
    sys.exit(1)
if pkg_norm.endswith(".mjs"):
    if not (proxy_dir / "src" / "model-http.mjs").is_file():
        print("ERROR: JS proxy entry declared, but src/model-http.mjs is missing", file=sys.stderr)
        sys.exit(1)
elif not os.access(entry_path, os.X_OK):
    print(f"ERROR: declared native proxy binary is not executable: {pkg_norm}", file=sys.stderr)
    sys.exit(1)
print(pkg_norm)
VERIFY_PROXY_ENTRY
  )"
  if [[ "${proxy_bin_entry}" == *.mjs ]]; then
    grep -q 'text_preview' "${STAGED_RUNTIME}/plugins/proxy/src/model-http.mjs" \
      || { echo "ERROR: nexus-proxy missing live text preview tap" >&2; exit 1; }
  fi
}

verify_post_switch_once() {
  local target_label="$1"
  local expected_dir
  expected_dir="$(readlink -f -- "${STATE_ROOT}/${target_label}")"
  local nexus_bin="${CURRENT_LINK}/runtime/bin/nexus"

  local actual_cur
  actual_cur="$(readlink -f -- "${CURRENT_LINK}")"
  if [[ "${actual_cur}" != "${expected_dir}" ]]; then
    set_last_failure "current_symlink" "current points to '${actual_cur}', expected '${expected_dir}'"
    return 1
  fi

  local dactive dsub dpid
  IFS=$'\t' read -r dactive dsub dpid < <(read_service_state nexus-daemon.service)
  if [[ "${dactive}" != "active" ]] || ! [[ "${dpid}" =~ ^[1-9][0-9]*$ ]]; then
    set_last_failure "daemon_service" "nexus-daemon.service ActiveState=${dactive} SubState=${dsub} MainPID=${dpid}"
    return 1
  fi
  if [[ -r "/proc/${dpid}/exe" ]]; then
    local dexe
    dexe="$(readlink -f -- "/proc/${dpid}/exe" || true)"
    if [[ "${dexe}" != "${actual_cur}/runtime/bin/nexus" ]]; then
      set_last_failure "daemon_exe" "daemon pid ${dpid} exe='${dexe}', expected '${actual_cur}/runtime/bin/nexus'"
      return 1
    fi
  fi
  local ipc_out=""
  if ! ipc_out="$(probe_daemon_ipc_once "${dpid}")"; then
    set_last_failure "daemon_ipc" "${ipc_out}"
    return 1
  fi
  DAEMON_BOOT_ID="${ipc_out}"

  local gactive gsub gpid
  IFS=$'\t' read -r gactive gsub gpid < <(read_service_state nexus-gateway.service)
  if [[ "${gactive}" != "active" ]] || ! [[ "${gpid}" =~ ^[1-9][0-9]*$ ]]; then
    set_last_failure "gateway_service" "nexus-gateway.service ActiveState=${gactive} SubState=${gsub} MainPID=${gpid}"
    return 1
  fi
  if [[ -r "/proc/${gpid}/cmdline" ]]; then
    local gcmd
    gcmd="$(tr '\0' ' ' < "/proc/${gpid}/cmdline" || true)"
    if [[ "${gcmd}" != *"${actual_cur}"* && "${gcmd}" != *"${CURRENT_LINK}"* ]]; then
      set_last_failure "gateway_cmdline" "gateway pid ${gpid} cmdline does not reference '${actual_cur}' or '${CURRENT_LINK}'"
      return 1
    fi
  fi
  local health_out=""
  if ! health_out="$(probe_gateway_health_once "${DAEMON_BOOT_ID}")"; then
    set_last_failure "gateway_health" "${health_out}"
    return 1
  fi

  local hub_summary="inactive"
  if [[ "${MCP_HUB_WAS_ACTIVE}" == "1" ]]; then
    local hactive hsub hpid
    IFS=$'\t' read -r hactive hsub hpid < <(read_service_state nexus-mcp-hub.service)
    if [[ "${hactive}" != "active" ]] || ! [[ "${hpid}" =~ ^[1-9][0-9]*$ ]]; then
      set_last_failure "mcp_hub_service" "nexus-mcp-hub.service ActiveState=${hactive} SubState=${hsub} MainPID=${hpid}"
      return 1
    fi
    local hexe_out=""
    if ! hexe_out="$(verify_mcp_hub_exe_matches "${hpid}" "${actual_cur}")"; then
      set_last_failure "mcp_hub_exe" "${hexe_out}"
      return 1
    fi
    local hsock_out=""
    if ! hsock_out="$(probe_mcp_hub_once "${hpid}")"; then
      set_last_failure "mcp_hub_sock" "${hsock_out}"
      return 1
    fi
    hub_summary="pid=${hpid} exe=${hexe_out}"
  fi

  local reg_summary=""
  if ! reg_summary="$(python3 - "${NEXUS_HOME_DIR}" <<'PY'
import hashlib, json, sqlite3, sys
from pathlib import Path

home = Path(sys.argv[1])
reg_path = home / "plugins" / "registry.json"
summary = []
if reg_path.is_file():
    reg = json.loads(reg_path.read_text(encoding="utf-8"))
    for pid, rec in sorted((reg.get("plugins") or {}).items()):
        state = rec.get("state")
        if state == "enabled":
            m = rec.get("manifest") or {}
            inst = Path(rec.get("installDir") or "")
            bin_rel = m.get("binary")
            if bin_rel:
                expected = (m.get("files") or {}).get(bin_rel)
                if isinstance(expected, str) and len(expected) == 64:
                    p = inst / bin_rel
                    if not p.is_file():
                        raise SystemExit(f"enabled plugin {pid} missing {p}")
                    h = hashlib.sha256(p.read_bytes()).hexdigest()
                    if h.lower() != expected.lower():
                        raise SystemExit(f"enabled plugin {pid} hash mismatch for {p}")
        summary.append(f"{pid}={state}")

for db_rel in ("nexus.db", "accounts/registry.sqlite3"):
    dbp = home / db_rel
    if dbp.is_file():
        conn = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True, timeout=5.0)
        try:
            row = conn.execute("PRAGMA quick_check").fetchone()
            if not row or row[0] != "ok":
                raise SystemExit(f"{db_rel} quick_check failed: {row}")
        finally:
            conn.close()
print(", ".join(summary) if summary else "ok")
PY
)"; then
    set_last_failure "offline_plugin_and_db_verify" "${reg_summary}"
    return 1
  fi

  echo "--- Post-switch verification (${target_label}) ---"
  echo "  binary:   $("${nexus_bin}" --version)"
  echo "  health:   ok"
  echo "  services: daemon(pid=${dpid}) + gateway(pid=${gpid}) + mcp-hub(${hub_summary}) verified on ${target_label}"
  echo "  plugins:  ${reg_summary}"
  echo "  note:     optional interactive check: nexus plugins list && nexus agents list && nexus accounts list"
  return 0
}

verify_post_switch_with_retry() {
  local target_label="$1"
  local deadline="$2"
  local start_s="$3"
  local last_progress=$((SECONDS - PROGRESS_INTERVAL_SECS))

  while true; do
    if verify_post_switch_once "${target_label}"; then
      return 0
    fi
    local dactive dsub _dpid gactive gsub _gpid
    IFS=$'\t' read -r dactive dsub _dpid < <(read_service_state nexus-daemon.service)
    IFS=$'\t' read -r gactive gsub _gpid < <(read_service_state nexus-gateway.service)
    if [[ "${dactive}" == "failed" || "${dsub}" == "failed" || "${gactive}" == "failed" || "${gsub}" == "failed" ]]; then
      return 1
    fi
    if (( SECONDS >= deadline )); then
      return 1
    fi
    if (( SECONDS - last_progress >= PROGRESS_INTERVAL_SECS )); then
      local elapsed=$((SECONDS - start_s))
      echo "  waiting (${elapsed}s/${WAIT_TIMEOUT_SECS}s): ${LAST_FAIL_CHECK} — ${LAST_FAIL_DETAIL}"
      last_progress=${SECONDS}
    fi
    sleep 2
  done
}

wait_gateway_migration_ready() {
  local target_label="$1"
  # Avoid plugin.db.capability_token from a non-interactive installer shell parent;
  # wait_gateway_health strictly verifies /api/v1/health status == "ok" (never "migrating").
  log_step "gateway_migration_ready:${target_label}:DEFERRED_TO_HEALTH" 0
  return 0
}

start_and_wait_stack() {
  local target_label="$1"
  local deadline="$2"
  local start_s="$3"

  if ! systemctl --user start nexus-daemon.service; then
    set_last_failure "daemon_start" "systemctl --user start nexus-daemon.service returned non-zero"
    return 1
  fi
  wait_daemon_ready "${target_label}" "${deadline}" "${start_s}" || return 1

  if [[ "${MCP_HUB_WAS_ACTIVE}" == "1" ]]; then
    if ! systemctl --user start --no-block nexus-mcp-hub.service; then
      set_last_failure "mcp_hub_start" "systemctl --user start --no-block nexus-mcp-hub.service returned non-zero"
      return 1
    fi
    wait_mcp_hub_ready "${target_label}" "${deadline}" "${start_s}" || return 1
  fi

  wait_gateway_migration_ready "${target_label}" "${deadline}" "${start_s}" || return 1

  if ! systemctl --user start --no-block nexus-gateway.service; then
    set_last_failure "gateway_start" "systemctl --user start --no-block nexus-gateway.service returned non-zero"
    return 1
  fi
  wait_gateway_health "${target_label}" "${deadline}" "${start_s}" || return 1
  return 0
}

show_status() {
  local cur="(unset)"
  if [[ -L "${CURRENT_LINK}" ]]; then
    cur="$(readlink -f -- "${CURRENT_LINK}" || true)"
  fi
  echo "current:  ${cur}"
  echo "target:   ${RELEASE_DIR}"
  echo "rollback: ${ROLLBACK_DIR}"
  echo "health:   ${HEALTH_URL}"
  systemctl --user is-active nexus-daemon.service nexus-gateway.service nexus-mcp-hub.service 2>/dev/null || true
}

# The Gateway locks its batch journal exclusively while running. Inspect
# segments and journal only after stop. During replay poll just the durable
# consumer cursor against the stopped high water mark, then inspect again.
recording_progress() {
  python3 - "$NEXUS_HOME_DIR/nexus.db" "$1" "${2:-}" "$JOURNAL_FILE.recording" <<'PY'
import contextlib, json, os, re, sqlite3, sys, tempfile
from pathlib import Path

db, root = map(Path, sys.argv[1:3])
consumer = "pact-recorder"
def reader(path):
    if path.is_symlink() or not path.is_file():
        raise SystemExit(f"Missing or linked recording database: {path}")
    return contextlib.closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=2))

def pact_lane(key):
    # Same selector as isPactRecordingLaneKey. Projection and push share these files.
    if not key.startswith("["):
        return False
    lane = json.loads(key)
    return isinstance(lane, list) and len(lane) == 2 and all(isinstance(v, str) and v for v in lane)

marker = Path(sys.argv[4])
if marker.is_symlink():
    raise SystemExit("Unexpected recording journal link")
saved = json.loads(marker.read_text()) if marker.exists() else None
poll = sys.argv[3] == "poll"
if poll and not saved:
    raise SystemExit("Missing recording replay targets")
highs = {}
unsettled = 0
if not poll:
    for path in root.glob("gateway-cache-*.sqlite"):
        match = re.fullmatch(r"gateway-cache-([0-9a-f]{16})-[0-9]{6}\.sqlite", path.name)
        if not match:
            raise SystemExit(f"Unknown recording segment: {path}")
        epoch = match[1]
        with reader(path) as chunk:
            for lane, last in chunk.execute("SELECT lane_key, max(seq) FROM events GROUP BY lane_key"):
                if pact_lane(lane):
                    highs[epoch] = max(highs.get(epoch, 0), last)
    with reader(root / "stream.db") as stream:
        for epoch, last, status in stream.execute(
            "SELECT epoch,last_seq,status FROM gateway_hotcache_batch_journal WHERE consumer_id=?", (consumer,)
        ):
            highs[epoch] = max(highs.get(epoch, 0), last)
            unsettled += status != "settled"
        gaps = stream.execute("SELECT count(*) FROM gateway_hotcache_pending_gaps WHERE consumer_id=?", (consumer,)).fetchone()[0]
        if gaps:
            raise SystemExit(f"Recording has {gaps} unresolved journal gaps. Refusing release switch.")

if not highs and not saved:
    sys.exit(0)
with reader(db) as core:
    core.execute("BEGIN")
    cursor = core.execute("SELECT epoch,last_seq FROM gateway_hotcache_cursors WHERE consumer_id=?", (consumer,)).fetchone()
    gaps = {row[0] for row in core.execute("SELECT id FROM gateway_hotcache_gaps WHERE consumer_id=?", (consumer,))}
epoch, seq = cursor or ("", 0)
if saved:
    # Roll-off can advance last_seq without recording any of the lost rows.
    if gaps.difference(saved["gaps"]):
        raise SystemExit("New durable PACT recording gap during replay. Refusing release switch.")
    for key, last in saved["highs"].items():
        if not poll and highs.get(key, 0) < last and (key != epoch or seq < last):
            raise SystemExit("Accepted recording rows disappeared before their cursor caught up.")
        highs[key] = max(highs.get(key, 0), last)
behind = unsettled or any(key != epoch or last > seq for key,last in highs.items())
if not poll:
    # Keep the original evidence through retries and interrupted installer runs.
    if behind:
        fd, tmp = tempfile.mkstemp(dir=marker.parent)
        with os.fdopen(fd, "w") as out:
            json.dump({"highs": highs, "gaps": saved["gaps"] if saved else sorted(gaps)}, out)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, marker)
    elif saved:
        marker.unlink()
    if behind or saved:
        os.fsync(os.open(marker.parent, os.O_DIRECTORY))
if behind:
    print(f"Recording cursor {epoch or 'missing'}/{seq}, accepted {highs}, unsettled batches {unsettled}", file=sys.stderr)
    print("pending")
PY
}

drain_recordings() {
  local label="${1##*/}" cache="${NEXUS_HOTCACHE_ROOT:-$NEXUS_HOME_DIR/gateway/hotcache}"
  [[ -e "$cache" || -L "$cache" || -e "$JOURNAL_FILE.recording" || -L "$JOURNAL_FILE.recording" ]] || return 0
  if [[ ! -d "$cache" || -L "$cache" ]]; then
    echo "Cannot verify pending recordings: cache missing or linked at $cache" >&2
    return 1
  fi
  local pending remaining attempt start deadline
  pending="$(recording_progress "$cache")" || return 1
  [[ -n "$pending" ]] || return 0
  for attempt in 1 2 3; do
    start=$SECONDS
    deadline=$((start + 180))
    log_step recording_replay 0 "$label attempt $attempt/3, up to 180s"
    start_and_wait_stack "$label" "$deadline" "$start" || return 1
    while (( SECONDS < deadline )); do
      remaining="$(recording_progress "$cache" poll)" || break
      [[ -n "$remaining" ]] || break
      echo "Waiting for recorded turns ($((SECONDS - start))/180s, attempt $attempt/3)"
      sleep 2
    done
    stop_services_and_confirm_stopped 0 recording_recheck || return 1
    pending="$(recording_progress "$cache")" || return 1
    if [[ -z "$pending" ]]; then
      log_step recording_caught_up 0 "$label attempt $attempt"
      return 0
    fi
  done
  echo "Recording is still pending after three attempts, so the installer will keep $label." >&2
  return 1
}

# Inspect the same sources before shutdown and again once writers have stopped.
backup_inventory() {
  local copies="$1"
  backup_files=(\
    "nexus.db" "nexus.db-wal" "nexus.db-shm" \
    "transport.db" "transport.db-wal" "transport.db-shm" \
    "gateway.db" "gateway.db-wal" "gateway.db-shm" \
    "accounts/registry.sqlite3" "accounts/registry.sqlite3-wal" "accounts/registry.sqlite3-shm" \
    "lens-bridge/lens.db" "lens-bridge/lens.db-wal" "lens-bridge/lens.db-shm" \
    "plugins/registry.json")
  # Also copy .pact files from default recordings, configured [recording].root, pact/, and top-level home.
  local custom_rec_root=""
  if [[ -f "${NEXUS_HOME_DIR}/nexus.toml" ]]; then
    custom_rec_root="$(python3 - "${NEXUS_HOME_DIR}/nexus.toml" <<'PY' 2>/dev/null || true
import sys
try:
    import tomllib
except ModuleNotFoundError:
    try:
        import tomli as tomllib
    except ModuleNotFoundError:
        sys.exit(0)
try:
    doc = tomllib.loads(open(sys.argv[1], "r", encoding="utf-8").read())
    r = (doc.get("recording") or {}).get("root")
    if isinstance(r, str) and r.startswith("/"):
        print(r)
except Exception:
    pass
PY
)"
  fi

  if [[ -z "${custom_rec_root}" && -n "${PRE_SWITCH_RECORDING_ROOT:-}" ]]; then
    custom_rec_root="${PRE_SWITCH_RECORDING_ROOT}"
  fi

  pact_roots=("${NEXUS_HOME_DIR}/recordings" "${NEXUS_HOME_DIR}/pact")
  if [[ -n "${custom_rec_root}" && -d "${custom_rec_root}" ]]; then
    local norm_custom norm_def
    norm_custom="$(readlink -f -- "${custom_rec_root}" 2>/dev/null || echo "${custom_rec_root}")"
    norm_def="$(readlink -f -- "${NEXUS_HOME_DIR}/recordings" 2>/dev/null || echo "${NEXUS_HOME_DIR}/recordings")"
    if [[ "${norm_custom}" != "${norm_def}" ]]; then
      pact_roots+=("${custom_rec_root}")
    fi
  fi

  local rel root totals
  totals="$({
    for rel in "${backup_files[@]}"; do
      if [[ -f "$NEXUS_HOME_DIR/$rel" ]]; then
        stat -Lc 'data %s' -- "$NEXUS_HOME_DIR/$rel" || exit 1
      fi
    done
    if [[ -d "$cache" ]]; then
      find "$cache" -type f -printf 'data %s\n' || exit 1
    fi
    for root in "${pact_roots[@]}"; do
      [[ -d "$root" ]] || continue
      find "$root" -type f -name '*.pact' -printf 'chat %s\n' || exit 1
    done
    find "$NEXUS_HOME_DIR" -maxdepth 1 -type f -name '*.pact' -printf 'chat %s\n'
  } | python3 -c '
import os, sys
fs = os.statvfs(sys.argv[1])
block = fs.f_frsize
free = fs.f_bavail * block
needed = chats = count = 0
for line in sys.stdin:
    kind, size = line.split()
    size = int(size)
    needed += ((size + block - 1) // block) * block
    if kind == "chat":
        count += 1
        chats += size
def label(n):
    return f"{n / 1e9:.1f} GB" if n >= 100000000 else f"{n:,} bytes"
needed *= int(sys.argv[2])
if needed > free:
    sys.exit(f"ERROR: Backup needs {needed:,} bytes but only {free:,} bytes are available in {sys.argv[1]}.")
print(count, label(chats))
' "$RELEASE_DIR" "$copies")" || return 1
  read -r chat_count chat_size <<< "$totals"
}

check_backup_space() {
  local -a backup_files pact_roots
  local chat_count chat_size cache="${NEXUS_HOTCACHE_ROOT:-$NEXUS_HOME_DIR/gateway/hotcache}"
  backup_inventory "$1"
}

backup_pre_switch_state() {
  local -a backup_files pact_roots
  local chat_count chat_size cache="${NEXUS_HOTCACHE_ROOT:-$NEXUS_HOME_DIR/gateway/hotcache}"
  local prefix="${1:-pre-switch-backup}" copies=2
  if [[ "$prefix" == pre-recovery-backup ]]; then copies=1; fi
  backup_inventory "$copies" || return 1
  local stamp
  stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  local bdir="${RELEASE_DIR}/${prefix}-${stamp}"
  if [[ -e "${bdir}" ]]; then
    bdir="${bdir}.$$"
  fi
  mkdir -p "${bdir}" || return $?
  chmod 700 "${bdir}" || return $?

  local start_ns end_ns elapsed_s
  start_ns="$(date +%s%N 2>/dev/null || echo 0)"
  local copied=0
  local total_bytes=0
  local rel=""
  local dst_dir=""
  local fsize=0
  for rel in "${backup_files[@]}"; do
    if [[ -f "${NEXUS_HOME_DIR}/${rel}" ]]; then
      dst_dir="$(dirname -- "${bdir}/${rel}")"
      mkdir -p "${dst_dir}" || return $?
      chmod 700 "${dst_dir}" || return $?
      cp -p -- "${NEXUS_HOME_DIR}/${rel}" "${bdir}/${rel}" || return $?
      chmod 600 "${bdir}/${rel}" || return $?
      fsize="$(stat -c '%s' -- "${bdir}/${rel}" 2>/dev/null || echo 0)"
      total_bytes=$((total_bytes + fsize))
      copied=$((copied + 1))
    fi
  done


  # Check each producer before consuming its NUL-delimited list. Process
  # substitution would hide a failed scan even after it emitted every file.
  local listing="$bdir/.backup-list"
  if [[ -e "$cache" || -L "$cache" ]]; then
    [[ -d "$cache" && ! -L "$cache" ]] || return 1
    mkdir -m700 "$bdir/gateway" || return 1
    cp -a -- "$cache" "$bdir/gateway/hotcache" || return 1
    find "$bdir/gateway/hotcache" -type f -printf '%s\0' > "$listing" || return 1
    while IFS= read -r -d '' fsize; do
      total_bytes=$((total_bytes + fsize))
      copied=$((copied + 1))
    done < "$listing"
    sync -f "$bdir" || return 1
  fi

  local chat_start=$SECONDS chat_done=0
  if (( chat_count )); then
    echo "Backing up $chat_size of chats ($chat_count files)"
  fi
  local pfile="" pbase="" pact_rel="" sub_label=""
  for pbase in "${pact_roots[@]}"; do
    [[ -d "${pbase}" ]] || continue
    if [[ "${pbase}" == "${NEXUS_HOME_DIR}/recordings" ]]; then
      sub_label="recordings"
    elif [[ "${pbase}" == "${NEXUS_HOME_DIR}/pact" ]]; then
      sub_label="pact"
    else
      sub_label="recording-root"
    fi
    find "$pbase" -type f -name '*.pact' -print0 > "$listing" || return 1
    while IFS= read -r -d '' pfile; do
      pact_rel="${pfile#${pbase}/}"
      dst_dir="$(dirname -- "${bdir}/${sub_label}/${pact_rel}")"
      mkdir -p "${dst_dir}" || return $?
      chmod 700 "${dst_dir}" || return $?
      cp -p -- "${pfile}" "${bdir}/${sub_label}/${pact_rel}" || return $?
      chmod 600 "${bdir}/${sub_label}/${pact_rel}" || return $?
      fsize="$(stat -c '%s' -- "${bdir}/${sub_label}/${pact_rel}" 2>/dev/null || echo 0)"
      total_bytes=$((total_bytes + fsize))
      copied=$((copied + 1))
      chat_done=$((chat_done + 1))
      echo "  Chat files copied: $chat_done/$chat_count"
    done < "$listing"
  done

  find "$NEXUS_HOME_DIR" -maxdepth 1 -type f -name '*.pact' -print0 > "$listing" || return 1
  while IFS= read -r -d '' pfile; do
    pact_rel="${pfile##*/}"
    cp -p -- "${pfile}" "${bdir}/${pact_rel}" || return $?
    chmod 600 "${bdir}/${pact_rel}" || return $?
    fsize="$(stat -c '%s' -- "${bdir}/${pact_rel}" 2>/dev/null || echo 0)"
    total_bytes=$((total_bytes + fsize))
    copied=$((copied + 1))
    chat_done=$((chat_done + 1))
    echo "  Chat files copied: $chat_done/$chat_count"
  done < "$listing"
  rm -- "$listing" || return 1

  if (( chat_done != chat_count )); then
    echo "ERROR: Copied $chat_done chat files, expected $chat_count. Backup incomplete." >&2
    return 1
  fi

  if (( chat_done )); then
    echo "Chat backup copied in $((SECONDS - chat_start))s. Writing checksums..."
  fi
  if [[ -f "${NEXUS_HOME_DIR}/nexus.db" && ! -f "${bdir}/nexus.db" ]]; then
    echo "ERROR: failed to back up ${NEXUS_HOME_DIR}/nexus.db" >&2
    return 1
  fi

  if (( copied > 0 )); then
    (cd "${bdir}" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS) || return $?
    chmod 600 "${bdir}/SHA256SUMS" || return $?
  fi
  end_ns="$(date +%s%N 2>/dev/null || echo 0)"
  local human_size=""
  human_size="$(python3 - "${total_bytes}" "${start_ns}" "${end_ns}" <<'PY'
import sys
b = int(sys.argv[1])
s, e = int(sys.argv[2]), int(sys.argv[3])
if b >= 1024 ** 3:
    sz = f"{b / (1024 ** 3):.2f} GiB"
elif b >= 1024 ** 2:
    sz = f"{b / (1024 ** 2):.2f} MiB"
elif b >= 1024:
    sz = f"{b / 1024:.1f} KiB"
else:
    sz = f"{b} B"
dur = f"{max(0.0, (e - s) / 1e9):.2f}s" if s > 0 and e >= s else "n/a"
print(f"{sz}\t{dur}")
PY
)"
  local size_label="" dur_label=""
  IFS=$'\t' read -r size_label dur_label <<< "${human_size}"
  echo "  pre-switch backup: ${bdir} (${copied} file(s), ${size_label}, ${dur_label}; existing backups preserved; not auto-restored on --rollback)"
  log_step "pre_switch_backup:files=${copied}:bytes=${total_bytes}:duration=${dur_label}:dir=$(basename -- "${bdir}")" 0
}

do_dry_run() {
  verify_staged_runtime
  [[ -d "${ROLLBACK_DIR}/runtime" ]] || { echo "ERROR: rollback target ${ROLLBACK_DIR}/runtime not found" >&2; exit 1; }
  preflight_recording_roots || exit 1
  echo "DRY-RUN OK:"
  echo "  staged:   ${STAGED_RUNTIME} (SHA256SUMS + nexus ${NEXUS_VERSION} + lens-bridge + gateway ${GATEWAY_PLUGIN_VERSION} + proxy + pact-recorder verified)"
  echo "  install:  ${RELEASE_DIR}"
  echo "  rollback: ${ROLLBACK_DIR} (preserved untouched)"
  echo "  commit:   ${SOURCE_COMMIT} (tree ${SOURCE_TREE})"
  echo "  proxy:    ${PROXY_COMMIT}"
  echo "  timeout:  ${WAIT_TIMEOUT_SECS}s (progress every ${PROGRESS_INTERVAL_SECS}s)"
  show_status
}

PRE_SWITCH_VISIBLE_CHATS=0
PRE_SWITCH_RECORDING_ROOT=""

preflight_recording_roots() {
  migrate_recording_root_config check
}

pre_migrate_toml_prefix() {
  printf '%s.nexus-toml\n' "${1:-${JOURNAL_FILE}}"
}

restore_pre_migrate_toml() {
  local journal_base="${1:-${JOURNAL_FILE}}"
  local prefix bak_file absent_file written_file target
  prefix="$(pre_migrate_toml_prefix "${journal_base}")"
  bak_file="${prefix}.bak"
  absent_file="${prefix}.absent"
  written_file="${prefix}.written"
  target="${NEXUS_HOME_DIR}/nexus.toml"

  if [[ ! -f "${bak_file}" && ! -f "${absent_file}" ]]; then
    rm -f -- "${written_file}"
    return 0
  fi

  if [[ ! -f "${written_file}" ]]; then
    echo "WARNING: incomplete recording-root migration marker; leaving ${target} untouched" >&2
    rm -f -- "${bak_file}" "${absent_file}" "${written_file}"
    return 0
  fi

  local expected_sha="" current_sha=""
  expected_sha="$(cat "${written_file}" 2>/dev/null || true)"
  if [[ -f "${target}" && ! -L "${target}" ]]; then
    current_sha="$(sha256sum -- "${target}" 2>/dev/null | awk '{print $1}' || true)"
  fi

  if [[ -n "${expected_sha}" && "${current_sha}" == "${expected_sha}" ]]; then
    if [[ -f "${absent_file}" ]]; then
      rm -f -- "${target}"
    elif [[ -f "${bak_file}" ]]; then
      local tmp_restore=""
      tmp_restore="$(mktemp "${NEXUS_HOME_DIR}/.nexus.toml.restore.XXXXXXXX")" || return 1
      cp -p -- "${bak_file}" "${tmp_restore}" || { rm -f -- "${tmp_restore}"; return 1; }
      mv -f -- "${tmp_restore}" "${target}" || { rm -f -- "${tmp_restore}"; return 1; }
    fi
    sync -f "${NEXUS_HOME_DIR}" 2>/dev/null || true
  fi
  rm -f -- "${bak_file}" "${absent_file}" "${written_file}"
  return 0
}

cleanup_pre_migrate_toml() {
  local prefix
  prefix="$(pre_migrate_toml_prefix "${1:-${JOURNAL_FILE}}")"
  rm -f -- "${prefix}.bak" "${prefix}.absent" "${prefix}.written"
}

verify_recording_visibility() {
  local target_label="$1"
  local nexus_home="${NEXUS_HOME_DIR}"
  local before_count="${PRE_SWITCH_VISIBLE_CHATS:-0}"
  local before_root="${PRE_SWITCH_RECORDING_ROOT:-${nexus_home}/recordings}"
  local check_out=""
  if ! check_out="$(python3 - "${nexus_home}" "${before_count}" "${before_root}" <<'PY'
import os
import stat
import sys
try:
    import tomllib
except ModuleNotFoundError:
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError:
        tomllib = None

nexus_home, before_raw, before_root = sys.argv[1:4]
before_count = int(before_raw)
target = os.path.join(nexus_home, "nexus.toml")
active_root = os.path.join(nexus_home, "recordings")

if os.path.islink(target):
    print(f"ERROR: refusing to follow symlink {target}", file=sys.stderr)
    sys.exit(1)
if os.path.exists(target):
    if tomllib is None:
        print(f"ERROR: Python tomllib (3.11+) or tomli is required to read {target}", file=sys.stderr)
        sys.exit(1)
    with open(target, "r", encoding="utf-8") as fh:
        doc = tomllib.loads(fh.read())
    rec = doc.get("recording")
    if isinstance(rec, dict) and "root" in rec:
        val = rec["root"]
        if not isinstance(val, str) or not val.startswith("/"):
            print(f"ERROR: invalid [recording].root in {target}: {val!r}", file=sys.stderr)
            sys.exit(1)
        active_root = val

if os.path.islink(active_root):
    print(f"ERROR: active recording folder is a symlink: {active_root}", file=sys.stderr)
    sys.exit(1)

if not os.path.exists(active_root):
    after_count = 0
elif not os.path.isdir(active_root):
    print(f"ERROR: active recording folder is not a directory: {active_root}", file=sys.stderr)
    sys.exit(1)
else:
    after_count = 0
    def on_err(exc):
        raise exc
    for _dp, _dn, fns in os.walk(active_root, onerror=on_err):
        for fn in fns:
            if fn.endswith(".pact"):
                after_count += 1

if after_count < before_count:
    print(
        f"ERROR: active recording folder {active_root} has {after_count} chat(s), "
        f"fewer than {before_count} before the switch (previous folder: {before_root}). "
        f"No recordings were moved, merged, or deleted.",
        file=sys.stderr,
    )
    sys.exit(1)

print(f"{after_count}\t{active_root}")
PY
)"; then
    set_last_failure "recording_root_visibility" "active recording folder exposes fewer chats than before the switch (${before_count} in ${before_root})"
    return 1
  fi
  local after_count="" active_root=""
  IFS=$'\t' read -r after_count active_root <<< "${check_out}"
  echo "  chats:    ${after_count} visible in ${active_root} (>= ${before_count} before switch)"
  log_step "recording_visibility_ok:${after_count}>=${before_count}" 0
  return 0
}

migrate_recording_root_config() {
  local op_mode="${1:-migrate}"
  local journal_base="${2:-}"
  local nexus_home="${NEXUS_HOME_DIR}"
  local systemd_user_dir="${XDG_CONFIG_HOME:-${HOME}/.config}/systemd/user"
  local live_env=""
  if command -v systemctl >/dev/null 2>&1; then
    live_env="$(systemctl --user show --property=Environment --value nexus-gateway.service 2>/dev/null || true)"
  fi

  local migrate_out=""
  if ! migrate_out="$(_NEXUS_GW_LIVE_ENV="${live_env}" _NEXUS_TOML_JOURNAL_BASE="${journal_base}" python3 - "${op_mode}" "${nexus_home}" "${systemd_user_dir}" "${HOME}" <<'PY'
import hashlib
import json
import os
import re
import shlex
import stat
import sys
import tempfile
try:
    import tomllib
except ModuleNotFoundError:
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError:
        tomllib = None

op_mode, nexus_home, systemd_user_dir, home_dir = sys.argv[1:5]
write_toml = (op_mode == "migrate")
live_env = os.environ.get("_NEXUS_GW_LIVE_ENV", "")
target = os.path.join(nexus_home, "nexus.toml")
default_root = os.path.join(nexus_home, "recordings")

def canon_path(path: str) -> str:
    if os.path.exists(path):
        return os.path.realpath(path)
    return os.path.normpath(os.path.abspath(path))

def count_pact_chats(path: str) -> tuple[bool, int]:
    if not os.path.exists(path) and not os.path.islink(path):
        return False, 0
    if os.path.islink(path) or not os.path.isdir(path):
        print(f"ERROR: recording folder is not a regular directory: {path}", file=sys.stderr)
        sys.exit(1)
    total = 0
    def on_err(exc):
        raise exc
    try:
        for _dp, _dn, fns in os.walk(path, onerror=on_err):
            for fn in fns:
                if fn.endswith(".pact"):
                    total += 1
    except OSError as exc:
        print(f"ERROR: cannot read recording folder {path}: {exc}", file=sys.stderr)
        sys.exit(1)
    return True, total

def fail_conflict(folder_a: str, count_a: int, folder_b: str, count_b: int, reason: str) -> None:
    print(
        "ERROR: recording folder conflict — stopping before changing any files or stopping services.\n"
        f"  Folder A: {folder_a} ({count_a} chat(s))\n"
        f"  Folder B: {folder_b} ({count_b} chat(s))\n"
        f"  Why: {reason} Nexus can only read one recording folder at a time.\n"
        "  No recordings were moved, merged, or deleted.\n"
        "  What to do:\n"
        "    1. Back up both folders.\n"
        "    2. Put the chats you want to keep in a single folder (do this manually if both have chats).\n"
        "    3. Make NEXUS_RECORDING_ROOT in nexus-gateway.service (and any drop-ins) match [recording].root in\n"
        f"       {target} (or remove the override if using {default_root}).\n"
        "    4. Run the installer again.",
        file=sys.stderr,
    )
    sys.exit(1)

# Refuse symlinks or non-regular files at the target path before touching services.
if os.path.islink(target):
    print(f"ERROR: refusing to follow symlink {target}", file=sys.stderr)
    sys.exit(1)
existing_text = ""
existing_toml_root = None
existing_file_present = os.path.exists(target)
existing_mode = None
if existing_file_present:
    st = os.lstat(target)
    if not stat.S_ISREG(st.st_mode):
        print(f"ERROR: {target} is not a regular file", file=sys.stderr)
        sys.exit(1)
    existing_mode = stat.S_IMODE(st.st_mode)
    with open(target, "r", encoding="utf-8") as fh:
        existing_text = fh.read()

if existing_text:
    if tomllib is None:
        print(
            f"ERROR: Python tomllib (3.11+) or tomli is required to parse existing {target}",
            file=sys.stderr,
        )
        sys.exit(1)
    try:
        existing_doc = tomllib.loads(existing_text)
    except Exception as exc:
        print(f"ERROR: existing {target} is invalid TOML: {exc}", file=sys.stderr)
        sys.exit(1)
    existing_recording = existing_doc.get("recording")
    if existing_recording is not None:
        if not isinstance(existing_recording, dict):
            print(f"ERROR: existing [recording] in {target} is not a TOML table", file=sys.stderr)
            sys.exit(1)
        if "root" in existing_recording:
            raw_root = existing_recording["root"]
            if not isinstance(raw_root, str) or "\x00" in raw_root or "\n" in raw_root or "\r" in raw_root or not raw_root.startswith("/"):
                print(f"ERROR: existing [recording].root in {target} must be an absolute path: {raw_root!r}", file=sys.stderr)
                sys.exit(1)
            existing_toml_root = raw_root
elif tomllib is None:
    print(
        f"ERROR: Python tomllib (3.11+) or tomli is required to validate {target}",
        file=sys.stderr,
    )
    sys.exit(1)

def scan_toml_top_level(text: str):
    """Yield (line_idx, kind, data) while tracking TOML single/multiline strings & comments.

    kind is one of:
      - ('table', list_of_keys)        for [a.b] / ["a"] / ['a']
      - ('array_table', list_of_keys)  for [[a.b]]
      - ('keyval', (list_of_keys, rhs_stripped))
    """
    n = len(text)
    i = 0
    line_idx = 0
    state = None  # None | 'basic' | 'ml_basic' | 'lit' | 'ml_lit'
    brace_depth = 0
    bracket_depth = 0
    stmt_buf = []
    stmt_line = 0

    def parse_key_segment(s: str):
        keys = []
        p = 0
        L = len(s)
        while p < L:
            while p < L and s[p] in " \t":
                p += 1
            if p >= L:
                break
            if s[p] == '"':
                p += 1
                out = []
                while p < L and s[p] != '"':
                    if s[p] == '\\' and p + 1 < L:
                        esc = s[p + 1]
                        if esc == 'u' and p + 6 <= L:
                            out.append(chr(int(s[p + 2:p + 6], 16)))
                            p += 6
                        elif esc == 'U' and p + 10 <= L:
                            out.append(chr(int(s[p + 2:p + 10], 16)))
                            p += 10
                        else:
                            out.append({'n': '\n', 't': '\t', 'r': '\r', 'b': '\b', 'f': '\f', '"': '"', '\\': '\\'}.get(esc, esc))
                            p += 2
                    else:
                        out.append(s[p])
                        p += 1
                if p >= L:
                    raise ValueError("unterminated quoted key")
                p += 1
                keys.append("".join(out))
            elif s[p] == "'":
                p += 1
                end = s.find("'", p)
                if end == -1:
                    raise ValueError("unterminated literal key")
                keys.append(s[p:end])
                p = end + 1
            else:
                start = p
                while p < L and (s[p].isalnum() or s[p] in "_-"):
                    p += 1
                if p == start:
                    raise ValueError(f"invalid key at {s[p:]!r}")
                keys.append(s[start:p])
            while p < L and s[p] in " \t":
                p += 1
            if p < L and s[p] == '.':
                p += 1
                continue
            break
        if p < L:
            raise ValueError(f"unexpected trailing characters in key: {s[p:]!r}")
        return keys

    def emit_statement():
        nonlocal stmt_buf
        raw = "".join(stmt_buf).strip()
        stmt_buf = []
        if not raw:
            return None
        if raw.startswith("[[") and raw.endswith("]]"):
            return (stmt_line, "array_table", parse_key_segment(raw[2:-2].strip()))
        if raw.startswith("[") and raw.endswith("]"):
            return (stmt_line, "table", parse_key_segment(raw[1:-1].strip()))
        eq = raw.find("=")
        # Find '=' outside quotes
        q = None
        eq = -1
        j = 0
        while j < len(raw):
            ch = raw[j]
            if q == '"':
                if ch == '\\':
                    j += 2
                    continue
                if ch == '"':
                    q = None
            elif q == "'":
                if ch == "'":
                    q = None
            else:
                if ch in ('"', "'"):
                    q = ch
                elif ch == '=':
                    eq = j
                    break
            j += 1
        if eq > 0:
            lhs = raw[:eq].strip()
            rhs = raw[eq + 1:].strip()
            return (stmt_line, "keyval", (parse_key_segment(lhs), rhs))
        return None

    while i < n:
        ch = text[i]
        if state == "ml_basic":
            if ch == '\\':
                if stmt_buf is not None:
                    stmt_buf.append(text[i:i + 2])
                if i + 1 < n and text[i + 1] == '\n':
                    line_idx += 1
                i += 2
                continue
            if text.startswith('"""', i):
                stmt_buf.append('"""')
                i += 3
                # Handle up to 2 extra quotes at end of multiline basic string
                while i < n and text[i] == '"':
                    stmt_buf.append('"')
                    i += 1
                state = None
                continue
            stmt_buf.append(ch)
            if ch == '\n':
                line_idx += 1
            i += 1
            continue
        if state == "ml_lit":
            if text.startswith("'''", i):
                stmt_buf.append("'''")
                i += 3
                while i < n and text[i] == "'":
                    stmt_buf.append("'")
                    i += 1
                state = None
                continue
            stmt_buf.append(ch)
            if ch == '\n':
                line_idx += 1
            i += 1
            continue
        if state == "basic":
            if ch == '\\':
                stmt_buf.append(text[i:i + 2])
                i += 2
                continue
            stmt_buf.append(ch)
            if ch == '"':
                state = None
            if ch == '\n':
                raise ValueError("unterminated basic string")
            i += 1
            continue
        if state == "lit":
            stmt_buf.append(ch)
            if ch == "'":
                state = None
            if ch == '\n':
                raise ValueError("unterminated literal string")
            i += 1
            continue

        # Normal state
        if ch == '#':
            while i < n and text[i] != '\n':
                i += 1
            continue
        if ch == '\n':
            if brace_depth == 0 and bracket_depth == 0:
                item = emit_statement()
                if item is not None:
                    yield item
            else:
                stmt_buf.append(ch)
            line_idx += 1
            i += 1
            continue
        if ch == '\r':
            i += 1
            continue
        if not stmt_buf and ch in " \t":
            i += 1
            continue
        if not stmt_buf:
            stmt_line = line_idx
        if text.startswith('"""', i):
            state = "ml_basic"
            stmt_buf.append('"""')
            i += 3
            continue
        if text.startswith("'''", i):
            state = "ml_lit"
            stmt_buf.append("'''")
            i += 3
            continue
        if ch == '"':
            state = "basic"
            stmt_buf.append(ch)
            i += 1
            continue
        if ch == "'":
            state = "lit"
            stmt_buf.append(ch)
            i += 1
            continue
        if ch == '{':
            brace_depth += 1
        elif ch == '}' and brace_depth > 0:
            brace_depth -= 1
        elif ch == '[':
            bracket_depth += 1
        elif ch == ']' and bracket_depth > 0:
            bracket_depth -= 1
        stmt_buf.append(ch)
        i += 1

    if state is not None:
        raise ValueError("unterminated TOML string")
    if brace_depth != 0 or bracket_depth != 0:
        raise ValueError("unclosed TOML delimiter")
    item = emit_statement()
    if item is not None:
        yield item

def expand_specifiers(val: str) -> str:
    return val.replace("%%", "\x00").replace("%h", home_dir).replace("\x00", "%")

def parse_assignments(raw: str) -> list[tuple[str, str]]:
    out = []
    for tok in shlex.split(raw, comments=False, posix=True):
        if "=" in tok:
            k, v = tok.split("=", 1)
            out.append((k, expand_specifiers(v)))
    return out

def parse_unset_tokens(raw: str) -> list[tuple[str, str | None]]:
    out = []
    for tok in shlex.split(raw, comments=False, posix=True):
        if "=" in tok:
            k, v = tok.split("=", 1)
            out.append((k, expand_specifiers(v)))
        else:
            out.append((tok, None))
    return out

def parse_env_file(path: str, optional: bool, env_map: dict[str, str]) -> None:
    path = expand_specifiers(path.strip())
    if not path:
        return
    if not os.path.exists(path):
        if optional:
            return
        raise ValueError(f"required EnvironmentFile not found: {path}")
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s or s.startswith("#") or s.startswith(";"):
                continue
            if "=" not in s:
                continue
            k, v = s.split("=", 1)
            k = k.strip()
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
                v = v[1:-1]
            env_map[k] = v

def iter_unit_lines(path: str):
    with open(path, "r", encoding="utf-8") as fh:
        buf = ""
        for raw_line in fh:
            line = raw_line.rstrip("\r\n")
            stripped = line.lstrip()
            if not buf and (not stripped or stripped.startswith("#") or stripped.startswith(";")):
                continue
            if line.endswith("\\"):
                buf += line[:-1] + " "
                continue
            yield buf + line
            buf = ""
        if buf:
            yield buf

def resolve_systemd_service_env(unit_dir: str) -> tuple[dict[str, str], bool, bool]:
    files = []
    main_unit = os.path.join(unit_dir, "nexus-gateway.service")
    if os.path.isfile(main_unit):
        files.append(main_unit)
    dropin_dir = os.path.join(unit_dir, "nexus-gateway.service.d")
    if os.path.isdir(dropin_dir):
        for name in sorted(os.listdir(dropin_dir)):
            if name.endswith(".conf"):
                full = os.path.join(dropin_dir, name)
                if os.path.isfile(full):
                    files.append(full)

    env_inline: dict[str, str] = {}
    env_file_specs: list[tuple[str, bool]] = []
    unset_specs: list[tuple[str, str | None]] = []
    saw_root_in_unit = False

    # Pass 1: collect directives and apply empty resets before opening any EnvironmentFile.
    for path in files:
        in_service = False
        for line in iter_unit_lines(path):
            s = line.strip()
            if not s:
                continue
            m = re.match(r"^\[([^\]]+)\]$", s)
            if m:
                in_service = (m.group(1).strip() == "Service")
                continue
            if not in_service or "=" not in s:
                continue
            key, val = s.split("=", 1)
            key = key.strip()
            val = val.strip()
            if key == "Environment":
                if not val:
                    env_inline.clear()
                else:
                    for k, v in parse_assignments(val):
                        if k == "NEXUS_RECORDING_ROOT":
                            saw_root_in_unit = True
                        env_inline[k] = v
            elif key == "EnvironmentFile":
                if not val:
                    env_file_specs.clear()
                else:
                    optional = val.startswith("-")
                    fpath = val[1:] if optional else val
                    if len(fpath) >= 2 and fpath[0] == fpath[-1] and fpath[0] in ("'", '"'):
                        fpath = fpath[1:-1]
                    env_file_specs.append((fpath, optional))
            elif key == "UnsetEnvironment":
                if not val:
                    unset_specs.clear()
                else:
                    unset_specs.extend(parse_unset_tokens(val))

    # Pass 2: per systemd.exec(5), Environment= is applied first, then EnvironmentFile= overrides it.
    merged = dict(env_inline)
    for fpath, optional in env_file_specs:
        before = merged.get("NEXUS_RECORDING_ROOT")
        parse_env_file(fpath, optional, merged)
        if merged.get("NEXUS_RECORDING_ROOT") != before:
            saw_root_in_unit = True

    # Pass 3: apply final UnsetEnvironment= directives.
    unset_root = False
    for k, expected in unset_specs:
        if expected is None:
            if k == "NEXUS_RECORDING_ROOT":
                unset_root = True
            merged.pop(k, None)
        elif merged.get(k) == expected:
            if k == "NEXUS_RECORDING_ROOT":
                unset_root = True
            merged.pop(k, None)

    return merged, saw_root_in_unit, unset_root

unit_env, saw_root_in_unit, unset_root = resolve_systemd_service_env(systemd_user_dir)
source = "default"
root = None
if not unset_root and "NEXUS_RECORDING_ROOT" in unit_env:
    candidate = unit_env["NEXUS_RECORDING_ROOT"].strip()
    if candidate:
        root = candidate
        source = "gateway_unit"

if root is None and not unset_root and not saw_root_in_unit and live_env.strip():
    try:
        live_map = dict(parse_assignments(live_env))
        candidate = live_map.get("NEXUS_RECORDING_ROOT", "").strip()
        if candidate:
            root = candidate
            source = "gateway_live_env"
    except ValueError:
        pass

if root is None:
    root = default_root
    source = "default"

if "\x00" in root or "\n" in root or "\r" in root or not root.startswith("/"):
    print(f"ERROR: invalid NEXUS_RECORDING_ROOT (must be absolute path): {root!r}", file=sys.stderr)
    sys.exit(1)

if existing_toml_root is not None:
    _toml_exists, toml_count = count_pact_chats(existing_toml_root)
    if source != "default" and canon_path(root) != canon_path(existing_toml_root):
        _unit_exists, unit_count = count_pact_chats(root)
        if unit_count > 0:
            fail_conflict(
                existing_toml_root,
                toml_count,
                root,
                unit_count,
                "The Gateway service points to a different folder that already contains chats.",
            )
    print(f"preserved:{toml_count}:{existing_toml_root}")
    sys.exit(0)

# Never write a missing directory as the configured setting or create an empty one.
# For a missing non-default custom Gateway archive, fail closed before stopping services so
# the upgraded daemon/Gateway cannot silently switch to default $NEXUS_HOME/recordings and split history.
if not os.path.isdir(root):
    if source != "default" and canon_path(root) != canon_path(default_root):
        _def_exists, def_count = count_pact_chats(default_root)
        extra = f" Default folder {default_root} currently has {def_count} chat(s)." if def_count > 0 else ""
        print(
            f"ERROR: configured Gateway NEXUS_RECORDING_ROOT does not exist: {root}.{extra}",
            file=sys.stderr,
        )
        sys.exit(1)
    print(f"skipped_missing:0:{source}:{root}")
    sys.exit(0)

if source != "default" and canon_path(root) != canon_path(default_root):
    _def_exists, def_count = count_pact_chats(default_root)
    _unit_exists, unit_count = count_pact_chats(root)
    if def_count > 0:
        if unit_count > 0:
            reason = "Both the default recordings folder and the Gateway NEXUS_RECORDING_ROOT folder contain chats."
        else:
            reason = (
                "Importing the Gateway NEXUS_RECORDING_ROOT folder into [recording].root "
                "would hide the existing chats in the default recordings folder."
            )
        fail_conflict(default_root, def_count, root, unit_count, reason)
    chat_count = unit_count
else:
    _def_exists, chat_count = count_pact_chats(root)

if not write_toml:
    print(f"would_write:{chat_count}:{source}:{root}")
    sys.exit(0)

escaped_root = json.dumps(root, ensure_ascii=False)
entry = f"root = {escaped_root}\n"

def insert_recording_root(text: str) -> str:
    if not text:
        return f"[recording]\n{entry}"
    tokens = list(scan_toml_top_level(text))
    lines = text.splitlines(keepends=True)

    # 1. If an actual [recording] / ["recording"] / ['recording'] table header exists
    #    (never inside a multiline string or comment), insert root directly below it.
    for ln, kind, data in tokens:
        if kind == "table" and data == ["recording"]:
            newline = "" if lines[ln].endswith("\n") else "\n"
            lines[ln] = lines[ln] + newline + entry
            return "".join(lines)

    # 2. If recording is defined via dotted keys or inline table at top level, keep valid TOML.
    cur_table = []
    for ln, kind, data in tokens:
        if kind in ("table", "array_table"):
            cur_table = data
        elif kind == "keyval" and not cur_table:
            keys, rhs = data
            if keys == ["recording"] and rhs.startswith("{") and rhs.endswith("}"):
                inner = rhs[1:-1].strip()
                new_rhs = f"{{ root = {escaped_root}, {inner} }}" if inner else f"{{ root = {escaped_root} }}"
                raw_line = lines[ln]
                eq_pos = raw_line.find("=")
                prefix = raw_line[:eq_pos + 1]
                eol = "\n" if raw_line.endswith("\n") else ""
                lines[ln] = f"{prefix} {new_rhs}{eol}"
                return "".join(lines)
            if len(keys) >= 2 and keys[0] == "recording":
                lines[ln] = f"recording.root = {escaped_root}\n" + lines[ln]
                return "".join(lines)

    # 3. Otherwise [recording] does not exist yet — safely append a new standard table.
    suffix = ""
    if not text.endswith("\n"):
        suffix = "\n\n"
    elif not text.endswith("\n\n"):
        suffix = "\n"
    return f"{text}{suffix}[recording]\n{entry}"

updated_text = insert_recording_root(existing_text)

# Always validate the updated TOML document with a real parser before replacing nexus.toml.
try:
    updated_doc = tomllib.loads(updated_text)
except Exception as exc:
    print(f"ERROR: updated {target} failed TOML validation: {exc}", file=sys.stderr)
    sys.exit(1)
if updated_doc.get("recording", {}).get("root") != root:
    print(f"ERROR: updated {target} did not preserve expected [recording].root", file=sys.stderr)
    sys.exit(1)

os.makedirs(nexus_home, mode=0o700, exist_ok=True)
updated_bytes = updated_text.encode("utf-8")
journal_base = os.environ.get("_NEXUS_TOML_JOURNAL_BASE", "").strip()

def fsync_dir(path: str) -> None:
    try:
        dfd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass

if journal_base:
    prefix = f"{journal_base}.nexus-toml"
    bak_path = f"{prefix}.bak"
    absent_path = f"{prefix}.absent"
    written_path = f"{prefix}.written"
    os.makedirs(os.path.dirname(journal_base), mode=0o700, exist_ok=True)
    for stale in (bak_path, absent_path, written_path):
        try:
            os.unlink(stale)
        except FileNotFoundError:
            pass
    if existing_file_present:
        bfd = os.open(bak_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(bfd, "wb") as bfh:
            with open(target, "rb") as orig_fh:
                bfh.write(orig_fh.read())
            bfh.flush()
            os.fsync(bfh.fileno())
        os.chmod(bak_path, existing_mode)
    else:
        afd = os.open(absent_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(afd, "wb") as afh:
            afh.flush()
            os.fsync(afh.fileno())
    wfd = os.open(written_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(wfd, "wb") as wfh:
        wfh.write((hashlib.sha256(updated_bytes).hexdigest() + "\n").encode("ascii"))
        wfh.flush()
        os.fsync(wfh.fileno())
    fsync_dir(os.path.dirname(journal_base))

fd, tmp_path = tempfile.mkstemp(prefix=".nexus.toml.", dir=nexus_home)
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(updated_bytes)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, target)
    fsync_dir(nexus_home)
except BaseException:
    try:
        os.unlink(tmp_path)
    except OSError:
        pass
    if journal_base:
        prefix = f"{journal_base}.nexus-toml"
        for stale in (f"{prefix}.bak", f"{prefix}.absent", f"{prefix}.written"):
            try:
                os.unlink(stale)
            except OSError:
                pass
    raise

print(f"wrote:{chat_count}:{source}:{root}")
PY
)"; then
    set_last_failure "recording_root_migration" "failed to validate or migrate [recording].root in ${nexus_home}/nexus.toml"
    echo "ERROR: failed to validate or migrate [recording].root in ${nexus_home}/nexus.toml" >&2
    return 1
  fi

  local out_kind="" out_count="0" out_rest="" out_root=""
  case "${migrate_out}" in
    preserved:*)
      out_rest="${migrate_out#preserved:}"
      out_count="${out_rest%%:*}"
      out_root="${out_rest#*:}"
      PRE_SWITCH_VISIBLE_CHATS="${out_count}"
      PRE_SWITCH_RECORDING_ROOT="${out_root}"
      [[ "${op_mode}" == "check" ]] || log_step "recording_root_preserved" 0
      ;;
    skipped_missing:*)
      out_rest="${migrate_out#skipped_missing:}"
      out_count="${out_rest%%:*}"
      out_rest="${out_rest#*:}"
      out_root="${out_rest#*:}"
      PRE_SWITCH_VISIBLE_CHATS="${out_count}"
      PRE_SWITCH_RECORDING_ROOT="${out_root}"
      [[ "${op_mode}" == "check" ]] || log_step "recording_root_skipped_missing:${out_rest}" 0
      ;;
    would_write:*)
      out_rest="${migrate_out#would_write:}"
      out_count="${out_rest%%:*}"
      out_rest="${out_rest#*:}"
      out_root="${out_rest#*:}"
      PRE_SWITCH_VISIBLE_CHATS="${out_count}"
      PRE_SWITCH_RECORDING_ROOT="${out_root}"
      ;;
    wrote:*)
      out_rest="${migrate_out#wrote:}"
      out_count="${out_rest%%:*}"
      out_rest="${out_rest#*:}"
      out_root="${out_rest#*:}"
      PRE_SWITCH_VISIBLE_CHATS="${out_count}"
      PRE_SWITCH_RECORDING_ROOT="${out_root}"
      log_step "recording_root_migrated:${out_rest}" 0
      ;;
  esac
}

report_preserved_plugins() {
  local receipt="$1/installed/preserved-path"
  if [[ -f "$receipt" ]]; then
    echo "Previous plugin folders are in $(cat "$receipt") beside the backups — to restore one, stop Nexus and replace its matching folder under $NEXUS_HOME_DIR/plugins before restarting."
  fi
}

check_selected_generation() {
  local selected="$1" digest="$2" live="$NEXUS_HOME_DIR/plugins"
  [[ "$(readlink -e "$CURRENT_LINK")" == "$selected" && -d "$selected/runtime" &&
     ! -L "$selected" && ! -L "$selected/runtime" ]] || return 1
  [[ ! -L "$live" && ( -z "$digest" || -d "$live" ) ]] || return 1
  if [[ -n "$digest" ]]; then
    [[ ! -L "$selected/installed" && -d "$selected/installed/plugins" &&
       ! -L "$selected/installed/plugins" ]] || return 1
  fi
  if [[ -f "$selected/installed/plugins/registry.json" ]]; then
    [[ -f "$live/registry.json" && ! -L "$live/registry.json" ]] || return 1
  fi
}

# Only fill a missing, still-registered package. Never undo an uninstall or
# replace an existing folder on retry. Repeat the check after stopping services.
missing_programs() {
  plugin_python "$1/installed/plugins" "$NEXUS_HOME_DIR/plugins" "${program_entries[@]}" <<'PY'
snapshot, live = map(Path, sys.argv[1:3])
reg = live / "registry.json"
if reg.is_symlink() or live.is_symlink():
    raise SystemExit("unexpected plugin link")
if not reg.exists():
    sys.exit(0)
for name, record in json.loads(reg.read_text()).get("plugins", {}).items():
    if name not in sys.argv[3:-1] or record.get("state") != "enabled":
        continue
    dst = live / name
    if Path(record.get("installDir") or dst) != dst:
        continue
    if dst.is_symlink():
        raise SystemExit(f"unexpected plugin link: {dst}")
    if dst.is_dir():
        continue
    src = snapshot / name
    if dst.exists() or snapshot.parent.is_symlink() or snapshot.is_symlink() or src.is_symlink():
        raise SystemExit(f"invalid restore path for {name}")
    manifest = json.loads((src / "nexus-plugin.json").read_text())
    registered = record.get("manifest") or {}
    files = manifest.get("files") or {}
    if (record.get("id") != name or manifest.get("id") != name or
            registered.get("id") != name or not files or
            any(registered.get(k) != manifest.get(k) for k in ("binary", "version", "files")) or
            manifest.get("binary") not in files):
        raise SystemExit(f"snapshot does not match live registration for {name}")
    for rel, digest in files.items():
        path = src / rel
        if (not path.resolve().is_relative_to(src.resolve()) or path.is_symlink() or
                hashlib.sha256(path.read_bytes()).hexdigest() != digest):
            raise SystemExit(f"snapshot file mismatch for {name}")
    print(name)
PY
}

restore_missing_programs() {
  local selected="$1" names name tmp live="$NEXUS_HOME_DIR/plugins"
  names="$(missing_programs "$selected")" || return 1
  [[ -n "$names" ]] || return 0
  while IFS= read -r name; do
    tmp="$(mktemp -d "$live/.restore.XXXXXXXX")" || return 1
    cp -a "$selected/installed/plugins/$name/." "$tmp/" || return 1
    sync -f "$tmp" || return 1
    mv -nT "$tmp" "$live/$name" || return 1
    [[ ! -d "$tmp" ]] || return 1
    echo "Restored missing registered package $name from $selected"
  done <<< "$names"
  sync -f "$live"
}

# A crash during any program rename replays the complete prior snapshot
# before starting services. RESTARTING never overwrites post-start changes.
recover_interrupted_journal_if_any() {
  if [[ ! -f "$JOURNAL_FILE" ]]; then
    [[ ! -L "$NEXUS_HOME_DIR/plugins" ]] && return 0
    local selected
    selected="$(readlink -e "$CURRENT_LINK")" || return 1
    if [[ "$selected" == "$ROLLBACK_DIR" ]]; then
      write_switch_journal RESTARTING install "$ROLLBACK_DIR" "$RELEASE_DIR" || return 1
    elif [[ "$selected" == "$RELEASE_DIR" ]]; then
      write_switch_journal RESTARTING rollback "$RELEASE_DIR" "$ROLLBACK_DIR" || return 1
    else
      return 1
    fi
  fi
  local info phase mode previous target hub digest actual
  info="$(python3 - "$JOURNAL_FILE" "$RELEASE_DIR" "$ROLLBACK_DIR" <<'PY'
import json, sys
path, release, rollback = sys.argv[1:]
with open(path) as f:
    j = json.load(f)
mode = j["mode"]
prev, target = j["prevCurrentTarget"], j["targetDir"]
expected = {"install": (rollback, release), "rollback": (release, rollback)}
if expected.get(mode) != (prev, target):
    raise SystemExit("invalid switch targets")
if j["phase"] not in ("PREPARING", "SWAPPING", "RESTARTING", "REPAIRING", "COMMITTED", "ROLLED_BACK"):
    raise SystemExit("unknown switch journal phase")
print(j["phase"], mode, int(j.get("restartHub", False)), j.get("previousDigest", ""))
PY
)" || return 1
  read -r phase mode hub digest <<< "$info"
  previous="$ROLLBACK_DIR"
  target="$RELEASE_DIR"
  if [[ "$mode" == rollback ]]; then
    previous="$RELEASE_DIR"
    target="$ROLLBACK_DIR"
  fi
  actual="$(readlink -e "$CURRENT_LINK")" || return 1
  case "$phase" in
    COMMITTED|ROLLED_BACK)
      local selected="$previous"
      [[ "$phase" != COMMITTED ]] || selected="$target"
      if [[ -L "$NEXUS_HOME_DIR/plugins" ]]; then
        [[ "$actual" == "$selected" ]] || return 1
        MCP_HUB_WAS_ACTIVE="$hub"
        if [[ "$selected" == "$target" ]]; then
          [[ "$mode" == install ]] && mode=rollback || mode=install
          target="$previous"
        fi
        write_switch_journal RESTARTING "$mode" "$selected" "$target" || return 1
        recover_interrupted_journal_if_any
        return $?
      fi
      check_selected_generation "$selected" "$digest" || {
        echo "ERROR: $phase target missing or inconsistent: $selected" >&2
        return 1
      }
      echo "$phase: $selected selected"
      return 0 ;;
  esac
  echo "Recovering interrupted $mode ($phase) to $previous" >&2
  MCP_HUB_WAS_ACTIVE="$hub"
  if [[ "$phase" == SWAPPING && "$actual" == "$target" && ! -L "$NEXUS_HOME_DIR/plugins" &&
        ( -d "${NEXUS_HOTCACHE_ROOT:-$NEXUS_HOME_DIR/gateway/hotcache}" ||
          -e "$JOURNAL_FILE.recording" || -L "$JOURNAL_FILE.recording" ) ]]; then
    check_backup_space 1 || return 1
  fi
  stop_services_and_confirm_stopped 0 interrupted_journal_stop || return 1
  [[ -d "$previous/runtime" && ( "$actual" == "$previous" || "$actual" == "$target" ) ]] || {
    echo "ERROR: cannot restore prior runtime $previous; refusing restart" >&2
    return 1
  }
  if [[ "$phase" == SWAPPING ]]; then
    local check
    check="$(generation_digest "$previous")" || return 1
    if [[ "$check" != "$digest" ]]; then
      echo "ERROR: missing snapshot or changed prior generation; refusing restart" >&2
      log_step "auto_rollback_degraded:failed=plugins" 1
      return 1
    fi
    if [[ "$actual" == "$target" && ! -L "$NEXUS_HOME_DIR/plugins" &&
          ( -d "${NEXUS_HOTCACHE_ROOT:-$NEXUS_HOME_DIR/gateway/hotcache}" ||
            -e "$JOURNAL_FILE.recording" || -L "$JOURNAL_FILE.recording" ) ]]; then
      # A failed health check can follow a real start. Protect recordings
      # accepted by that release before switching the programs back.
      backup_pre_switch_state pre-recovery-backup || return 1
      if ! drain_recordings "$target"; then
        local now=$SECONDS
        start_and_wait_stack "${target##*/}" "$((now + WAIT_TIMEOUT_SECS))" "$now" || return 1
        return 1
      fi
    fi
    if [[ ! -L "$NEXUS_HOME_DIR/plugins" ]]; then
      # Undo has its own directory, even after a failure in this process.
      PROGRAM_BACKUP="$(mktemp -d "$NEXUS_HOME_DIR/plugins/.switch.XXXXXXXX")" || return 1
      publish_programs "$previous" || return 1
    fi
    select_generation "$previous" || return 1
  elif [[ "$actual" != "$previous" ]]; then
    return 1
  fi
  if [[ "$phase" != REPAIRING && "$mode" == install ]]; then
    restore_pre_migrate_toml "$JOURNAL_FILE" || return 1
  fi
  if [[ -L "$NEXUS_HOME_DIR/plugins" ]]; then
    digest=""
    write_switch_journal RESTARTING "$mode" "$previous" "$target" || return 1
    repair_plugin_root "$previous" || return 1
    echo "Restored real plugin directory at $NEXUS_HOME_DIR/plugins"
  fi
  check_selected_generation "$previous" "$digest" || return 1
  # Once the old daemon starts it may legitimately change the registry. Retry
  # its health check without comparing against a pre-start registry checksum.
  if [[ "$phase" == REPAIRING ]]; then
    [[ -n "$digest" && "$(generation_digest "$previous")" == "$digest" ]] || return 1
    restore_missing_programs "$previous" || return 1
  else
    write_switch_journal RESTARTING "$mode" "$previous" "$target" "$digest" || return 1
  fi
  echo "RESTARTING: $previous selected"
  systemctl --user daemon-reload || return 1
  local label="${previous##*/}" start=$SECONDS deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
  start_and_wait_stack "$label" "$deadline" "$start" || return 1
  if ! verify_post_switch_with_retry "$label" "$deadline" "$start"; then
    log_step "auto_rollback_degraded:failed=verify" 1
    return 1
  fi
  check_selected_generation "$previous" "$digest" || return 1
  if [[ "$phase" == REPAIRING ]]; then
    local direction=install
    [[ "$previous" != "$ROLLBACK_DIR" ]] || direction=rollback
    write_switch_journal COMMITTED "$direction" "$target" "$previous" "$digest" || return 1
    echo "COMMITTED: repaired healthy $label"
    return 0
  fi
  write_switch_journal ROLLED_BACK "$mode" "$previous" "$target" "$digest" || return 1
  log_step interrupted_journal_recovered 0 "$previous"
  echo "ROLLED_BACK: restored healthy $label"
}

recover_from_critical_abort() {
  local rc="$1"
  trap - EXIT
  trap '' INT TERM
  log_step critical_abort_recover_start "$rc" || true
  if ! recover_interrupted_journal_if_any; then
    echo "ERROR: recovery incomplete. Check $JOURNAL_FILE before restart." >&2
  fi
  exit "$rc"
}

stage_plugins() (
  local previous="$1" target="$2" rollback="$3" candidate
  candidate="$(mktemp -d "$target/.installed.XXXXXXXX")"
  cp -a "$previous/installed/plugins" "$candidate/plugins"
  local KEPT_RECEIPT="$candidate/preserved-path"
  local LOGICAL_HOME="$NEXUS_HOME_DIR"
  local NEXUS_HOME_DIR="$candidate"
  local NEXUS_HOME="$candidate"
  # Registry paths must remain logical through both directions of the switch.
  sync_bundled_plugins_offline "$target/runtime" sync_bundled_plugins "$rollback"
  sync_gateway_plugin_registration "$target/runtime" sync_gateway_plugin
  if [[ -e "$target/installed" ]]; then
    mv -T "$target/installed" "$candidate.previous"
  fi
  mv -T "$candidate" "$target/installed"
)

switch_release() {
  local mode="$1" target="$RELEASE_DIR" previous="$ROLLBACK_DIR" rollback=0
  if [[ "$mode" == rollback ]]; then
    target="$ROLLBACK_DIR"
    previous="$RELEASE_DIR"
    rollback=1
  fi
  [[ ! -L "$RELEASE_DIR" && ! -L "$ROLLBACK_DIR" ]] || exit 1
  mkdir -p "$RELEASE_DIR"
  chmod 700 "$RELEASE_DIR"
  exec 9>"$LOCK_FILE"
  flock -n 9 || { echo "ERROR: another installer holds $LOCK_FILE" >&2; exit 1; }
  recover_interrupted_journal_if_any || exit 1

  local actual label="${target##*/}"
  actual="$(readlink -e "$CURRENT_LINK")"
  [[ -L "$CURRENT_LINK" && -d "$actual/runtime" && ! -L "$target" && ! -L "$previous" ]] || {
    echo "ERROR: no complete current runtime" >&2; exit 1
  }
  if [[ "$actual" == "$target" ]]; then
    local missing active sub pid reverse=rollback
    missing="$(missing_programs "$target")" || exit 1
    if [[ -n "$missing" ]]; then
      [[ "$mode" != rollback ]] || reverse=install
      IFS=$'\t' read -r active sub pid < <(read_service_state nexus-mcp-hub.service)
      case "$active" in
        active|activating|reloading) MCP_HUB_WAS_ACTIVE=1 ;;
        inactive|failed|deactivating) MCP_HUB_WAS_ACTIVE=0 ;;
        *) exit 1 ;;
      esac
      confirm_warning "restore missing packages in $label"
      local fingerprint
      fingerprint="$(generation_digest "$target")" || exit 1
      write_switch_journal REPAIRING "$reverse" "$target" "$previous" "$fingerprint"
      recover_interrupted_journal_if_any || exit 1
    fi
    echo "Already selected $label; refusing in-place replacement"
    report_preserved_plugins "$target"
    return 0
  fi
  [[ "$actual" == "$previous" && -d "$ROLLBACK_DIR/runtime" ]] || {
    echo "ERROR: unexpected current release $actual" >&2; exit 1
  }
  if [[ "$mode" == install ]]; then
    verify_staged_runtime
    preflight_recording_roots || exit 1
  fi
  confirm_warning "$mode Nexus $label replacing ${previous##*/}"
  if [[ "$mode" == install ]]; then
    local stage
    stage="$(mktemp -d "$target/.runtime.XXXXXXXX")"
    cp -a "$STAGED_RUNTIME/." "$stage/"
    chmod -R u+rwX,go-rwx "$stage"
    (cd "$stage" && sha256sum --check --strict --quiet SHA256SUMS)
    if [[ -d "$target/runtime" ]]; then
      mv -T "$target/runtime" "$stage.previous"
    fi
    mv -T "$stage" "$target/runtime"
    printf '%s\n' "$ROLLBACK_ID" > "$target/rollback-baseline"
    chmod 600 "$target/rollback-baseline"
  fi

  # In either direction a failed start can produce new chats. Keep room
  # for a fresh snapshot before recovery switches the runtime back.
  check_backup_space 2 || exit 1
  local active sub pid digest
  IFS=$'\t' read -r active sub pid < <(read_service_state nexus-mcp-hub.service)
  case "$active" in
    active|activating|reloading) MCP_HUB_WAS_ACTIVE=1 ;;
    inactive|failed|deactivating) MCP_HUB_WAS_ACTIVE=0 ;;
    *) echo "ERROR: cannot determine Hub state" >&2; exit 1 ;;
  esac
  sync -f "$previous"
  PROGRAM_BACKUP=""
  write_switch_journal PREPARING "$mode" "$previous" "$target"
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'recover_from_critical_abort "$?"' EXIT
  stop_services_and_confirm_stopped 0 quiet_stop
  if [[ "$mode" == install ]]; then
    backup_pre_switch_state
    snapshot_pre_switch_plugins
  else
    backup_pre_switch_state pre-rollback-backup
  fi
  drain_recordings "$previous"
  if [[ "$mode" == install ]]; then
    # Re-check conflicts and capture the baseline after old services are stopped
    # and drained, then persist pre-migration nexus.toml markers under recovery.
    migrate_recording_root_config migrate "$JOURNAL_FILE" || exit 1
  fi
  bind_plugin_root "$previous"
  digest="$(generation_digest "$previous")"
  PROGRAM_BACKUP="$(mktemp -d "$NEXUS_HOME_DIR/plugins/.switch.XXXXXXXX")"
  write_switch_journal SWAPPING "$mode" "$previous" "$target" "$digest"
  stage_plugins "$previous" "$target" "$rollback"
  sync -f "$target"
  [[ "$(generation_digest "$previous")" == "$digest" ]] || {
    echo "ERROR: previous generation changed during staging" >&2; exit 1
  }
  publish_programs "$target"
  select_generation "$target"
  systemctl --user daemon-reload
  local start=$SECONDS deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
  if ! start_and_wait_stack "$label" "$deadline" "$start" ||
     ! wait_daemon_ready "$label" "$deadline" "$start" ||
     ! wait_gateway_health "$label" "$deadline" "$start" ||
     ! verify_post_switch_with_retry "$label" "$deadline" "$start" ||
     ! { [[ "$mode" != install ]] || verify_recording_visibility "$label"; }; then
    report_last_failure "$mode"
    exit 1
  fi
  sync -f "$target"
  check_selected_generation "$target" "$digest"
  write_switch_journal COMMITTED "$mode" "$previous" "$target" "$digest"
  cleanup_pre_migrate_toml
  trap - INT TERM EXIT
  log_step "${mode}_done" 0 "$label"
  echo "COMMITTED: $label selected and healthy"
  report_preserved_plugins "$target"
}

do_install() { switch_release install; }
do_rollback() { switch_release rollback; }

case "${MODE}" in
  --install)  do_install ;;
  --rollback) do_rollback ;;
  --status)   show_status ;;
  --dry-run)  do_dry_run ;;
  -h|--help)  usage ;;
  *)          usage >&2; exit 2 ;;
esac
