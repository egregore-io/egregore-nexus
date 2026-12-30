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
DEFERRED_PREV_LIST=""

LAST_FAIL_CHECK=""
LAST_FAIL_DETAIL=""
DAEMON_BOOT_ID=""
MCP_HUB_WAS_ACTIVE=0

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
  - Keeps ${ROLLBACK_ID} untouched in ${ROLLBACK_DIR}.
  - Warns and asks for confirmation before stopping nexus-gateway.service, nexus-daemon.service, and (if active) nexus-mcp-hub.service.
  - Copies nexus.db, transport.db, gateway.db (with -wal/-shm), accounts/registry.sqlite3, lens-bridge/lens.db,
    plugins/registry.json, and .pact files into ${RELEASE_DIR}/pre-switch-backup-<UTC>/ after services stop and
    before switching (prints size and duration; last-resort insurance; existing backups are preserved; never
    auto-restored by --rollback).
  - Snapshots plugins and registry.json with an atomic switch journal (${JOURNAL_FILE}) before offline edits so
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
  - Existing ${ROLLBACK_ID} at ${ROLLBACK_DIR} is kept untouched in place.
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
  local active="" sub="" pid="0"
  local line=""
  while IFS= read -r line; do
    case "${line}" in
      ActiveState=*) active="${line#ActiveState=}" ;;
      SubState=*)    sub="${line#SubState=}" ;;
      MainPID=*)     pid="${line#MainPID=}" ;;
    esac
  done < <(systemctl --user show -p ActiveState -p SubState -p MainPID "${svc}" 2>/dev/null || true)
  printf '%s\t%s\t%s\n' "${active:-unknown}" "${sub:-unknown}" "${pid:-0}"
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

snapshot_pre_switch_lens_plugin() {
  local backup_dir="${RELEASE_DIR}/pre-switch-lens-plugin"
  local absent_marker="${RELEASE_DIR}/pre-switch-lens-absent"
  if [[ ! -d "${backup_dir}" && ! -f "${absent_marker}" ]]; then
    if [[ -f "${NEXUS_HOME_DIR}/plugins/lens/nexus-plugin.json" ]]; then
      mkdir -p "${backup_dir}"
      cp -a "${NEXUS_HOME_DIR}/plugins/lens/." "${backup_dir}/"
      chmod -R u+rwX,go-rwx "${backup_dir}"
    else
      printf '1
' > "${absent_marker}"
      chmod 600 "${absent_marker}"
    fi
  fi
  local pact_absent="${RELEASE_DIR}/pre-switch-pact-absent"
  local pact_present="${RELEASE_DIR}/pre-switch-pact-present"
  if [[ ! -f "${pact_absent}" && ! -f "${pact_present}" ]]; then
    local pact_in_registry=0
    if [[ -f "${NEXUS_HOME_DIR}/plugins/registry.json" ]] && python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(0 if "pact" in (d.get("plugins") or {}) else 1)' "${NEXUS_HOME_DIR}/plugins/registry.json" 2>/dev/null; then
      pact_in_registry=1
    fi
    if [[ -f "${NEXUS_HOME_DIR}/plugins/pact/nexus-plugin.json" || "${pact_in_registry}" == "1" ]]; then
      printf '1
' > "${pact_present}"
      chmod 600 "${pact_present}"
    else
      printf '1
' > "${pact_absent}"
      chmod 600 "${pact_absent}"
    fi
  fi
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
    if [[ "${ha}" == "active" || "${ha}" == "activating" || "${ha}" == "reloading" || "${ha}" == "deactivating" ]]; then
      to_stop+=("nexus-mcp-hub.service")
    fi
  fi

  for svc in "${to_stop[@]}"; do
    if ! stop_out="$(systemctl --user stop "${svc}" 2>&1)"; then
      load_state="$(systemctl --user show -p LoadState --value "${svc}" 2>/dev/null || true)"
      if [[ "${load_state}" != "not-found" && "${stop_out}" != *"not loaded"* && "${stop_out}" != *"not found"* ]]; then
        set_last_failure "${step_name}" "failed to stop ${svc}: ${stop_out}"
        log_step "${step_name}" 1 "failed to stop ${svc}: ${stop_out}"
        return 1
      fi
    fi
  done

  local deadline=$((SECONDS + STOP_TIMEOUT_SECS))
  local svc_list=("nexus-gateway.service" "nexus-daemon.service" "nexus-mcp-hub.service")
  while true; do
    local busy=""
    for svc in "${svc_list[@]}"; do
      local act="" sub="" pid="0"
      IFS=$'\t' read -r act sub pid < <(read_service_state "${svc}")
      case "${act}" in
        active|activating|reloading|deactivating)
          busy="${svc}(${act}/${sub},pid=${pid})"
          break
          ;;
      esac
      if [[ "${pid}" =~ ^[1-9][0-9]*$ ]]; then
        busy="${svc}(${act}/${sub},pid=${pid})"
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
  local snapshot_dir="$5"
  local prev_runtime_moved="${6:-0}"
  mkdir -p "${RELEASE_DIR}" || return $?
  chmod 700 "${RELEASE_DIR}" || return $?
  python3 - "${JOURNAL_FILE}" "${phase}" "${jmode}" "${prev_dir}" "${target_dir}" "${snapshot_dir}" "${prev_runtime_moved}" <<'PY'
import json, os, sys, tempfile, time

journal_path, phase, jmode, prev_dir, target_dir, snapshot_dir, moved_raw = sys.argv[1:8]
doc = {
    "version": 1,
    "phase": phase,
    "mode": jmode,
    "prevCurrentTarget": prev_dir,
    "targetDir": target_dir,
    "snapshotDir": snapshot_dir,
    "prevRuntimeMoved": moved_raw == "1",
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

# Snapshot plugins/registry.json and every managed plugin directory (plus installer-ownership
# markers) BEFORE any offline plugin edit or current-symlink switch.
snapshot_plugins_and_registry() {
  local snapshot_dir="$1"
  local step_name="${2:-snapshot_plugins}"
  local out=""
  if ! out="$(python3 - "${NEXUS_HOME_DIR}" "${RELEASE_DIR}" "${snapshot_dir}" <<'PY'
import json, os, shutil, sys, tempfile
from pathlib import Path

nexus_home = Path(sys.argv[1]).resolve()
release_dir = Path(sys.argv[2]).resolve()
snapshot_dir = Path(sys.argv[3])
plugins_root = nexus_home / "plugins"
reg_path = plugins_root / "registry.json"
managed_ids = ["proxy", "accounts", "mcp-hub", "pact-recorder", "identities", "pact", "lens", "gateway"]

if snapshot_dir.exists():
    shutil.rmtree(snapshot_dir)
dirs_root = snapshot_dir / "dirs"
dirs_root.mkdir(parents=True, exist_ok=True)
os.chmod(snapshot_dir, 0o700)
os.chmod(dirs_root, 0o700)

registry_present = False
if reg_path.is_symlink():
    raise SystemExit(f"ERROR: refusing symlinked {reg_path}")
if reg_path.is_file():
    dst_reg = snapshot_dir / "registry.json"
    shutil.copy2(reg_path, dst_reg)
    os.chmod(dst_reg, 0o600)
    with dst_reg.open("rb") as fh:
        os.fsync(fh.fileno())
    registry_present = True

present_dirs = []
absent_dirs = []
symlink_dirs = []
for pid in managed_ids:
    p = plugins_root / pid
    if p.is_symlink():
        symlink_dirs.append(pid)
    elif p.is_dir():
        dst = dirs_root / pid
        shutil.copytree(p, dst, symlinks=False)
        present_dirs.append(pid)
    elif not p.exists():
        absent_dirs.append(pid)

markers = {}
for pid in ("pact", "lens"):
    mpath = release_dir / f"pre-switch-{pid}-installer-installed"
    if mpath.is_file() and not mpath.is_symlink():
        markers[pid] = mpath.read_text(encoding="utf-8")
    else:
        markers[pid] = None

meta = {
    "version": 1,
    "registryPresent": registry_present,
    "presentDirs": present_dirs,
    "absentDirs": absent_dirs,
    "symlinkDirs": symlink_dirs,
    "installerMarkers": markers,
}
fd, tmp_meta = tempfile.mkstemp(dir=str(snapshot_dir), prefix=".meta.json.")
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(meta, fh, indent=2)
        fh.write("\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_meta, snapshot_dir / "meta.json")
    dir_fd = os.open(str(snapshot_dir), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
except BaseException:
    if os.path.exists(tmp_meta):
        os.unlink(tmp_meta)
    raise
print(f"snapshot:registry={registry_present}:dirs={len(present_dirs)}:absent={len(absent_dirs)}")
PY
)"; then
    set_last_failure "${step_name}" "${out}"
    log_step "${step_name}" 1 "${out}"
    return 1
  fi
  log_step "${step_name}" 0 "${out}"
  return 0
}

# Restore plugins/registry.json, managed plugin directories, and installer-ownership markers
# from a snapshot captured prior to an aborted or interrupted switch. Never removes/overwrites
# symlinks. Returns non-zero if snapshot is missing/corrupt or restore fails.
restore_plugins_and_registry_from_snapshot() {
  local snapshot_dir="$1"
  local step_name="${2:-restore_plugins_snapshot}"
  local out=""
  if ! out="$(python3 - "${NEXUS_HOME_DIR}" "${RELEASE_DIR}" "${snapshot_dir}" <<'PY'
import json, os, shutil, sys, tempfile
from pathlib import Path

nexus_home = Path(sys.argv[1]).resolve()
release_dir = Path(sys.argv[2]).resolve()
snapshot_dir = Path(sys.argv[3])
meta_path = snapshot_dir / "meta.json"
if not meta_path.is_file():
    raise SystemExit(f"ERROR: missing snapshot metadata {meta_path}")
meta = json.loads(meta_path.read_text(encoding="utf-8"))
plugins_root = nexus_home / "plugins"
plugins_root.mkdir(parents=True, exist_ok=True)
dirs_root = snapshot_dir / "dirs"
reg_path = plugins_root / "registry.json"

if reg_path.is_symlink():
    raise SystemExit(f"ERROR: refusing symlinked {reg_path}")

# Verify all snapshotted dirs exist before mutating live plugins/.
for pid in meta.get("presentDirs") or []:
    src = dirs_root / pid
    if not src.is_dir():
        raise SystemExit(f"ERROR: snapshot missing directory {src}")
    dst = plugins_root / pid
    if dst.is_symlink():
        raise SystemExit(f"ERROR: refusing symlinked plugin dir {dst}")

if meta.get("registryPresent") and not (snapshot_dir / "registry.json").is_file():
    raise SystemExit(f"ERROR: snapshot missing registry.json in {snapshot_dir}")

# Stage all restored directories first so live plugins remain intact if copying fails.
staged = []
backups = []
removed_backups = []
try:
    for pid in meta.get("presentDirs") or []:
        src = dirs_root / pid
        stg = Path(tempfile.mkdtemp(dir=str(plugins_root), prefix=f".{pid}.restore."))
        shutil.copytree(src, stg, dirs_exist_ok=True, symlinks=False)
        staged.append((pid, stg))

    for pid, stg in staged:
        dst = plugins_root / pid
        bak = plugins_root / f".{pid}.restore-prev.{os.getpid()}"
        if bak.exists():
            shutil.rmtree(bak)
        if dst.exists():
            dst.rename(bak)
            backups.append((dst, bak))
        stg.rename(dst)

    for pid in meta.get("absentDirs") or []:
        dst = plugins_root / pid
        if dst.is_dir() and not dst.is_symlink():
            bak = plugins_root / f".{pid}.restore-absent.{os.getpid()}"
            if bak.exists():
                shutil.rmtree(bak)
            dst.rename(bak)
            removed_backups.append((dst, bak))

    if meta.get("registryPresent"):
        src_reg = snapshot_dir / "registry.json"
        fd, tmp_reg = tempfile.mkstemp(dir=str(plugins_root), prefix=".registry.json.")
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(src_reg.read_bytes())
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_reg, reg_path)
            dir_fd = os.open(str(plugins_root), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except BaseException:
            if os.path.exists(tmp_reg):
                os.unlink(tmp_reg)
            raise
    elif reg_path.exists():
        reg_path.unlink()

    markers = meta.get("installerMarkers") or {}
    for pid, content in markers.items():
        if pid not in ("pact", "lens"):
            continue
        mpath = release_dir / f"pre-switch-{pid}-installer-installed"
        if content is None:
            if mpath.exists() and not mpath.is_symlink():
                mpath.unlink()
        else:
            fd, tmp_m = tempfile.mkstemp(dir=str(release_dir), prefix=f".marker-{pid}.")
            try:
                os.fchmod(fd, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(content)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_m, mpath)
            except BaseException:
                if os.path.exists(tmp_m):
                    os.unlink(tmp_m)
                raise
except BaseException:
    for pid, stg in staged:
        if stg.exists():
            shutil.rmtree(stg, ignore_errors=True)
    for dst, bak in reversed(removed_backups):
        if bak.exists() and not dst.exists():
            bak.rename(dst)
    for dst, bak in reversed(backups):
        if dst.exists() and not dst.is_symlink():
            shutil.rmtree(dst, ignore_errors=True)
        if bak.exists():
            bak.rename(dst)
    raise

for _dst, bak in backups + removed_backups:
    if bak.exists():
        shutil.rmtree(bak, ignore_errors=True)
print(f"restored:registry={meta.get('registryPresent')}:dirs={len(staged)}:removed={len(removed_backups)}")
PY
)"; then
    set_last_failure "${step_name}" "${out}"
    log_step "${step_name}" 1 "${out}"
    return 1
  fi
  log_step "${step_name}" 0 "${out}"
  return 0
}

cleanup_deferred_prev_dirs() {
  if [[ -z "${DEFERRED_PREV_LIST}" || ! -f "${DEFERRED_PREV_LIST}" ]]; then
    return 0
  fi
  local p=""
  while IFS= read -r p; do
    if [[ -n "${p}" && -d "${p}" && ! -L "${p}" ]]; then
      rm -rf -- "${p}" 2>/dev/null || true
    fi
  done < "${DEFERRED_PREV_LIST}"
  rm -f -- "${DEFERRED_PREV_LIST}" 2>/dev/null || true
  DEFERRED_PREV_LIST=""
}

# If a prior run crashed or lost power mid-switch, recover from switch-journal.json
# BEFORE proceeding (confirming services are stopped first; never restarting into
# an inconsistent state).
recover_interrupted_journal_if_any() {
  [[ -f "${JOURNAL_FILE}" ]] || return 0
  local jinfo=""
  if ! jinfo="$(python3 - "${JOURNAL_FILE}" <<'PY'
import json, sys
try:
    d = json.load(open(sys.argv[1], "r", encoding="utf-8"))
except Exception as exc:
    print(f"CORRUPT\t{exc}")
    sys.exit(0)
print("\t".join([
    str(d.get("phase") or ""),
    str(d.get("mode") or ""),
    str(d.get("prevCurrentTarget") or ""),
    str(d.get("targetDir") or ""),
    str(d.get("snapshotDir") or ""),
    "1" if d.get("prevRuntimeMoved") else "0",
]))
PY
)"; then
    echo "ERROR: unable to inspect ${JOURNAL_FILE}" >&2
    exit 1
  fi

  local jphase="" jmode="" jprev="" jtarget="" jsnap="" jmoved="0"
  IFS=$'\t' read -r jphase jmode jprev jtarget jsnap jmoved <<< "${jinfo}"
  case "${jphase}" in
    COMMITTED|ROLLED_BACK|"")
      return 0
      ;;
    CORRUPT)
      echo "ERROR: switch journal ${JOURNAL_FILE} is corrupt (${jmode}); refusing offline writes or restart." >&2
      log_step "interrupted_journal_corrupt" 1 "${jmode}"
      exit 1
      ;;
    SWAPPING|ROLLING_BACK)
      echo "Detected interrupted switch journal (phase=${jphase}, mode=${jmode}) — restoring previous consistent state..." >&2
      log_step "interrupted_journal_detected:phase=${jphase}:mode=${jmode}" 1 "snapshot=${jsnap}"
      if ! stop_services_and_confirm_stopped 0 "interrupted_journal_stop"; then
        echo "ERROR: cannot confirm services are stopped while recovering ${JOURNAL_FILE}; aborting with no offline writes." >&2
        exit 1
      fi
      if [[ -z "${jsnap}" || ! -f "${jsnap}/meta.json" ]]; then
        echo "ERROR: interrupted switch journal references missing snapshot '${jsnap}'; refusing restart." >&2
        log_step "interrupted_journal_missing_snapshot" 1 "${jsnap}"
        exit 1
      fi
      if [[ -d "${RELEASE_DIR}/runtime.prev" && ! -d "${RELEASE_DIR}/runtime" ]]; then
        mv -T "${RELEASE_DIR}/runtime.prev" "${RELEASE_DIR}/runtime"
      fi
      if ! restore_plugins_and_registry_from_snapshot "${jsnap}" "interrupted_journal_restore_plugins"; then
        echo "ERROR: failed to restore plugins/registry from ${jsnap}; refusing restart into inconsistent state." >&2
        exit 1
      fi
      if [[ -n "${jprev}" && -d "${jprev}/runtime" ]]; then
        ln -sfnT "${jprev}" "${CURRENT_LINK}"
      fi
      write_switch_journal "ROLLED_BACK" "${jmode}" "${jprev}" "${jtarget}" "${jsnap}" "0"
      log_step "interrupted_journal_recovered:to=${jprev}" 0 "continuing ${MODE}"
      ;;
    *)
      echo "ERROR: unknown switch journal phase '${jphase}' in ${JOURNAL_FILE}; refusing offline writes." >&2
      exit 1
      ;;
  esac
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
  if ! out="$(python3 - "${reg_path}" "${gw_pkg}" "${STATE_ROOT}" "${NEXUS_HOME_DIR}" "${DEFERRED_PREV_LIST}" <<'PY'
import hashlib, json, os, shutil, sys, tempfile, time
from pathlib import Path

reg_path = Path(sys.argv[1])
gw_pkg = Path(sys.argv[2]).resolve()
state_root = Path(sys.argv[3]).resolve()
nexus_home = Path(sys.argv[4]).resolve()
deferred_prev_list = sys.argv[5] if len(sys.argv) > 5 else ""
plugins_gw_dir = (nexus_home / "plugins" / "gateway").resolve()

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
is_plugins_copy = existing_dir == plugins_gw_dir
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
    if deferred_prev_list:
        with open(deferred_prev_list, "a", encoding="utf-8") as df:
            df.write(f"{backup_old}\n")
    else:
        shutil.rmtree(backup_old, ignore_errors=True)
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
# Keeps .prev directories until registry.json is atomically committed (and optionally until
# the caller marks the switch journal COMMITTED/ROLLED_BACK).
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
  if ! out="$(python3 - "${reg_path}" "${target_runtime}" "${NEXUS_HOME_DIR}" "${RELEASE_DIR}" "${is_rollback}" "${DEFERRED_PREV_LIST}" <<'PY'
import hashlib, json, os, shutil, sys, tempfile, time
from pathlib import Path

reg_path = Path(sys.argv[1])
target_runtime = Path(sys.argv[2]).resolve()
nexus_home = Path(sys.argv[3]).resolve()
release_dir = Path(sys.argv[4]).resolve()
is_rollback = sys.argv[5] == "1"
deferred_prev_list = sys.argv[6] if len(sys.argv) > 6 else ""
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
        if is_rollback and pid == "lens" and not src.is_dir():
            backup = release_dir / "pre-switch-lens-plugin"
            if (backup / "nexus-plugin.json").is_file():
                src = backup
        dst = plugins_root / pid
        expected_dst = dst.resolve()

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
        if want_remove:
            if not owner_marker.is_file() or owner_marker.is_symlink():
                changed.append(f"{pid}=kept_not_installer_owned")
                continue
            try:
                owner_doc = json.loads(owner_marker.read_text(encoding="utf-8"))
            except Exception:
                changed.append(f"{pid}=kept_unreadable_owner_marker")
                continue
            expected_manifest_sha = str(owner_doc.get("manifestSha256") or "")
            cur_manifest_path = dst / "nexus-plugin.json"
            if expected_manifest_sha:
                if not cur_manifest_path.is_file() or cur_manifest_path.is_symlink():
                    changed.append(f"{pid}=kept_missing_manifest")
                    continue
                if sha256_file(cur_manifest_path).lower() != expected_manifest_sha.lower():
                    changed.append(f"{pid}=kept_modified_since_install")
                    continue
            if dst.is_symlink():
                changed.append(f"{pid}=kept_symlink")
                continue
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
            shutil.copytree(src, staging, dirs_exist_ok=True, symlinks=False)
            for root_d, _dirs, files in os.walk(staging):
                for fn in files:
                    fp = Path(root_d) / fn
                    if "/bin/" in str(fp).replace("\\", "/"):
                        fp.chmod(0o755)
            verify_manifest_files(staging, manifest)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise

        manifest_sha = sha256_file(staging / "nexus-plugin.json")
        record_marker = None
        if not is_rollback and pid in ("pact", "lens") and absent_marker.is_file():
            record_marker = {
                "plugin": pid,
                "version": manifest.get("version"),
                "manifestSha256": manifest_sha,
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
        rec["installDir"] = str(dst.resolve())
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

# Clean up .prev dirs ONLY after registry.json is committed (or defer until journal commit).
all_prev = [bak for _dst, bak in prev_backups + removed_backups if bak.exists()]
if all_prev:
    if deferred_prev_list:
        with open(deferred_prev_list, "a", encoding="utf-8") as df:
            for bak in all_prev:
                df.write(f"{bak}\n")
    else:
        for bak in all_prev:
            shutil.rmtree(bak, ignore_errors=True)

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

backup_pre_switch_state() {
  local prefix="${1:-pre-switch-backup}"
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
  for rel in \
    "nexus.db" "nexus.db-wal" "nexus.db-shm" \
    "transport.db" "transport.db-wal" "transport.db-shm" \
    "gateway.db" "gateway.db-wal" "gateway.db-shm" \
    "accounts/registry.sqlite3" "accounts/registry.sqlite3-wal" "accounts/registry.sqlite3-shm" \
    "lens-bridge/lens.db" "lens-bridge/lens.db-wal" "lens-bridge/lens.db-shm" \
    "plugins/registry.json"; do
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

  local -a pact_roots=("${NEXUS_HOME_DIR}/recordings" "${NEXUS_HOME_DIR}/pact")
  if [[ -n "${custom_rec_root}" && -d "${custom_rec_root}" ]]; then
    local norm_custom norm_def
    norm_custom="$(readlink -f -- "${custom_rec_root}" 2>/dev/null || echo "${custom_rec_root}")"
    norm_def="$(readlink -f -- "${NEXUS_HOME_DIR}/recordings" 2>/dev/null || echo "${NEXUS_HOME_DIR}/recordings")"
    if [[ "${norm_custom}" != "${norm_def}" ]]; then
      pact_roots+=("${custom_rec_root}")
    fi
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
    done < <(find "${pbase}" -type f -name '*.pact' -print0 2>/dev/null)
  done

  while IFS= read -r -d '' pfile; do
    pact_rel="$(basename -- "${pfile}")"
    cp -p -- "${pfile}" "${bdir}/${pact_rel}" || return $?
    chmod 600 "${bdir}/${pact_rel}" || return $?
    fsize="$(stat -c '%s' -- "${bdir}/${pact_rel}" 2>/dev/null || echo 0)"
    total_bytes=$((total_bytes + fsize))
    copied=$((copied + 1))
  done < <(find "${NEXUS_HOME_DIR}" -maxdepth 1 -type f -name '*.pact' -print0 2>/dev/null)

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
  echo "DRY-RUN OK:"
  echo "  staged:   ${STAGED_RUNTIME} (SHA256SUMS + nexus ${NEXUS_VERSION} + lens-bridge + gateway ${GATEWAY_PLUGIN_VERSION} + proxy + pact-recorder verified)"
  echo "  install:  ${RELEASE_DIR}"
  echo "  rollback: ${ROLLBACK_DIR} (preserved untouched)"
  echo "  commit:   ${SOURCE_COMMIT} (tree ${SOURCE_TREE})"
  echo "  proxy:    ${PROXY_COMMIT}"
  echo "  timeout:  ${WAIT_TIMEOUT_SECS}s (progress every ${PROGRESS_INTERVAL_SECS}s)"
  show_status
}

CRITICAL_RESTORE_TARGET=""
CRITICAL_ACTIVE=0
CRITICAL_RECOVERED=0
CRITICAL_SNAPSHOT_DIR=""
CRITICAL_JOURNAL_ACTIVE=0
CRITICAL_JOURNAL_MODE=""
CRITICAL_SERVICES_STOPPED=0

migrate_recording_root_config() {
  local nexus_home="${NEXUS_HOME_DIR}"
  local systemd_user_dir="${XDG_CONFIG_HOME:-${HOME}/.config}/systemd/user"
  local live_env=""
  if command -v systemctl >/dev/null 2>&1; then
    live_env="$(systemctl --user show --property=Environment --value nexus-gateway.service 2>/dev/null || true)"
  fi

  local migrate_out=""
  if ! migrate_out="$(_NEXUS_GW_LIVE_ENV="${live_env}" python3 - "${nexus_home}" "${systemd_user_dir}" "${HOME}" <<'PY'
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

nexus_home, systemd_user_dir, home_dir = sys.argv[1:4]
live_env = os.environ.get("_NEXUS_GW_LIVE_ENV", "")
target = os.path.join(nexus_home, "nexus.toml")

# Refuse symlinks or non-regular files at the target path before touching services.
if os.path.islink(target):
    print(f"ERROR: refusing to follow symlink {target}", file=sys.stderr)
    sys.exit(1)
existing_text = ""
if os.path.exists(target):
    st = os.lstat(target)
    if not stat.S_ISREG(st.st_mode):
        print(f"ERROR: {target} is not a regular file", file=sys.stderr)
        sys.exit(1)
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
            print("preserved")
            sys.exit(0)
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
    root = os.path.join(nexus_home, "recordings")
    source = "default"

if "\x00" in root or "\n" in root or "\r" in root or not root.startswith("/"):
    print(f"ERROR: invalid NEXUS_RECORDING_ROOT (must be absolute path): {root!r}", file=sys.stderr)
    sys.exit(1)

# Never write a missing directory as the configured setting or create an empty one.
# For a missing non-default custom Gateway archive, fail closed before stopping services so
# the upgraded daemon/Gateway cannot silently switch to default $NEXUS_HOME/recordings and split history.
default_root = os.path.join(nexus_home, "recordings")
if not os.path.isdir(root):
    if source != "default" and os.path.normpath(root) != os.path.normpath(default_root):
        print(
            f"ERROR: configured Gateway NEXUS_RECORDING_ROOT does not exist: {root}",
            file=sys.stderr,
        )
        sys.exit(1)
    print(f"skipped_missing:{source}:{root}")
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

fd, tmp_path = tempfile.mkstemp(prefix=".nexus.toml.", dir=nexus_home)
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(updated_text.encode("utf-8"))
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, target)
except BaseException:
    try:
        os.unlink(tmp_path)
    except OSError:
        pass
    raise

print(f"wrote:{source}:{root}")
PY
)"; then
    set_last_failure "recording_root_migration" "failed to migrate [recording].root in ${nexus_home}/nexus.toml"
    echo "ERROR: failed to migrate [recording].root in ${nexus_home}/nexus.toml" >&2
    return 1
  fi

  case "${migrate_out}" in
    preserved)
      log_step "recording_root_preserved" 0
      ;;
    skipped_missing:*)
      log_step "recording_root_skipped_missing:${migrate_out#skipped_missing:}" 0
      ;;
    wrote:*)
      log_step "recording_root_migrated:${migrate_out#wrote:}" 0
      ;;
  esac
}

recover_from_critical_abort() {
  local reason="${1:-error}"
  local exit_code="${2:-1}"
  if [[ "${CRITICAL_ACTIVE}" != "1" || "${CRITICAL_RECOVERED}" == "1" ]]; then
    return 0
  fi
  CRITICAL_RECOVERED=1
  CRITICAL_ACTIVE=0
  trap '' INT TERM
  trap - EXIT
  set +e

  echo "" >&2
  echo "Install aborted (${reason}) before new Nexus started — restoring previous Nexus..." >&2
  log_step "critical_abort_recover_start:reason=${reason}" 1

  local restore_dir="${CRITICAL_RESTORE_TARGET:-${ROLLBACK_DIR}}"
  local restore_label
  restore_label="$(basename -- "${restore_dir}")"
  local state_consistent=1

  if [[ "${CRITICAL_JOURNAL_ACTIVE}" == "1" ]]; then
    if ! stop_services_and_confirm_stopped 0 "critical_abort_confirm_stop"; then
      state_consistent=0
      log_step "critical_abort_inconsistent_no_restart" 1 "cannot confirm services stopped while journal active"
      echo "ERROR: Abort (${reason}) cannot confirm services stopped; refusing offline restore or restart." >&2
    elif [[ -d "${RELEASE_DIR}/runtime.prev" && ! -d "${RELEASE_DIR}/runtime" ]]; then
      mv -T "${RELEASE_DIR}/runtime.prev" "${RELEASE_DIR}/runtime" 2>/dev/null || state_consistent=0
    fi
    if [[ "${state_consistent}" == "1" && -n "${CRITICAL_SNAPSHOT_DIR}" && -f "${CRITICAL_SNAPSHOT_DIR}/meta.json" ]]; then
      if ! restore_plugins_and_registry_from_snapshot "${CRITICAL_SNAPSHOT_DIR}" "critical_abort_restore_plugins"; then
        state_consistent=0
        log_step "critical_abort_inconsistent_no_restart" 1 "plugin/registry snapshot restore failed"
        echo "ERROR: Abort (${reason}) failed to restore plugins/registry snapshot; refusing restart into inconsistent state." >&2
      fi
    elif [[ "${state_consistent}" == "1" ]]; then
      state_consistent=0
      log_step "critical_abort_inconsistent_no_restart" 1 "missing plugin snapshot metadata"
      echo "ERROR: Abort (${reason}) missing plugin snapshot metadata; refusing restart into inconsistent state." >&2
    fi
    if [[ "${state_consistent}" == "1" ]]; then
      if [[ -d "${restore_dir}/runtime" ]]; then
        ln -sfnT "${restore_dir}" "${CURRENT_LINK}" || state_consistent=0
      fi
      if [[ "${state_consistent}" == "1" ]]; then
        write_switch_journal "ROLLED_BACK" "${CRITICAL_JOURNAL_MODE}" "${restore_dir}" "${restore_dir}" "${CRITICAL_SNAPSHOT_DIR}" "0" || state_consistent=0
        cleanup_deferred_prev_dirs
        CRITICAL_JOURNAL_ACTIVE=0
      fi
    fi
  else
    # No offline writes were started (journal not yet active).
    if [[ "${CRITICAL_SERVICES_STOPPED}" != "1" ]]; then
      log_step "critical_abort_before_stop:to=${restore_label}" 1 "no offline edits were performed"
      echo "Aborted cleanly before stopping services (${reason}); nothing was changed." >&2
      exit "${exit_code}"
    fi
    if [[ -d "${restore_dir}/runtime" ]]; then
      ln -sfnT "${restore_dir}" "${CURRENT_LINK}"
    fi
  fi

  if [[ "${state_consistent}" != "1" ]]; then
    echo "ERROR: Leaving ${JOURNAL_FILE} in place; re-run the installer to recover once the issue is resolved." >&2
    exit "${exit_code}"
  fi

  systemctl --user daemon-reload >/dev/null 2>&1 || true

  local r_start=${SECONDS}
  local r_deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
  if start_and_wait_stack "${restore_label}" "${r_deadline}" "${r_start}"; then
    log_step "critical_abort_recovered:to=${restore_label}" 1
    echo "Aborted cleanly: nothing was changed, your old Nexus is running (${restore_dir})." >&2
  else
    report_last_failure "critical_abort_recovery"
    echo "ERROR: Install aborted (${reason}) and automatic restart of ${restore_dir} failed." >&2
    echo "Run manually: systemctl --user start nexus-daemon.service nexus-gateway.service" >&2
  fi
  exit "${exit_code}"
}

do_install() {
  mkdir -p "${STATE_ROOT}"
  exec 9>"${LOCK_FILE}"
  flock -n 9 || { echo "ERROR: another installer holds ${LOCK_FILE}" >&2; exit 1; }

  verify_staged_runtime
  [[ -d "${ROLLBACK_DIR}/runtime" ]] || { echo "ERROR: rollback target ${ROLLBACK_DIR}/runtime not found" >&2; exit 1; }

  confirm_warning "install Nexus ${NEXUS_VERSION} (${RELEASE_ID}) replacing ${ROLLBACK_ID}"

  mkdir -p "${RELEASE_DIR}"
  chmod 700 "${RELEASE_DIR}"
  log_step "install_start" 0

  # Recover from any crashed or power-cut switch before touching runtime or plugins.
  recover_interrupted_journal_if_any

  local prev_target=""
  local prev_target_path=""
  if [[ -L "${CURRENT_LINK}" ]]; then
    prev_target_path="$(readlink -f -- "${CURRENT_LINK}")"
    prev_target="$(basename -- "${prev_target_path}")"
  fi

  # Stage and verify into runtime.staging BEFORE stopping services (safe on re-install; preserves existing backups!)
  rm -rf "${RELEASE_DIR}/runtime.staging" "${RELEASE_DIR}/runtime.prev"
  cp -a "${STAGED_RUNTIME}" "${RELEASE_DIR}/runtime.staging"
  chmod -R u+rwX,go-rwx "${RELEASE_DIR}/runtime.staging"
  (cd "${RELEASE_DIR}/runtime.staging" && sha256sum --check --strict --quiet SHA256SUMS)
  log_step "stage_runtime" 0

  # Migrate [recording].root in nexus.toml BEFORE stopping or modifying any services.
  migrate_recording_root_config

  # Guard the entire stopped-service window (stop -> backup -> snapshot -> swap -> daemon-reload):
  # any failure or Ctrl-C restores snapshot + prev_target and only restarts once consistent.
  CRITICAL_RESTORE_TARGET="${prev_target_path:-${ROLLBACK_DIR}}"
  CRITICAL_RECOVERED=0
  CRITICAL_ACTIVE=1
  CRITICAL_JOURNAL_ACTIVE=0
  CRITICAL_JOURNAL_MODE="install"
  CRITICAL_SNAPSHOT_DIR=""
  CRITICAL_SERVICES_STOPPED=0
  trap 'recover_from_critical_abort INT 130' INT
  trap 'recover_from_critical_abort TERM 143' TERM
  trap 'rc=$?; recover_from_critical_abort error "${rc}"' EXIT

  stop_services_and_confirm_stopped 1 "quiet_stop" || exit $?
  CRITICAL_SERVICES_STOPPED=1

  backup_pre_switch_state
  snapshot_pre_switch_lens_plugin

  local op_stamp
  op_stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  CRITICAL_SNAPSHOT_DIR="${RELEASE_DIR}/switch-snapshot-install-${op_stamp}-$$"
  snapshot_plugins_and_registry "${CRITICAL_SNAPSHOT_DIR}" "snapshot_plugins_install" || exit $?
  DEFERRED_PREV_LIST="$(mktemp "${RELEASE_DIR}/.deferred-prev.XXXXXX")"
  write_switch_journal "SWAPPING" "install" "${CRITICAL_RESTORE_TARGET}" "${RELEASE_DIR}" "${CRITICAL_SNAPSHOT_DIR}" "0" || exit $?
  CRITICAL_JOURNAL_ACTIVE=1

  if [[ -d "${RELEASE_DIR}/runtime" ]]; then
    mv -T "${RELEASE_DIR}/runtime" "${RELEASE_DIR}/runtime.prev"
  fi
  mv -T "${RELEASE_DIR}/runtime.staging" "${RELEASE_DIR}/runtime"
  printf '%s\n' "${ROLLBACK_ID}" > "${RELEASE_DIR}/rollback-baseline"
  chmod 600 "${RELEASE_DIR}/rollback-baseline"
  ln -sfnT "${RELEASE_DIR}" "${CURRENT_LINK}"
  log_step "current_swap:from=${prev_target:-none}:to=${RELEASE_ID}" 0
  sync_bundled_plugins_offline "${RELEASE_DIR}/runtime" "sync_bundled_plugins_install" 0 || exit $?
  sync_gateway_plugin_registration "${RELEASE_DIR}/runtime" "sync_gateway_plugin_install" || exit $?

  write_switch_journal "COMMITTED" "install" "${CRITICAL_RESTORE_TARGET}" "${RELEASE_DIR}" "${CRITICAL_SNAPSHOT_DIR}" "0" || exit $?
  CRITICAL_JOURNAL_ACTIVE=0
  cleanup_deferred_prev_dirs
  rm -rf "${RELEASE_DIR}/runtime.prev"

  systemctl --user daemon-reload

  # Disarm critical-window trap now that the normal start + auto-rollback branch takes over.
  CRITICAL_ACTIVE=0
  trap - INT TERM EXIT

  local start_s=${SECONDS}
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
  LAST_FAIL_CHECK=""
  LAST_FAIL_DETAIL=""

  if start_and_wait_stack "${RELEASE_ID}" "${deadline}" "${start_s}"; then
    log_step "wait_stack_ready" 0
    if wait_daemon_ready "${RELEASE_ID}" "${deadline}" "${start_s}" \
       && wait_gateway_health "${RELEASE_ID}" "${deadline}" "${start_s}" \
       && verify_post_switch_with_retry "${RELEASE_ID}" "${deadline}" "${start_s}"; then
      log_step "install_done" 0
      echo "INSTALLED ${RELEASE_ID} (rollback available via: $0 --rollback)"
      return 0
    fi
  fi

  report_last_failure "install"
  log_step "wait_stack_failed_rolling_back" 1 "${LAST_FAIL_CHECK}: ${LAST_FAIL_DETAIL}"

  if ! stop_services_and_confirm_stopped 0 "auto_rollback_stop"; then
    report_last_failure "auto_rollback_stop"
    log_step "auto_rollback_aborted_stop_failed:to=${ROLLBACK_ID}" 1 "${LAST_FAIL_CHECK}: ${LAST_FAIL_DETAIL}"
    echo "ERROR: Install of ${RELEASE_ID} failed AND services could not be confirmed stopped for automatic rollback." >&2
    exit 1
  fi
  if ! backup_pre_switch_state "pre-auto-rollback-backup"; then
    log_step "pre_auto_rollback_backup_failed" 1 "unable to save ${NEXUS_VERSION} state before auto-rollback"
    echo "WARNING: failed to save pre-auto-rollback backup before rolling back to ${ROLLBACK_ID}" >&2
  fi
  local arb_stamp
  arb_stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  local arb_snapshot="${RELEASE_DIR}/switch-snapshot-auto-rollback-${arb_stamp}-$$"
  if ! snapshot_plugins_and_registry "${arb_snapshot}" "snapshot_plugins_auto_rollback"; then
    log_step "auto_rollback_snapshot_failed:to=${ROLLBACK_ID}" 1 "refusing offline rollback without snapshot"
    echo "ERROR: Install of ${RELEASE_ID} failed AND auto-rollback snapshot failed; refusing restart into inconsistent state." >&2
    exit 1
  fi
  DEFERRED_PREV_LIST="$(mktemp "${RELEASE_DIR}/.deferred-prev.XXXXXX")"
  if ! write_switch_journal "ROLLING_BACK" "auto_rollback" "${RELEASE_DIR}" "${ROLLBACK_DIR}" "${arb_snapshot}" "0"; then
    echo "ERROR: Install of ${RELEASE_ID} failed AND auto-rollback journal write failed; refusing offline edits." >&2
    exit 1
  fi
  ln -sfnT "${ROLLBACK_DIR}" "${CURRENT_LINK}"
  local rb_start=${SECONDS}
  local rb_deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
  LAST_FAIL_CHECK=""
  LAST_FAIL_DETAIL=""
  local -a rb_issues=()
  sync_bundled_plugins_offline "${ROLLBACK_DIR}/runtime" "sync_bundled_plugins_auto_rollback" 1 || rb_issues+=("plugins")
  sync_gateway_plugin_registration "${ROLLBACK_DIR}/runtime" "sync_gateway_plugin_auto_rollback" || rb_issues+=("gateway-reg")

  if [[ "${#rb_issues[@]}" -gt 0 ]]; then
    if restore_plugins_and_registry_from_snapshot "${arb_snapshot}" "auto_rollback_restore_failed_plugins"; then
      ln -sfnT "${RELEASE_DIR}" "${CURRENT_LINK}"
      write_switch_journal "ROLLED_BACK" "auto_rollback" "${RELEASE_DIR}" "${ROLLBACK_DIR}" "${arb_snapshot}" "0" || true
      cleanup_deferred_prev_dirs
    fi
    local rb_summary="${rb_issues[*]}"
    report_last_failure "auto_rollback_sync"
    log_step "auto_rollback_degraded:to=${ROLLBACK_ID}:failed=${rb_summary// /,}" 1 "${LAST_FAIL_CHECK}: ${LAST_FAIL_DETAIL}"
    echo "ERROR: Install of ${RELEASE_ID} failed; automatic rollback plugin sync failed (${rb_summary}); refusing restart into inconsistent state." >&2
    exit 1
  fi

  write_switch_journal "COMMITTED" "auto_rollback" "${RELEASE_DIR}" "${ROLLBACK_DIR}" "${arb_snapshot}" "0"
  cleanup_deferred_prev_dirs
  systemctl --user daemon-reload

  if start_and_wait_stack "${ROLLBACK_ID}" "${rb_deadline}" "${rb_start}"; then
    verify_post_switch_with_retry "${ROLLBACK_ID}" "${rb_deadline}" "${rb_start}" || rb_issues+=("verify")
    if [[ "${#rb_issues[@]}" -eq 0 ]]; then
      log_step "auto_rollback_done:to=${ROLLBACK_ID}" 1
      echo "ERROR: Install of ${RELEASE_ID} failed; automatically rolled back to healthy ${ROLLBACK_ID}." >&2
    else
      local rb_summary="${rb_issues[*]}"
      report_last_failure "auto_rollback_verify"
      log_step "auto_rollback_degraded:to=${ROLLBACK_ID}:failed=${rb_summary// /,}" 1 "${LAST_FAIL_CHECK}: ${LAST_FAIL_DETAIL}"
      echo "ERROR: Install of ${RELEASE_ID} failed; rolled back to ${ROLLBACK_ID}, but plugin restore/verification failed (${rb_summary})." >&2
    fi
  else
    report_last_failure "auto_rollback"
    log_step "auto_rollback_failed:to=${ROLLBACK_ID}" 1 "${LAST_FAIL_CHECK}: ${LAST_FAIL_DETAIL}"
    echo "ERROR: Install of ${RELEASE_ID} failed AND automatic rollback to ${ROLLBACK_ID} did not become healthy." >&2
  fi
  exit 1
}

do_rollback() {
  mkdir -p "${STATE_ROOT}"
  exec 9>"${LOCK_FILE}"
  flock -n 9 || { echo "ERROR: another installer holds ${LOCK_FILE}" >&2; exit 1; }

  [[ -d "${ROLLBACK_DIR}/runtime" ]] || { echo "ERROR: rollback target ${ROLLBACK_DIR}/runtime not found" >&2; exit 1; }

  confirm_warning "roll back Nexus from ${RELEASE_ID} to ${ROLLBACK_ID}"
  log_step "rollback_start:to=${ROLLBACK_ID}" 0

  # Recover from any crashed or power-cut switch before touching runtime or plugins.
  recover_interrupted_journal_if_any

  local prev_target_path=""
  if [[ -L "${CURRENT_LINK}" ]]; then
    prev_target_path="$(readlink -f -- "${CURRENT_LINK}" 2>/dev/null || true)"
  fi

  CRITICAL_RESTORE_TARGET="${prev_target_path:-${ROLLBACK_DIR}}"
  CRITICAL_RECOVERED=0
  CRITICAL_ACTIVE=1
  CRITICAL_JOURNAL_ACTIVE=0
  CRITICAL_JOURNAL_MODE="rollback"
  CRITICAL_SNAPSHOT_DIR=""
  CRITICAL_SERVICES_STOPPED=0
  trap 'recover_from_critical_abort INT 130' INT
  trap 'recover_from_critical_abort TERM 143' TERM
  trap 'rc=$?; recover_from_critical_abort error "${rc}"' EXIT

  stop_services_and_confirm_stopped 1 "rollback_stop" || exit $?
  CRITICAL_SERVICES_STOPPED=1

  backup_pre_switch_state "pre-rollback-backup" || exit $?

  local rb_stamp
  rb_stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  CRITICAL_SNAPSHOT_DIR="${RELEASE_DIR}/switch-snapshot-rollback-${rb_stamp}-$$"
  snapshot_plugins_and_registry "${CRITICAL_SNAPSHOT_DIR}" "snapshot_plugins_rollback" || exit $?
  DEFERRED_PREV_LIST="$(mktemp "${RELEASE_DIR}/.deferred-prev.XXXXXX")"
  write_switch_journal "ROLLING_BACK" "rollback" "${CRITICAL_RESTORE_TARGET}" "${ROLLBACK_DIR}" "${CRITICAL_SNAPSHOT_DIR}" "0" || exit $?
  CRITICAL_JOURNAL_ACTIVE=1

  ln -sfnT "${ROLLBACK_DIR}" "${CURRENT_LINK}"
  sync_bundled_plugins_offline "${ROLLBACK_DIR}/runtime" "sync_bundled_plugins_rollback" 1 || exit $?
  sync_gateway_plugin_registration "${ROLLBACK_DIR}/runtime" "sync_gateway_plugin_rollback" || exit $?

  write_switch_journal "COMMITTED" "rollback" "${CRITICAL_RESTORE_TARGET}" "${ROLLBACK_DIR}" "${CRITICAL_SNAPSHOT_DIR}" "0" || exit $?
  CRITICAL_JOURNAL_ACTIVE=0
  cleanup_deferred_prev_dirs

  systemctl --user daemon-reload

  CRITICAL_ACTIVE=0
  trap - INT TERM EXIT

  local start_s=${SECONDS}
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
  LAST_FAIL_CHECK=""
  LAST_FAIL_DETAIL=""

  if start_and_wait_stack "${ROLLBACK_ID}" "${deadline}" "${start_s}" \
     && wait_daemon_ready "${ROLLBACK_ID}" "${deadline}" "${start_s}" \
     && wait_gateway_health "${ROLLBACK_ID}" "${deadline}" "${start_s}" \
     && verify_post_switch_with_retry "${ROLLBACK_ID}" "${deadline}" "${start_s}"; then
    log_step "rollback_done:to=${ROLLBACK_ID}" 0
    echo "ROLLED BACK to ${ROLLBACK_ID}"
  else
    report_last_failure "rollback"
    log_step "rollback_health_failed" 1 "${LAST_FAIL_CHECK}: ${LAST_FAIL_DETAIL}"
    echo "ERROR: Rollback to ${ROLLBACK_ID} failed verification." >&2
    exit 1
  fi
}

case "${MODE}" in
  --install)  do_install ;;
  --rollback) do_rollback ;;
  --status)   show_status ;;
  --dry-run)  do_dry_run ;;
  -h|--help)  usage ;;
  *)          usage >&2; exit 2 ;;
esac
