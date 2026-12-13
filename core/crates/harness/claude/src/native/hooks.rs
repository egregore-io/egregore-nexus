//! Launch-local Claude hook settings for the native headed bridge.
//!
//! Listener hook commands append Claude's hook stdin to object-stream files inside the per-runtime
//! bridge directory so the forwarder can tail them without relying on PTY screen scraping.
//! Synchronous request hooks (`PermissionRequest`, `Elicitation`) record strictly bounded,
//! body-free metadata to a dedicated bounded request log under a deadline-bounded `flock` before
//! querying the daemon's authenticated hook decision socket within one absolute end-to-end budget.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

/// Claude listener hook events captured by the native bridge.
pub const HOOK_EVENTS: &[&str] = &[
    "SessionStart",
    "Stop",
    "StopFailure",
    "UserPromptSubmit",
    "PreCompact",
    "PostModelSwitch",
    "SubagentStart",
    "SubagentStop",
    "MessageDisplay",
    "PreToolUse",
    "PostToolUse",
];

/// Synchronous Claude request hook events bridged to the daemon's hook decision broker.
pub const REQUEST_HOOK_EVENTS: &[&str] = &["PermissionRequest", "Elicitation"];

/// Default bounded deadline (ms) for synchronous Claude request hooks when an explicit decision
/// timeout is requested. Production settings default to untimed (`CLAUDE_MAX_HOOK_TIMEOUT_SECS`).
pub const DEFAULT_REQUEST_HOOK_TIMEOUT_MS: u64 = 25_000;

/// Explicit Claude settings hook timeout (seconds) when an explicit 25 s bound is desired.
pub const DEFAULT_REQUEST_HOOK_TIMEOUT_SECS: u64 = 25;

/// Longest safe Claude Code command hook timeout in seconds (`~24.85 days`), staying strictly
/// below Node/Bun's 32-bit signed int millisecond `setTimeout` overflow (`2_147_483_647` ms).
pub const CLAUDE_MAX_HOOK_TIMEOUT_SECS: u64 = 2_147_483;

/// Longest safe Claude Code command hook timeout in milliseconds matching [`CLAUDE_MAX_HOOK_TIMEOUT_SECS`].
pub const CLAUDE_MAX_HOOK_TIMEOUT_MS: u64 = CLAUDE_MAX_HOOK_TIMEOUT_SECS * 1_000;

/// Default bounded setup/I/O timeout (ms) for stdin read, `flock`, log commit, socket connect, and
/// request send before entering the wait-for-human-reply phase.
pub const DEFAULT_HOOK_IO_TIMEOUT_MS: u64 = 5_000;

/// Strict producer-side cap (bytes) on synchronous request hook stdin before heap allocation.
pub const MAX_REQUEST_HOOK_STDIN_BYTES: usize = 48 * 1024;

/// Strict producer-side cap (bytes) on serialized NDJSON frames sent to the daemon socket.
pub const MAX_REQUEST_HOOK_FRAME_BYTES: usize = 64 * 1024;

/// Strict producer-side cap (bytes) on socket response accumulation before a newline.
pub const MAX_REQUEST_HOOK_RESPONSE_BYTES: usize = 64 * 1024;

/// Strict byte cap for the bounded synchronous request hook metadata log (512 KiB).
pub const MAX_REQUEST_HOOK_LOG_BYTES: usize = 512 * 1024;

/// Strict entry cap for the bounded synchronous request hook metadata log.
pub const MAX_REQUEST_HOOK_LOG_ENTRIES: usize = 512;

/// Append-only JSON object stream for lifecycle/user-prompt hook records.
pub const HOOK_LOG_FILE: &str = "hooks.jsonl";

/// Dedicated bounded JSONL metadata ring for synchronous request hook invocations.
///
/// Kept separate from [`HOOK_LOG_FILE`] so bounded compaction never disturbs the native
/// forwarder's byte-offset cursor over listener hook records.
pub const REQUEST_HOOK_LOG_FILE: &str = "request_hooks.jsonl";

/// Append-only JSON object stream for Claude message-display delta records.
pub const MESSAGE_DELTA_LOG_FILE: &str = "message_display.jsonl";

/// Launch-local Nexus identity stamped into a Claude native bridge directory.
pub const BRIDGE_IDENTITY_FILE: &str = "identity.env";

/// Atomic launch-local snapshot for Claude `statusLine` context & rate-limit telemetry.
pub const STATUSLINE_FILE: &str = "statusline.json";

/// Return the lifecycle hook log path for `bridge_dir`.
pub fn hook_log_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(HOOK_LOG_FILE)
}

/// Return the bounded synchronous request hook metadata log path for `bridge_dir`.
pub fn request_hook_log_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(REQUEST_HOOK_LOG_FILE)
}

/// Return the message-display delta log path for `bridge_dir`.
pub fn message_delta_log_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(MESSAGE_DELTA_LOG_FILE)
}

/// Return the launch-local identity path for `bridge_dir`.
pub fn identity_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(BRIDGE_IDENTITY_FILE)
}

/// Return the launch-local statusline telemetry snapshot path for `bridge_dir`.
pub fn statusline_path(bridge_dir: &Path) -> PathBuf {
    bridge_dir.join(STATUSLINE_FILE)
}

/// Return the shell command Claude should run for its `statusLine` hook.
///
/// Captures strictly whitelisted numeric context-window and rate-limit telemetry into
/// `<bridge_dir>/statusline.json` via atomic `0o600` temp-file rename (matching
/// [`crate::native::statusline_capture`]). When `chain_command` is provided, forwards the raw
/// stdin payload to the user's pre-existing statusLine command so their TUI footer is preserved.
pub fn statusline_command(bridge_dir: &Path, chain_command: Option<&str>) -> String {
    let sl_path = statusline_path(bridge_dir);
    let mut prefix = format!(
        "NEXUS_CLAUDE_STATUSLINE_PATH={}",
        shell_quote(&path_to_text(&sl_path))
    );
    if let Some(chain) = chain_command.map(str::trim).filter(|c| !c.is_empty()) {
        prefix.push_str(" NEXUS_CLAUDE_CHAIN_STATUSLINE=");
        prefix.push_str(&shell_quote(chain));
    }
    format!(
        "{prefix} /usr/bin/env python3 -I -c {}",
        shell_quote(STATUSLINE_CAPTURE_PY)
    )
}

/// Build the `hooks` object for a launch-local Claude settings file.
pub fn settings_hooks(bridge_dir: &Path) -> Value {
    let mut hooks = serde_json::Map::new();
    for event in HOOK_EVENTS.iter().chain(REQUEST_HOOK_EVENTS.iter()) {
        hooks.insert((*event).to_string(), hook_entries_for(bridge_dir, event));
    }
    Value::Object(hooks)
}

/// Build the hook entry list for one Claude hook event.
///
/// Synchronous request hooks declare [`CLAUDE_MAX_HOOK_TIMEOUT_SECS`] (`2_147_483` s, ~24.85 days)
/// so Claude waits for human answers in Lens without premature 25 s TUI fallback or 32-bit timer
/// overflow, while still falling back safely to Claude's terminal if the hook ever exits.
pub fn hook_entries_for(bridge_dir: &Path, event: &str) -> Value {
    if REQUEST_HOOK_EVENTS.contains(&event) {
        json!([
            {
                "hooks": [
                    {
                        "type": "command",
                        "command": hook_command(bridge_dir, event),
                        "timeout": CLAUDE_MAX_HOOK_TIMEOUT_SECS
                    }
                ]
            }
        ])
    } else {
        json!([
            {
                "hooks": [
                    {
                        "type": "command",
                        "command": hook_command(bridge_dir, event)
                    }
                ]
            }
        ])
    }
}

/// Return the shell command Claude should run for a hook event.
///
/// Listener hooks write one JSON object per invocation with `event`, receive time `at` (Unix
/// milliseconds or null), and the hook stdin as `payload`. `MessageDisplay` records are separated
/// because they are high-volume text deltas.
/// Synchronous request hooks (`PermissionRequest`, `Elicitation`) record bounded, body-free
/// metadata to `request_hooks.jsonl` under a deadline-bounded `flock` before querying the daemon's
/// authenticated decision socket, always failing closed with exit 0 and empty stdout on timeout,
/// contention, overflow, or missing endpoint.
/// `SessionStart` also verifies the Nexus-owned launch-local bridge identity before writing
/// anything, so a resumed Claude cwd cannot silently register as a different Nexus runtime. This
/// guard does not inspect or claim Claude Code's native session identity.
pub fn hook_command(bridge_dir: &Path, event: &str) -> String {
    let log_path = if event == "MessageDisplay" {
        message_delta_log_path(bridge_dir)
    } else if REQUEST_HOOK_EVENTS.contains(&event) {
        request_hook_log_path(bridge_dir)
    } else {
        hook_log_path(bridge_dir)
    };
    let script = if REQUEST_HOOK_EVENTS.contains(&event) {
        format!(
            "{LOAD_BRIDGE_IDENTITY}\nexec python3 -I -c {}",
            shell_quote(REQUEST_HOOK_BRIDGE_PY)
        )
    } else if event == "SessionStart" {
        format!("{SESSION_START_IDENTITY_GUARD}\n{APPEND_HOOK_RECORD}")
    } else {
        APPEND_HOOK_RECORD.to_string()
    };
    format!(
        "NEXUS_CLAUDE_BRIDGE={} NEXUS_CLAUDE_HOOK_EVENT={} NEXUS_CLAUDE_HOOK_LOG={} /usr/bin/env sh -lc {}",
        shell_quote(&path_to_text(bridge_dir)),
        shell_quote(event),
        shell_quote(&path_to_text(&log_path)),
        shell_quote(&script)
    )
}

const LOAD_BRIDGE_IDENTITY: &str = r#"if [ -n "${NEXUS_CLAUDE_BRIDGE:-}" ] && [ -f "$NEXUS_CLAUDE_BRIDGE/identity.env" ]; then
  set -a
  . "$NEXUS_CLAUDE_BRIDGE/identity.env"
  set +a
fi"#;

/// Bounded synchronous request-hook bridge executed by Claude for `PermissionRequest` / `Elicitation`.
///
/// Security and liveness invariants:
/// - **Two-phase timeout semantics (`R1/P2` + untimed human wait):**
///   1. **Bounded Setup/I/O Phase:** stdin read (`48 KiB` cap), `flock(LOCK_EX | LOCK_NB)`,
///      bounded `request_hooks.jsonl` commit, endpoint read, socket `connect()`, and frame `send()`
///      (`<= 64 KiB`) MUST complete within `setup_timeout_ms` (`NEXUS_HOOK_IO_TIMEOUT_MS`, default
///      `5000` ms, or `min(io_timeout_ms, decision_timeout_ms)` when a decision timeout is set).
///      Contended locks or stalled stdin abort boundedly even in untimed mode.
///   2. **Wait-for-Human-Reply Phase:** when `NEXUS_HOOK_DECISION_TIMEOUT_MS` is unset, empty,
///      `"0"`, or `"none"` (production default), disarms `SIGALRM`, omits `"deadlineMs"`, and blocks
///      in `select()`/`recv()` until a newline-terminated reply (`<= 64 KiB` cap) arrives or the
///      socket closes. When `NEXUS_HOOK_DECISION_TIMEOUT_MS` is a positive integer, enforces one
///      monotonic wall-clock deadline + `SIGALRM` watchdog across BOTH phases (never reset per recv).
/// - **Strict producer byte caps (`R2/P2`):** bounds stdin before allocation (`48 KiB`), refuses
///   overflow fail-closed without writing raw payloads or sending truncated previews, persists only
///   bounded body-free metadata (`<= 1 KiB`/record, strictly bounded to `<= 512` entries / `512 KiB`
///   at commit time so failed append/fsync/compaction/replace never grows the log or permits
///   forwarding), validates serialized socket frames (`<= 64 KiB`) before connect/send, and caps
///   newline-free socket responses (`<= 64 KiB`).
/// - **Record-first (`T-209`):** an unrecorded request is never forwarded or approved.
/// - **Fail-closed terminal fallback:** any timeout, lock contention, overflow, invalid JSON, or
///   socket error/EOF exits `0` with empty stdout (NEVER emitting `deny`) so Claude's native TUI
///   remains authoritative.
pub const REQUEST_HOOK_BRIDGE_PY: &str = r#"import errno, fcntl, json, os, select, signal, socket, sys, time

MAX_STDIN_BYTES = 49152
MAX_FRAME_BYTES = 65536
MAX_RESPONSE_BYTES = 65536
MAX_LOG_BYTES = 524288
MAX_LOG_ENTRIES = 512
MAX_META_STR = 128
DEFAULT_IO_TIMEOUT_MS = 5000
MAX_DECISION_TIMEOUT_MS = 2147483000

class _DeadlineExpired(Exception):
    pass

def _parse_decision_timeout_ms():
    raw = os.environ.get("NEXUS_HOOK_DECISION_TIMEOUT_MS", "").strip()
    if not raw or raw.lower() in ("0", "none", "null", "off", "false"):
        return None
    try:
        ms = int(raw)
    except Exception:
        return None
    if ms <= 0:
        return None
    if ms < 50:
        return 50
    if ms > MAX_DECISION_TIMEOUT_MS:
        return MAX_DECISION_TIMEOUT_MS
    return ms

def _parse_io_timeout_ms():
    raw = os.environ.get("NEXUS_HOOK_IO_TIMEOUT_MS", "").strip()
    if not raw:
        return DEFAULT_IO_TIMEOUT_MS
    try:
        ms = int(raw)
    except Exception:
        return DEFAULT_IO_TIMEOUT_MS
    if ms < 20:
        return 20
    if ms > 60000:
        return 60000
    return ms

decision_timeout_ms = _parse_decision_timeout_ms()
io_timeout_ms = _parse_io_timeout_ms()
setup_timeout_ms = (
    io_timeout_ms if decision_timeout_ms is None else min(io_timeout_ms, decision_timeout_ms)
)

_start_mono = time.monotonic()
setup_deadline_mono = _start_mono + (setup_timeout_ms / 1000.0)
decision_deadline_mono = (
    _start_mono + (decision_timeout_ms / 1000.0)
    if decision_timeout_ms is not None
    else None
)

def remaining():
    r = setup_deadline_mono - time.monotonic()
    if r <= 0.0:
        raise _DeadlineExpired()
    return r

def remaining_reply():
    if decision_deadline_mono is None:
        return None
    r = decision_deadline_mono - time.monotonic()
    if r <= 0.0:
        raise _DeadlineExpired()
    return r

def _on_alarm(_signum, _frame):
    raise _DeadlineExpired()

def _read_bounded_stdin():
    fd = sys.stdin.fileno()
    try:
        os.set_blocking(fd, False)
    except Exception:
        pass
    buf = bytearray()
    while True:
        r = remaining()
        try:
            ready, _, _ = select.select([fd], [], [], min(0.02, r))
        except InterruptedError:
            remaining()
            continue
        except OSError:
            return None
        if not ready:
            continue
        need = min(4096, (MAX_STDIN_BYTES + 1) - len(buf))
        try:
            chunk = os.read(fd, need)
        except BlockingIOError:
            continue
        except InterruptedError:
            remaining()
            continue
        except OSError:
            return None
        if not chunk:
            break
        buf.extend(chunk)
        if len(buf) > MAX_STDIN_BYTES:
            return None
    return bytes(buf)

def _bounded_str(val):
    if not isinstance(val, str):
        return None
    s = "".join(ch for ch in val.strip() if ord(ch) >= 32 and ord(ch) != 127)
    if not s:
        return None
    return s[:MAX_META_STR]

def _build_body_free_record(event, payload, raw_len):
    meta = {
        "payload_bytes": raw_len,
        "bounded": True,
        "recorded_at_ms": int(time.time() * 1000),
    }
    for k in (
        "session_id",
        "sessionId",
        "tool_name",
        "toolName",
        "tool_use_id",
        "toolUseId",
        "mode",
        "mcp_server_name",
        "mcpServerName",
        "elicitation_id",
        "elicitationId",
        "agent_id",
        "agent_type",
    ):
        v = _bounded_str(payload.get(k))
        if v is not None:
            meta[k] = v
    return (json.dumps({"event": event, "payload": meta}, separators=(",", ":")) + "\n").encode("utf-8")

def _acquire_lock_bounded(lock_fd):
    while True:
        r = remaining()
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except OSError as e:
            if e.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK, errno.EINTR):
                raise
        time.sleep(min(0.005, max(0.001, r)))

def _inspect_log(log_path):
    try:
        rf = open(log_path, "rb")
    except FileNotFoundError:
        return False, 0, 0, [], 0, False
    lines = []
    kept_bytes = 0
    raw_count = 0
    dirty = False
    with rf:
        orig_size = os.fstat(rf.fileno()).st_size
        while True:
            remaining()
            line = rf.readline(MAX_FRAME_BYTES + 1)
            if not line:
                break
            if len(line) > MAX_FRAME_BYTES or not line.endswith(b"\n"):
                dirty = True
                if len(line) > MAX_FRAME_BYTES and not line.endswith(b"\n"):
                    while True:
                        remaining()
                        skip = rf.readline(MAX_FRAME_BYTES + 1)
                        if not skip or skip.endswith(b"\n"):
                            break
                continue
            raw_count += 1
            lines.append(line)
            kept_bytes += len(line)
            while len(lines) > MAX_LOG_ENTRIES or kept_bytes > MAX_LOG_BYTES:
                evicted = lines.pop(0)
                kept_bytes -= len(evicted)
    return True, orig_size, raw_count, lines, kept_bytes, dirty

def _record_first(bridge_dir, log_path, line_bytes):
    if len(line_bytes) > MAX_LOG_BYTES:
        raise OSError("record exceeds log cap")
    os.makedirs(bridge_dir, exist_ok=True)
    lock_path = log_path + ".lock"
    lf = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    locked = False
    try:
        _acquire_lock_bounded(lf)
        locked = True
        remaining()
        existed, orig_size, raw_count, lines, kept_bytes, dirty = _inspect_log(log_path)
        if (
            not dirty
            and raw_count + 1 <= MAX_LOG_ENTRIES
            and orig_size + len(line_bytes) <= MAX_LOG_BYTES
        ):
            fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            rolled_back = False
            try:
                cur_size = os.fstat(fd).st_size
                if cur_size + len(line_bytes) > MAX_LOG_BYTES:
                    raise OSError("log exceeds byte cap")
                try:
                    os.fchmod(fd, 0o600)
                except (AttributeError, OSError):
                    pass
                view = memoryview(line_bytes)
                written = 0
                try:
                    while written < len(line_bytes):
                        remaining()
                        written += os.write(fd, view[written:])
                    remaining()
                    os.fsync(fd)
                except BaseException:
                    rolled_back = True
                    try:
                        os.ftruncate(fd, cur_size)
                    except OSError:
                        pass
                    raise
            finally:
                os.close(fd)
                if rolled_back and not existed:
                    try:
                        os.unlink(log_path)
                    except OSError:
                        pass
            return

        lines.append(line_bytes)
        kept_bytes += len(line_bytes)
        while len(lines) > MAX_LOG_ENTRIES or kept_bytes > MAX_LOG_BYTES:
            evicted = lines.pop(0)
            kept_bytes -= len(evicted)
        if not lines or len(lines) > MAX_LOG_ENTRIES or kept_bytes > MAX_LOG_BYTES:
            raise OSError("compacted record exceeds log cap")

        tmp = f"{log_path}.{os.getpid()}.{time.monotonic_ns()}.tmp"
        tmp_fd = None
        replaced = False
        try:
            tmp_fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            for ln in lines:
                remaining()
                view = memoryview(ln)
                pos = 0
                while pos < len(ln):
                    remaining()
                    pos += os.write(tmp_fd, view[pos:])
            remaining()
            os.fsync(tmp_fd)
            os.close(tmp_fd)
            tmp_fd = None
            remaining()
            os.replace(tmp, log_path)
            replaced = True
        except BaseException:
            if tmp_fd is not None:
                try:
                    os.close(tmp_fd)
                except OSError:
                    pass
            if not replaced:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
            raise

        dir_path = os.path.dirname(log_path) or bridge_dir
        try:
            dir_fd = os.open(dir_path, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass
    finally:
        if locked:
            try:
                fcntl.flock(lf, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(lf)

def _main():
    signal.signal(signal.SIGALRM, _on_alarm)
    signal.setitimer(signal.ITIMER_REAL, max(0.001, setup_timeout_ms / 1000.0))

    bridge_dir = os.environ.get("NEXUS_CLAUDE_BRIDGE", "")
    event = os.environ.get("NEXUS_CLAUDE_HOOK_EVENT", "")
    log_path = os.environ.get("NEXUS_CLAUDE_HOOK_LOG", "")

    raw = _read_bounded_stdin()
    if raw is None:
        return

    try:
        payload = json.loads(raw.decode("utf-8"))
        if not isinstance(payload, dict):
            return
    except Exception:
        return

    # 1. Record-first (T-209): bounded, body-free metadata record under deadline-bounded flock.
    if bridge_dir and log_path:
        rec_bytes = _build_body_free_record(event, payload, len(raw))
        if len(rec_bytes) > MAX_FRAME_BYTES:
            return
        _record_first(bridge_dir, log_path, rec_bytes)

    remaining()

    candidates = []
    explicit = os.environ.get("NEXUS_HOOK_DECISIONS_ENDPOINT", "").strip()
    if explicit:
        candidates.append(explicit)
    state_dir = os.environ.get("NEXUS_STATE_DIR", "").strip()
    if state_dir:
        candidates.append(os.path.join(state_dir, "hook-decisions", "endpoint.json"))
    if bridge_dir:
        derived_root = os.path.abspath(os.path.join(bridge_dir, "..", "..", ".."))
        candidates.append(os.path.join(derived_root, "hook-decisions", "endpoint.json"))
    nexus_home = os.environ.get("NEXUS_HOME", "").strip()
    if nexus_home:
        candidates.append(os.path.join(nexus_home, "hook-decisions", "endpoint.json"))

    endpoint_path = next((p for p in candidates if os.path.isfile(p)), None)
    if not endpoint_path:
        return

    with open(endpoint_path, "r", encoding="utf-8") as ef:
        ep_raw = ef.read(MAX_FRAME_BYTES + 1)
    if len(ep_raw) > MAX_FRAME_BYTES:
        return
    ep = json.loads(ep_raw)
    if not isinstance(ep, dict):
        return
    sock_path = ep.get("socketPath")
    token = ep.get("token")
    if not isinstance(sock_path, str) or not sock_path or not isinstance(token, str) or not token:
        return

    remaining()
    rem_reply = remaining_reply()

    session_id = (
        os.environ.get("NEXUS_BRIDGE_SESSION_ID")
        or os.environ.get("NEXUS_SESSION_ID")
        or payload.get("session_id")
        or payload.get("sessionId")
        or "unknown"
    )
    runtime_id = (
        os.environ.get("NEXUS_BRIDGE_SESSION_ID")
        or os.environ.get("NEXUS_SESSION_ID")
        or session_id
    )
    agent_id = (
        os.environ.get("NEXUS_AGENT_ID")
        or os.environ.get("NEXUS_BRIDGE_NAME")
        or os.environ.get("NEXUS_NAME")
        or runtime_id
    )

    req = {
        "token": token,
        "op": "hook_request",
        "harness": "claude",
        "event": event,
        "agentId": str(agent_id),
        "sessionId": str(session_id),
        "runtimeId": str(runtime_id),
        "payload": payload,
    }
    if rem_reply is not None:
        req["deadlineMs"] = max(1, int(rem_reply * 1000))
    frame_bytes = (json.dumps(req, separators=(",", ":")) + "\n").encode("utf-8")
    if len(frame_bytes) > MAX_FRAME_BYTES:
        return

    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        s.settimeout(remaining())
        s.connect(sock_path)
        view = memoryview(frame_bytes)
        sent = 0
        while sent < len(frame_bytes):
            s.settimeout(remaining())
            n = s.send(view[sent:])
            if n <= 0:
                return
            sent += n

        buf = bytearray()
        if decision_deadline_mono is None:
            # Untimed Wait-for-Human-Reply Phase: disarm setup watchdog and block cleanly in
            # select/recv until daemon responds or closes the socket.
            signal.setitimer(signal.ITIMER_REAL, 0.0)
            s.settimeout(None)
            while b"\n" not in buf:
                try:
                    ready, _, _ = select.select([s], [], [])
                except InterruptedError:
                    continue
                if not ready:
                    continue
                need = min(4096, (MAX_RESPONSE_BYTES + 1) - len(buf))
                try:
                    chunk = s.recv(need)
                except InterruptedError:
                    continue
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_RESPONSE_BYTES:
                    return
        else:
            r = remaining_reply()
            signal.setitimer(signal.ITIMER_REAL, max(0.001, r))
            while b"\n" not in buf:
                r = remaining_reply()
                s.settimeout(r)
                need = min(4096, (MAX_RESPONSE_BYTES + 1) - len(buf))
                try:
                    chunk = s.recv(need)
                except InterruptedError:
                    remaining_reply()
                    continue
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_RESPONSE_BYTES:
                    return
    finally:
        try:
            s.close()
        except Exception:
            pass

    if b"\n" not in buf:
        return
    line = bytes(buf).split(b"\n", 1)[0].decode("utf-8").strip()
    if not line:
        return
    resp = json.loads(line)
    if not isinstance(resp, dict):
        return
    hso = resp.get("hookSpecificOutput")
    if isinstance(hso, dict):
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        sys.stdout.write(json.dumps({"hookSpecificOutput": hso}, separators=(",", ":")))
        sys.stdout.flush()

try:
    _main()
except (_DeadlineExpired, Exception):
    pass
finally:
    try:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
    except Exception:
        pass
sys.exit(0)
"#;

const SESSION_START_IDENTITY_GUARD: &str = r#"if [ "$NEXUS_CLAUDE_HOOK_EVENT" = "SessionStart" ] && [ -n "${NEXUS_CLAUDE_BRIDGE:-}" ] && [ -f "$NEXUS_CLAUDE_BRIDGE/identity.env" ]; then
  . "$NEXUS_CLAUDE_BRIDGE/identity.env"
  NEXUS_ENV_IDENTITY="${NEXUS_NAME:-${NEXUS_AGENT_ID:-}}"
  if [ "${NEXUS_BRIDGE_NAME:-}" != "$NEXUS_ENV_IDENTITY" ] || [ "${NEXUS_BRIDGE_SESSION_ID:-}" != "${NEXUS_SESSION_ID:-}" ]; then
    echo "Nexus Claude SessionStart identity mismatch" >&2
    echo "bridge identity: name=${NEXUS_BRIDGE_NAME:-<missing>} session=${NEXUS_BRIDGE_SESSION_ID:-<missing>}" >&2
    echo "environment identity: name=${NEXUS_NAME:-<missing>} agent_id=${NEXUS_AGENT_ID:-<missing>} session=${NEXUS_SESSION_ID:-<missing>}" >&2
    echo "Refusing to register this Claude cwd as the environment identity. Resume from the owning agent cwd/session, or override intentionally with NEXUS_NAME=${NEXUS_BRIDGE_NAME:-<name>} NEXUS_SESSION_ID=${NEXUS_BRIDGE_SESSION_ID:-<session>} NEXUS_CLIENT_KEY=<matching-client-key>." >&2
    exit 64
  fi
fi"#;

const APPEND_HOOK_RECORD: &str = r#"mkdir -p "$NEXUS_CLAUDE_BRIDGE"; exec 9>>"$NEXUS_CLAUDE_HOOK_LOG.lock"; flock 9; at=$(date +%s%3N 2>/dev/null); case "$at" in ''|*[!0-9]*) at=null;; esac; printf '{"event":"%s","at":%s,"payload":' "$NEXUS_CLAUDE_HOOK_EVENT" "$at" >> "$NEXUS_CLAUDE_HOOK_LOG"; cat >> "$NEXUS_CLAUDE_HOOK_LOG"; printf '}\n' >> "$NEXUS_CLAUDE_HOOK_LOG""#;

const STATUSLINE_CAPTURE_PY: &str = r#"import json, os, subprocess, sys, time

MAX_BYTES = 65536

def _valid_id(val):
    if not isinstance(val, str):
        return False
    t = val.strip()
    if not t or len(val) > 1024:
        return False
    return all(ord(c) >= 0x20 and ord(c) != 0x7F for c in val)

def _safe_scalar(val):
    if val is None:
        return None
    if isinstance(val, bool):
        return False
    if isinstance(val, (int, float)):
        return val
    return False

def _select_numbers(obj, keys):
    if not isinstance(obj, dict):
        return _safe_scalar(obj)
    out = {}
    for k in keys:
        if k in obj:
            out[k] = _safe_scalar(obj[k])
    return out

def _capture(raw_bytes, target):
    if not target or len(raw_bytes) > MAX_BYTES:
        return
    data = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(data, dict):
        return
    root = data.get("session_id")
    if not _valid_id(root):
        return
    payload = {"session_id": root}
    if "prompt_id" in data:
        pid = data["prompt_id"]
        if pid is not None and not _valid_id(pid):
            return
        payload["prompt_id"] = pid
    if "model" in data and isinstance(data["model"], dict):
        model_in = data["model"]
        model_out = {}
        mid = model_in.get("id")
        if _valid_id(mid):
            model_out["id"] = mid
        dname = model_in.get("display_name")
        if _valid_id(dname):
            model_out["display_name"] = dname
        if model_out:
            payload["model"] = model_out
    if "effort" in data:
        eff = data["effort"]
        if isinstance(eff, dict):
            lvl = eff.get("level")
            if _valid_id(lvl):
                payload["effort"] = {"level": lvl}
        elif _valid_id(eff):
            payload["effort"] = {"level": eff}
    if "context_window" in data:
        ctx = data["context_window"]
        selected = _select_numbers(ctx, ("context_window_size", "used_percentage", "remaining_percentage"))
        if isinstance(ctx, dict) and "current_usage" in ctx and isinstance(selected, dict):
            selected["current_usage"] = _select_numbers(
                ctx["current_usage"],
                ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"),
            )
        payload["context_window"] = selected
    if "rate_limits" in data:
        limits = data["rate_limits"]
        if isinstance(limits, dict):
            selected = {}
            for wid in ("five_hour", "seven_day", "spend_limit"):
                if wid in limits:
                    selected[wid] = _select_numbers(limits[wid], ("used_percentage", "resets_at"))
        else:
            selected = _safe_scalar(limits)
        payload["rate_limits"] = selected
    observed_at = int(time.time() * 1000)
    if observed_at <= 0:
        return
    encoded = json.dumps({"observedAt": observed_at, "payload": payload}, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_BYTES:
        return
    parent = os.path.dirname(target)
    if not parent:
        return
    os.makedirs(parent, exist_ok=True)
    tmp = os.path.join(parent, f".statusline-{os.getpid()}-{time.time_ns()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        try:
            os.write(fd, encoded)
        finally:
            os.close(fd)
        os.replace(tmp, target)
    except Exception:
        try:
            os.unlink(tmp)
        except Exception:
            pass

CHUNK_BYTES = 8192
raw = sys.stdin.buffer.read(MAX_BYTES + 1)
try:
    _capture(raw, os.environ.get("NEXUS_CLAUDE_STATUSLINE_PATH", ""))
except Exception:
    pass
chain = os.environ.get("NEXUS_CLAUDE_CHAIN_STATUSLINE", "").strip()
if chain:
    proc = None
    try:
        proc = subprocess.Popen(
            ["/usr/bin/env", "sh", "-lc", chain],
            stdin=subprocess.PIPE,
        )
        if proc.stdin is not None:
            try:
                if raw:
                    proc.stdin.write(raw)
                if len(raw) > MAX_BYTES:
                    while True:
                        chunk = sys.stdin.buffer.read(CHUNK_BYTES)
                        if not chunk:
                            break
                        proc.stdin.write(chunk)
                proc.stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
        proc.wait()
    except Exception:
        if proc is not None and proc.poll() is None:
            try:
                proc.wait()
            except Exception:
                pass
sys.exit(0)
"#;

fn path_to_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}
