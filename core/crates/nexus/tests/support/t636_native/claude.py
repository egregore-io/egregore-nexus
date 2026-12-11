#!/usr/bin/env python3
import datetime, json, os, select, subprocess, sys, termios, tty, uuid, time
from controls import NativeFixture
with open(os.environ["NEXUS_NATIVE_PID_LOG"], "a", encoding="utf-8") as _pf:
    _pf.write(f"{os.getpid()}\n")

sid = os.environ.get("NEXUS_SESSION_ID", "")
nhome = os.environ.get("NEXUS_HOME", "")
nexus_bin = os.environ["NEXUS_E2E_BIN"]
cwd = os.getcwd()
csid = None
args = sys.argv[1:]
for i, a in enumerate(args):
    if a == "--resume" and i + 1 < len(args):
        csid = args[i + 1]
    elif a.startswith("--resume="):
        csid = a.split("=", 1)[1]
if not csid:
    csid = "claude-native-" + uuid.uuid4().hex

fixture = NativeFixture("claude", csid)

hook_path = os.path.join(nhome, "claude-sessions", sid, "bridge", "hooks.jsonl")
os.makedirs(os.path.dirname(hook_path), exist_ok=True)
transcript_path = os.path.join(nhome, "claude-sessions", sid, "bridge", "transcript.jsonl")
if not os.path.exists(transcript_path):
    open(transcript_path, "a", encoding="utf-8").close()

def emit(ev, payload):
    with open(hook_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({"event": ev, "at": int(time.time() * 1000), "payload": payload}) + "\n")
        f.flush()

session_source = "resume" if any(a == "--resume" or a.startswith("--resume=") for a in args) else "startup"
emit("SessionStart", {"hook_event_name": "SessionStart", "session_id": csid, "source": session_source, "transcript_path": transcript_path, "cwd": cwd, "model": "claude-sonnet-4-6"})

RULE = "────────────────────────────────────────────────────────────"
def draw(draft=""):
    col = min(3 + len(draft), 80)
    sys.stdout.write("\x1b[2J\x1b[H")
    sys.stdout.write(RULE + "\r\n")
    sys.stdout.write(f"❯ {draft}\r\n")
    sys.stdout.write(RULE + "\r\n  ? for shortcuts")
    sys.stdout.write(f"\x1b[2;{col}H")
    sys.stdout.flush()

fd = sys.stdin.fileno()
try:
    tty.setraw(fd)
except Exception:
    pass

draw("")
buf = ""
raw = ""
in_paste = False
paste_count = 0
while True:
    fixture.tick()
    if fixture.unresponsive():
        select.select([], [], [], 0.2)
        continue
    r, _, _ = select.select([fd], [], [], 0.2)
    if not r:
        continue
    chunk = os.read(fd, 4096)
    if not chunk:
        break
    raw += chunk.decode("utf-8", errors="ignore")
    while raw:
        if raw.startswith("\x1b[200~"):
            in_paste = True
            raw = raw[6:]
        elif raw.startswith("\x1b[201~"):
            in_paste = False
            raw = raw[6:]
            paste_count += 1
            line_count = max(1, buf.count("\n") + 1)
            draw(f"[Pasted text #{paste_count} +{line_count} lines]")
        elif raw.startswith("\x1b") and len(raw) < 6:
            break
        else:
            ch = raw[0]
            raw = raw[1:]
            if in_paste:
                buf += ch
            elif ch == "\r":
                submitted = buf
                buf = ""
                draw("")
                if submitted.strip():
                    fixture.input(submitted)
                    # Correlate the actual user receipt and assistant through the native typed
                    # prompt ID/timestamp/parent chain. No transcript or prompt row is made on open.
                    prompt_id = uuid.uuid4().hex
                    user_uuid = str(uuid.uuid4())
                    emit("UserPromptSubmit", {"hook_event_name": "UserPromptSubmit", "session_id": csid, "prompt_id": prompt_id, "prompt": submitted, "transcript_path": transcript_path})
                    # Preserve actual clock precision: rounding to milliseconds can backdate
                    # a genuinely post-Enter row behind the daemon's nanosecond receipt fence.
                    now_ns = time.time_ns()
                    stamp = datetime.datetime.fromtimestamp(now_ns // 1_000_000_000, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{now_ns % 1_000_000_000:09d}Z"
                    with open(transcript_path, "a", encoding="utf-8") as f:
                        f.write(json.dumps({"type": "user", "uuid": user_uuid, "parentUuid": None, "sessionId": csid, "timestamp": stamp, "promptId": prompt_id, "message": {"role": "user", "content": submitted}}) + "\n")
                        f.write(json.dumps({"type": "assistant", "uuid": str(uuid.uuid4()), "parentUuid": user_uuid, "sessionId": csid, "timestamp": stamp, "message": {"id": "msg_" + uuid.uuid4().hex, "type": "message", "role": "assistant", "model": "claude-sonnet-4-6", "content": [{"type": "text", "text": "fixture-completed"}], "stop_reason": "end_turn"}}) + "\n")
                    emit("Stop", {"hook_event_name": "Stop", "session_id": csid, "prompt_id": prompt_id, "reason": "end_turn", "transcript_path": transcript_path})
                    fixture.completed()
                    if "PING_CLAUDE" in submitted:
                        subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_CLAUDE"], check=False)
            elif ch in ("\x01", "\x0b", "\x15", "\x7f"):
                buf = ""
                draw("")
            elif ord(ch) >= 32:
                buf += ch
                draw(buf[-40:])
