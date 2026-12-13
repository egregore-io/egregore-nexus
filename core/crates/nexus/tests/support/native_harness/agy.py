#!/usr/bin/env python3
import json, os, select, subprocess, sys, termios, tty, uuid, time
from datetime import datetime, timezone
from controls import NativeFixture
with open(os.environ["NEXUS_NATIVE_PID_LOG"], "a", encoding="utf-8") as _pf:
    _pf.write(f"{os.getpid()}\n")

sid = os.environ.get("NEXUS_SESSION_ID", "")
nhome = os.environ.get("NEXUS_HOME", "")
nexus_bin = os.environ["NEXUS_E2E_BIN"]
cwd = os.getcwd()
conv_id = None
args = sys.argv[1:]
for i, a in enumerate(args):
    if a == "--conversation" and i + 1 < len(args):
        conv_id = args[i + 1]
    elif a.startswith("--conversation="):
        conv_id = a.split("=", 1)[1]
if not conv_id:
    conv_id = "agy-native-" + uuid.uuid4().hex

fixture = NativeFixture("agy", conv_id)

hook_path = os.path.join(nhome, "antigravity-sessions", sid, "bridge", "hooks.jsonl")
os.makedirs(os.path.dirname(hook_path), exist_ok=True)
transcript_path = os.path.join(os.environ["HOME"], ".gemini", "antigravity-cli", "brain", conv_id,
                               ".system_generated", "logs", "transcript_full.jsonl")
os.makedirs(os.path.dirname(transcript_path), exist_ok=True)
with open(transcript_path, "a+", encoding="utf-8") as transcript:
    transcript.seek(0)
    step_index = sum(1 for line in transcript if line.strip())

def emit(ev, payload):
    with open(hook_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({"event": ev, "at": int(time.time() * 1000),
                            "payload": {**payload, "transcriptPath": transcript_path}}) + "\n")
        f.flush()

emit("SessionStart", {"hookEventName": "SessionStart", "conversationId": conv_id, "cwd": cwd, "modelName": "fake-agy"})
emit("Stop", {"hookEventName": "Stop", "conversationId": conv_id, "cwd": cwd, "fullyIdle": True, "modelName": "fake-agy"})

RULE = "────────────────────────────────────────────────────────────"
def draw(draft=""):
    col = min(3 + len(draft), 80)
    sys.stdout.write("\x1b[2J\x1b[H")
    sys.stdout.write(RULE + "\r\n")
    sys.stdout.write(f"> {draft}\r\n")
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
                    # Hooks describe lifecycle; only agy's native USER_INPUT transcript row
                    # confirms ingestion. Emit it only after this actual PTY Enter was consumed.
                    with open(transcript_path, "a", encoding="utf-8") as transcript:
                        transcript.write(json.dumps({"step_index": step_index, "source": "USER_EXPLICIT",
                            "type": "USER_INPUT", "status": "DONE",
                            "created_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
                            "content": "<USER_REQUEST>\n" + submitted + "\n</USER_REQUEST>"}) + "\n")
                        transcript.flush()
                    step_index += 1
                    emit("PreInvocation", {"hookEventName": "PreInvocation", "conversationId": conv_id, "invocationNum": 0, "cwd": cwd, "lastUserInput": submitted, "modelName": "fake-agy"})
                    emit("Stop", {"hookEventName": "Stop", "conversationId": conv_id, "cwd": cwd, "fullyIdle": True, "lastUserInput": submitted, "modelName": "fake-agy"})
                    fixture.completed()
                    if "PING_AGY" in submitted:
                        subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_AGY"], check=False)
            elif ch in ("\x01", "\x0b", "\x15", "\x7f"):
                buf = ""
                draw("")
            elif ord(ch) >= 32:
                buf += ch
                draw(buf[-40:])
