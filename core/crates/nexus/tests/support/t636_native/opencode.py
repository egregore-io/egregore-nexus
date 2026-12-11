#!/usr/bin/env python3
import json, os, pathlib, sqlite3, sys, time, urllib.request, urllib.error, uuid
from controls import NativeFixture
home = pathlib.Path(os.environ['HOME'])
args = sys.argv[2:]
resume = None
for i, arg in enumerate(args):
    if arg in ('-s', '--session'): resume = args[i + 1]
    elif arg.startswith('--session='): resume = arg.split('=', 1)[1]
isolated = not resume or os.environ.get('NEXUS_OPENCODE_RESUME_ISOLATED') == '1'
db_path = pathlib.Path(os.environ['NEXUS_OPENCODE_HOME']) / 'opencode.db' if isolated else home / 'operator-opencode.db'
record = {'argv': sys.argv[1:], 'session': os.environ['NEXUS_SESSION_ID'], 'agent': os.environ['NEXUS_AGENT_ID'], 'pid': os.getpid(), 'resume': resume, 'isolated': isolated, 'db': str(db_path), 'root': None}
log = home / 'native-launches.jsonl'
if (home / 'fail-next').exists():
    with log.open('a') as out: out.write(json.dumps(record) + '\n')
    print('fixture native startup rejected', flush=True)
    sys.exit(42)
fixture = NativeFixture('opencode', resume or 'ses_fixture_exact')
db_path.parent.mkdir(parents=True, exist_ok=True)
db = sqlite3.connect(db_path)
db.execute('CREATE TABLE IF NOT EXISTS session (id TEXT PRIMARY KEY)')
if resume:
    if not db.execute('SELECT id FROM session WHERE id = ?', (resume,)).fetchone():
        with log.open('a') as out: out.write(json.dumps(record) + '\n')
        print('fixture exact native root absent from selected database', flush=True)
        sys.exit(43)
    root = resume
else:
    count = db.execute('SELECT COUNT(*) FROM session').fetchone()[0]
    root = 'ses_fixture_exact' if count == 0 else 'ses_accidental_fresh_' + str(count)
    db.execute('INSERT INTO session VALUES (?)', (root,))
    db.commit()
db.close()
fixture.native_id = root
record['root'] = root
with log.open('a') as out: out.write(json.dumps(record) + '\n')
pathlib.Path(os.environ['NEXUS_OPENCODE_READY_PATH']).write_text(json.dumps({'sessionId': root, 'pid': os.getpid(), 'readyOwner': os.environ['NEXUS_NATIVE_READY_OWNER']}))
# Even a failed pre-bind launch cannot leave a permanent fixture process behind.
deadline = time.monotonic() + 120
fixture.watch()
bridge = os.environ.get('NEXUS_OPENCODE_BRIDGE_URL')
token = os.environ.get('NEXUS_OPENCODE_BRIDGE_TOKEN')
def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(bridge + path, data=data, method=method,
        headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=27) as response:
        data = response.read()
        return json.loads(data) if data else None

while time.monotonic() < deadline:
    fixture.tick()
    if not bridge or fixture.unresponsive():
        time.sleep(.05)
        continue
    try:
        turn = request('GET', '/turn/next')
    except (TimeoutError, urllib.error.URLError):
        continue
    if not turn:
        time.sleep(.05)
        continue
    # This is the same native plugin turn/binding/receipt protocol as generated plugin.mjs.
    turn_id = turn['id']
    text = turn['text']
    binding = {'sessionID': root, 'messageID': 'msg_' + uuid.uuid4().hex}
    request('POST', '/turn/' + turn_id + '/bind', binding)
    fixture.input(text)
    request('POST', '/turn/' + turn_id + '/accepted', {**binding, 'text': text})
    request('POST', '/turn/' + turn_id + '/complete')
    fixture.completed()
