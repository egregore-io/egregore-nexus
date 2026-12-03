#!/usr/bin/python3
"""T-459: real busctl semantics on a disposable Secret Service, without any credentials."""
import ast
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

SOURCE = Path(__file__).resolve().parents[2] / 'core/crates/harness/antigravity/src/revive_readiness.rs'
text = SOURCE.read_text()
args_block = text.split('.args([', 1)[1].split('])', 1)[0]
args = [ast.literal_eval(s) for s in re.findall(r'"(?:[^"\\]|\\.)*"', args_block)]
expected = ast.literal_eval('b' + re.search(r'bytes == b("(?:[^"\\]|\\.)*")', text).group(1))
RESPONDER = r'''
import os, sys
from gi.repository import Gio, GLib
bus = Gio.DBusConnection.new_for_address_sync(os.environ['DBUS_SESSION_BUS_ADDRESS'], Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT | Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION, None, None)
xml = '<node><interface name="org.freedesktop.DBus.Properties"><method name="Get"><arg type="s" direction="in"/><arg type="s" direction="in"/><arg type="v" direction="out"/></method></interface></node>'
info = Gio.DBusNodeInfo.new_for_xml(xml)
def get(conn, sender, path, interface, method, params, invocation):
    if params.unpack() != ('org.freedesktop.Secret.Collection', 'Locked'):
        invocation.return_dbus_error('org.example.BadProperty', 'unexpected property')
        return
    value = GLib.Variant('s', 'false') if sys.argv[1] == 'malformed' else GLib.Variant('b', sys.argv[1] == 'locked')
    invocation.return_value(GLib.Variant('(v)', (value,)))
bus.register_object('/org/freedesktop/secrets/collection/login', info.interfaces[0], get, None, None)
bus.call_sync('org.freedesktop.DBus', '/org/freedesktop/DBus', 'org.freedesktop.DBus', 'RequestName', GLib.Variant('(su)', ('org.freedesktop.secrets', 0)), None, Gio.DBusCallFlags.NONE, 2000, None)
print('READY', flush=True)
GLib.MainLoop().run()
'''
with tempfile.TemporaryDirectory(prefix='nexus-t459-private-bus-') as tmp:
    root = Path(tmp)
    services = root / 'services'
    services.mkdir()
    marker = root / 'activated'
    activate = root / 'activate.sh'
    activate.write_text('#!/bin/sh\n: > ' + str(marker) + '\nexec /usr/bin/false\n')
    activate.chmod(0o700)
    (services / 'org.freedesktop.secrets.service').write_text('[D-BUS Service]\nName=org.freedesktop.secrets\nExec=' + str(activate) + '\n')
    config = root / 'bus.conf'
    config.write_text('<busconfig><type>session</type><listen>unix:tmpdir=' + tmp + '</listen><servicedir>' + str(services) + '</servicedir><policy context="default"><allow send_destination="*"/><allow own="*"/><allow receive_sender="*"/></policy></busconfig>')
    daemon = subprocess.Popen(['/usr/bin/dbus-daemon', '--nofork', '--config-file=' + str(config), '--print-address=1'], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        address = daemon.stdout.readline().strip()
        assert address.startswith('unix:') and tmp in address
        env = dict(os.environ, DBUS_SESSION_BUS_ADDRESS=address)
        # No active owner. A read must not activate even a registered service.
        result = subprocess.run(['/usr/bin/busctl', *args], env=env, capture_output=True, timeout=5)
        time.sleep(0.1)
        assert result.returncode != 0
        assert not marker.exists(), 'read activated a Secret Service despite no-auto-start'
        for state in ['unlocked', 'locked', 'malformed']:
            server = subprocess.Popen(['/usr/bin/python3', '-c', RESPONDER, state], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                assert server.stdout.readline().strip() == 'READY'
                result = subprocess.run(['/usr/bin/busctl', *args], env=env, capture_output=True, timeout=5)
                allowed = result.returncode == 0 and result.stdout == expected
                assert allowed == (state == 'unlocked'), state
            finally:
                server.terminate()
                server.wait(timeout=3)
        assert not marker.exists()
        print('PASS: private activatable unowned service stayed stopped; only explicit unlocked boolean allowed')
    finally:
        daemon.terminate()
        daemon.wait(timeout=3)
