import os
from gi.repository import Gio, GLib

bus = Gio.DBusConnection.new_for_address_sync(
    os.environ["DBUS_SESSION_BUS_ADDRESS"],
    Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT | Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION,
    None,
    None,
)
xml = '<node><interface name="org.freedesktop.DBus.Properties"><method name="Get"><arg type="s" direction="in"/><arg type="s" direction="in"/><arg type="v" direction="out"/></method></interface></node>'
info = Gio.DBusNodeInfo.new_for_xml(xml)

def get(conn, sender, path, interface, method, params, invocation):
    if params.unpack() != ("org.freedesktop.Secret.Collection", "Locked"):
        invocation.return_dbus_error("org.example.BadProperty", "unexpected property")
        return
    invocation.return_value(GLib.Variant("(v)", (GLib.Variant("b", False),)))

bus.register_object("/org/freedesktop/secrets/collection/login", info.interfaces[0], get, None, None)
bus.call_sync(
    "org.freedesktop.DBus",
    "/org/freedesktop/DBus",
    "org.freedesktop.DBus",
    "RequestName",
    GLib.Variant("(su)", ("org.freedesktop.secrets", 0)),
    None,
    Gio.DBusCallFlags.NONE,
    2000,
    None,
)
print("READY", flush=True)
GLib.MainLoop().run()
