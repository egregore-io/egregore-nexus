"""Deterministic fixture-clock precision control, with no daemon/provider calls.

The production freshness rule is RowTimestamp::is_not_before_for_same_file_append
in nexus-common/src/input_receipt.rs: subsecond unix_ns must exceed registration.
This proves a possible rounding error, not the cause of any historical timeout.
"""
import datetime
import json

second = 1_800_000_000
registered_ns = second * 1_000_000_000 + 123_456_000
actual_receipt_ns = registered_ns + 100_000
assert actual_receipt_ns > registered_ns

actual = datetime.datetime.fromtimestamp(second, datetime.timezone.utc).replace(
    microsecond=123_556)
old_stamp = actual.isoformat(timespec="milliseconds").replace("+00:00", "Z")
new_stamp = datetime.datetime.fromtimestamp(
    actual_receipt_ns // 1_000_000_000, datetime.timezone.utc
).strftime("%Y-%m-%dT%H:%M:%S") + f".{actual_receipt_ns % 1_000_000_000:09d}Z"


def exact_ns(stamp):
    whole, fraction = stamp.removesuffix("Z").split(".")
    seconds = int(datetime.datetime.fromisoformat(whole).replace(
        tzinfo=datetime.timezone.utc).timestamp())
    return seconds * 1_000_000_000 + int(fraction.ljust(9, "0"))


assert exact_ns(old_stamp) < registered_ns < exact_ns(new_stamp)
assert exact_ns(new_stamp) == actual_receipt_ns
print("T636_RECEIPT_PRECISION " + json.dumps({
    "oldStamp": old_stamp, "newStamp": new_stamp,
    "registeredNs": registered_ns, "actualReceiptNs": actual_receipt_ns,
    "oldFresh": False, "newFresh": True,
    "historicalTimeoutCauseProven": False,
}))
