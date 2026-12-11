# Optional harness readiness policy

This separately installed POSIX operator tool owns restart windows, attempt caps, backoff and
operator notification for explicitly opted-in stable Nexus agent IDs. It is not installed or
started by Nexus. Published Nexus supplies lifecycle facts, conditional recovery, durable command
receipts and native resume; this tool never launches a daemon, probes a provider, sends an initial
prompt or adds a model turn. Claude, Antigravity (`agy`), Codex and OpenCode follow the same process
facts. A quota-related process exit is eligible for recovery, but recovering the process does not
prove paid allowance or model readiness. Quota text and reset timestamps do not drive policy.

Install this package alongside a Nexus Python SDK revision that supplies `recovery_snapshot`,
`recover`, `memory_settings` and `set_memory_settings`. Configure the existing SDK environment
`NEXUS_GATEWAY_URL` and `NEXUS_REST_TOKEN` with an explicit operator bearer. Memory settings require
admin authority and `admin:*`; no authentication is relaxed, generated or copied. No API key belongs
in the policy file. `nexus-harness-readiness --help` performs no I/O or activation.

An explicit configuration:

```json
{
  "poll_seconds": 10,
  "agents": [
    {
      "agent_id": "a_worker",
      "action": "recover",
      "restart_window_seconds": 3600,
      "attempt_cap": 3,
      "backoff_seconds": 60,
      "memory_max_mib": 3072
    }
  ]
}
```

Run `nexus-harness-readiness once --config policy.json --state readiness.sqlite3`, or explicitly
choose `run` for polling. `run` handles SIGINT/SIGTERM and closes its existing SDK client and ledger.
No autostart/unit files are supplied. `notify` emits a structured `recovery_needed` event on operator
stdout without recovering. An empty `agents` list opts out entirely. Unknown fields, duplicate IDs,
implicit agent policy, noninteger limits and out-of-range values are refused. There are at most
128 agents; poll/backoff are 1–3600 seconds, windows 1–86400 seconds, caps 1–100, and optional memory
caps 128–1048576 MiB. The JSON input is limited to 256 KiB.

Only a proven exited, desired-running, resumable runtime may recover. Running, alive-but-unresponsive,
unverified, unmanaged and operator-stopped runtimes remain untouched. A recent unique runtime is
selected only as a read target. A Gateway snapshot and conditional lifecycle `recover` compare the
exact session and revision inside Nexus, so Stop or replacement after a read rejects the command.
This tool does not call the explicit `resume` operation, which has different operator semantics.

Keep the same dedicated state path across restarts and config toggles. Its real SQLite ledger
commits each attempt and exact idempotency key before HTTP. Accepted commands are reconciled through
`lifecycle_status`; ambiguous acceptance replays the same request/key after backoff, including the
original expected revision when the accepted claim itself advances the observed revision. A changed
revision alone cannot discard an uncertain key or justify a second command; server idempotency
lookup discovers the original receipt before admitting a new recovery claim. Unknown accepted
commands remain pending and emit `recovery_uncertain`; they never become a second command just
because a window elapsed. Stop and replacement invalidate pending work without refunding attempts.
Opt-out and notify suspend pending recovery; re-enabling recovery retains its original key and
budget instead of minting a second command. Already accepted Nexus commands settle independently.
Backoff and sliding-window budgets count each command by its latest send (including uncertain
replay), count failed/rejected attempts too, survive process
restart and tolerate backward wall-clock movement. Completed history is retained for the maximum
supported window (one day); pending records are retained until reconciled or invalidated.
Deleting/replacing the state database resets budgets and must be an explicit operator action.
An advisory process lock serializes each pass across all controllers sharing that ledger. Use one
ledger/controller for the opted-in fleet; distinct state files intentionally do not coordinate.

Optional `memory_max_mib` reads/merges the existing per-agent memory override and saves it through
the same authenticated SDK/Gateway admin route. Other explicit overrides are preserved. A setting
validation/authorization failure stops recovery for that pass. Saving never restarts live agents;
the existing Nexus `next_natural_restart` policy and platform enforcement apply. Linux systemd
scope limits require a user systemd manager and enabled scopes. Other configurations can be env-only;
this tool supplies no independent process killer or resource enforcement.

Library API (with an explicitly supplied existing SDK client):

```python
from nexus_harness_readiness import Config, Controller, Ledger

ledger = Ledger("readiness.sqlite3")
try:
    controller = Controller(client.agents, Config.parse(document), ledger, notify=events.append)
    await controller.once()
finally:
    ledger.close()
```

`Controller.run(asyncio.Event())` accepts an explicit stop event. Structured notifications contain
agent/session IDs and bounded categories only, never log contents, provider responses or tokens.
Unit tests use fake clocks/transports and temporary ledgers. The separately invoked
`tests/e2e_gateway.py` connects this controller and the SDK to a disposable real Gateway and daemon,
with a native protocol fixture and fresh test-only operator credentials. Native harness qualification
uses remote-built binaries in a private runtime container. These checks use no operator Nexus home,
provider account or model API; simulated availability recovery does not prove real quota renewal.
