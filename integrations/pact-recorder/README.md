# Optional Nexus PACT batch recorder

Distribution: `egregore-nexus-pact-recorder`; module: `nexus_pact_recorder`;
Python 3.11+. This newly authored package uses the repository's Apache-2.0
license. It contains no Lens code or vendored native engine.

This is an optional **Gateway-owned subprocess**, separately packaged from the
generic SDK. The current automatic attachment invokes an SDK callback with the
existing parent-agent event and exact identity. It does not subscribe to a stream.
Core has no PACT dependency; the SDK has no recorder dependency; Lens reads
history and health while keeping its input/control interface. No Lens/provider
stack is imported here. Older stream-intake code is separate and must not run
alongside the automatic hook for the same configured integration.

## Automatic hook recording

Gateway uses `NEXUS_RECORDING_PYTHON`, `NEXUS_RECORDING_ROOT` and optionally
`NEXUS_RECORDING_GATEWAY_URL`. The selected environment must contain this package,
the generic SDK and a qualified native binding. Both packaged and headless Gateway
select the hook attachment; do not also set `NEXUS_AGENT_OUTPUT_HOOK`. No recording
token, roster discovery, SDK event subscription, source checkpoint or user resume
operation participates in this path.

The dedicated worker is `python -I -m nexus_pact_recorder.hook_runner --root ABS
--gateway URL --generation PIN`. It uses the SDK's persistent `@output_hook`
entry point. Its event contains only `protocol: nexus.agent-hook/v1`, invocation
identity, exact agent/runtime/session binding and original `document`. There is
no fabricated Core disposition, completed turn or native receipt in that event.
Only the recorder's verified full native receipt completes its callback. Core
does not wait for that completion, and Lens is only a history/health reader.

The recorder integration admits hook calls synchronously into its own RAM FIFO;
native writes drain one at a time. Generic Nexus dispatch owns no recording queue
or recovery. Admission preserves a serialized copy of the exact event, but is
**not a native commit**. The cache holds at most 4,096 events and 64 MiB of UTF-8
event bytes, including the in-flight event. Object/queue overhead and one decoded
writer working set are additional; this is not a total-process RSS ceiling.

Overflow refuses the new event, never evicts accepted predecessors, and logs
`recording_hotcache_full` without event contents. The loss warning remains visible
for this service lifetime even after the accepted backlog drains. A failed or
uncertain native write halts the FIFO and retains that head and its successors in
RAM; it is not blindly retried or counted as committed. No generic SDK replay,
disk spool or new native receipt rule is introduced. Transport reconnection does
not discard already buffered events or mark old completions as new-connection
health. On shutdown, intake stops and the FIFO has five seconds to drain; the
owned writer/readers are then joined before root ownership is released. Remaining
unflushed events produce an explicit failure. A crash or forced shutdown can lose
uncommitted RAM entries; this buffer absorbs bursts, not indefinite overload.

Recording files live in the new `hooks/` child of the configured root. Manifest
version 4, namespace `nexus-hook:` and `nexus_hook_` target names exclude all old
Lens, stream and direct-processing targets. No adoption, gap clearing or migration
occurs. Neutral schemas `nexus.recording.hook.v1` and
`nexus.recording.hook.chunk.v1` preserve exact payloads, including empty/null and
partial producer updates. Native checkpoint is null; it is not an SSE cursor.
The read-only `hook_service` enumerates indexed evidence without opening a writer
or reconciling pending work. Native evidence cannot enter provider context.

One native writer is open at a time; lane switches join the prior writer before
opening another. Four read-only child slots and one process-lifetime root-fence
helper are separate bounds. Shutdown joins writers/readers before releasing the
root. PACT alone owns pending-batch reconciliation and exact lost-ACK retry.

Hook writers (`HookEvidenceRecorder`) disable native automatic maintenance
(`set_automatic_maintenance(False)`) immediately on every create, open, and
reopen strictly before `version()`, `status()`, pending-journal reconciliation,
or any append, and never call `maintain()` during append, reconcile, or close.
This keeps hook-path appends bounded without inline full-file maintenance
assessment or repacking; files grow monotonically on the hot path until offline
compaction is performed separately.

This is live, best-effort hook delivery, **not lossless capture**: Core/Gateway
overload or disconnection can drop a call before PACT receives it. Neither a
later successful callback nor current `active` health recovers that interval.
The new hook is independent of boot-bound stream gaps; old missing intervals
remain old evidence, not newly recovered data.

The optional `native` dependency group declares `pactree>=0.0.2`. A version number
alone is insufficient: canonical recording requires `pact.append.extensions.v1`
and `AppendWriter.append_extensions`, in addition to the existing append/read
API. The v1 message-batch interface below remains available separately.
Missing/incompatible bindings fail explicitly without a Lens
or full-tree fallback. Import and `--help` need no native binding or data writes.
This is repository-local packaging, not a published/installed package.
The native dependency's license text, redistribution permission, and reproducible
native redistribution packaging require independent qualification; the Apache license here applies
to this newly authored Nexus package, not to the external native artifact.

## Separate earlier direct-processing interface (not automatically selected)

Gateway `createRecordingDestination(config, destination, options)` implements
the generic `ProcessingOptionalExecutor`. Its `execute` receives the complete
`nexus.processing.handoff/v1` value: stable invocation and handoff identities,
program/destination generations, exact agent/runtime/session binding, original
document, resolved document or rejection, prepared digest, and Core disposition.
No SDK client, stream cursor, bearer credential or roster discovery is involved.
The generic service owns admission and retries; Core does not wait for native
PACT completion. Admission is not a native commit receipt.

The private worker entry is:

```sh
python -I -m nexus_pact_recorder.pipeline_service --root /absolute/private/recordings
```

Its exact JSONL operations are `open` (`binding`, `destination`), `process`
(`handoff`), `status`, `history` (`query`), and `close`. Every request includes
`version:1` and a bounded `request_id`. The binding contains the exact configured
`gateway`, `agentId` and `sessionId`; runtime identity stays in each handoff's
evidence and cannot create a competing lane writer. `--read-only` accepts one
`history` request with `binding`, `destination` and `query`, then exits; it never
opens an append writer or reconciles a pending request.

Only a verified full native receipt permits the `process` reply
`{handoffId, committed:true}`. Native receipts, pending requests and deduplication
stay inside this integration; the generic service sees only executor settlement.
Null checkpoints are valid commits. A lost reply, even after process death or
later commits, requires exact native retry proof; changed content under an
existing invocation is rejected. A failed/uncertain worker must close and join
before its replacement can process anything. Status serializes native u64
generation/revision as decimal strings under `native-u64-decimal/v1`, never
rounded JavaScript numbers.

New targets use manifest version 3, namespace `nexus-pipeline:` and directories
prefixed `nexus_pipeline_`, bound to the configured destination identity and
exact lane. They do not adopt Lens targets or older stream/message manifests.
The indexed neutral schema is `nexus.recording.processing.v1`. Small handoffs
remain structured JSON. Large or deeply nested values use deterministic
JSON-text fragments and one indexed manifest, **in the same native transaction**.
The reader verifies fragment order, transaction/revision identity, digest and
full handoff reconstruction; it returns the unchanged native manifest plus a
separate verified `processing` value. There is no base64 payload wrapping,
invented user/system message, provider-context operation or truncated preview.

The 512 KiB threshold chooses representation; it is not a rejection limit.
Each native record remains limited to 1 MiB and the complete private request
and native batch to 8 MiB. Encoded expansion can therefore reject a handoff that
fits the generic processing contract. This is an explicit optional-destination
failure before mutation, not a main-pipeline stall or an acknowledged omission.
Read pages contain 1–200 indexed occurrences, are snapshot/file/source-bound,
and retain the 8 MiB response limit.

The executor caches at most `maxChildren` writers (1–8, default 8). A lane switch
at capacity closes and joins an idle child before opening its successor. The
initial shared-service attachment must explicitly reserve its writer budget
(one writer means `maxChildren:1`); callback count alone is not a process budget.
Cancellation and shutdown join owned children before releasing the root fence.
Read-only history processes require a separate bounded budget. Common Gateway
selection, Core attachment and activation are separate integration steps; merely
installing this package does not enable them.

Direct worker installation needs this package and a qualified native binding,
not the Python SDK. The optional `legacy-stream` extra is only for the older
stream service below. Native Linux/Python ABI, licensing and packaging must be
qualified independently; portable Python metadata does not imply Windows/macOS
native support. All native calls belong in this dedicated worker, never embedded
in the multithreaded Gateway or Lens host process.

## Historical Gateway stream recording

This earlier subscription path is retained as separate source, not selected by
the direct processing integration. Its SDK dependency is `legacy-stream`.

Configure the Gateway service with `NEXUS_RECORDING_PYTHON` (absolute interpreter
path in an isolated environment containing the SDK, worker and qualified native
binding) and `NEXUS_RECORDING_ROOT` (new, private, absolute data directory).
Recording is disabled when these variables are absent. Configuration alone is
not a migration: never use an existing Lens history root.

Local-mode Gateway mints short-lived read-scoped credentials for owned workers.
Remote mode requires a private `NEXUS_RECORDING_TOKEN_FILE` containing an
operator-provisioned bearer restricted to `message:read` and `agent:read`.
Gateway validates configuration and holds a root ownership fence, discovers
exact active session bindings, and supervises children independently of browser
sockets. Shutdown stops intake, joins children, revokes owned credentials and
then closes the HTTP listener. It does not revoke externally supplied tokens.
An abandoned root fence is a visible error, never an automatic ownership steal.

Each worker uses this versioned service boundary (stdin token is never an argv
value, filename, response or log):

```sh
python -I -m nexus_pact_recorder.service --root /absolute/private/recordings
```

```json
{"version":1,"request_id":"1","op":"start","binding":{"gateway":"http://127.0.0.1:4100","agentId":"a_exact","sessionId":"s_exact"},"token":"<private read bearer>"}
{"version":1,"request_id":"2","op":"status"}
{"version":1,"request_id":"3","op":"history","query":{"cursor":null,"direction":"before","limit":80}}
{"version":1,"request_id":"4","op":"close"}
```

`--read-only` accepts one `history` request containing both `binding` and `query`,
then exits. It opens only the native read handle, never an append writer, journal
reconciler or new target. This permits bounded history reads after writer failure.

One canonical occurrence is one neutral extension record and one receipt-covered
batch. Schema/kind is `nexus.recording.evidence.v1`. Payload preserves the exact
source descriptor and parsed envelope, exact Gateway/agent/session binding and
native commit ordinal. Identity includes the source namespace, boot and opaque
occurrence cursor, not text content. Equal text at different occurrences remains
distinct. No assistant/user/system messages or context operations are fabricated;
the native empty genesis placeholder is unchanged. Provider/context projection
does not consume these extension records.

The integration supports the SDK's seven canonical kinds. Missing text-delta vs
snapshot semantics remain unknown; a `turn_end` is not inferred success or a
complete provider transcript. There is no separate 512 KiB evidence-payload cap;
inline image/tool content is preserved unchanged. The existing 1 MiB full native
record limit and 8 MiB protocol-frame limit still apply. Unsupported schemas,
records exceeding those bounds, ownership conflicts and uncertain appends stop
intake visibly. Delivered frames
are acknowledged only after full native receipt and exact-request verification.

The source namespace is `nexus-sdk:` plus the digest of the exact binding;
directory name is `nexus_` plus that digest. Manifest version 2 distinguishes
neutral recordings from v1 message targets. Existing unmanifested, v1 or foreign
targets are refused, not adopted or renamed into another writer's history.

Missing source intervals are committed as explicit neutral gap facts, preserving
the full predecessor receipt and its checkpoint (including null). A gap never
adopts a replacement tail cursor. The worker pauses, including after restart;
operator-approved continuation or migration is not implemented implicitly.

History is read through the native kind/source index, 1–200 records per page,
in commit revision/ordinal order. Page cursors bind the source, native file
identity and original snapshot revision. Continuation pages do not adopt newer
commits; a new cursor-free request refreshes the snapshot. They are not SDK
stream checkpoints. A page is capped at the 8 MiB
protocol limit; too-large pages fail visibly rather than silently truncate.

The process boundary is currently qualified only on Linux x86_64/Python 3.14.
Windows/macOS stdout isolation and native wheel qualification are not implied by
the portable SDK. No service is enabled or recording adopted by package import.

## Existing v1 message-batch process contract

```sh
python -m nexus_pact_recorder --root /absolute/private/recordings
```

`--root` is trusted supervisor configuration, never a request field. Each process
opens at most one recording. Input/output are UTF-8 JSONL with an 8 MiB byte cap
per frame, including the newline. Reads are capped; an oversized frame gets one
bounded error and terminates rather than interpreting its tail. IDs are bounded
to 128 UTF-8 bytes. Recording IDs use ASCII alphanumeric, `_`, and `-`, begin
alphanumerically, and exclude reserved Windows device names. Identifiers reject
separators, control characters, `.` and `..`.
Checkpoints are **opaque data**, not IDs or paths: `null` or any valid Unicode
string of at most 4096 UTF-8 bytes, including empty strings, separators, and
escaped control characters. They are preserved without normalization.

The four exact envelopes are:

```json
{"version":1,"request_id":"open-1","op":"open","recording_id":"recording-1","source":"gateway","create":true}
{"version":1,"request_id":"append-1","op":"append","batch":{"source":"gateway","batch_id":"turn-1","expected":{"file_identity":"<64 lowercase hex>","generation":1,"branch_id":"main","revision":0},"previous_checkpoint":null,"checkpoint":null,"messages":[{"row_id":"row-1","role":"user","parts":[{"componentType":"text_content","content":"Hello"}],"aux":{}}]}}
{"version":1,"request_id":"status-1","op":"status"}
{"version":1,"request_id":"close-1","op":"close"}
```

Use the **actual open/status version** as `expected`, not the illustrative value
above. Batch keys are precisely native `PactAppendBatch` keys. Message keys are
`row_id`, `role`, `parts`, `aux`; roles are `user`, `assistant`, or `system`.
`parts` must be nonempty. Canonical part semantics remain native-owned: this package does not assemble,
repair, filter, or reinterpret them. Unknown envelope/batch/version/message
fields, duplicate JSON keys, invalid Unicode, nonfinite/overflow numbers, wrong
integer/boolean types, and invalid IDs are rejected before append mutation.
JSON numbers are bounded to native signed/unsigned 64-bit integer range or finite
floating point values. There are at most 16,382 messages per batch (the native
16,384-key receipt index reserves two fixed keys). Oversized batches are rejected,
never split into different transactions.

Success is `{"version":1,"request_id":"…","ok":true,"result":…}`.
Failure is `{"version":1,"request_id":"…","ok":false,"error":{"code":"…","message":"…"}}`.
An invalid/unparsed request uses `request_id:null`. Error messages are constant,
bounded diagnostics, never exception text, native payloads, paths, or secrets.
Stdout carries protocol responses only; `--help` is the conventional exception.
Lazy native import and native calls run with Python stdout discarded and fd 1
isolated behind a nonblocking, continuously drained pipe. Native writes cannot wait
for the Python drainer, even while retaining the GIL; short writes/overflow still
fail closed as contamination. Only a contamination bit and a fixed
64 KiB read chunk are retained, without payload logging or a disk spool. The
nonblocking drainer is stopped and joined on every call, even if native code kept
a duplicate write descriptor. Any detected output returns `native_stdout`, never
an acknowledgment; a contaminated append remains pending for exact reconciliation.
Before restoring fd 1, the guard flushes the qualified Linux process C runtime's
stdout `FILE*`, catching libc-buffered output as well as direct descriptor writes.
It then purges that stdout buffer and clears its error flag while still isolated,
including when flushing fails with `EAGAIN`; bytes are never deferred until exit.
If a retained CPython stdout reference has buffered bytes after `EAGAIN`, those
bytes are flushed to `/dev/null` before restoring the protocol descriptor, with
contamination already marked. No rejected payload is retained or logged.
Unavailable runtime flush/purge capability fails closed as `native_stdout_unavailable`
before native execution. Other platform/runtime flushing, hidden private buffers,
and asynchronous native output are not qualified or claimed to be controlled.
This is a dedicated, single-threaded **subprocess-only** boundary. Stdout descriptor
and umask changes are process-global: never import/call this implementation inside
the Gateway/Lens host process or any multithreaded embedding. Direct callable use
is reserved for isolated test fixtures; production supervisors use JSONL only.

Open/status results contain `version` (all four native fields) and
`latest_receipt` (all seven native fields or literal `null`). Append results are
the verified native `status` (`committed` / `already_committed`) and full `receipt`:

```text
version {file_identity, generation, branch_id, revision}
transaction_id, source, batch_id, request_digest, checkpoint, row_ids
```

A receipt with `checkpoint:null` is a committed receipt, **not receipt absence**.
An exact retry can return an older receipt than the current file revision.
Native lookup must equal the entire returned receipt; ordered row IDs, source,
batch, checkpoint, file identity, branch, and field types are checked. Native
request-digest validation, not a local digest or row-subset check, proves retries.
Close returns `null`, releases the handle/lock, and exits. EOF also closes.

## Ownership and recovery

```text
ROOT/recording-1/
  manifest.json
  ownership.sqlite3
  pending.json              # only while an append needs proof/reconciliation
  pact/session.pact
```

Create is exclusive; an existing directory is never adopted. Reopen requires the
exact manifest, source, absolute target, branch, and native file identity. Native
files without a manifest, missing files, symlinks in any target/ancestor, linked
state files, or corrupt journals are refused. Owned POSIX directories are private
(`0700`); state files are private (`0600`). Existing roots must already be private.
The supervisor must protect this directory from concurrent same-user modification
and provide a local filesystem with dependable SQLite locking/atomic rename.
Hostile same-user races and network-filesystem guarantees are not claimed.
JSON `null` (or any other non-object) in an existing journal is corruption, not
absence. Invalid manifests and non-object journals are refused before native open.
The native writer is opened explicitly with `branch_id="main", derived_depth=True`,
preserving the prior recording policy. Native replacement can reset mode bits;
native calls therefore run under a scoped POSIX `umask(0077)`, restored in `finally`
for callable use. Replacements are born private even if the process dies inside
native append before returning. After success, target type/link/file binding is
checked before enforcing `0600` on that owned file. Reopen still refuses arbitrary
permissive files; failures stay unacknowledged and pending.

An OS-backed SQLite EXCLUSIVE transaction lives as long as the native writer. No
timeout steals a live owner's lock; process death releases the kernel lock. This
coordinates **only this integration**. It does not fence old Lens writers or any
uncooperative program. Their recording paths are excluded by exclusive creation
and manifest-only reopen; never point this worker at existing Lens histories.

Before calling native append, the recorder freezes and atomically persists the
**complete batch and complete predecessor receipt**, including the originally
supplied `expected` version. File data and directory entries are fsynced where the
platform supports it. Retry reuses this exact request; fields, rows, checkpoints,
source, and batch IDs are never rebuilt. Any pending request blocks its successor.

Reopen reconciles pending state. Without native lookup proof, current file version
and full latest receipt must match the frozen predecessor context. With lookup
proof, native exact resubmission is still mandatory. The journal clears only after
full receipt verification and response-size checking. A native failure/uncertain
outcome leaves it pending; close does not remove it. A lost stdout acknowledgment
is retried with the same batch and native idempotency returns the same transaction.

Interrupted create may leave an unmanifested directory: it stays refused, without
adoption, migration, or automatic repair. An interrupted atomic journal write may
leave a private `.write-*` file; it is not authoritative and is not auto-promoted.
An uncertain journal-clear fsync attempts to restore the exact pending state and
blocks the handle until reopen. Storage failure never gets an acknowledgment or a
claim of durability; physical I/O failure may prevent even restoration.

## Verification

```sh
PYTHONPATH=integrations/pact-recorder/src python -m unittest discover -s integrations/pact-recorder/tests -v
PYTHONPATH=sdk/python/src python -m unittest discover -s sdk/python/tests -v
```

For the installed SDK/worker/native process acceptance test, set
`NEXUS_RECORDER_TEST_PYTHON` to an isolated interpreter with all three qualified
wheels installed. The test starts only disposable HTTP fixtures and temporary
recordings. It verifies all seven canonical kinds, full native receipts, process
restart, complete bounded pagination, exact checkpoint resume and gap persistence.

The artifact notes below describe the original v1 boundary qualification, not the
new neutral-record package identity.

Native tests require an existing compatible binding; no install or live Nexus home
is needed. All recording files are new temporary fixtures. A real child commits
with native PACT, exits before pending clearance/acknowledgment, then restart and
exact retry prove one transaction and one native message row. Other tests cover
closed parsing, full receipt tampering, null checkpoints, changed-payload refusal,
predecessor blockage, freeze isolation, corrupt journals, path/file/source binding,
cross-process lock exclusion, lazy capability failure, and interrupted clearance.

Qualified on 2026-10-05 only with Linux x86_64, Python 3.14.2, `pactree` 0.0.2,
and this existing native artifact (its local path is retained only in private
verification evidence):

```text
pactree_engine.cpython-314-x86_64-linux-gnu.so
sha256: 552d623e524d5c795e517ac6a07632c6a669e19cd5db75f79d988d235cfab440
```

The package declares Python 3.11+, but no Python 3.11 native wheel, Windows/macOS
packaging, installation, publishing, or production activation was tested.

Native caveat observed directly on a new temporary file: genesis reports current
generation 1/revision 0; first append returns a receipt at generation 2/revision 1,
while current/reopened file version is generation 1/revision 1. Native lookup and
latest receipt retain generation 2. The worker preserves both full values exactly,
without inventing numeric ordering between their generations. Full receipt lookup
equality, revision/file/branch/source checks, and exact native digest retry remain
required. This is evidence about that artifact, not a native bug-fix claim.
In the four-checkpoint regression with derived depth, the first mode reset was
observed at append 3 (`"line\\nfeed\\u0000"`, 10 UTF-8 bytes), changing `0600` to
`0664`; append 4 (4096 UTF-8 bytes) repeated it. Appends 1 and 2 remained `0600`.
This is workload-specific evidence, not a claim that every native append resets
permissions. A regression kills a real third append immediately after native
publication, inside the worker's guarded call and before postreturn checks; the
replacement remains `0600`, and restart/exact retry remains at revision 3.
The pending file is also `0600` before restart, and native readback has exactly
three message rows after recovery and duplicate retry.

The v1 tests do **not** establish lossless readback of all provider semantics.
Canonical recording uses the separate neutral extension path described above,
not system-message lowering or indexed chat-message projection.
