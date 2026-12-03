# T-464: one Enter for an owned stranded bus paste

Assigned base: private Nexus d91b89e3. Reviewer: paul. T-118 E2E remains neon's;
held T-156 Step5 is not an implementation dependency. Lens visuals are out of scope.

## Authority

Introduce a typed internal bus-submit path carrying the exact recipient SessionId and the
NexusBatch message IDs. Only PtyTransport inject_turn/inject_turn_observed may construct
that context. Operator prompt/steer/slash-command calls retain their existing entry points
and cannot create automatic Enter authority by containing XML-like text.

The observed native wrapper registers this exact input before paste. Its caller-bound
Claude/AGY AcceptedInputRegistration.was_accepted is available today; unrelated submission
counters are not receipts. Keep the registration and captured runtime/PTY owner through the
entire paste/recovery operation. Native input exclusion already exists in the completion
owner. An opaque same-name/session label is insufficient across terminal replacement.

## Witness and decision

Before paste, prove the live composer is empty after any existing T-24 draft preservation.
After the actual bracketed write, attest the fresh complete composer as either the exact
written batch or one sole native pasted-text placeholder. A placeholder is attributable only
through this owned empty-to-paste transition, unchanged human-input sequence, exclusive
input owner and exact subsequent placeholder identity. A prefix, arbitrary [Pasted text],
quoted transcript, old divider or a person typing the same words gives no authority.

Capture exact owner incarnation, human-input sequence, terminal dimensions, composer
fingerprint, complete visible frame and monotonic paste time. At thirty seconds, require all of them unchanged,
this exact native input not accepted, a positively verified idle native state, and the actual
current root composer. Approval, elicitation, sign-in, compaction, unknown state, changed
text, resize or replacement refuses automatic input. Every post-await consequential write
must repeat these checks under the existing owner/human-input write exclusion.

Retain the normal initial submit. Replace rapid repeated Enter for the typed bus path with
one recovery Enter at/after thirty seconds. Plain operator submissions do not acquire this
backstop. An owned paste leaving the composer is not itself canonical native acceptance;
retain the exact registration receipt boundary.

## Journal and failure

Before the recovery key, atomically claim once per message in the daemon's bounded durable
unsettled-delivery journal, including agent identity, runtime/PTY incarnation and timestamp.
The batch claims all member IDs together; any prior claim refuses the entire extra Enter.
No message body or credential material is recorded. Storage failure/capacity exhaustion
refuses input. Revalidate after this await, then transmit exactly one CR. Record whether it
was actually sent, confirmed accepted, aborted by changed evidence or left uncertain.

After one recovery Enter, wait a bounded window for this input's exact native receipt. If it
does not submit, stop all further automatic input, retain any displaced human draft for the
operator, record the failure and notify trisha through the canonical bus. Do not repaste,
clear the uncertain composer, manufacture acceptance, or automatically retry an uncertain
side effect. Failed notification acceptance must remain owed for later retry without keys.

## Implementation seams

- nexus-pty HarnessInput: additive send_bus_turn/send_bus_turn_observed internal methods;
  defaults preserve unsupported backends, no text-based authority inference.
- PtyTransport: context from the typed batch; production recovery reporter wired from AppState
  after canonical bus construction. No second bus/runtime.
- Native wrappers: exact input registration supplies the receipt probe; raw composer driver
  gets an optional owned recovery context. Preserve the old with_config wrapper for unrelated
  existing tests/callers; factor its inner implementation rather than rewrite all call sites.
- TuiSubmitStrategy: strict complete composer/placeholder witness helper alongside existing
  permissive legacy contains_pasted_draft. Do not use that permissive helper as retry authority.
- Daemon/store: small bounded continuity claim + metadata outcome/owed notification, committed
  before the key. Persistent continuity authority, not Gateway history/cache or a new queue.

## Required evidence

Red first: no second Enter before30s; one at30s for the same owned idle paste; no third Enter;
human text/prefix/extra suffix/old placeholder/quoted prose/approval/sign-in/compaction and
unknown idle all refuse. Same-name terminal replacement and evidence drift during each
await (especially claim persistence) emit zero trailing keys. Other input's native receipt
must neither release this operation nor trigger a retry. Restart/duplicate message IDs must
not inherit Enter authority. Claim failure/full journal refuses input; notification failure
retains owed notice without another Enter. Preserve T-24 saved drafts and native acceptance.

Use sanitized AGY1.5.18 T-467 screen fixtures, label any derived adversarial fixture honestly,
and preserve actual captured version/viewport provenance. The screenshot of Claude's
[Pasted text #71 +3 lines] is evidence, not an exact terminal capture. A private real-binary
check is required; no operator terminal, credential copying or unauthorised AGY session.
New authenticated setup is operator-owned. Do not claim positive native submission from
fixture/screen replay alone.

## Validation receipt

The completed source uses one shared driver for native raw PTY and tmux bus input;
operator submissions keep their existing entry points. The strict witness retains the
complete visible frame, including content above the root composer. Claude's own harness
veto rejects native dialogs and waits for its transient `paste again to expand` toast to
settle before the immutable attestation. Generic input ownership never comes from those
screen helpers.

Focused controls pass for one-key recovery, no early/third Enter, unrelated submission
counters, claim-await human/runtime/size/body/unknown-dialog drift, receipt arriving during
the claim, refused claims, non-idle input, restart/duplicate/capacity refusal, canonical
notification failure and idempotent retry, typed bus/operator separation and native modal
screens. Existing eighteen T-24/socket, two exact-receipt and one raw/tmux-wrapper controls
also pass. No workspace-wide suite was run.

The real Claude Code2.1.328 --bare fixture at120×38 drops the normal first Enter. It recorded
one recovery Enter after30s, then the complete exact bus batch in an outgoing user API request
to its synthetic loopback provider (30241ms, EnterSent→Accepted). The native input wrapper
and production hook boundary remain separately covered by source tests. This fixture does
not certify operator credentials, paid provider/model execution, AGY native submission,
packaging or an install. No AGY session was started.

Evidence: ~/.local/state/nexus/nora-t464-evidence-20261127/ (red.log, red-dialog.log,
green-final3.log, regression-t24-shorttmp.log, regression-receipts.log,
regression-wrappers.log, boundaries-final.log, native-03.log and native-claude-03/proof.json).
Earlier native01/02 safely refused the unmatched/unstable native placeholder rather than
sending a recovery key; they are retained as regression provenance. A long isolated TMPDIR
initially exceeded Unix SUN_LEN in three socket controls; the short private runner fixes
that fixture issue, and all eighteen retained controls pass.
