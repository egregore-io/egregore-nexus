# Terminal snapshot and live-output handoff (T-944)

Terminal bytes are an ephemeral presentation lane. They are not canonical message history
or turn-execution evidence. This contract concerns repainting an attached terminal only.

## One ordered boundary

A snapshot-backed attachment must capture its live subscription and initial screen under
the same publication boundary. Output represented in that snapshot must not also arrive
through its live reader. Output committed after that boundary must arrive through the
reader, in order. Subscribing first and independently taking a snapshot can duplicate
relative cursor moves; taking the snapshot first can lose intervening bytes. Draining a
receiver after either operation cannot establish which bytes belong to the snapshot.

`TerminalBackend::attach_with_snapshot` returns the attachment and optional seed together.
Snapshot-bearing backends must implement a genuine atomic boundary; an unsupported or
incoherent snapshot-backed backend refuses the attachment rather than manufacturing
atomicity. Raw-only backends may keep their existing subscription without a seed.

The screen-model wrapper owns the viewer publication stream. Applying committed output,
publishing it, and capturing a snapshot/subscription share one boundary. It must not seed
from a lagging model and then forward an unrelated raw-inner byte stream. Loss, invalid
consumer epochs, parser failure and recovery keep their existing coherence fences.

The initial authoritative dimensions precede the snapshot. A pending or incomplete native
frame is not a coherent seed merely because some bytes or a new size have arrived.
The wrapper refuses a new attachment while a synchronized update, escape token or UTF-8
scalar is unfinished. A bounded viewer receiver that lags closes with a terminal error;
neither skipping bytes nor accepting further invisible keyboard input is permitted.

## Synchronized output and repaint state

The pinned VT processor already recognizes DEC synchronized output (`CSI ? 2026 h` /
`CSI ? 2026 l`), including chunk-split controls, with a bounded buffer and timeout.
Nexus services that processor's completion/timeout semantics rather than introducing a
second escape parser with different interpretations. Model publication and viewer output
must use the same committed boundary. An open synchronized update cannot supply a
half-drawn snapshot or permit its already-painted prefix to be replayed twice.
The native mux host uses the same committed output path and services quiet timeouts on a
25 ms tick. Forced synchronized-update closure does not inject an end marker into an
unfinished escape or UTF-8 scalar: it waits for that native token's continuation, and a
fresh attachment remains unavailable in the meantime. Terminal query replies stay with
the native owner rather than being sent twice by its screen-model mirror.

A snapshot preamble resets inherited scroll margins, disables origin mode, and resets SGR
before painting at absolute positions. It then restores the snapshot's supported terminal
modes and cursor state. Existing alternate-screen, scrollback, wrap and color semantics
must remain intact. Snapshot replay into an already-used viewer must not inherit that
viewer's prior scroll region, origin mode or rendition.

## Separate remaining boundaries

Live resize events and output still use separate downstream channels; this slice does not
certify total ordering between those channels. Equal-size screen-model resize echoes are
retained. Final PTY-reader drain versus child reaping is also inherited: flushing a known
buffer before `Exit` does not prove that every final child byte has reached the reader.
These residuals must stay explicit in review and package qualification.

## Validation boundaries

Regression controls cover a publication racing attachment, bytes after the seed, raw-only
fallback and fail-closed unsupported snapshots, synchronized controls split across chunks,
quiet timeout/flush, and snapshot replay into a dirty viewer state. New tests remain
external to production source. Source/static checks do not qualify a packaged daemon,
live viewer behavior or an installed Lens pairing; those gates are recorded separately.
