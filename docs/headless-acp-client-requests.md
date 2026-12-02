# Headless ACP client requests

The daemon's existing hook decision broker owns operator decisions for both headed and
daemon-launched headless sessions. It publishes the same pending requests to Lens; native
`allow_always` and session grants retain their vendor scope and do not create Lens rules.

Before constructing a registered ACP adapter, the host captures its durable agent ID, exact
Nexus runtime ID, agent-bound permission port, record port and elicitation port. Native
session IDs remain distinct: Lens-facing offer envelopes and parameters use the canonical
Nexus session, while native response ownership and hook source provenance retain the vendor
root. Broker offer IDs are unique across native connections and repeated callback IDs.
Child environment variables, native metadata, public ACP
attachments and unregistered adapter construction cannot enrol themselves in this authority.
Service clones made before broker assembly share the late composition slot. Existing native
bindings keep their captured authority; attaching a broker does not upgrade an open binding.

Native permission requests retain their offered options and bounded tool input. Oversized
disclosure is refused rather than truncated into a misleading approval. Absent host authority,
record failure, disconnect, expiry and invalid choices remain fail-closed. A daemon-owned
primary `elicitation/create` is routed only for its exact native root. Public attachment and
secondary-session callback ownership remain independent; a new root retires old questions.
Answers are one-shot, cancellation-fenced and never replayed after an uncertain write.

AGY ACP receives a skill-only plugin and private-trust settings in a daemon-selected private
session directory. Its requested ACP workspace is preserved separately. Bootstrap adds no
headed hooks, plugin MCP server, blanket permission grants or changes to provider deny/ask
policy. The shared engine's existing `nexus-bus` ACP descriptor remains the sole descriptor.
Preparation failures prevent spawning instead of launching a partially configured agent.

These are transport and host-admission guarantees, not certification that every vendor emits
every headed request through ACP. Tool, shell, edit, elevation, plan, subagent and background
requests use this route when emitted as owned native permission or elicitation callbacks.
Negotiated mode setters are separate from consent. Native question dialects, AGY skill
discovery, real bus tools and Lens policy eligibility need their own retained witnesses.
No provider flags are widened and no unsupported native action is reported as implemented.

## Hook contract scope (T-341 Slice A)

The captured record port is the same daemon broker used for decisions. Permission observation
is appended before opening its offer; elicitation uses the broker's record-first admission.
Both emit bounded, body-free settlement audits. Append failure never authorizes the action.
This covers request/audit recording, not ordinary lifecycle `session/update` hook recording.

`GenericHarness` explicitly describes HeadlessAcp callbacks as unavailable until the exact
vendor/version and runtime enrollment are qualified. It declares Nexus-owned settlement
audits as emulated at their named record-port boundaries, without a native ACP mapping.
Lifecycle recording remains unavailable even though the ACP stream projection exists.
The generic vendor version stays unknown; there is no claim for native `elicitation/complete`,
pre-tool interception, subagent/background lifecycle hooks or other unimplemented hook kinds.
Static capability metadata grants no operator authority and does not replace captured ports
or the native request/connection checks. Other modes retain the fail-closed empty default.
