# Shared browser MCP providers

The Nexus MCP Hub provides one lazy shared Playwright upstream. Native MCP
configuration is changed only when a harness launches with an authenticated Hub
configuration. Starting the Hub does not rewrite an already running Claude or
Codex process, an adopted mux or an existing app-server. A per-agent
`nexus mcp-proxy` is a transport to the Hub, not another browser server.

If the optional Hub launch path falls back to legacy configuration before the
Hub is ready, native global/project/plugin MCP entries can still launch their
own servers. `NEXUS_MCP_HUB_REQUIRED=1` makes missing Hub readiness refuse a new
launch instead of taking that fallback. Existing sessions require an explicit
controlled migration; do not kill their MCP children to simulate a cutover.

## Chrome DevTools (T-913)

`nexus mcp-hub run --chrome-devtools` opts into the caller-fenced shared provider.
For an independently installed Hub service, `nexus mcp-hub install
--chrome-devtools` retains that choice in its service definition. The flag does
not migrate existing native processes or grant a caller new permissions.
Registration is lazy; provider summaries do not launch a browser. Tool discovery
can start the selected provider. Chrome remains opt-in while its exact native
package/fixture and operator cutover are qualified.

The default command pins `chrome-devtools-mcp@1.2.0` and starts an isolated,
headless browser owned by that provider. It never attaches to the operator's
Chrome at port9222. Other cached versions have different schemas and are not
interchangeable with this contract. In particular, page IDs are native numbers,
new-page results contain a pages collection, and ordinary page-less actions use
the provider's selected page.

The wrapper binds pages to the verified caller's agent/session/incarnation and
the exact upstream generation. It enables the pinned provider's native
`--experimentalPageIdRouting`, verifies numeric routing in its real tool schemas,
and supplies the owned page ID on every page action, including page-less client
requests. An autonomously closed page must error instead of falling back to a
foreign global selection. It also serializes transactions, refuses unknown or
foreign page IDs and owns the isolated-context names. Only
the explicitly supported page tools are exposed; unsupported browser-global
tools remain unavailable. Page-bearing output is reconstructed from the
validated structured contract so the original text cannot disclose another
caller's pages. Unsupported result formats refuse rather than pass through.

The initial catalog supports page listing/creation/selection/closing, navigation,
snapshots/screenshots, script evaluation without element arguments, key presses,
text waiting and dialogs. Window resizing is unavailable until its browser-window
effects are caller-fenced. Native1.2 element-UID lookup can search other
pages, so click/fill/hover and other UID tools are hidden. Screenshot element
UIDs and script element arguments are refused too. Selection alone cannot
authorize those inputs; they need a separate qualified UID ownership fence.
Host `filePath` output and service-worker targets are also unavailable in this
initial slice; results stay inline rather than sharing a host output directory.

Nexus T-921 grants remain the authoritative provider/tool access policy. They
are checked by Hub dispatch and again after provider queue/startup waits before
effect admission. Page ownership is an additional resource fence, not another
access-grant store. Explicit operator grants can override soft focus, but cannot
make another caller's page owned.

Closing a session cleans only its own generation's pages. A dead generation's
cleanup cannot start another process. Close failures retain cleanup ownership;
last-page refusal is not successful deletion. Upstream replacement invalidates
old page IDs, and ambiguous/cancelled work must retire its exact generation
before another caller can reuse shared selection. Idle reaping never treats an
active transaction as idle.

An ordinary MCP transport close advances the caller's close epoch, fencing
queued work and old contexts. It does not permanently ban the Nexus session.
Newly initialized transport sessions can reconnect under a fresh epoch; old
transport IDs are rechecked against the Hub's canonical SessionTable after
waits and immediately before dispatch.

One managed upstream is shared during normal operation. The inherited stdio
supervisor hands failed-generation cleanup to a retained asynchronous task;
replacement can overlap that retirement. The generation fence prevents old
page ownership transferring, but this is not proof of strict one-process-at-all-
times behaviour or complete physical teardown after a timeout. Keep this
retirement-overlap qualification separate from normal two-caller sharing.

This is per-caller browser resource isolation, not an OS sandbox. Native/fake
fixture results and source review must be reported separately. No memory-saving
claim follows from registration alone: compare actual server/browser ancestry,
two-caller cookie/storage isolation and idle teardown under the pinned package.

Known native configuration aliases (`chrome_devtools`, `chrome-devtools`,
`chrome-devtools-mcp`) are advertised for suppression only when the shared
provider is registered. Arbitrary user aliases/plugins require separate launch
coverage; no runtime retrofit is implied.
