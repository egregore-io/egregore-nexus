#!/usr/bin/env bash
# All mutable state, including the test Gateway database, dies with this namespace.
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
: "${NEXUS_TEST_BUILD:?directory containing Nexus and fixture executables}"
: "${NEXUS_TEST_RUNTIME:?staged runtime with gateway and recording-worker}"
deps=${NEXUS_TEST_MODULES:-"$repo/gateway/node_modules"}
args=(--unshare-all --die-with-parent --new-session --clearenv --proc /proc --dev /dev
  --ro-bind /usr /usr --ro-bind /etc /etc --symlink usr/bin /bin --symlink usr/sbin /sbin
  --symlink usr/lib /lib --symlink usr/lib64 /lib64 --tmpfs /tmp --tmpfs /work
  --ro-bind "$repo/scripts" /repo/scripts --ro-bind "$repo/gateway/src" /repo/gateway/src
  --ro-bind "$repo/gateway/tsconfig.json" /repo/gateway/tsconfig.json
  --ro-bind "$repo/gateway/package.json" /repo/gateway/package.json
  --ro-bind "$deps" /repo/gateway/node_modules
  --ro-bind "$repo/core/crates/nexus/tests/support/native_harness" /fixtures
  --ro-bind "$NEXUS_TEST_RUNTIME/gateway" /runtime/gateway \
  --ro-bind "$NEXUS_TEST_RUNTIME/python-base" /runtime/python-base \
  --ro-bind "$NEXUS_TEST_RUNTIME/recording-worker" /runtime/recording-worker \
  --ro-bind "$NEXUS_SANDBOX_NODE" /tools/node
  --setenv PATH /tools:/work/bin:/usr/bin:/bin --setenv HOME /work/home
  --setenv USER sandbox --chdir /repo/gateway)
for bin in nexus fake_claude_acp_agent codex_fake_acp_agent fake_antigravity_acp_agent nexus_fake_codex_app_server; do
  args+=(--ro-bind "$NEXUS_TEST_BUILD/$bin" "/tools/$bin")
done
# Apply the standing sandbox live-path exclusions to each read-only mount too.
"$NEXUS_SANDBOX_NODE" --input-type=module - "$repo" "${args[@]}" <<'JS'
import { pathToFileURL } from "node:url";
const { assertSandboxPath } = await import(pathToFileURL(process.argv[2] + "/scripts/lib/nexus-sandbox-core.mjs"));
for (const [index, arg] of process.argv.entries()) {
  if (arg === "--ro-bind") assertSandboxPath("fixture mount", process.argv[index + 1]);
}
JS
exec bwrap "${args[@]}" node --import tsx /repo/scripts/lib/nexus-sandbox-fixture.mjs "$@"
