# Privileged agent (T-1296)

A **privileged agent** is a local agent authenticated with its own credential (a REST bearer or
its registered client key) whose tier is Admin, granted by the human operator through the keyring
(`admin.grantTier`). It has **operator authority**: everything the operator can do, except the
exclusions below. Its authority comes from the registered session and identity, never from the
tier a client claims.

## Predicate

- Daemon: `IdentityAdmin::caller_is_admin_agent` (RPC callers) and `is_admin_agent_ipc_caller`
  (daemon IPC). Operator authority is `caller_is_human_admin || caller_is_admin_agent`.
- Gateway: `isPrivilegedAgent` / `hasOperatorAuthority` in `server/permissions/authorize.ts`.
- Required: tier Admin, locality Local, an agent id, a registered agent session (daemon) or an
  explicit `kind: agent` + `locality: local` with a bearer token id or client key (Gateway). Never a
  device, owner passkey, peer-delegated, guest, app/system identity or remote caller.

## Allowed (operator authority)

- Session lifecycle: stop, restart (keeps the session and native conversation), resume, recover,
  recovery snapshot, headed/headless switch, `launchConfig` overrides; protected targets included.
- Send-now (REST, ACP channel, RPC) and interrupt with delivery of queued input.
- MCP grants (`mcp_hub.*`), MCP ACL routes, acting on other Principals' MCP providers.
- Agent ACL grant/revoke and owner transfer on protected targets; ACP reach to protected targets.
- `metadata.role`.
- Headed terminal attach; daemon `local.*` operator reads and controls (store status, lifecycle
  status, subagents, delivery mode, agent memory settings, session queue, terminal queries).
- System identities: list, show, revoke, restore.

## Excluded (human operator only)

- Daemon stop, shutdown and restart (`local.daemon.shutdown`, CLI supervision verbs).
- Agent delete and remove (`admin.delete`, `admin.remove`; Gateway `DELETE /agents/:id` without
  `?evict=1`). Evict stays operator authority.
- Escalation: `admin.grantTier` (granting or revoking any tier), `metadata.default_mode`
  (approval mode), system identity `ensure` (mints a credential).
- Raw store access: `local.store.read` (SQL over the whole store) and `local.store.export`
  (every message, notification and thread). They expose other principals' secrets (client keys,
  source tokens, credential hashes, private messages), so they stay with the local operator and
  the Gateway service.
- Acting as the human: `local.operator.token`, `local.humanRead.markDelivered`,
  `local.caller.resolve`, `local.mcp.resolveIdentity`, `local.reply.target`, `?me=` reads,
  minting bearers under another name, owner devices, remote-access settings, peer links and relay.
