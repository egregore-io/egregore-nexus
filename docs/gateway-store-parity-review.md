# T-1868 Gateway storage inventory and parity checks


## Summary

**Hold 9A2.** The plan covers all 73 Gateway tables, but available owner views cannot yet replace all 21 proposed duplicates. The largest gap is settled message history. Keep existing readers and writers until each replacement can reproduce the data and permissions it serves.

This review covers the desktop-063 Gateway source at `63ca5f59a` and Nexus at `787298dc9`. Their Gateway source trees match. Read-only schema and aggregate checks ran on 20 December 2026. The counts below are individual observations, not a transaction across files.

## Findings

### Message history and delivery

Gateway contained 54,324 messages and 46,048 settled outcomes. The three rows observed in `core_shared_delivery_v1` represented delivery obligations. An obligation can disappear after settlement. Its update time cannot recover the settlement time, failure or last event. Core must expose durable history or an equivalent owning API before the Gateway can stop serving it. Preserve recipient keys, visibility, message metadata, and pagination by timestamp and message ID.

Current routing membership also loses departures. A session name cannot replace an agent ID. Keep thread lifecycle timestamps, agent or group subscriptions, and opaque cursors. Require both group-only and agent-only coverage.

### Sessions, identity and account ownership

Five existing views passed the required-column checks. They cover core sessions and obligations, the identities directory, account references and configured bindings. The session view aliases a runtime ID as session ID. Require explicit session and runtime keys, a launch-bound account reference and report revisions. A changed binding describes a requested account and cannot relabel a running session. Verify metadata revisions and external principal mappings before retiring Gateway copies.

The Gateway credentials table had 592 authentication records across bearer, device, human and refresh kinds. Those records authorize access to the Gateway. Provider login credentials have different owners and lifetimes. Preserve login, pairing, expiration and revocation semantics until their owner is confirmed. Do not copy their values into fixtures or reports. Review all six device tables and three MCP access tables with the respective owners. Logs must go through the logging service.

### Work in progress and retention

The 14 proposed removals include processing jobs, handoffs and pending after-commit obligations. Drain or transfer unfinished work exactly once before retirement. Verify rendered history can be rebuilt and preserve recoverable gaps. Keep the two legacy cursor stores until snapshot recovery works. The 36 durable tables split into 22 retained and 14 with 14-day history. Outstanding deliveries require settlement before expiry.

## Fix order

1. Agree the message, outcome, routing, runtime and identity contracts. The nine proposed v1 names in the probe are review labels. An owner API may replace a view if it provides equivalent scoped data. Require explicit manifest consumption, version checks and permission parity.
2. Decide Gateway authentication and device ownership, including revocation, and prove pending work survives interruption. Extend the parity fixtures with owner implementations and permission tests.
3. Review parity with the coordinator before 9A2. This review makes no schema, runtime, retention or routing changes.

## Evidence

| ID | Finding | Evidence | Severity | Fix target |
|---|---|---|---|---|
| F-1 | History and delivery gaps | `gateway/src/server/store/migrations.ts:388–418`, `core/crates/nexus-store/src/daemon_store.rs:121–130` | Blocking | Core history and delivery owners |
| F-2 | Session and routing keys differ | `core/crates/nexus-store/src/daemon_store.rs:106–120`, `core/migrations/identity/0001_identity.sql:19–38`, `gateway/src/server/store/migrations.ts:360–387` | Blocking | Core and identities |
| F-3 | Gateway authentication needs an owner | `gateway/src/server/identity/credentials.ts:109,150`, `gateway/src/server/devices/store.ts:461` | Blocking | Gateway and accounts |
| F-4 | Pending work may still need recovery | `gateway/src/server/hooks/processingStore.ts:130–173`, `gateway/src/server/store/repos/afterCommitObligations.ts:57–81` | Blocking | Gateway |
| F-5 | Rendered history requires rebuild proof | `gateway/src/server/conversation/store.ts:109–113` | Review | Gateway |

### Reproduction

From the repository root, run `python3 -B scripts/store-parity/test_parity.py` for seven synthetic tests. These verify the comparison logic and the real core delivery view on synthetic data. They do not establish production equivalence.

Run `python3 -B scripts/store-parity/check.py GATEWAY_COPY NEXUS_COPY` on frozen SQLite fixtures. The probe checks the v13 marker, table set and named view columns, without reading credential contents. Exit 2 signals inventory, marker or read failure. Exit 1 signals gaps or mismatched rows. Exit 0 only covers the requested checks. Add `--compare-fixtures` for typed ordered row comparisons on eight paired projections after contracts exist. The current schema check returned 1 with five existing contracts present and nine proposals absent. No cross-file parity pass is claimed. Views alone do not validate grants or runtime binary compatibility.

### Reader and writer inventory

Run `python3 -B scripts/store-parity/inventory.py .` to regenerate the table inventory. The scan found 73 definitions, 68 tables with direct reads and 70 with direct writes. Migration SQL handles the schema marker. Triggers maintain both statistics tables. The scan found writes without standalone reads in `projection_gaps`, `projection_quarantine`, `rendered_conversations` and `transport_ingress`. An absent match cannot justify deletion.

See [the complete table inventory](gateway-store-parity-inventory.md).
