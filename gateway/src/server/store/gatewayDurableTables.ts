/**
 * T-1868 Slice 2a: Canonical catalog of Gateway's 43 durable `gateway_*` tables in `nexus.db`,
 * declared read-only shared views (`core_shared_*_v1`, `identities_*_v1`, `accounts_*_v1`,
 * `proxy_*_v1`), and portable SQL validation helpers.
 *
 * Matches `gateway/nexus-plugin.json.template` and `docs/nexus-storage-layout.md`.
 */

export type GatewayRetentionClass = "keep" | "14d";

export interface GatewayDurableTableSpec {
  /** Target prefixed table name inside `nexus.db` (always starts with `gateway_`). */
  readonly table: string;
  /** Legacy unprefixed table name inside `gateway.db`. */
  readonly legacyTable: string;
  /** Fixed retention class per `docs/nexus-storage-layout.md`. */
  readonly retention: GatewayRetentionClass;
  /** Epoch timestamp column used by the 14-day retention pruner (only for `14d` tables). */
  readonly timestampColumn?: string;
}

export const GATEWAY_TABLE_PREFIX = "gateway_" as const;

export const GATEWAY_DURABLE_TABLES: readonly GatewayDurableTableSpec[] = Object.freeze([
  // --- Definitional (`keep`) — 28 tables ---
  { table: "gateway_schema_migrations", legacyTable: "gateway_schema_migrations", retention: "keep" },
  { table: "gateway_credentials", legacyTable: "credentials", retention: "keep" },
  { table: "gateway_human_user", legacyTable: "human_user", retention: "keep" },
  { table: "gateway_human_session", legacyTable: "human_session", retention: "keep" },
  { table: "gateway_rest_bearer_token", legacyTable: "rest_bearer_token", retention: "keep" },
  { table: "gateway_principals", legacyTable: "principals", retention: "keep" },
  { table: "gateway_principal_aliases", legacyTable: "principal_aliases", retention: "keep" },
  { table: "gateway_peer_links", legacyTable: "peer_links", retention: "keep" },
  { table: "gateway_peer_retired_labels", legacyTable: "peer_retired_labels", retention: "keep" },
  { table: "gateway_peer_remote_agents", legacyTable: "peer_remote_agents", retention: "keep" },
  { table: "gateway_peer_shared_threads", legacyTable: "peer_shared_threads", retention: "keep" },
  { table: "gateway_peer_grants", legacyTable: "peer_grants", retention: "keep" },
  { table: "gateway_peer_invites", legacyTable: "peer_invites", retention: "keep" },
  { table: "gateway_peer_relay_members", legacyTable: "peer_relay_members", retention: "keep" },
  { table: "gateway_peer_relay_state", legacyTable: "peer_relay_state", retention: "keep" },
  { table: "gateway_peer_relay_nodes", legacyTable: "peer_relay_nodes", retention: "keep" },
  { table: "gateway_remote_tunnel_nodes", legacyTable: "remote_tunnel_nodes", retention: "keep" },
  { table: "gateway_im_accounts", legacyTable: "im_accounts", retention: "keep" },
  { table: "gateway_im_rooms", legacyTable: "im_rooms", retention: "keep" },
  { table: "gateway_im_identity_links", legacyTable: "im_identity_links", retention: "keep" },
  { table: "gateway_im_policy", legacyTable: "im_policy", retention: "keep" },
  { table: "gateway_transport_lane_bindings", legacyTable: "transport_lane_bindings", retention: "keep" },
  { table: "gateway_transport_secrets", legacyTable: "transport_secrets", retention: "keep" },
  { table: "gateway_owner_devices", legacyTable: "owner_devices", retention: "keep" },
  { table: "gateway_device_enrollments", legacyTable: "device_enrollments", retention: "keep" },
  { table: "gateway_device_grants", legacyTable: "device_grants", retention: "keep" },
  { table: "gateway_device_sessions", legacyTable: "device_sessions", retention: "keep" },
  { table: "gateway_remote_access_policy", legacyTable: "remote_access_policy", retention: "keep" },
  { table: "gateway_id_sequences", legacyTable: "gateway_id_sequences", retention: "keep" },
  { table: "gateway_subject_bindings", legacyTable: "subject_bindings", retention: "keep" },
  { table: "gateway_mcp_acl", legacyTable: "mcp_acl", retention: "keep" },
  { table: "gateway_processing_jobs", legacyTable: "processing_jobs", retention: "keep" },
  { table: "gateway_processing_handoffs", legacyTable: "processing_handoffs", retention: "keep" },
  { table: "gateway_projection_cursors", legacyTable: "projection_cursors", retention: "keep" },
  { table: "gateway_durable_queue_meta", legacyTable: "durable_queue_meta", retention: "keep" },

  // --- History (`14d`) — 20 tables ---
  { table: "gateway_ingress", legacyTable: "gateway_ingress", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_access_audit", legacyTable: "access_audit", retention: "14d", timestampColumn: "occurred_at" },
  { table: "gateway_device_challenges", legacyTable: "device_challenges", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_hook_verdicts", legacyTable: "hook_verdicts", retention: "14d", timestampColumn: "created_ms" },
  { table: "gateway_hook_pipeline_evaluations", legacyTable: "hook_pipeline_evaluations", retention: "14d", timestampColumn: "started_at" },
  { table: "gateway_hook_handler_executions", legacyTable: "hook_handler_executions", retention: "14d", timestampColumn: "started_at" },
  { table: "gateway_hook_receipt_completion", legacyTable: "hook_receipt_completion", retention: "14d", timestampColumn: "claimed_at" },
  { table: "gateway_hook_receipt_merge_inflight", legacyTable: "hook_receipt_merge_inflight", retention: "14d", timestampColumn: "acquired_at" },
  { table: "gateway_hotcache_cursors", legacyTable: "hotcache_cursors", retention: "14d", timestampColumn: "updated_ms" },
  { table: "gateway_hotcache_gaps", legacyTable: "hotcache_gaps", retention: "14d", timestampColumn: "to_ms" },
  { table: "gateway_mcp_acl_audit", legacyTable: "mcp_acl_audit", retention: "14d", timestampColumn: "at" },
  { table: "gateway_mcp_access_denials", legacyTable: "mcp_access_denials", retention: "14d", timestampColumn: "at" },
  { table: "gateway_notifications", legacyTable: "notifications", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_notification_reads", legacyTable: "notification_reads", retention: "14d", timestampColumn: "read_at" },
  { table: "gateway_peer_thread_deliveries", legacyTable: "peer_thread_deliveries", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_peer_dm_deliveries", legacyTable: "peer_dm_deliveries", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_peer_dm_outbox", legacyTable: "peer_dm_outbox", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_peer_delivery_failures", legacyTable: "peer_delivery_failures", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_peer_messages", legacyTable: "peer_messages", retention: "14d", timestampColumn: "created_at" },
  { table: "gateway_after_commit_obligations", legacyTable: "projection_after_commit_obligations", retention: "keep" },
  { table: "gateway_durable_events", legacyTable: "durable_events", retention: "14d", timestampColumn: "occurred_at" },
  { table: "gateway_transport_ingress", legacyTable: "transport_ingress", retention: "14d", timestampColumn: "received_at" },
  { table: "gateway_transport_outbox", legacyTable: "transport_outbox", retention: "14d", timestampColumn: "created_at" },
]);

export const GATEWAY_DURABLE_TABLE_SET: ReadonlySet<string> = new Set(
  GATEWAY_DURABLE_TABLES.map((spec) => spec.table),
);

export const LEGACY_TO_GATEWAY_TABLE: ReadonlyMap<string, string> = new Map(
  GATEWAY_DURABLE_TABLES.map((spec) => [spec.legacyTable, spec.table]),
);

/** Declared read-only shared views the Gateway consumes in `nexus.db`. */
export const GATEWAY_CONSUMED_SHARED_VIEWS = Object.freeze([
  "core_shared_sessions_v1",
  "core_shared_delivery_v1",
  "core_shared_thread_messages_v1",
  "core_shared_delivery_receipts_v1",
  "core_shared_threads_v1",
  "core_shared_thread_members_v1",
  "core_shared_topics_v1",
  "core_shared_topic_subscriptions_v1",
  "core_shared_runtime_status_v1",
  "identities_directory_v1",
  "identities_metadata_v1",
  "identities_subject_bindings_v1",
  "identities_mcp_acl_v1",
  "identities_mcp_acl_audit_v1",
  "identities_mcp_access_denials_v1",
  "accounts_references_v1",
  "accounts_bindings_v1",
  "proxy_routes_v1",
] as const);

export type GatewayConsumedSharedView = (typeof GATEWAY_CONSUMED_SHARED_VIEWS)[number];

export const GATEWAY_CONSUMED_SHARED_VIEW_SET: ReadonlySet<string> = new Set(
  GATEWAY_CONSUMED_SHARED_VIEWS,
);

const SAFE_SQL_IDENT_RE = /^[a-z][a-z0-9_]{0,127}$/;

/**
 * Validate a Gateway-owned durable table name (must be declared in `GATEWAY_DURABLE_TABLES`
 * and start with `gateway_`).
 */
export function assertGatewayDurableTable(table: string): string {
  if (!SAFE_SQL_IDENT_RE.test(table) || !table.startsWith(GATEWAY_TABLE_PREFIX)) {
    throw new Error(`invalid Gateway durable table identifier: '${table}'`);
  }
  if (!GATEWAY_DURABLE_TABLE_SET.has(table)) {
    throw new Error(`undeclared Gateway durable table: '${table}'`);
  }
  return table;
}

/**
 * Validate a declared read-only shared view name before embedding in a SELECT query.
 */
export function assertGatewaySharedView(view: string): GatewayConsumedSharedView {
  if (!SAFE_SQL_IDENT_RE.test(view) || !GATEWAY_CONSUMED_SHARED_VIEW_SET.has(view)) {
    throw new Error(`undeclared Gateway shared view: '${view}'`);
  }
  return view as GatewayConsumedSharedView;
}
