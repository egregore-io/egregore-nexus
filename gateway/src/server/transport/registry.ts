export type GatewayTransportState =
  | "starting"
  | "running"
  | "backoff"
  | "disabled"
  | "stopped";

export interface GatewayTransportStateRow {
  name: string;
  state: GatewayTransportState;
}

interface GatewayTransportStateReader {
  states(): GatewayTransportStateRow[];
  /** Start/stop per-account IM controllers to match the enabled im_accounts rows. */
  reconcileImAccounts?(restart?: string): Promise<void>;
  /** Ask a running IM account's adapter (rooms, members). */
  queryImAccount?(accountId: string, op: "rooms" | "members", room?: string): Promise<unknown[]>;
}

let activeTransportHost: GatewayTransportStateReader | undefined;

/** Publish the process-local host that owns the live transport capability registry. */
export function publishGatewayTransportHost(host: GatewayTransportStateReader): () => void {
  activeTransportHost = host;
  return () => {
    if (activeTransportHost === host) activeTransportHost = undefined;
  };
}

/** Read current providers from the live host; no host is truthfully an empty registry. */
export function gatewayTransportStates(): GatewayTransportStateRow[] {
  return activeTransportHost?.states() ?? [];
}

/** Apply account enable/disable/login changes to the live host (no-op without one). */
export async function gatewayReconcileImAccounts(restart?: string): Promise<void> {
  await activeTransportHost?.reconcileImAccounts?.(restart);
}

export async function gatewayQueryImAccount(
  accountId: string,
  op: "rooms" | "members",
  room?: string,
): Promise<unknown[]> {
  const host = activeTransportHost;
  if (!host?.queryImAccount) throw new Error("no IM transport host is running");
  return host.queryImAccount(accountId, op, room);
}
