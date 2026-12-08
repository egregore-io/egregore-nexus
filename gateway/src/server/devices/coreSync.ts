import type { GatewayCallerIdentity } from "@server/api/http";
import {
  callDaemonQuery,
  type DaemonIpcCaller,
  type DaemonIpcCallOptions,
} from "@server/daemon/ipc";
import type { DeviceResourceSelection, DeviceScope } from "./crypto";

export interface DeviceAuthorityPolicySyncParams {
  enabled: boolean;
  policyRevision: number;
  updatedAt?: number;
}

export interface DeviceAuthorityDeviceSyncParams {
  deviceId: string;
  label: string;
  status: "active" | "revoked";
  keyEpoch: number;
  grantRevision: number;
  scopes: DeviceScope[];
  resources: DeviceResourceSelection;
  operateExpiresAt?: number | null;
  updatedAt?: number;
}

export interface DeviceAuthoritySync {
  syncPolicy(params: DeviceAuthorityPolicySyncParams): Promise<void>;
  syncDevice(params: DeviceAuthorityDeviceSyncParams): Promise<void>;
}

const LOCAL_OPERATOR_IPC_CALLER: DaemonIpcCaller = {
  name: "operator",
  project: "default",
  sessionId: "local-operator",
  runtimeId: "local-operator",
  kind: "human",
  locality: "local",
  tier: "admin",
};

/**
 * Live Core authority sync client over daemon local-operator IPC.
 * Wire payload keys match Core `SyncPolicyRequest` / `SyncDeviceRequest` verbatim (`deny_unknown_fields`).
 */
export function createDaemonDeviceAuthoritySync(
  options: DaemonIpcCallOptions = {},
): DeviceAuthoritySync {
  return {
    async syncPolicy(params) {
      await callDaemonQuery(
        "local.deviceAuthority.syncPolicy",
        {
          enabled: params.enabled,
          policyRevision: params.policyRevision,
          ...(params.updatedAt !== undefined ? { updatedAt: params.updatedAt } : {}),
        },
        LOCAL_OPERATOR_IPC_CALLER,
        options,
      );
    },
    async syncDevice(params) {
      await callDaemonQuery(
        "local.deviceAuthority.syncDevice",
        {
          deviceId: params.deviceId,
          label: params.label,
          status: params.status,
          keyEpoch: params.keyEpoch,
          grantRevision: params.grantRevision,
          scopes: [...params.scopes],
          resources: {
            agentIds: [...params.resources.agentIds],
            threadIds: [...params.resources.threadIds],
            projectIds: [...params.resources.projectIds],
            operateActions: [...params.resources.operateActions],
            denyAgentIds: [...params.resources.denyAgentIds],
            denyThreadIds: [...params.resources.denyThreadIds],
          },
          ...(params.operateExpiresAt !== undefined
            ? { operateExpiresAt: params.operateExpiresAt }
            : {}),
          ...(params.updatedAt !== undefined ? { updatedAt: params.updatedAt } : {}),
        },
        LOCAL_OPERATOR_IPC_CALLER,
        options,
      );
    },
  };
}

/**
 * Build the exact typed `DaemonIpcCaller` for a verified `devicePrincipal`.
 * Never sets `clientKey`, `agentId`, or `admin` tier.
 */
export function toDeviceDaemonIpcCaller(
  caller: GatewayCallerIdentity,
  operationId?: string,
): DaemonIpcCaller {
  const dp = caller.devicePrincipal;
  if (!dp) {
    throw new Error("cannot build device DaemonIpcCaller without devicePrincipal");
  }
  const name = caller.name.trim() || dp.deviceId;
  return {
    name,
    project: caller.project.trim() || "default",
    sessionId: dp.sessionId,
    runtimeId: dp.sessionId,
    kind: "human",
    locality: "external",
    access: "device",
    principalId: `device:${dp.deviceId}`,
    tier: "agent",
    deviceAuthority: {
      deviceId: dp.deviceId,
      sessionId: dp.sessionId,
      keyEpoch: dp.keyEpoch,
      policyRevision: dp.policyRevision,
      grantRevision: dp.grantRevision,
      ...(operationId ? { operationId } : {}),
    },
  };
}
