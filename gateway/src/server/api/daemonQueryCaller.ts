// T-1234 (ACL step 2c): the one mapping from a Gateway request caller to the daemon IPC caller.
//
// Every Gateway -> daemon query names the principal that asked, typed by its verified
// credential (device, owner passkey, local operator, or a client-key bound human/agent).
// A missing caller is refused: the daemon must always be able to tell what is calling it.
import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import { daemonQueryCaller } from "@server/command/ingress";
import { isOwnerPasskeyCaller } from "@server/devices/auth";
import { toDeviceDaemonIpcCaller } from "@server/devices/coreSync";
import type { DaemonIpcCaller } from "@server/daemon/ipc";
import { GatewayError, type GatewayCallerIdentity } from "./http";

export async function daemonIpcCallerFor(
  caller: GatewayCallerIdentity | undefined,
): Promise<DaemonIpcCaller> {
  if (!caller) {
    throw new GatewayError(401, "daemon queries require the request's authenticated caller");
  }
  if (caller.devicePrincipal) return toDeviceDaemonIpcCaller(caller);
  if (isOwnerPasskeyCaller(caller) && caller.ownerSession) {
    return {
      name: caller.name || "owner",
      project: caller.project || "default",
      sessionId: caller.ownerSession.sessionId,
      runtimeId: caller.ownerSession.sessionId,
      kind: "human",
      locality: "external",
      access: "owner",
      principalId: `owner:${caller.ownerSession.deviceId}`,
      tier: "admin",
    };
  }
  if (!caller.clientKey && isLocalOperatorCaller(caller)) {
    return {
      name: caller.name || "operator",
      project: caller.project || "default",
      sessionId: "local-operator",
      runtimeId: "local-operator",
      kind: "human",
      locality: "local",
      tier: "admin",
    };
  }
  return daemonQueryCaller(caller);
}
