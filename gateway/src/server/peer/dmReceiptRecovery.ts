import { performance } from "node:perf_hooks";
import { PeerLinkError, type PeerLinkManager } from "./manager";

/** Only bus.dm.send has a durable, receiver-enforced delivery ID. Never use for session RPCs. */
export async function sendDmWithReceiptRecovery<T>(options: {
  manager: Pick<PeerLinkManager, "callRpcForGeneration" | "waitForPeerReady"> &
    Partial<Pick<PeerLinkManager, "ensurePeerHealthyOrRecover">>;
  node: string;
  generation: number;
  deliveryId: string;
  params: Record<string, unknown>;
  assertCurrentLink: () => Promise<void>;
  initialTimeoutMs?: number;
  recoveryTimeoutMs?: number;
}): Promise<T> {
  // Freeze the complete original request, including its delivery ID and target witness.
  const params = structuredClone(options.params);
  const initialTimeoutMs = Math.max(1, options.initialTimeoutMs ?? 15_000);
  const recoveryTimeoutMs = Math.max(1, options.recoveryTimeoutMs ?? 10_000);
  const send = async (deadline: number): Promise<T> => {
    await beforeDeadline(options.assertCurrentLink, deadline);
    // No await between the final deadline check and transmission. A timed-out
    // lookup has no abandoned continuation that could send after we return.
    return beforeDeadline(() => options.manager.callRpcForGeneration<T>(
      options.node, options.generation, "bus.dm.send", params, remainingMs(deadline),
    ), deadline);
  };
  let lastErrorWasTimeout = false;
  try {
    return await send(performance.now() + initialTimeoutMs);
  } catch (error) {
    if (!isAmbiguousTransportError(error)) throw error;
    lastErrorWasTimeout = isTimeoutTransportError(error);
  }

  // A lost ACK is not a failed delivery. Ask the same peer with the SAME durable ID;
  // its ingress dedupe returns the original receipt even if the first request committed.
  // Bound recovery independently of wall-clock changes and never retry application refusals.
  const deadline = performance.now() + recoveryTimeoutMs;
  const exactTarget = (typeof params.toAgentId === "string" && params.toAgentId.trim().length > 0) ||
    params.targetKind === "operator";
  for (let attempt = 0; exactTarget && attempt < 2; attempt += 1) {
    const remaining = deadline - performance.now();
    if (remaining <= 0) break;
    try {
      const ready = await beforeDeadline(
        () =>
          options.manager.ensurePeerHealthyOrRecover
            ? options.manager.ensurePeerHealthyOrRecover(
                options.node,
                options.generation,
                remainingMs(deadline),
                { forceProbe: lastErrorWasTimeout },
              )
            : options.manager.waitForPeerReady(
                options.node,
                options.generation,
                remainingMs(deadline),
              ),
        deadline,
      );
      if (!ready) break;
      return await send(deadline);
    } catch (error) {
      // After an ambiguous first send, a changed authority or an application refusal
      // cannot prove that original send did not commit. Do not replay elsewhere.
      if (!isAmbiguousTransportError(error)) break;
      lastErrorWasTimeout = isTimeoutTransportError(error);
    }
  }
  throw new PeerLinkError(
    "peer_delivery_uncertain",
    `DM receipt unavailable from ${options.node}; delivery may have committed. Retry only with the original idempotency key.`,
    504,
    { deliveryId: options.deliveryId },
  );
}

function isTimeoutTransportError(error: unknown): boolean {
  return error instanceof ReceiptDeadlineExpired ||
    (error instanceof PeerLinkError && error.code === "peer_timeout");
}

function isAmbiguousTransportError(error: unknown): boolean {
  return isTimeoutTransportError(error) ||
    (error instanceof PeerLinkError && error.code === "peer_unreachable");
}

class ReceiptDeadlineExpired extends Error {}

function remainingMs(deadline: number): number {
  const remaining = deadline - performance.now();
  if (remaining <= 0) throw new ReceiptDeadlineExpired();
  return Math.ceil(remaining);
}

/** Bound the wait, not a detached send continuation. Late reads may finish but cannot transmit. */
function beforeDeadline<T>(operation: () => Promise<T>, deadline: number): Promise<T> {
  const remaining = remainingMs(deadline);
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new ReceiptDeadlineExpired()), remaining);
    try {
      operation().then(
        value => {
          clearTimeout(timer);
          if (performance.now() >= deadline) reject(new ReceiptDeadlineExpired());
          else resolve(value);
        },
        error => { clearTimeout(timer); reject(error); },
      );
    } catch (error) { clearTimeout(timer); reject(error); }
  });
}
