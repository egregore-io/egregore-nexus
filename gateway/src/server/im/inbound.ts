import { accountForImUser } from "./accounts";
import type { SqlExecutor } from "./db";
import { imIdentityLink } from "./identityLinks";
import {
  decideDmPolicy,
  dmPolicySubjects,
  evaluateImPolicy,
  type ImPolicySeams,
} from "./policy";
import { bindAccountDmLane, bindingsForChat, getImRoom, type ChatLaneBinding } from "./rooms";

/** Why inbound IM traffic is already on Nexus and must not be delivered again. */
export type LocalImTraffic = "im.self" | "im.sibling" | "im.own_echo";

/**
 * Step 1 of the inbound pipeline (design 2.5): drop own and sibling traffic. A message whose
 * sender is ANY local agent's IM account (or whose IM id is one we sent) is already on Nexus.
 */
export async function localImTraffic(
  db: SqlExecutor,
  input: { provider: string; accountId: string; imUserId: string; imMessageId: string },
): Promise<LocalImTraffic | undefined> {
  const account = await accountForImUser(db, input.provider, input.imUserId);
  if (account) return account.accountId === input.accountId ? "im.self" : "im.sibling";
  const sent = await db.execute({
    sql: `SELECT 1 FROM gateway_transport_outbox
          WHERE provider = ? AND external_message_id = ? LIMIT 1`,
    args: [input.provider, input.imMessageId],
  });
  return sent.rows.length > 0 ? "im.own_echo" : undefined;
}

export interface InboundRouteInput {
  provider: string;
  /** Receiving account; '' for a legacy manifest-level transport. */
  accountId: string;
  chatId: string;
  imUserId: string;
  /** The external guest principal minted for the sender (never a linked local principal). */
  principalId: string;
  textLength: number;
  /** v2 adapters report it; v1 bridges do not, so an unknown chat is treated as a DM. */
  roomKind?: "channel" | "group" | "dm";
}

export type InboundRoute =
  | { action: "deliver"; lane: ChatLaneBinding }
  | { action: "drop"; code: "im.unmapped" | "im.dm_denied" | "im.policy_denied" | "im.room_outbound_only" };

/**
 * Steps 5-6 (classify, policy). A mapped room is the grant: its members reach the thread unless
 * a deny rule narrows it. Anything else is a DM, denied unless a rule or the dm_policy seam
 * allows it. An allowed DM is bound per account; nothing is bound implicitly before that.
 */
export async function decideInboundRoute(
  db: SqlExecutor,
  input: InboundRouteInput,
  seams: ImPolicySeams = {},
): Promise<InboundRoute> {
  const link = await imIdentityLink(db, input.provider, input.imUserId);
  const bindings = await bindingsForChat(db, input.provider, input.chatId);
  const room = bindings.find((row) => row.laneKind === "thread"
    && (row.accountId === "" || row.accountId === input.accountId));
  const sender = {
    principalId: input.principalId,
    imUserId: input.imUserId,
    linkedPrincipalId: link?.principalId,
  };
  if (room) {
    const mapping = await getImRoom(db, input.provider, input.chatId);
    if (mapping?.direction === "out") return { action: "drop", code: "im.room_outbound_only" };
    const rule = await evaluateImPolicy(db, {
      accountId: input.accountId,
      subjects: dmPolicySubjects({ provider: input.provider, accountId: input.accountId,
        chatId: input.chatId, sender, textLength: input.textLength }),
      resource: `im:${input.provider}/${input.chatId}`,
      action: "deliver",
    });
    return rule === "deny" ? { action: "drop", code: "im.policy_denied" } : { action: "deliver", lane: room };
  }
  if (input.roomKind === "channel" || input.roomKind === "group") {
    return { action: "drop", code: "im.unmapped" };
  }
  const policy = await decideDmPolicy(db, {
    provider: input.provider,
    accountId: input.accountId,
    chatId: input.chatId,
    sender,
    textLength: input.textLength,
  }, seams.dmPolicy);
  if (policy.decision !== "allow") return { action: "drop", code: "im.dm_denied" };
  const existing = bindings.find((row) => row.laneKind === "dm" && row.accountId === input.accountId);
  const lane = existing ?? await bindAccountDmLane(db, {
    provider: input.provider,
    externalChatId: input.chatId,
    principalId: input.principalId,
    accountId: input.accountId,
  });
  return { action: "deliver", lane };
}
