import {
  getImAccount,
  hasImAccounts,
  personalAccountForAgent,
  relayAccountFor,
} from "./accounts";
import type { SqlExecutor } from "./db";
import { getImRoom } from "./rooms";

/**
 * Message metadata key the transport host stamps on inbound IM messages. Trusted only on
 * messages whose provenance locality is `external` (only transport ingress produces those).
 */
export const IM_ORIGIN_METADATA_KEY = "im";

export interface ImOrigin {
  provider: string;
  chatId: string;
  accountId: string;
}

export interface MessageRoutingFacts {
  fromAgentId?: string;
  origin?: ImOrigin;
}

/** Read the sender and IM origin of a projected message (same transaction as the enqueue). */
export async function messageRoutingFacts(db: SqlExecutor, messageId: string): Promise<MessageRoutingFacts> {
  const rows = await db.execute({
    sql: `SELECT from_agent_id, provenance_json, metadata_json FROM core_shared_thread_messages_v1
          WHERE message_id = ? LIMIT 1`,
    args: [messageId],
  });
  const row = rows.rows[0];
  if (!row) return {};
  const fromAgentId = row.from_agent_id === null || row.from_agent_id === undefined
    ? undefined : String(row.from_agent_id);
  const provenance = parseObject(row.provenance_json);
  if (provenance.locality !== "external") return { fromAgentId };
  const origin = parseObject(row.metadata_json)[IM_ORIGIN_METADATA_KEY];
  if (!origin || typeof origin !== "object" || Array.isArray(origin)) return { fromAgentId };
  const { provider, chatId, accountId } = origin as Record<string, unknown>;
  if (typeof provider !== "string" || typeof chatId !== "string") return { fromAgentId };
  return {
    fromAgentId,
    origin: { provider, chatId, accountId: typeof accountId === "string" ? accountId : "" },
  };
}

export type SendingAccountRoute =
  | { kind: "send"; accountId: string }
  | { kind: "skip"; code: "im.no_account" | "im.not_sender_account" | "im.room_inbound_only" };

/**
 * Which ONE account sends this message to this chat (design 2.6). Providers with no
 * im_accounts keep the legacy manifest-level route (account ''), so released transports are
 * unchanged. Otherwise: an account-scoped DM goes only through its own account; a shared room
 * goes through the sender's personal account, else a relay account, else nowhere.
 */
export async function resolveSendingAccount(
  db: SqlExecutor,
  input: {
    provider: string;
    externalChatId: string;
    laneKind: "thread" | "dm";
    bindingAccountId: string;
    fromAgentId?: string;
  },
): Promise<SendingAccountRoute> {
  const room = input.laneKind === "thread" ? await getImRoom(db, input.provider, input.externalChatId) : undefined;
  if (room?.direction === "in") return { kind: "skip", code: "im.room_inbound_only" };
  if (!(await hasImAccounts(db, input.provider))) {
    return { kind: "send", accountId: input.bindingAccountId };
  }
  if (input.bindingAccountId) {
    const account = await getImAccount(db, input.bindingAccountId);
    if (!account) return { kind: "skip", code: "im.no_account" };
    if (account.mode === "personal" && account.agentId !== input.fromAgentId) {
      return { kind: "skip", code: "im.not_sender_account" };
    }
    return { kind: "send", accountId: account.accountId };
  }
  // A room mapped without a workspace ('') matches the provider's one workspace (R3 enforces one
  // per provider, and accounts pin theirs on sign-in); a named workspace must match exactly.
  const workspace = room?.workspace || undefined;
  if (input.fromAgentId) {
    const personal = await personalAccountForAgent(db, input.provider, input.fromAgentId, workspace);
    if (personal) return { kind: "send", accountId: personal.accountId };
  }
  const relay = await relayAccountFor(db, input.provider, workspace);
  if (relay) return { kind: "send", accountId: relay.accountId };
  return { kind: "skip", code: "im.no_account" };
}

function parseObject(value: unknown): Record<string, unknown> {
  try {
    const parsed = JSON.parse(String(value ?? "{}"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}
