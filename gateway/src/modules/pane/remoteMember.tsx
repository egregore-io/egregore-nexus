// Remote members — agents projected from a linked peer Gateway (`name@node`).
//
// The Gateway read-view marks them `remote: true` with their home `node` and
// `remoteName`, and reports presence `unreachable` while the link to that node is
// down. `unreachable` is a first-class `PresenceValue` (a hollow alert-hued ring,
// never the grey offline dot); these helpers add the node badge, the refusal
// reason, and readable Gateway errors. Client-side only; no server module.
import { Network } from "lucide-react";

import { cn } from "@shared/ui";
import type { PresenceValue } from "@shared/ui";

/**
 * Map a Gateway member `presence` to a render value. The Gateway passes the runtime status
 * through (`canonicalPresence`: anything but empty/`stopped`/`offline` is present, and its own
 * live set is `online`/`active`/`busy`/`idle`). The console used to collapse every value it
 * did not list into `offline`, so a present member reporting e.g. `active` or `idle` showed
 * offline while `GET /api/v1/members` (and its default non-offline filter) listed it as present.
 */
export function normalizePresence(value: string | undefined): PresenceValue {
  const v = value?.trim().toLowerCase();
  if (!v || v === "offline" || v === "stopped") return "offline";
  if (v === "busy" || v === "needs_setup" || v === "not_responding" || v === "quota_exhausted" || v === "unreachable") return v;
  // `online`, `active`, `idle` and any other present status the Gateway passes through.
  return "online";
}

/**
 * Presence for a member row that keeps `idle` (present, not working) distinct from `online`.
 * Used where the roster shows idle on its own (the phone agents list, the DM header); every
 * other value follows `normalizePresence`.
 */
export function memberPresence(value: string | undefined): PresenceValue {
  return value?.trim().toLowerCase() === "idle" ? "idle" : normalizePresence(value);
}

const PRESENCE_LABEL: Record<string, string> = {
  online: "Online",
  idle: "Idle",
  busy: "Working",
  offline: "Offline",
  unreachable: "Unreachable",
  needs_setup: "Needs setup",
  not_responding: "Not responding",
  quota_exhausted: "Quota exhausted",
};

/** A short human label for a member presence ("Working" for busy). */
export function presenceLabel(presence: PresenceValue): string {
  return PRESENCE_LABEL[String(presence)] ?? String(presence);
}

/** Mirrors the Gateway's peer node-name rule (`[a-z0-9][a-z0-9._-]{0,63}`). */
const NODE_NAME = /^[a-z0-9][a-z0-9._-]{0,63}$/;

/** Parse a qualified `name@node` address, or `null` for a plain local name. */
export function parseQualifiedName(value: string): { name: string; node: string } | null {
  const trimmed = value.trim();
  const at = trimmed.lastIndexOf("@");
  if (at <= 0 || at === trimmed.length - 1) return null;
  const name = trimmed.slice(0, at);
  const node = trimmed.slice(at + 1);
  if (name.includes("@") || !NODE_NAME.test(node)) return null;
  return { name, node };
}

/** The home node of a member row: the read-view's `node`, else the qualified name. */
export function remoteNodeOf(m: { name: string; remote?: boolean; node?: string }): string | undefined {
  if (!m.remote) return undefined;
  return m.node ?? parseQualifiedName(m.name)?.node;
}

export function isUnreachable(presence: string | undefined): boolean {
  return presence === "unreachable";
}

/** The reason shown wherever an action is refused because the link is down. */
export function unreachableReason(name: string, node: string | undefined): string {
  const where = node ? `the link to ${node}` : "its link";
  return `${name} is unreachable: ${where} is down. Nothing is queued; try again when it reconnects.`;
}

/**
 * Layout for a member name next to a node badge or kind label: it keeps its natural width and
 * truncates last. Badges and labels beside it carry far larger shrink weights, so at narrow
 * widths they give up their space first and the name stays readable.
 */
export const MEMBER_NAME_CLASS = "min-w-0 flex-[0_1_auto] truncate";

/**
 * For short side labels ("unreachable", a kind label) beside a name: never shrinks into a
 * sliver. Where space is tight the caller drops the label instead (see the DM rail).
 */
export const SIDE_LABEL_CLASS = "shrink-0 whitespace-nowrap";

/**
 * A quiet badge naming the remote member's home node. It shrinks before the member name and
 * truncates a long node name, but never below its icon plus a few characters; the tooltip
 * carries the full `name@node` when given `fullName`. `compact` renders only the node icon
 * (for narrow places such as the 223 px rail), with the same tooltip and accessible label.
 */
export function NodeBadge({
  node,
  className,
  title,
  label,
  fullName,
  unreachable = false,
  compact = false,
}: {
  node: string;
  className?: string;
  title?: string;
  /** The member's full `name@node`, shown in the tooltip. */
  fullName?: string;
  /** Accessible label; defaults to "remote, node <node>". */
  label?: string;
  /** Tint the badge as unreachable (link down). */
  unreachable?: boolean;
  /** Icon only: no node text to truncate into a sliver. */
  compact?: boolean;
}) {
  const tone = unreachable
    ? "border-[color:var(--lens-alert)]/40 text-[color:var(--lens-alert)]"
    : "border-border-subtle text-text-faint";
  const tooltip = title ?? (fullName ? `Remote: ${fullName}` : `Remote: lives on node ${node}`);
  if (compact) {
    return (
      <span
        title={tooltip}
        aria-label={label ?? `remote, node ${node}`}
        data-node={node}
        data-compact=""
        className={cn("inline-grid h-4 w-4 shrink-0 place-items-center rounded-2 border", tone, className)}
      >
        <Network aria-hidden="true" size={9} strokeWidth={2} />
      </span>
    );
  }
  return (
    <span
      title={tooltip}
      aria-label={label ?? `remote, node ${node}`}
      data-node={node}
      className={cn(
        // Never narrower than the icon plus ~4 characters.
        "inline-flex min-w-[3.5rem] max-w-[60%] shrink-[100] items-center gap-0.5 overflow-hidden",
        "rounded-2 border px-1 text-[10px] tracking-[0.03em]",
        tone,
        className,
      )}
    >
      <Network aria-hidden="true" size={9} strokeWidth={2} className="shrink-0" />
      <span className="min-w-0 truncate">{node}</span>
    </span>
  );
}

/** A failed Gateway call, keeping the `{error:{code,message}}` body and HTTP status. */
export class GatewayRequestError extends Error {
  readonly status: number;
  readonly code?: string;

  constructor(message: string, status: number, code?: string) {
    super(message);
    this.name = "GatewayRequestError";
    this.status = status;
    this.code = code;
  }
}

/**
 * Read the Gateway's `{error:{code,message}}` body into a `GatewayRequestError` whose message
 * is the server's reason (e.g. `peer node box2 is unreachable; message not delivered`),
 * falling back to `fallback` for non-JSON or empty bodies.
 */
export async function gatewayError(res: Response, fallback: string): Promise<GatewayRequestError> {
  let message = fallback;
  let code: string | undefined;
  try {
    const body = (await res.json()) as {
      error?: string | { code?: string; message?: string };
      message?: string;
    };
    if (typeof body.error === "string" && body.error) {
      message = body.error;
    } else if (body.error && typeof body.error === "object") {
      if (body.error.message) message = body.error.message;
      if (body.error.code) code = body.error.code;
    } else if (body.message) {
      message = body.message;
    }
  } catch {
    // Non-JSON error bodies keep the status-based fallback.
  }
  return new GatewayRequestError(message, res.status, code);
}
