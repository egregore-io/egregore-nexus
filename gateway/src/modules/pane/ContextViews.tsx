// ContextViews — the right-panel content per scope:
//   members (channels/teams) · agent details (DMs) · routing rules (pub) ·
//   tiers (admin). Each is a small composition of a section head + a member list
//   or a facts dl. Presentational: the live data is fetched at the route
//   (`useRoster`/`useAgentFacts`/`usePubRuleFacts`/`useTierFacts`) and passed in;
//   each renders an honest empty state when there is nothing yet. Tokens only.
import { useState } from "react";
import * as DropdownMenu from "@radix-ui/react-dropdown-menu";
import { MessageSquare } from "lucide-react";

import { cn } from "@shared/ui";

import type { Fact, MemberCandidate, MemberItem } from "./liveData";
import { MEMBER_NAME_CLASS, NodeBadge, SIDE_LABEL_CLASS, unreachableReason } from "./remoteMember";

const dotColor: Record<string, string> = {
  online: "bg-online",
  busy: "bg-busy",
  offline: "bg-offline",
  unreachable: "bg-transparent shadow-[inset_0_0_0_1.5px_var(--lens-alert)]",
};

function Head({ children, count, mt }: { children: string; count?: string; mt?: boolean }) {
  return (
    <div className={cn("mb-2.5 flex items-center gap-2", mt && "mt-[22px]")}>
      <h2 className="text-[11px] font-semibold tracking-[0.04em] text-text-faint">
        {children}
      </h2>
      {count && <span className="text-[11px] text-text-faint">{count}</span>}
    </div>
  );
}

function Facts({ facts }: { facts: Fact[] }) {
  return (
    <dl className="flex flex-col gap-[9px]">
      {facts.map((f, i) => (
        <div key={i} className="flex justify-between gap-3 text-[12px]">
          <dt className="text-text-faint">{f.dt}</dt>
          <dd className="text-text-read">{f.dd}</dd>
        </div>
      ))}
    </dl>
  );
}

function Empty({ children }: { children: string }) {
  return <p className="text-[12px] text-text-faint">{children}</p>;
}

const isHumanKind = (kind: string | undefined) =>
  kind === "human" || (kind?.endsWith(".human") ?? false);

/** Run a member action; a rejected promise becomes the panel's inline error. */
function useActionError() {
  const [error, setError] = useState<string>();
  const run = (action: () => void | Promise<unknown>) => {
    setError(undefined);
    try {
      const result = action();
      if (result && typeof (result as Promise<unknown>).then === "function") {
        (result as Promise<unknown>).catch((reason: unknown) =>
          setError(reason instanceof Error ? reason.message : String(reason)),
        );
      }
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : String(reason));
    }
  };
  return { error, run, clear: () => setError(undefined) };
}

// ── members (channels / teams) ──────────────────────────────────────────────
export function MembersContext({
  members = [],
  candidates = [],
  onAdd,
  onRemove,
  onMessage,
}: {
  members?: MemberItem[];
  /**
   * Members that can be added to the thread (directory minus current members). Plain names
   * stay supported; candidate objects carry a remote node and reachability.
   */
  candidates?: Array<string | MemberCandidate>;
  /** Add an agent/member to the thread. When provided, the "+" affordance shows. A rejected
   * promise is shown inline (e.g. the Gateway's 503 for an unreachable node). */
  onAdd?: (member: string) => void | Promise<unknown>;
  /** Remove a member from the thread. When provided, each row gets a remove button. */
  onRemove?: (member: string) => void | Promise<unknown>;
  /** Open a DM with an agent row (rows with a stable `agentId`, never humans). */
  onMessage?: (member: MemberItem) => void;
}) {
  const action = useActionError();
  const items = candidates.map<MemberCandidate>((c) => (typeof c === "string" ? { name: c } : c));
  return (
    <div>
      <div className="mb-2.5 flex items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <h2 className="text-[11px] font-semibold tracking-[0.04em] text-text-faint">
            Members
          </h2>
          {members.length > 0 && (
            <span className="text-[11px] text-text-faint">{members.length}</span>
          )}
        </div>
        {onAdd && (
          <AddMemberMenu candidates={items} onAdd={(name) => action.run(() => onAdd(name))} />
        )}
      </div>
      {action.error && (
        <p
          role="alert"
          className="mb-2 flex items-start justify-between gap-2 text-[12px] leading-5 text-[color:var(--lens-alert)]"
        >
          <span className="min-w-0">{action.error}</span>
          <button
            type="button"
            aria-label="Dismiss"
            onClick={action.clear}
            className="shrink-0 text-text-faint outline-none hover:text-text-normal focus-visible:ring-2 focus-visible:ring-white/20"
          >
            ×
          </button>
        </p>
      )}
      {members.length === 0 ? (
        <Empty>No members yet.</Empty>
      ) : (
        <ul className="flex flex-col gap-0.5">
          {members.map((m) => {
            const unreachable = m.presence === "unreachable";
            const reason = unreachable ? unreachableReason(m.name, m.node) : undefined;
            const canMessage = !!onMessage && !!m.agentId && !isHumanKind(m.kind);
            return (
              <li
                key={m.name}
                data-remote={m.node ? "" : undefined}
                className="group/m grid grid-cols-[24px_1fr_auto] grid-rows-[auto_auto] items-center gap-x-[9px] rounded-row p-1.5 hover:bg-[color:var(--lens-fill-hover)]"
              >
                <span className="relative row-span-2 grid h-6 w-6 place-items-center rounded-btn border border-border-subtle bg-surface-raised text-[10px] font-semibold text-text-read">
                  {m.glyph}
                  <span
                    {...(unreachable
                      ? { role: "img", "aria-label": "Unreachable", title: reason }
                      : {})}
                    data-presence={String(m.presence)}
                    className={cn(
                      "absolute -bottom-0.5 -right-0.5 h-2 w-2 rounded-full border-2 border-bg-secondary",
                      dotColor[String(m.presence)] ?? "bg-offline",
                    )}
                  />
                </span>
                <span className="col-start-2 flex min-w-0 items-center gap-1.5">
                  <span
                    data-member-name=""
                    title={m.name}
                    className={cn(MEMBER_NAME_CLASS, "text-[13px] font-semibold text-text-normal")}
                  >
                    {m.name}
                  </span>
                  {m.node && <NodeBadge node={m.node} fullName={m.name} />}
                </span>
                <span
                  className={cn(
                    "col-start-2 text-[11px]",
                    unreachable ? "text-[color:var(--lens-alert)]" : "text-text-muted",
                  )}
                  title={reason}
                >
                  {m.state}
                </span>
                {(canMessage || onRemove) && (
                  <span className="col-start-3 row-span-2 flex items-center gap-0.5 self-center">
                    {canMessage && (
                      <button
                        type="button"
                        aria-label={`Message ${m.name}`}
                        title={`Message ${m.name}`}
                        onClick={() => onMessage!(m)}
                        className="grid h-6 w-6 place-items-center rounded-btn text-text-faint opacity-0 outline-none transition-opacity hover:bg-[color:var(--lens-fill-active)] hover:text-text-normal focus-visible:opacity-100 focus-visible:ring-2 focus-visible:ring-white/20 group-hover/m:opacity-100"
                      >
                        <MessageSquare aria-hidden="true" size={13} strokeWidth={1.8} />
                      </button>
                    )}
                    {onRemove && (
                      <button
                        type="button"
                        aria-label={`Remove ${m.name}`}
                        // The Gateway refuses membership changes for a linked node it cannot reach
                        // (503, nothing queued), so the action is disabled with the reason.
                        title={reason ?? `Remove ${m.name}`}
                        disabled={unreachable}
                        onClick={() => action.run(() => onRemove(m.name))}
                        className="grid h-6 w-6 place-items-center rounded-btn text-[16px] leading-none text-text-faint opacity-0 outline-none transition-opacity hover:bg-[color:var(--lens-fill-active)] hover:text-text-normal focus-visible:opacity-100 focus-visible:ring-2 focus-visible:ring-white/20 disabled:cursor-not-allowed disabled:hover:bg-transparent group-hover/m:opacity-100 group-hover/m:disabled:opacity-40"
                      >
                        ×
                      </button>
                    )}
                  </span>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
}

/** A "+ Add" dropdown listing addable agents for the thread. */
function AddMemberMenu({
  candidates,
  onAdd,
}: {
  candidates: MemberCandidate[];
  onAdd: (member: string) => void;
}) {
  return (
    <DropdownMenu.Root>
      <DropdownMenu.Trigger asChild>
        <button
          type="button"
          aria-label="Add member"
          className="inline-flex items-center gap-1 rounded-row border border-border-subtle px-1.5 py-0.5 text-[11px] font-medium text-text-muted outline-none transition-colors hover:bg-[color:var(--lens-fill-active)] hover:text-text-normal focus-visible:ring-2 focus-visible:ring-white/20"
        >
          <span className="text-[13px] leading-none">+</span> Add
        </button>
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content
          align="end"
          sideOffset={6}
          className={cn(
            "z-[200] max-h-[300px] min-w-[12rem] max-w-[16rem] overflow-y-auto",
            "rounded-btn border border-border-subtle bg-bg-overlay p-1 lens-scroll",
            "shadow-[var(--lens-shadow-elevated)]",
          )}
        >
          <DropdownMenu.Label className="px-2 py-1.5 text-[10px] font-semibold uppercase tracking-wide text-text-faint">
            Add to thread
          </DropdownMenu.Label>
          {candidates.length === 0 ? (
            <div className="px-2 py-1 text-[12px] italic text-text-faint">
              Everyone&rsquo;s already in.
            </div>
          ) : (
            candidates.map((c) => {
              const reason = c.unreachable ? unreachableReason(c.name, c.node) : undefined;
              return (
                <DropdownMenu.Item
                  key={c.name}
                  // An unreachable node refuses the add (503, nothing queued): keep it listed
                  // but disabled, with the reason on hover.
                  disabled={c.unreachable}
                  title={reason}
                  onSelect={() => onAdd(c.name)}
                  className={cn(
                    "flex h-8 cursor-pointer items-center gap-2 rounded-row px-2 text-[13px] outline-none",
                    "text-text-muted data-[highlighted]:bg-[color:var(--lens-fill-active)] data-[highlighted]:text-text-normal",
                    "data-[disabled]:cursor-not-allowed data-[disabled]:opacity-50",
                  )}
                >
                  <span data-member-name="" title={c.name} className={MEMBER_NAME_CLASS}>{c.name}</span>
                  <span aria-hidden="true" className="min-w-0 flex-1" />
                  {c.unreachable && (
                    <span className={cn(SIDE_LABEL_CLASS, "text-[10px] text-[color:var(--lens-alert)]")}>
                      unreachable
                    </span>
                  )}
                  {c.node && <NodeBadge node={c.node} fullName={c.name} />}
                </DropdownMenu.Item>
              );
            })
          )}
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  );
}

// ── agent details (DMs) ─────────────────────────────────────────────────────
export function AgentContext({
  facts = [],
  session,
  permissionNotice,
  operateNotice,
}: {
  facts?: Fact[];
  /** The daemon-owned session id this view is bound to (`/agent/<name>:<session_id>`). */
  session?: string;
  /** Notice shown when permission approvals are disabled (e.g. remote owner device). */
  permissionNotice?: string;
  /** Notice shown when operate controls are disabled due to missing operate scope. */
  operateNotice?: string;
}) {
  const allFacts: Fact[] = session ? [{ dt: "session", dd: session }, ...facts] : facts;
  return (
    <div>
      <Head>Agent</Head>
      {allFacts.length === 0 ? <Empty>No details yet.</Empty> : <Facts facts={allFacts} />}
      {(permissionNotice || operateNotice) && (
        <div className="mt-3 flex flex-col gap-1.5 rounded-2 border border-border-subtle bg-bg-tertiary p-2.5 text-[11px] text-text-muted">
          {operateNotice && <p>{operateNotice}</p>}
          {permissionNotice && <p>{permissionNotice}</p>}
        </div>
      )}
    </div>
  );
}

// ── routing rules (pub) ─────────────────────────────────────────────────────
export function PubContext({ rules = [] }: { rules?: Fact[] }) {
  return (
    <div>
      <Head>Routing rules</Head>
      {rules.length === 0 ? <Empty>No routing rules yet.</Empty> : <Facts facts={rules} />}
      <Head mt>Pub</Head>
      <p className="text-[11px] text-text-muted">
        External producers push here. You (or an admin agent) route who gets what.
      </p>
    </div>
  );
}

// ── tiers (admin) ───────────────────────────────────────────────────────────
export function AdminContext({ facts = [] }: { facts?: Fact[] }) {
  return (
    <div>
      <Head>Tiers</Head>
      {facts.length === 0 ? <Empty>No members yet.</Empty> : <Facts facts={facts} />}
    </div>
  );
}
