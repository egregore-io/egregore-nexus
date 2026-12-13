// Shared pieces of the phone layout: the screen header, section labels, the avatar with its
// presence dot, and the bottom tab bar. Tokens only; tap targets are at least 44 px.
import type { ReactNode } from "react";
import { MonitorSmartphone, Hash, Users } from "lucide-react";

import { NexusMark, PresenceDot, cn } from "@shared/ui";
import type { PresenceValue } from "@shared/ui";

export type PhoneTab = "agents" | "channels" | "devices";

/** Phone sizing for the shared dark grey Button (44 px target, rounded like Lens controls). */
export const PHONE_BUTTON = "h-11 rounded-btn text-[15px]";

/** A destructive action (Refuse, Deny, Revoke): terracotta hairline and text, never filled. */
export const PHONE_DANGER_BUTTON =
  "inline-flex h-11 select-none items-center justify-center gap-2 rounded-btn border border-[color:var(--lens-alert)]/60 " +
  "bg-transparent px-3 text-[15px] font-medium text-[color:var(--lens-alert)] outline-none transition-colors " +
  "hover:bg-white/[0.04] focus-visible:ring-2 focus-visible:ring-white/20 disabled:pointer-events-none disabled:opacity-45";

export function PhoneScreenHeader({ title, mark = false, actions }: { title: string; mark?: boolean; actions?: ReactNode }) {
  return (
    <header className="flex min-h-[60px] shrink-0 items-center gap-3 border-b border-border-subtle px-4 pt-[env(safe-area-inset-top)]">
      {mark && <NexusMark className="h-7 w-7 shrink-0" />}
      <h1 className="min-w-0 flex-1 truncate text-[22px] font-semibold tracking-[-0.01em] text-text-normal">{title}</h1>
      {actions}
    </header>
  );
}

export function PhoneSectionLabel({ children, count }: { children: ReactNode; count?: number }) {
  return (
    <div role="presentation" className="flex items-center justify-between px-4 pb-1.5 pt-4 text-[11px] font-semibold uppercase tracking-[0.08em] text-text-faint">
      <span>{children}</span>
      {count !== undefined && <span className="font-mono tracking-normal">{count}</span>}
    </div>
  );
}

export function PhoneAvatar({ glyph, presence, size = 40 }: { glyph: string; presence?: PresenceValue; size?: number }) {
  return (
    <span
      className="relative grid shrink-0 place-items-center rounded-full border border-border-strong bg-bg-tertiary font-semibold text-text-normal"
      style={{ width: size, height: size, fontSize: Math.round(size * 0.38) }}
    >
      {glyph}
      {presence && (
        <PresenceDot presence={presence} className="absolute -bottom-0.5 -right-0.5 h-2.5 w-2.5" />
      )}
    </span>
  );
}

/** A white count badge (the one high-value mark on a row or tab). */
export function CountBadge({ count, className }: { count: number; className?: string }) {
  if (count <= 0) return null;
  return (
    <span
      aria-label={`${count} waiting`}
      className={cn(
        "grid h-5 min-w-5 place-items-center rounded-full bg-white px-1 text-[11px] font-bold leading-none text-black",
        className,
      )}
    >
      {count}
    </span>
  );
}

const TABS: Array<{ tab: PhoneTab; label: string; Icon: typeof Users }> = [
  { tab: "agents", label: "Agents", Icon: Users },
  { tab: "channels", label: "Channels", Icon: Hash },
  { tab: "devices", label: "Devices", Icon: MonitorSmartphone },
];

export function PhoneTabBar({
  active,
  onSelect,
  badges,
}: {
  active: PhoneTab;
  onSelect: (tab: PhoneTab) => void;
  badges: Partial<Record<PhoneTab, number>>;
}) {
  return (
    <nav
      aria-label="Sections"
      className="grid shrink-0 grid-cols-3 border-t border-border-subtle bg-bg-primary pb-[env(safe-area-inset-bottom)]"
    >
      {TABS.map(({ tab, label, Icon }) => (
        <div key={tab} className="relative">
          <a
            href={`#${tab}`}
            aria-current={active === tab ? "page" : undefined}
            onClick={(e) => {
              e.preventDefault();
              onSelect(tab);
            }}
            className={cn(
              "flex min-h-[56px] flex-col items-center justify-center gap-0.5 text-[12px] font-medium outline-none",
              "focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-white/20",
              active === tab ? "text-text-normal" : "text-text-faint",
            )}
          >
            <Icon aria-hidden="true" size={22} strokeWidth={1.6} />
            {label}
          </a>
          {/* Outside the link so the tab's name stays its label; the count has its own label. */}
          <CountBadge
            count={badges[tab] ?? 0}
            className="pointer-events-none absolute left-1/2 top-1.5 ml-2"
          />
        </div>
      ))}
    </nav>
  );
}
