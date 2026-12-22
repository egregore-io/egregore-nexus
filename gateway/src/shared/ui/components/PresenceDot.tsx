// PresenceDot — a small status indicator keyed off the contract `Presence`.
//
// Color comes from the themeable `--lens-status-*` tokens. The dot carries an
// accessible label so screen readers announce presence without relying on color
// alone (a11y: never color-only signalling).
import type { HTMLAttributes } from "react";

import type { Presence } from "@shared/types";

import { cn } from "../cn";

export type PresenceValue =
  | Presence
  | "online"
  // Present but not working (the Gateway's `idle`). Shown as a hollow online-hued ring.
  | "idle"
  | "busy"
  | "offline"
  | "needs_setup"
  | "not_responding"
  | "quota_exhausted"
  // A remote member whose link to its home node is down. Distinct from offline: it was not
  // deleted and recovers on reconnect.
  | "unreachable";

export interface PresenceDotProps extends HTMLAttributes<HTMLSpanElement> {
  presence: PresenceValue;
  size?: "sm" | "md";
}

const colorFor: Record<string, string> = {
  online: "bg-status-online",
  idle: "bg-transparent shadow-[inset_0_0_0_1.5px_var(--lens-online)]",
  busy: "bg-status-busy",
  offline: "bg-status-offline",
  needs_setup: "bg-status-busy",
  not_responding: "bg-status-offline",
  quota_exhausted: "bg-transparent shadow-[inset_0_0_0_1.5px_var(--lens-alert)]",
  unreachable: "bg-transparent shadow-[inset_0_0_0_1.5px_var(--lens-alert)]",
};

const labelFor: Record<string, string> = {
  online: "Online",
  idle: "Idle",
  busy: "Busy",
  offline: "Offline",
  needs_setup: "Needs setup",
  not_responding: "Not responding",
  quota_exhausted: "Quota exhausted",
  unreachable: "Unreachable",
};

export function PresenceDot({
  presence,
  size = "md",
  className,
  ...rest
}: PresenceDotProps) {
  const key = String(presence);
  const dim = size === "sm" ? "h-1.5 w-1.5" : "h-2 w-2";
  return (
    <span
      role="img"
      aria-label={labelFor[key] ?? key}
      className={cn(
        "inline-block shrink-0 rounded-full",
        // Ring the dot in the canvas color so it reads cleanly when overlaid on
        // an avatar; offline gets no ring to recede.
        key !== "offline" && key !== "unreachable" && key !== "idle" && "ring-2 ring-black/80",
        colorFor[key] ?? "bg-status-offline",
        dim,
        className,
      )}
      {...rest}
    />
  );
}
