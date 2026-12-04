// PaneHead — the header strip of a conversation pane.
//
// Left: an optional hash/glyph or a presence dot, the title, and a quiet topic.
// Right: an optional facepile plus route-owned actions. Hairline bottom border,
// fixed height. Tokens only.
import type { ReactNode } from "react";

import { Facepile, PresenceDot, cn } from "@shared/ui";
import type { Face, PresenceValue } from "@shared/ui";

import { MEMBER_NAME_CLASS, NodeBadge } from "./remoteMember";

export interface PaneHeadProps {
  title: string;
  topic?: string;
  /** A leading glyph ("#" / "≋" / "⌥"). Mutually exclusive with `presence`. */
  glyph?: string;
  /** A leading presence dot (DMs). Mutually exclusive with `glyph`. */
  presence?: PresenceValue;
  /** Home node of a remote DM peer; shown as a node badge beside the title. */
  remoteNode?: string;
  /** Peer nodes a channel is shared with; each shown as a "shared" node badge. */
  sharedWith?: Array<{ node: string; unreachable: boolean }>;
  faces?: Face[];
  /** Route-owned controls, such as thread archive/delete. */
  actions?: ReactNode;
  className?: string;
}

export function PaneHead({
  title,
  topic,
  glyph,
  presence,
  remoteNode,
  sharedWith,
  faces,
  actions,
  className,
}: PaneHeadProps) {
  const hasRightRail = (faces && faces.length > 0) || actions;

  return (
    <div
      className={cn(
        "flex h-[50px] shrink-0 items-center justify-between gap-3 border-b border-border-subtle px-[18px]",
        className,
      )}
    >
      <div className="flex min-w-0 items-baseline gap-2.5">
        {glyph && (
          <span className="text-[18px] font-semibold text-text-faint">
            {glyph}
          </span>
        )}
        {presence && (
          <PresenceDot
            presence={presence}
            title={presence === "unreachable"
              ? `Unreachable: the link to ${remoteNode ?? "its node"} is down`
              : undefined}
            className="self-center"
          />
        )}
        <h1
          title={title}
          className={cn(MEMBER_NAME_CLASS, "text-[18px] font-semibold tracking-[-0.01em] text-text-normal")}
        >
          {title}
        </h1>
        {remoteNode && <NodeBadge node={remoteNode} fullName={title} className="self-center" />}
        {sharedWith?.map((peer) => (
          <NodeBadge
            key={peer.node}
            node={peer.node}
            unreachable={peer.unreachable}
            className="self-center"
            label={`shared with node ${peer.node}${peer.unreachable ? ", unreachable" : ""}`}
            title={peer.unreachable
              ? `Shared with ${peer.node}, but the link is down: posts are refused until it reconnects.`
              : `Shared with ${peer.node}: posts are mirrored over the link.`}
          />
        ))}
        {topic && (
          <span className="truncate text-[12px] text-text-muted">{topic}</span>
        )}
      </div>
      {hasRightRail && (
        <div className="flex shrink-0 items-center gap-2.5">
          {faces && faces.length > 0 && <Facepile faces={faces} />}
          {actions}
        </div>
      )}
    </div>
  );
}
