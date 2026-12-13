// Phone Channels tab: the same live channel list as the desktop rail (`useChannels`), filtered to
// the active project group like the rail. Rows push the channel conversation.
import { Link } from "@tanstack/react-router";
import { Hash } from "lucide-react";

import type { ChannelNavItem } from "../nav";
import { PhoneScreenHeader } from "./PhoneParts";

export function PhoneChannels({ channels, loading }: { channels: ChannelNavItem[]; loading: boolean }) {
  return (
    <section aria-label="Channels" className="flex min-h-0 flex-1 flex-col">
      <PhoneScreenHeader title="Channels" />
      <div className="min-h-0 flex-1 overflow-y-auto lens-scroll">
        <ul aria-label="Channels" className="py-2">
          {channels.map((channel) => (
            <li key={channel.id}>
              <Link
                to="/c/$channel"
                params={{ channel: channel.name }}
                className="flex min-h-[56px] items-center gap-3 px-4 outline-none active:bg-white/[0.04] focus-visible:bg-white/[0.04]"
              >
                <span className="grid h-10 w-10 shrink-0 place-items-center rounded-full border border-border-strong bg-bg-tertiary text-text-muted">
                  <Hash aria-hidden="true" size={18} strokeWidth={1.8} />
                </span>
                <span className="min-w-0 flex-1 truncate border-b border-border-subtle py-4 text-[16px] font-semibold text-text-normal">
                  {channel.name}
                </span>
              </Link>
            </li>
          ))}
        </ul>
        {!loading && channels.length === 0 && (
          <p className="px-4 py-10 text-center text-[14px] text-text-muted">No channels yet.</p>
        )}
      </div>
    </section>
  );
}
