// Pane view-models — the shape the web console thread renders.
//
// Richer than the bare contract `Message` because the thread shows
// inline code, mentions, code blocks, live streaming, agent thinking, and tool
// calls. These are CLIENT view-models (never sent to the daemon, never DB rows);
// the read-view maps contract messages and stream events into these.
import type { PresenceValue } from "@shared/ui";

/** One inline run inside a message paragraph. */
export type Inline =
  | { t: "text"; v: string }
  | { t: "code"; v: string }
  | { t: "mention"; v: string };

/** A block inside a message body. */
export type Block =
  | { b: "p"; runs: Inline[] }
  | { b: "code"; lines: string[] }
  | { b: "thinking"; text: string }
  | {
      b: "toolcall";
      icon?: string;
      name: string;
      status?: string;
      output?: string;
    };

export type ChipLabel = "you" | "human" | "agent" | "system" | "notification" | "app";

/** One message carried inside a system row (a delivered batch), under its real sender. */
export interface SystemItem {
  who: string;
  glyph: string;
  body: string;
  /** Where it was addressed (`dm` or `#thread`), when the envelope says so. */
  where?: string;
}

/**
 * A system row: a Gateway notification (`fromKind: notification`, e.g. `nexus` or
 * `peer.delivery.failure`) or a delivered `<nexus-batch>`. Rendered as a dashed, centred row that
 * opens to its contents; never as anyone's own message.
 */
export interface SystemRow {
  kind: "batch" | "notification";
  /** The one-line summary shown on the collapsed row. */
  label: string;
  items: SystemItem[];
  /** A delivery-failure notice (alert tone). */
  alert?: boolean;
}

/** A single message row in a thread. */
export interface PaneMessage {
  id: string;
  who: string;
  /** Avatar glyph (single char). */
  glyph: string;
  /** The author's chip ("you" | "human" | "agent" | "notification"). */
  chip: ChipLabel;
  /** Avatar presence dot (omitted for the operator's own messages). */
  presence?: PresenceValue;
  /** Home node when the author is remote (`name@node`); shown as a node badge. */
  node?: string;
  /** "you" rows use the inverted operator avatar. */
  isYou?: boolean;
  time?: string;
  /** A live, streaming turn (shows the streaming indicator + caret). */
  streaming?: boolean;
  /** Internal canonical Message Post resume cursor; never rendered or sent back to the daemon. */
  messageCursor?: { createdAt: number; rowid: number; opaque?: string };
  /** Present on system rows (notifications, delivered batches). */
  system?: SystemRow;
  /** The agent's reply was sent by headless auto-reply. */
  autoReply?: boolean;
  blocks: Block[];
}

/** A day/section separator in the thread. */
export interface DaySep {
  sep: string;
}

export type ThreadItem = DaySep | PaneMessage;

export function isDaySep(item: ThreadItem): item is DaySep {
  return "sep" in item;
}
