// Thread — the scrolling message log of a conversation pane.
// Renders day separators and message rows (avatar gutter + head +
// rich body), centered to the reading max-width. It is a polite live-region so
// new lines are announced without stealing focus. Composes ui-kit conversation
// primitives (Chip, Avatar, Streamdown markdown, code/mention/streaming/toolcall
// parts) — not raw markup. Tokens only.
import { useEffect, useRef, useState } from "react";
import { AlertTriangle, ArrowDown, Bell, ChevronDown, Layers } from "lucide-react";
import { Streamdown, defaultRemarkPlugins } from "streamdown";
import type { ComponentProps } from "react";

import {
  Caret,
  Chip,
  CodeBlock,
  InlineCode,
  Mention,
  StreamingIndicator,
  Thinking,
  ToolCall,
  cn,
} from "@shared/ui";

import { MEMBER_NAME_CLASS, NodeBadge } from "./remoteMember";
import { isDaySep, type Block, type Inline, type PaneMessage, type SystemRow, type ThreadItem } from "./types";

export type ThreadTextRenderer = "inline" | "streamdown";

/** Minimal mdast shape the plugin below touches. */
interface MdNode {
  type: string;
  value?: string;
  children?: MdNode[];
}

/**
 * HTML stays disabled (`skipHtml`), but raw HTML in a message is shown as the text it is rather
 * than dropped: a literal `<nexus-batch>` in prose stays visible (T-1205). Only mdast `html`
 * nodes change; links, autolinks, code spans and fenced code are other node types and render
 * exactly as before.
 */
function remarkHtmlAsText() {
  return (tree: MdNode) => {
    const walk = (node: MdNode) => {
      if (node.type === "html") {
        node.type = "text";
        return;
      }
      node.children?.forEach(walk);
    };
    walk(tree);
  };
}

const THREAD_REMARK_PLUGINS = [
  ...Object.values(defaultRemarkPlugins),
  remarkHtmlAsText,
] as NonNullable<ComponentProps<typeof Streamdown>["remarkPlugins"]>;

/**
 * `rows` is the desktop log (avatar gutter + head for every message). `bubbles` is the phone
 * layout: the operator's own messages sit in a right-aligned bubble, everyone else keeps the
 * avatar + name head. System rows (notifications, delivered batches) look the same in both.
 */
export type ThreadLayout = "rows" | "bubbles";

const AUTO_SCROLL_RESUME_THRESHOLD_PX = 8;

export interface ThreadProps {
  items: ThreadItem[];
  "aria-label"?: string;
  /** Paragraph renderer for this lane. Defaults to Streamdown markdown. */
  textRenderer?: ThreadTextRenderer;
  /** Keep the newest rendered message in view as live stream rows arrive. */
  autoScroll?: boolean;
  layout?: ThreadLayout;
}

export function Thread({
  items,
  "aria-label": ariaLabel = "Messages",
  textRenderer = "streamdown",
  autoScroll = true,
  layout = "rows",
}: ThreadProps) {
  const logRef = useRef<HTMLDivElement>(null);
  const stickToBottomRef = useRef(true);
  const lastScrollTopRef = useRef(0);
  const previousItemCountRef = useRef(items.length);
  const [unreadBelow, setUnreadBelow] = useState(0);

  const updateStickiness = () => {
    const log = logRef.current;
    if (!log) return;
    const scrollingUp = log.scrollTop < lastScrollTopRef.current;
    const distanceFromBottom = log.scrollHeight - log.scrollTop - log.clientHeight;
    if (scrollingUp) {
      stickToBottomRef.current = false;
    } else if (distanceFromBottom <= AUTO_SCROLL_RESUME_THRESHOLD_PX) {
      stickToBottomRef.current = true;
      setUnreadBelow(0);
    }
    lastScrollTopRef.current = log.scrollTop;
  };

  useEffect(() => {
    const added = Math.max(0, items.length - previousItemCountRef.current);
    previousItemCountRef.current = items.length;
    if (!autoScroll) return;
    if (!stickToBottomRef.current) {
      if (added > 0) setUnreadBelow((count) => count + added);
      return;
    }
    const log = logRef.current;
    if (!log) return;
    log.scrollTop = log.scrollHeight;
    lastScrollTopRef.current = log.scrollTop;
    setUnreadBelow(0);
  }, [autoScroll, items]);

  const jumpToLatest = () => {
    const log = logRef.current;
    if (!log) return;
    stickToBottomRef.current = true;
    log.scrollTop = log.scrollHeight;
    lastScrollTopRef.current = log.scrollTop;
    setUnreadBelow(0);
    log.focus();
  };

  return (
    <div className="relative flex min-h-0 flex-1">
      <div
        ref={logRef}
        role="log"
        tabIndex={-1}
        aria-live="polite"
        aria-relevant="additions text"
        aria-label={ariaLabel}
        onWheel={(event) => {
          if (event.deltaY < 0) stickToBottomRef.current = false;
        }}
        onScroll={updateStickiness}
        className="flex-1 overflow-y-auto py-[18px] pb-2 lens-scroll"
      >
        {items.map((item, i) =>
          isDaySep(item) ? (
            <DaySeparator key={`sep-${i}`} label={item.sep} />
          ) : item.system ? (
            <SystemRowView key={item.id} row={item.system} time={item.time} />
          ) : layout === "bubbles" && item.isYou ? (
            <SelfBubble key={item.id} msg={item} textRenderer={textRenderer} />
          ) : (
            <MessageRow key={item.id} msg={item} textRenderer={textRenderer} compact={layout === "bubbles"} />
          ),
        )}
      </div>
      {autoScroll && unreadBelow > 0 && (
        <button
          type="button"
          aria-label={`Jump to latest messages, ${unreadBelow} unread`}
          onClick={jumpToLatest}
          className={cn(
            "absolute bottom-4 left-1/2 z-10 flex -translate-x-1/2 items-center gap-2",
            "rounded-pill border border-border-strong bg-surface-raised px-3 py-2",
            "text-[12px] font-semibold text-text-normal shadow-[0_12px_32px_rgba(0,0,0,0.45)]",
            "outline-none transition-colors hover:border-[color:var(--lens-focus-halo)] hover:bg-bg-hover",
            "focus-visible:ring-2 focus-visible:ring-white/20",
          )}
        >
          <ArrowDown aria-hidden="true" size={14} strokeWidth={2} />
          <span>{unreadBelow}</span>
        </button>
      )}
    </div>
  );
}

function DaySeparator({ label }: { label: string }) {
  return (
    <div className="mx-auto mb-3.5 flex max-w-chat items-center gap-3 px-6 text-text-faint">
      <span className="h-px flex-1 bg-border-subtle" />
      <span className="text-[11px] font-medium tracking-[0.04em]">{label}</span>
      <span className="h-px flex-1 bg-border-subtle" />
    </div>
  );
}

/** A dashed, centred system row that opens to its contents (each under its real sender). */
function SystemRowView({ row, time }: { row: SystemRow; time?: string }) {
  const [open, setOpen] = useState(false);
  const Icon = row.alert ? AlertTriangle : row.kind === "batch" ? Layers : Bell;
  return (
    <div data-system-row={row.kind} className="mx-auto flex max-w-chat flex-col items-center px-4 py-1.5 sm:px-6">
      <button
        type="button"
        aria-expanded={open}
        onClick={() => setOpen((v) => !v)}
        className={cn(
          "flex min-h-[36px] max-w-full items-center gap-2 rounded-pill border border-dashed px-3.5 py-1.5",
          "text-[13px] outline-none transition-colors focus-visible:ring-2 focus-visible:ring-white/20",
          row.alert
            ? "border-[color:var(--lens-alert)]/50 text-[color:var(--lens-alert)]"
            : "border-border-strong text-text-muted hover:text-text-normal",
        )}
      >
        <Icon aria-hidden="true" size={14} strokeWidth={1.8} className="shrink-0" />
        <span className="min-w-0 truncate">{row.label}</span>
        <ChevronDown
          aria-hidden="true"
          size={14}
          strokeWidth={1.8}
          className={cn("shrink-0 transition-transform", open && "rotate-180")}
        />
      </button>
      {open && (
        <ul
          aria-label={row.label}
          className="mt-1.5 w-full overflow-hidden rounded-btn border border-border-subtle bg-bg-tertiary"
        >
          {row.items.map((item, i) => (
            <li
              key={i}
              data-sender={item.who}
              className="flex items-start gap-2.5 border-b border-border-subtle px-3 py-2 text-[13px] last:border-b-0"
            >
              {row.kind === "batch" && (
                <span className="grid h-6 w-6 shrink-0 place-items-center rounded-full border border-border-subtle text-[11px] font-semibold text-text-normal">
                  {item.glyph}
                </span>
              )}
              <p className="min-w-0 flex-1 break-words text-text-read">
                {row.kind === "batch" && <span className="font-semibold text-text-normal">{item.who}</span>}
                {row.kind === "batch" && item.where && <span className="text-text-faint"> {item.where}</span>}
                {row.kind === "batch" && <span className="text-text-faint"> · </span>}
                {item.body}
              </p>
              {i === 0 && time && <time className="shrink-0 font-mono text-[11px] text-text-faint">{time}</time>}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

/** The operator's own message on the phone: a right-aligned bubble with its time below. */
function SelfBubble({ msg, textRenderer }: { msg: PaneMessage; textRenderer: ThreadTextRenderer }) {
  return (
    <article data-self-bubble="" aria-label="You" className="mx-auto flex max-w-chat flex-col items-end px-4 py-1.5">
      <div className="max-w-[80%] rounded-[16px] border border-white/[0.08] bg-bg-tertiary px-3.5 py-2.5">
        {msg.blocks.map((block, i) => (
          <BlockView key={i} block={block} textRenderer={textRenderer} />
        ))}
      </div>
      {msg.time && <time className="mt-1 font-mono text-[11px] text-text-faint">{msg.time}</time>}
    </article>
  );
}

const presenceRing: Record<string, string> = {
  online: "after:bg-online",
  idle: "after:bg-bg-primary after:shadow-[inset_0_0_0_1.5px_var(--lens-online)]",
  busy: "after:bg-busy",
  offline: "after:bg-offline",
  unreachable: "after:bg-transparent after:shadow-[inset_0_0_0_1.5px_var(--lens-alert)]",
};

function MessageRow({
  msg,
  textRenderer,
  compact = false,
}: {
  msg: PaneMessage;
  textRenderer: ThreadTextRenderer;
  compact?: boolean;
}) {
  const presenceKey = String(msg.presence ?? "");
  return (
    <article
      className={cn(
        "mx-auto grid max-w-chat py-[7px]",
        compact ? "grid-cols-[40px_1fr] px-4" : "grid-cols-[52px_1fr] px-6 hover:bg-[color:var(--lens-fill-hover)]",
      )}
    >
      {/* avatar gutter */}
      <div className="pt-0.5">
        <span
          className={cn(
            "relative grid h-[30px] w-[30px] place-items-center rounded-btn border text-[12px] font-semibold",
            msg.isYou
              ? "border-border-subtle bg-bg-hover text-text-normal"
              : "border-border-subtle bg-surface-raised text-text-read",
            !msg.isYou &&
              msg.presence &&
              cn(
                "after:absolute after:-bottom-0.5 after:-right-0.5 after:h-2 after:w-2 after:rounded-full after:border-2 after:border-bg-primary",
                presenceRing[presenceKey] ?? "after:bg-offline",
              ),
          )}
        >
          {msg.glyph}
        </span>
      </div>

      {/* body */}
      <div className="min-w-0">
        <div className="mb-0.5 flex min-w-0 items-baseline gap-2">
          <span data-member-name="" title={msg.who} className={cn(MEMBER_NAME_CLASS, "text-[14px] font-semibold text-text-normal")}>
            {msg.who}
          </span>
          {msg.node && <NodeBadge node={msg.node} fullName={msg.who} className="self-center" />}
          {!compact && <Chip variant={msg.chip === "you" ? "you" : "default"}>{msg.chip}</Chip>}
          {msg.autoReply && <Chip variant="default">auto</Chip>}
          {msg.streaming ? (
            <StreamingIndicator />
          ) : (
            msg.time && (
              <time className="ml-0.5 text-[11px] text-text-faint">
                {msg.time}
              </time>
            )
          )}
        </div>
        {msg.blocks.map((block, i) => (
          <BlockView
            key={i}
            block={block}
            streaming={msg.streaming && i === msg.blocks.length - 1}
            textRenderer={textRenderer}
          />
        ))}
      </div>
    </article>
  );
}

function BlockView({
  block,
  streaming,
  textRenderer,
}: {
  block: Block;
  streaming?: boolean;
  textRenderer: ThreadTextRenderer;
}) {
  switch (block.b) {
    case "p":
      if (textRenderer === "streamdown") {
        return (
          <div className="nexus-streamdown text-[15px] text-text-read">
            <Streamdown
              className="nexus-streamdown-body"
              mode={streaming ? "streaming" : "static"}
              parseIncompleteMarkdown={streaming}
              skipHtml
              remarkPlugins={THREAD_REMARK_PLUGINS}
              controls={false}
              lineNumbers={false}
            >
              {markdownFromRuns(block.runs)}
            </Streamdown>
            {streaming && <Caret />}
          </div>
        );
      }
      return (
        <p className="text-[15px] text-text-read">
          {block.runs.map((run, i) => (
            <InlineRun key={i} run={run} />
          ))}
          {streaming && <Caret />}
        </p>
      );
    case "code":
      return <CodeBlock lines={block.lines} />;
    case "thinking":
      return <Thinking>{block.text}</Thinking>;
    case "toolcall":
      return (
        <ToolCall
          icon={block.icon}
          name={block.name}
          status={block.status}
          output={block.output}
        />
      );
  }
}

function InlineRun({ run }: { run: Inline }) {
  switch (run.t) {
    case "text":
      return <>{run.v}</>;
    case "code":
      return <InlineCode>{run.v}</InlineCode>;
    case "mention":
      return <Mention>@{run.v}</Mention>;
  }
}

function markdownFromRuns(runs: Inline[]): string {
  return runs.map(markdownFromRun).join("");
}

const FENCE_OPEN = /^ {0,3}(`{3,}|~{3,})/;
/** A line that would open a CommonMark HTML block (a tag name, then space, `/`, `>` or the end). */
const TAG_LINE = /^( {0,3})(<\/?[A-Za-z][A-Za-z0-9-]*(?=[\s/>]|$))/;

/**
 * A line starting with a literal tag opens an HTML block, which swallows the lines after it (a
 * following link becomes inert text). Escape only that leading `<`, outside fenced code, so the
 * tag shows as typed and later lines parse as usual. Autolinks (`<https://…>`) are not tag names
 * and are left alone; inline tags are handled by `remarkHtmlAsText`.
 */
export function escapeTagLines(markdown: string): string {
  let fence: string | null = null;
  return markdown
    .split("\n")
    .map((line) => {
      if (fence) {
        const close = new RegExp(`^ {0,3}${fence[0] === "`" ? "`" : "~"}{${fence.length},}\\s*$`);
        if (close.test(line)) fence = null;
        return line;
      }
      const open = FENCE_OPEN.exec(line);
      if (open) {
        fence = open[1]!;
        return line;
      }
      return line.replace(TAG_LINE, "$1\\$2");
    })
    .join("\n");
}

function markdownFromRun(run: Inline): string {
  switch (run.t) {
    case "text":
      return escapeTagLines(run.v);
    case "code":
      return inlineCodeMarkdown(run.v);
    case "mention":
      return `@${run.v}`;
  }
}

function inlineCodeMarkdown(value: string): string {
  const longestFence =
    value.match(/`+/g)?.reduce((longest, fence) => Math.max(longest, fence.length), 0) ?? 0;
  const fence = "`".repeat(longestFence + 1);
  return `${fence}${value}${fence}`;
}
