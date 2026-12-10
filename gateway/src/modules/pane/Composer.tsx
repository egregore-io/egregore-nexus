// Composer — the message input at the foot of a pane.
//
// A contenteditable field (empty-state placeholder via `data-placeholder`) and
// a Send button. Centered to the reading max-width. Tokens only; the editor is
// a labelled textbox for a11y.
//
// When `onSend` is provided the composer is live: Enter (without Shift) or the
// Send button submits the trimmed text, clears the editor, and disables while the
// send is in flight. Without `onSend` it stays inert (stories/tests).
//
// `@` mentions: with `mentionCandidates`, typing `@` plus a prefix opens a listbox of
// matching members (local names and remote `name@node`). Arrow keys move, Enter/Tab
// insert, Escape closes. Every `@name` of a known member in the sent text is passed to
// `onSend` as `mention`, so the Gateway receives real mentions instead of `[]`.
import { useRef, useState } from "react";
import { ArrowUp } from "lucide-react";

import { cn } from "@shared/ui";

import { MEMBER_NAME_CLASS, NodeBadge } from "./remoteMember";

/** A member that can be `@`-mentioned. */
export interface MentionCandidate {
  name: string;
  /** Home node of a remote member (`name@node`). */
  node?: string;
}

export interface ComposerProps {
  /** Placeholder shown when the editor is empty. */
  placeholder: string;
  /** Accessible label for the composer form. */
  label: string;
  /** Send the typed text with the members it `@`-mentions. Omitted → the composer is inert. */
  onSend?: (text: string, options?: { mention: string[] }) => void | Promise<void>;
  status?: string;
  /** When set, sending is refused and this reason is shown (e.g. the peer is unreachable). */
  disabledReason?: string;
  /** Members offered for `@` autocomplete and recognised as mentions on send. */
  mentionCandidates?: MentionCandidate[];
  /**
   * Phone layout: one row (field + round send button) in normal flow above the home-indicator
   * inset. Return inserts a new line; the button sends.
   */
  phone?: boolean;
}

const MAX_SUGGESTIONS = 8;
/** `@` + a partial name (name characters, `@node` included) right before the caret. */
const MENTION_QUERY = /(^|\s)@([^\s@]*(?:@[^\s@]*)?)$/;

/** Non-breaking space after an inserted mention: a plain trailing space in a contenteditable
 * collapses, so the next typed character would glue onto the mention. */
const MENTION_GAP = "\u00a0";

/** Every known member named as `@name` in `text`, longest names first so `a@b` wins over `a`. */
export function extractMentions(text: string, candidates: MentionCandidate[]): string[] {
  const names = [...new Set(candidates.map((c) => c.name))].sort((a, b) => b.length - a.length);
  const found: string[] = [];
  let rest = text;
  for (const name of names) {
    const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const pattern = new RegExp(`(^|\\s)@${escaped}(?=$|[\\s.,;:!?)\\]])`, "g");
    if (pattern.test(rest)) {
      found.push(name);
      rest = rest.replace(pattern, "$1");
    }
  }
  return found;
}

const BLOCK_TAGS = new Set(["DIV", "P", "LI"]);

/**
 * The editor's text with its line breaks. A contenteditable records Return as `<div>`/`<br>`
 * (or a literal "\n" after a mention edit), which `textContent` drops; this keeps each as "\n",
 * on the phone and on desktop alike.
 */
export function editorText(root: Node): string {
  let out = "";
  // Set after a block ends: the next inline content starts on its own line.
  let afterBlock = false;
  const breakLine = () => {
    if (out.length > 0 && !out.endsWith("\n")) out += "\n";
  };
  const walk = (node: Node) => {
    for (const child of Array.from(node.childNodes)) {
      if (child.nodeType === Node.TEXT_NODE) {
        const text = child.textContent ?? "";
        if (text && afterBlock) breakLine();
        if (text) afterBlock = false;
        out += text;
      } else if (child.nodeName === "BR") {
        out += "\n";
        afterBlock = false;
      } else if (BLOCK_TAGS.has(child.nodeName)) {
        breakLine();
        walk(child);
        afterBlock = true;
      } else {
        walk(child);
      }
    }
  };
  walk(root);
  return out;
}

/** Text from the editor start to the caret (whole text when the caret is elsewhere). */
function textBeforeCaret(el: HTMLElement): string {
  const selection = typeof window !== "undefined" ? window.getSelection() : null;
  if (!selection || selection.rangeCount === 0) return editorText(el);
  const range = selection.getRangeAt(0);
  if (!el.contains(range.endContainer)) return editorText(el);
  const before = document.createRange();
  before.selectNodeContents(el);
  before.setEnd(range.endContainer, range.endOffset);
  return editorText(before.cloneContents());
}

function placeCaretAt(el: HTMLElement, offset: number) {
  const text = el.firstChild;
  const selection = typeof window !== "undefined" ? window.getSelection() : null;
  if (!selection) return;
  const range = document.createRange();
  if (text && text.nodeType === Node.TEXT_NODE) {
    range.setStart(text, Math.min(offset, text.textContent?.length ?? 0));
  } else {
    range.selectNodeContents(el);
    range.collapse(false);
  }
  range.collapse(true);
  selection.removeAllRanges();
  selection.addRange(range);
}

export function Composer({
  placeholder,
  label,
  onSend,
  status,
  disabledReason,
  mentionCandidates = [],
  phone = false,
}: ComposerProps) {
  const editorRef = useRef<HTMLDivElement>(null);
  // Synchronous in-flight guard. `sending` (state) can't gate double-submits: two
  // events in the same tick (keydown + form submit, IME commit + Enter) both read
  // the stale `sending === false` from their closure and both fire → duplicate
  // post. A ref flips synchronously, before any await, so the second call bails.
  const inFlightRef = useRef(false);
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<string>();
  const [mentionQuery, setMentionQuery] = useState<string | null>(null);
  const [activeIndex, setActiveIndex] = useState(0);

  const suggestions = mentionQuery === null
    ? []
    : mentionCandidates
        .filter((c) => c.name.toLowerCase().startsWith(mentionQuery.toLowerCase()))
        .slice(0, MAX_SUGGESTIONS);
  const open = suggestions.length > 0;

  function refreshMentionQuery() {
    const el = editorRef.current;
    if (!el || mentionCandidates.length === 0) return setMentionQuery(null);
    const match = MENTION_QUERY.exec(textBeforeCaret(el));
    setMentionQuery(match ? match[2]! : null);
    setActiveIndex(0);
  }

  function insertMention(candidate: MentionCandidate) {
    const el = editorRef.current;
    if (!el) return;
    const full = editorText(el);
    const before = textBeforeCaret(el);
    const after = full.slice(before.length);
    const replaced = before.replace(
      MENTION_QUERY,
      (_m, lead: string) => `${lead}@${candidate.name}${MENTION_GAP}`,
    );
    el.textContent = replaced + after;
    el.focus();
    placeCaretAt(el, replaced.length);
    setMentionQuery(null);
  }

  async function submit() {
    if (!onSend || disabledReason || inFlightRef.current) return;
    const el = editorRef.current;
    // Inserted mention gaps are non-breaking spaces; send plain spaces.
    const text = (el ? editorText(el) : "").replace(/\u00a0/g, " ").trim();
    if (!text) return;
    inFlightRef.current = true;
    setMentionQuery(null);
    // Clear + KEEP FOCUS immediately (optimistic, AionUi-style): the editor stays
    // editable and focused so the operator can keep typing — the reply streams in via
    // `observe`, so there's nothing to wait for. We do NOT flip `contentEditable` off
    // (that blurs the field and the caret never comes back → "send drops out of the box").
    if (el) {
      el.textContent = "";
      el.focus();
    }
    setError(undefined);
    setSending(true);
    try {
      const mention = extractMentions(text, mentionCandidates);
      await (mention.length > 0 ? onSend(text, { mention }) : onSend(text));
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : String(reason));
      if (el && !el.textContent) el.textContent = text;
    } finally {
      inFlightRef.current = false;
      setSending(false);
      // Re-assert focus after the in-flight re-render settles (belt-and-suspenders for
      // browsers that move focus when the surrounding tree re-renders on send).
      editorRef.current?.focus();
    }
  }

  const listboxId = `${label.replace(/\W+/g, "-")}-mentions`;

  return (
    <form
      aria-label={label}
      className={cn(
        "relative mx-auto w-full max-w-chat",
        phone
          ? "border-t border-border-subtle px-3 pt-2 pb-[max(10px,env(safe-area-inset-bottom))]"
          : "mb-[18px] mt-1 px-6",
      )}
      onSubmit={(e) => {
        e.preventDefault();
        void submit();
      }}
    >
      {disabledReason ? (
        <p role="status" data-composer-disabled="" className="mb-2 text-sm text-[color:var(--lens-alert)]">
          {disabledReason}
        </p>
      ) : error || status ? (
        <p role="status" className="mb-2 text-sm text-text-read">{error || status}</p>
      ) : null}
      {open && (
        <ul
          id={listboxId}
          role="listbox"
          aria-label="Mention a member"
          className={cn(
            "absolute bottom-full left-6 z-[200] mb-1 max-h-[260px] min-w-[14rem] max-w-[20rem] overflow-y-auto",
            "rounded-btn border border-border-subtle bg-bg-overlay p-1 shadow-[var(--lens-shadow-elevated)] lens-scroll",
          )}
        >
          {suggestions.map((c, i) => (
            <li
              key={c.name}
              id={`${listboxId}-${i}`}
              role="option"
              aria-selected={i === activeIndex}
              onMouseDown={(e) => {
                // Keep focus (and the caret) in the editor.
                e.preventDefault();
                insertMention(c);
              }}
              className={cn(
                "flex h-8 cursor-pointer items-center gap-2 rounded-row px-2 text-[13px]",
                i === activeIndex
                  ? "bg-[color:var(--lens-fill-active)] text-text-normal"
                  : "text-text-muted",
              )}
            >
              <span data-member-name="" title={c.name} className={MEMBER_NAME_CLASS}>@{c.name}</span>
              <span aria-hidden="true" className="min-w-0 flex-1" />
              {c.node && <NodeBadge node={c.node} fullName={c.name} />}
            </li>
          ))}
        </ul>
      )}
      <div className={phone ? "flex items-end gap-2" : undefined}>
      <div
        ref={editorRef}
        // Disabled (e.g. remote agent unreachable): not editable, but the draft is kept.
        contentEditable={!disabledReason}
        role="textbox"
        aria-multiline="true"
        aria-label={placeholder}
        aria-disabled={disabledReason ? "true" : undefined}
        aria-readonly={disabledReason ? "true" : undefined}
        aria-autocomplete={mentionCandidates.length > 0 ? "list" : undefined}
        aria-controls={open ? listboxId : undefined}
        aria-activedescendant={open ? `${listboxId}-${activeIndex}` : undefined}
        suppressContentEditableWarning
        data-placeholder={placeholder}
        onInput={refreshMentionQuery}
        onBlur={() => setMentionQuery(null)}
        onKeyDown={(e) => {
          if (disabledReason) {
            if (e.key === "Enter") e.preventDefault();
            return;
          }
          if (open) {
            if (e.key === "ArrowDown" || e.key === "ArrowUp") {
              e.preventDefault();
              const step = e.key === "ArrowDown" ? 1 : -1;
              setActiveIndex((i) => (i + step + suggestions.length) % suggestions.length);
              return;
            }
            if (e.key === "Enter" || e.key === "Tab") {
              e.preventDefault();
              insertMention(suggestions[activeIndex] ?? suggestions[0]!);
              return;
            }
            if (e.key === "Escape") {
              e.preventDefault();
              setMentionQuery(null);
              return;
            }
          }
          // Enter sends; Shift+Enter inserts a newline (only when live). On the phone Return
          // inserts a new line and the button sends.
          if (!phone && onSend && !disabledReason && e.key === "Enter" && !e.shiftKey) {
            e.preventDefault();
            void submit();
          }
        }}
        className={cn(
          "min-h-[44px] rounded-bubble border border-border-strong bg-surface-inset px-3.5 py-[11px]",
          "whitespace-pre-wrap text-[15px] text-text-read outline-none",
          phone && "max-h-[40vh] min-w-0 flex-1 overflow-y-auto rounded-[22px] text-[16px]",
          "focus:border-[color:var(--lens-focus-halo)]",
          "empty:before:text-text-faint empty:before:content-[attr(data-placeholder)]",
          disabledReason && "cursor-not-allowed opacity-60",
        )}
      />
      {phone && (
        <button
          type="submit"
          aria-label="Send"
          disabled={!onSend || sending || !!disabledReason}
          title={disabledReason}
          className={cn(
            "grid h-11 w-11 shrink-0 place-items-center rounded-full border border-white/[0.08] bg-bg-tertiary",
            "text-text-normal outline-none transition-colors hover:bg-bg-hover focus-visible:ring-2 focus-visible:ring-white/20",
            "disabled:cursor-not-allowed disabled:opacity-50",
          )}
        >
          <ArrowUp aria-hidden="true" size={20} strokeWidth={2} />
        </button>
      )}
      </div>
      {!phone && (
      <div className="mt-2 flex justify-end">
        <button
          type="submit"
          disabled={!onSend || sending || !!disabledReason}
          title={disabledReason}
          className={cn(
            "rounded-pill border border-border-subtle bg-[color:var(--lens-fill-active)] px-4 py-[7px]",
            "text-[13px] font-semibold text-text-normal outline-none transition-colors",
            "hover:border-[color:var(--lens-focus-halo)] hover:bg-bg-hover",
            "focus-visible:ring-2 focus-visible:ring-white/20",
            "disabled:cursor-not-allowed disabled:opacity-50",
          )}
        >
          {sending ? "Sending…" : "Send"}
        </button>
      </div>
      )}
    </form>
  );
}
