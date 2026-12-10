// T-1204 r2: design points behind the source review that its controls do not pin down.
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { acpToAguiEvents, newBracket } from "@server/agui/mapAgentUpdate";

import { newConversationState, reduceAguiEvents } from "./aguiConversation";
import { permissionChoices } from "./liveData";
import { historyRowsToPaneMessages } from "./messageHistory";
import { Thread } from "./Thread";

const you = { who: "Earl", glyph: "E" };

describe("T-1204 r2", () => {
  it("Allow and Deny are one-time answers; a permanent allow is used only when it is the only one, and flagged", () => {
    expect(permissionChoices([
      { optionId: "always", kind: "allow_always" },
      { optionId: "once", kind: "allow_once" },
      { optionId: "never", kind: "reject_always" },
      { optionId: "no", kind: "reject_once" },
    ])).toEqual({ allowOptionId: "once", denyOptionId: "no" });
    expect(permissionChoices([
      { optionId: "always", kind: "allow_always" },
      { optionId: "no", kind: "reject_once" },
    ])).toEqual({ allowOptionId: "always", allowAlways: true, denyOptionId: "no" });
    expect(permissionChoices([{ optionId: "no", kind: "reject_once" }])).toEqual({ denyOptionId: "no" });
    // r3: a permanent reject is used only when it is the only reject option, and flagged.
    expect(permissionChoices([
      { optionId: "once", kind: "allow_once" },
      { optionId: "never", kind: "reject_always" },
    ])).toEqual({ allowOptionId: "once", denyOptionId: "never", denyAlways: true });
  });

  it("an agent-session bus batch is a system row in the desktop rows layout too", () => {
    const text = [
      '<nexus-batch dms="1" thread="0" total="1" receiver="s_orin">',
      '  <nexus from="trisha" kind="agent" scope="dm" id="m_a">Mock-ups approved.</nexus>',
      "</nexus-batch>",
    ].join("\n");
    const { events } = acpToAguiEvents({
      type: "agent.update", sessionId: "s_orin", kind: "user_input",
      data: { text, source: "bus", name: "Earl", kind: "human", clientMessageId: "bus:m_a" },
    }, newBracket());
    const state = events.reduce((s, event) => reduceAguiEvents(s, event), newConversationState());
    render(<Thread items={state.messages} />);
    const log = screen.getByRole("log");
    expect(log.querySelectorAll("[data-system-row='batch']")).toHaveLength(1);
    expect(state.messages.some((m) => m.isYou)).toBe(false);
  });

  it("an explicit fromSelf:false is not the operator, even with the same name", () => {
    const [row] = historyRowsToPaneMessages([
      { messageId: "m1", from: "Earl", fromKind: "human", fromSelf: false, body: "hi", when: 1 },
    ], you);
    expect(row?.isYou).toBeFalsy();
  });
});

describe("T-1204 r2: literal tags in prose", () => {
  function renderMarkdown(body: string) {
    render(<Thread items={[{
      id: "markdown",
      who: "agent",
      glyph: "A",
      chip: "agent",
      blocks: [{ b: "p", runs: [{ t: "text", v: body }] }],
    }]} />);
  }

  it("shows a literal tag in prose and leaves code spans and fenced blocks as code", () => {
    renderMarkdown("a <b> `c<d>` x\n\n```\n<x>\n```\n\n<y> after");
    const log = screen.getByRole("log");
    expect(log).toHaveTextContent("a <b>");
    expect(log.querySelector("code")).toHaveTextContent("c<d>");
    expect(log.querySelector("pre")).toHaveTextContent("<x>");
    expect(log).toHaveTextContent("<y> after");
  });

  it("preserves valid angle-delimited Markdown link destinations", () => {
    renderMarkdown("[Guide](<https://example.com/guide>)");
    // Streamdown's link safety renders every Markdown link as a "Guide" control (a button that
    // confirms before opening), not an <a href>; that is the base 3cd4b54e rendering too. The link
    // is preserved when that control is there and no raw Markdown leaks into the text.
    expect(screen.getByRole("button", { name: "Guide" })).toBeInTheDocument();
    expect(screen.getByRole("log")).not.toHaveTextContent("](");
    expect(screen.getByRole("log")).not.toHaveTextContent("example.com");
  });

  it("preserves a literal prose tag after a valid indented closing fence", () => {
    const prose = "<nexus-batch> stays visible after the fence.";
    renderMarkdown(["```", "<inside>", "  ```", "", prose].join("\n"));
    const log = screen.getByRole("log");
    expect(log.querySelector("pre")).toHaveTextContent("<inside>");
    expect(log).toHaveTextContent(prose);
  });

  it("T-1204 r3 review: a line with a prose tag does not turn the next Markdown link into plain text", () => {
    renderMarkdown("<nexus-batch>\n[Guide](<https://example.com/guide>)");
    expect(screen.getByRole("log")).toHaveTextContent("<nexus-batch>");
    expect(screen.getByRole("button", { name: "Guide" })).toBeInTheDocument();
  });
});

describe("T-1204 r4: a literal tag line never changes how later lines parse", () => {
  function renderMarkdown(body: string) {
    render(<Thread items={[{
      id: "markdown",
      who: "agent",
      glyph: "A",
      chip: "agent",
      blocks: [{ b: "p", runs: [{ t: "text", v: body }] }],
    }]} />);
  }

  it("keeps fenced code (with an indented closing fence) byte-for-byte and parses what follows", () => {
    renderMarkdown(["```", "<inside>", "[x](y)", "  ```", "<nexus-batch>", "[Guide](<https://example.com/guide>)"].join("\n"));
    const log = screen.getByRole("log");
    // Code lines render as separate line spans: check each line is in the block, untouched.
    expect(log.querySelector("pre")).toHaveTextContent("<inside>");
    expect(log.querySelector("pre")).toHaveTextContent("[x](y)");
    expect(log).toHaveTextContent("<nexus-batch>");
    expect(screen.getByRole("button", { name: "Guide" })).toBeInTheDocument();
  });

  it("leaves an autolink at the start of a line as a link", () => {
    renderMarkdown("<https://example.com/guide>\nnext line");
    expect(screen.getByRole("button", { name: /example\.com/ })).toBeInTheDocument();
    expect(screen.getByRole("log")).toHaveTextContent("next line");
  });

  it("preserves a tag inside an inline code span that wraps to a second line", () => {
    renderMarkdown("Example: `first line\n<nexus-batch>`");
    expect(screen.getByRole("log").querySelector("code")?.textContent).toBe("first line <nexus-batch>");
  });

  it("does not let a literal tag in a Markdown quote swallow the next quoted link", () => {
    renderMarkdown("> <nexus-batch>\n> [Guide](<https://example.com/guide>)");
    const quote = screen.getByRole("log").querySelector("blockquote");
    expect(quote).toHaveTextContent("<nexus-batch>");
    expect(screen.getByRole("button", { name: "Guide" })).toBeInTheDocument();
  });
});
