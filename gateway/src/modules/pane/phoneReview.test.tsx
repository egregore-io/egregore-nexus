import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { acpToAguiEvents, newBracket } from "@server/agui/mapAgentUpdate";
import { newConversationState, reduceAguiEvents } from "./aguiConversation";
import { Composer } from "./Composer";
import { historyRowsToPaneMessages } from "./messageHistory";
import { Thread } from "./Thread";

const you = { who: "Owner", glyph: "E" };

describe("phone review controls", () => {
  it("sends phone Return as a newline, not as joined words", () => {
    const onSend = vi.fn();
    render(<Composer phone label="Message" placeholder="Message" onSend={onSend} />);
    const editor = screen.getByRole("textbox", { name: "Message" });
    editor.textContent = "First line";
    expect(fireEvent.keyDown(editor, { key: "Enter" })).toBe(true);
    // jsdom doesn't implement Enter's default contenteditable editing action.
    const nextLine = document.createElement("div");
    nextLine.textContent = "Second line";
    editor.append(nextLine);
    fireEvent.input(editor);
    fireEvent.click(screen.getByRole("button", { name: "Send" }));
    expect(onSend).toHaveBeenCalledExactlyOnceWith("First line\nSecond line");
  });

  it("shows a real agent-session bus input as one expandable system row", () => {
    const text = [
      '<nexus-batch dms="1" thread="1" total="2" receiver="s_orbit">',
      '  <nexus from="triage" kind="agent" scope="dm" id="m_a" target="dm:s_orbit" receiver="s_orbit">Mock-ups approved.</nexus>',
      '  <nexus from="prism" kind="agent" scope="thread" id="m_b" target="thread:design" receiver="s_orbit" thread="design">Review ready.</nexus>',
      "</nexus-batch>",
    ].join("\n");
    const { events } = acpToAguiEvents({
      type: "agent.update", sessionId: "s_orbit", kind: "user_input",
      data: { text, source: "bus", sourceLane: "message.created", clientMessageId: "bus:m_a,m_b", messageIds: ["m_a", "m_b"], counts: { dms: 1, thread: 1, total: 2 } },
    }, newBracket());
    const state = events.reduce((s, event) => reduceAguiEvents(s, event), newConversationState());
    render(<Thread items={state.messages} layout="bubbles" />);
    const log = screen.getByRole("log");
    expect({
      selfBubble: Boolean(log.querySelector("[data-self-bubble]")),
      batchRow: screen.queryByRole("button", { name: /2 messages delivered together/i }) !== null,
      rawWrapper: log.textContent?.includes("<nexus-batch"),
    }).toEqual({ selfBubble: false, batchRow: true, rawWrapper: false });
  });

  it("preserves a normal history message that starts by quoting an opening tag", () => {
    const body = "<nexus-batch> is the opening tag in this example.";
    const rows = historyRowsToPaneMessages([
      { messageId: "m_doc", from: "Owner", fromKind: "human", fromSelf: true, body, when: 1 },
    ], you);
    render(<Thread items={rows} layout="bubbles" />);
    expect(screen.getByRole("log")).toHaveTextContent(body);
  });

  it("does not call an agent with the operator's display name 'you'", () => {
    const [row] = historyRowsToPaneMessages([
      { messageId: "m_agent", from: "Owner", fromKind: "agent", body: "Reviewed the draft.", when: 1 },
    ], you);
    expect({ chip: row?.chip, isYou: Boolean(row?.isYou) }).toEqual({ chip: "agent", isYou: false });
  });
});
