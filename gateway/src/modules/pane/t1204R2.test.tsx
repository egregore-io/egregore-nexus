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
  it("escapes < in prose but never inside code spans or fenced blocks", async () => {
    const { escapeTagsOutsideCode } = await import("./Thread");
    expect(escapeTagsOutsideCode("a <b> `c<d>` x")).toBe("a \\<b> `c<d>` x");
    expect(escapeTagsOutsideCode("```\n<x>\n```\n<y>")).toBe("```\n<x>\n```\n\\<y>");
  });
});
