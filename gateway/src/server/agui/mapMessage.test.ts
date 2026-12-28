// Tests for `messageToAguiEvents` (committed message → Lane A text message).
// Relocated from `map.test.ts`.
import { describe, it, expect } from "vitest";
import { messageToAguiEvents } from "@server/agui/mapMessage";
import type { Message } from "@shared/types";

function msg(over: Partial<Message> = {}): Message {
  return {
    id: "m_1",
    project: "p",
    from: "ben",
    scope: "thread",
    body: "shipped it",
    provenance: "agent",
    createdAt: 1,
    ...over,
  } as Message;
}

describe("messageToAguiEvents (committed message → Lane A text message)", () => {
  it("emits START(assistant)/CONTENT/END keyed by the message id", () => {
    const ev = messageToAguiEvents(msg(), "alpha");
    expect(ev.map((e) => e.type)).toEqual([
      "TEXT_MESSAGE_START",
      "TEXT_MESSAGE_CONTENT",
      "TEXT_MESSAGE_END",
    ]);
    expect(ev[0]).toMatchObject({ messageId: "m_1", role: "assistant" });
    expect(ev[1]).toMatchObject({ messageId: "m_1", delta: "shipped it" });
    expect(ev[2]).toMatchObject({ messageId: "m_1" });
  });

  it("carries the committed sender as `name` for provenance (non-self)", () => {
    const ev = messageToAguiEvents(msg({ from: "hermes" }), "alpha");
    expect(ev[0]).toMatchObject({ role: "assistant", name: "hermes" });
  });

  it("carries a non-self human sender kind with the live message", () => {
    const ev = messageToAguiEvents(
      msg({
        from: "other-browser-user",
        provenance: { from: "other-browser-user", kind: "human" },
      } as Partial<Message>),
      "alpha",
    );
    expect(ev[0]).toMatchObject({
      role: "assistant",
      name: "other-browser-user",
      kind: "human",
    });
  });

  it("uses role 'user' (and no foreign name) when the author is the watcher", () => {
    const ev = messageToAguiEvents(msg({ from: "alpha" }), "alpha");
    expect(ev[0]).toMatchObject({ role: "user" });
    expect((ev[0] as Record<string, unknown>).name).toBeUndefined();
  });

  it("renders nothing for an empty body", () => {
    expect(messageToAguiEvents(msg({ body: "  " }), "alpha")).toEqual([]);
  });

  it("extracts stepNumber, stepId, and turnId from top-level fields or metadata/_nexus/metadataJson", () => {
    const fromTop = messageToAguiEvents(
      msg({ stepNumber: 12, stepId: "st_top", turnId: "t_top" } as Partial<Message>),
      "alpha",
    );
    expect(fromTop[0]).toMatchObject({ stepNumber: 12, stepId: "st_top", turnId: "t_top" });

    const fromNestedMeta = messageToAguiEvents(
      msg({
        metadata: { _nexus: { stepNumber: 34, stepId: "st_nested", turnId: "t_nested" } },
      } as Partial<Message>),
      "alpha",
    );
    expect(fromNestedMeta[0]).toMatchObject({
      stepNumber: 34,
      stepId: "st_nested",
      turnId: "t_nested",
    });

    const fromMetadataJson = messageToAguiEvents(
      msg({
        metadata_json: JSON.stringify({ _nexus: { step_number: 56, step_id: "st_json", turn_id: "t_json" } }),
      } as Partial<Message>),
      "alpha",
    );
    expect(fromMetadataJson[0]).toMatchObject({
      stepNumber: 56,
      stepId: "st_json",
      turnId: "t_json",
    });
  });
});
