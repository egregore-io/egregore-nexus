import { describe, expect, it } from "vitest";

import { editorText } from "./Composer";
import { historyRowsToPaneMessages as postHistory } from "./messageHistory";

const you = { who: "Owner", glyph: "E" };

describe("the shared history classification rules", () => {
  it("keeps a complete but unattributed message example as text, not a system batch", () => {
    const body = '<nexus-batch>\n<nexus kind="agent">An unattributed example.</nexus>\n</nexus-batch>';
    const [row] = postHistory([
      { messageId: "m_example", from: "Owner", fromKind: "human", fromSelf: true, body, when: 1 },
    ], you);
    expect(row?.system).toBeUndefined();
    expect(row?.blocks).toEqual([{ b: "p", runs: [{ t: "text", v: body }] }]);
  });

  it("keeps the full example when an attributed entry is followed by a bare entry", () => {
    const body = '<nexus-batch>\n<nexus from="bravo">One attributed line.</nexus>\n<nexus>Keep this ordinary example line.</nexus>\n</nexus-batch>';
    const [row] = postHistory([
      { messageId: "m_mixed_example", from: "Owner", fromKind: "human", fromSelf: true, body, when: 1 },
    ], you);
    expect(row?.system).toBeUndefined();
    expect(row?.blocks).toEqual([{ b: "p", runs: [{ t: "text", v: body }] }]);
  });

  it("preserves a visible break after a block followed by a mention and another line", () => {
    const editor = document.createElement("div");
    const block = document.createElement("div");
    block.textContent = "First line";
    editor.append(block, "@bravo", document.createElement("br"), "Tail");
    expect(editorText(editor)).toBe("First line\n@bravo\nTail");
  });
});
