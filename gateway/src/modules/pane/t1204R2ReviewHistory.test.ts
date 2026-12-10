import { describe, expect, it } from "vitest";

import { editorText } from "./Composer";
import { historyRowsToPaneMessages as postHistory } from "./messageHistory";

const you = { who: "Earl", glyph: "E" };

describe("T-1204 r2 review: the shared history classification rules", () => {
  it("keeps a complete but unattributed message example as text, not a system batch", () => {
    const body = '<nexus-batch>\n<nexus kind="agent">An unattributed example.</nexus>\n</nexus-batch>';
    const [row] = postHistory([
      { messageId: "m_example", from: "Earl", fromKind: "human", fromSelf: true, body, when: 1 },
    ], you);
    expect(row?.system).toBeUndefined();
    expect(row?.blocks).toEqual([{ b: "p", runs: [{ t: "text", v: body }] }]);
  });

  it("T-1204 r3 review: keeps the full example when an attributed entry is followed by a bare entry", () => {
    const body = '<nexus-batch>\n<nexus from="bob">One attributed line.</nexus>\n<nexus>Keep this ordinary example line.</nexus>\n</nexus-batch>';
    const [row] = postHistory([
      { messageId: "m_mixed_example", from: "Earl", fromKind: "human", fromSelf: true, body, when: 1 },
    ], you);
    expect(row?.system).toBeUndefined();
    expect(row?.blocks).toEqual([{ b: "p", runs: [{ t: "text", v: body }] }]);
  });

  it("preserves a visible break after a block followed by a mention and another line", () => {
    const editor = document.createElement("div");
    const block = document.createElement("div");
    block.textContent = "First line";
    editor.append(block, "@bob", document.createElement("br"), "Tail");
    expect(editorText(editor)).toBe("First line\n@bob\nTail");
  });
});
