// T-1205: system / notification rows and raw `<nexus-batch>` wrappers never render as the
// operator's own message. `fromSelf: true` is the only Gateway mark for "mine"; a notification
// (fromKind "notification", e.g. nexus or peer.delivery.failure) or a batch envelope is a system row
// even when its `from` happens to equal the operator's display name.
import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { historyRowsToPaneMessages, type GatewayHistoryRow } from "./messageHistory";
import { Thread } from "./Thread";

const you = { who: "Owner", glyph: "E" };

const BATCH_BODY = [
  '<nexus-batch dms="2" thread="1" total="3" receiver="vector">',
  '  <nexus from="triage" kind="agent" scope="dm" id="m_a" target="dm:vector" receiver="vector">Orbit owns the mock-ups.</nexus>',
  '  <nexus from="prism" kind="agent" scope="dm" id="m_b" target="dm:vector" receiver="vector">Sign-in diff reviewed.</nexus>',
  '  <nexus from="orbit" kind="agent" scope="thread" id="m_c" target="thread:design" receiver="vector" thread="design">Round one is ready.</nexus>',
  "</nexus-batch>",
].join("\n");

const rows: GatewayHistoryRow[] = [
  { messageId: "m1", from: "Owner", fromKind: "human", fromSelf: true, body: "Can you take the phone layout?", when: 1 },
  { messageId: "m2", from: "vector", fromKind: "agent", body: "On it.", when: 2 },
  { messageId: "m3", from: "Owner", fromKind: "human", body: BATCH_BODY, when: 3 },
  { messageId: "m4", from: "nexus", fromKind: "notification", body: "vector restarted", when: 4 },
  { messageId: "m5", from: "Owner", fromKind: "notification", body: "Not delivered to falcon on box2", when: 5 },
  { messageId: "m6", from: "peer.delivery.failure", fromKind: "notification", fromSelf: true, body: "link down", when: 6 },
];

describe("history mapping", () => {
  it("marks fromSelf rows as the operator's own", () => {
    const [mine] = historyRowsToPaneMessages(rows.slice(0, 1), you);
    expect(mine).toMatchObject({ isYou: true, chip: "you" });
  });

  it("never marks a notification row as the operator's own, even with a matching name or fromSelf", () => {
    const mapped = historyRowsToPaneMessages(rows, you);
    for (const id of ["m4", "m5", "m6"]) {
      const row = mapped.find((m) => m.id === id)!;
      expect(row.isYou).toBeFalsy();
      expect(row.chip).toBe("notification");
      expect(row.system?.kind).toBe("notification");
    }
  });

  it("turns a raw <nexus-batch> into one system row with each message under its real sender", () => {
    const mapped = historyRowsToPaneMessages(rows, you);
    const batch = mapped.find((m) => m.id === "m3")!;
    expect(batch.isYou).toBeFalsy();
    expect(batch.system?.kind).toBe("batch");
    expect(batch.system?.items.map((i) => [i.who, i.body])).toEqual([
      ["triage", "Orbit owns the mock-ups."],
      ["prism", "Sign-in diff reviewed."],
      ["orbit", "Round one is ready."],
    ]);
    // The raw envelope text is never the rendered body.
    expect(JSON.stringify(batch.blocks)).not.toContain("<nexus");
  });
});

describe("Thread rendering (phone bubbles)", () => {
  it("renders only fromSelf rows as the operator bubble; system rows stay dashed system rows", () => {
    render(<Thread items={historyRowsToPaneMessages(rows, you)} layout="bubbles" />);
    const log = screen.getByRole("log");
    const bubbles = log.querySelectorAll("[data-self-bubble]");
    expect(bubbles).toHaveLength(1);
    expect(bubbles[0]).toHaveTextContent("Can you take the phone layout?");
    const systemRows = log.querySelectorAll("[data-system-row]");
    expect(systemRows).toHaveLength(4);
    for (const row of systemRows) expect(row.closest("[data-self-bubble]")).toBeNull();
    expect(log).not.toHaveTextContent("<nexus-batch");
  });

  it("opens a batch row to list each message under its real sender", () => {
    render(<Thread items={historyRowsToPaneMessages(rows, you)} layout="bubbles" />);
    const toggle = screen.getByRole("button", { name: /3 messages delivered together/i });
    fireEvent.click(toggle);
    const region = screen.getByRole("list", { name: /3 messages delivered together/i });
    expect(within(region).getAllByRole("listitem").map((li) => li.getAttribute("data-sender"))).toEqual([
      "triage",
      "prism",
      "orbit",
    ]);
  });

  it("keeps desktop rows free of the raw envelope too", () => {
    render(<Thread items={historyRowsToPaneMessages(rows, you)} />);
    const log = screen.getByRole("log");
    expect(log).not.toHaveTextContent("<nexus-batch");
    expect(log.querySelectorAll("[data-system-row]")).toHaveLength(4);
  });
});
