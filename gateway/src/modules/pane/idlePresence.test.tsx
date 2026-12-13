// T-1204: idle is its own presence on the phone roster (hollow green ring), not folded into online.
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { PresenceDot } from "@shared/ui";

import { memberPresence, normalizePresence } from "./remoteMember";

describe("idle presence", () => {
  it("keeps idle distinct for member rows while the shared present/offline split is unchanged", () => {
    expect(["idle", " IDLE ", "online", "active", "busy", "offline", "unreachable"].map(memberPresence))
      .toEqual(["idle", "idle", "online", "online", "busy", "offline", "unreachable"]);
    // The desktop helper still folds idle into present (online).
    expect(normalizePresence("idle")).toBe("online");
  });

  it("labels the idle dot as Idle", () => {
    render(<PresenceDot presence="idle" />);
    expect(screen.getByRole("img", { name: "Idle" })).toBeInTheDocument();
  });
});
