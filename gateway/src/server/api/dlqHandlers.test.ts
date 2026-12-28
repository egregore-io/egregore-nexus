// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { deleteDlqDismiss, getDlqList, postDlqRetry } from "./handlers.js";

describe("DLQ API handlers", () => {
  it("forwards ?for= as wire field `for` (matching DlqListRequest) plus since/limit", async () => {
    const submit = vi.fn(async () => ({ items: [] }));
    const deps = { commands: { submit } } as never;
    const caller = { kind: "operator", name: "owner" } as never;
    const req = {
      query: { for: "rover", since: "2026-12-21T00:00:00Z", limit: "25" },
      caller,
    } as never;

    await getDlqList({ deps, req, params: {} } as never);
    expect(submit).toHaveBeenCalledWith(
      "admin.dlq.list",
      { for: "rover", since: "2026-12-21T00:00:00Z", limit: 25 },
      caller,
    );
  });

  it("forwards POST /dlq/:inFlightId/retry and DELETE /dlq/:inFlightId", async () => {
    const submit = vi.fn(async () => ({ count: 1 }));
    const deps = { commands: { submit } } as never;
    const caller = { kind: "operator", name: "owner" } as never;
    const req = { query: {}, caller } as never;

    await postDlqRetry({ deps, req, params: { inFlightId: "dlq_cmd_1" } } as never);
    expect(submit).toHaveBeenNthCalledWith(
      1,
      "admin.dlq.requeue",
      { inFlightId: "dlq_cmd_1" },
      caller,
    );

    await deleteDlqDismiss({ deps, req, params: { inFlightId: "dlq_cmd_1" } } as never);
    expect(submit).toHaveBeenNthCalledWith(
      2,
      "admin.dlq.purge",
      { inFlightId: "dlq_cmd_1", yes: true },
      caller,
    );
  });
});
