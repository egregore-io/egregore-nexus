// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { observeScoped } from "../../server/httpApi/agui.observe";
import { getGatewayStore } from "@server/store/client";
export * from "../../server/httpApi/agui.observe";

export const Route = createFileRoute("/api/agui/observe")({
  server: {
    handlers: {
      GET: ({ request }) => observeScoped(request, { canonicalDb: getGatewayStore }),
    },
  },
});
