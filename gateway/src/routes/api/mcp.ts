// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { dispatchNetworkMcp } from "../../server/httpApi/mcp";
export * from "../../server/httpApi/mcp";

export const Route = createFileRoute("/api/mcp")({
  server: {
    handlers: {
      POST: ({ request }) => dispatchNetworkMcp(request),
    },
  },
});
