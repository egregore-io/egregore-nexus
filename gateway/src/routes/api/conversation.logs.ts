// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleConversationLogsRequest } from "../../server/httpApi/conversation.logs";
export * from "../../server/httpApi/conversation.logs";

export const Route = createFileRoute("/api/conversation/logs")({
  server: {
    handlers: {
      GET: ({ request }) => handleConversationLogsRequest(request),
      POST: ({ request }) => handleConversationLogsRequest(request),
    },
  },
});
