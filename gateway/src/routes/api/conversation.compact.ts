// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleConversationCompactPost } from "../../server/httpApi/conversation.compact";
export * from "../../server/httpApi/conversation.compact";

export const Route = createFileRoute("/api/conversation/compact")({
  server: {
    handlers: {
      POST: ({ request }) => handleConversationCompactPost(request),
    },
  },
});
