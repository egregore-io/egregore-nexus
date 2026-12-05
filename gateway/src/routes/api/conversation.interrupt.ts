// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleConversationInterruptPost } from "../../server/httpApi/conversation.interrupt";
export * from "../../server/httpApi/conversation.interrupt";

export const Route = createFileRoute("/api/conversation/interrupt")({
  server: {
    handlers: {
      POST: ({ request }) => handleConversationInterruptPost(request),
    },
  },
});
