// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleConversationSteerPost } from "../../server/httpApi/conversation.steer";
export * from "../../server/httpApi/conversation.steer";

export const Route = createFileRoute("/api/conversation/steer")({
  server: {
    handlers: {
      POST: ({ request }) => handleConversationSteerPost(request),
    },
  },
});
