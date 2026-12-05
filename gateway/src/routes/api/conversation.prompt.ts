// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleConversationPromptRequest } from "../../server/httpApi/conversation.prompt";
export * from "../../server/httpApi/conversation.prompt";

export const Route = createFileRoute("/api/conversation/prompt")({
  server: {
    handlers: {
      GET: ({ request }) => handleConversationPromptRequest(request),
      POST: ({ request }) => handleConversationPromptRequest(request),
      PATCH: ({ request }) => handleConversationPromptRequest(request),
    },
  },
});
