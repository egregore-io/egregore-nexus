// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleLoginRequest } from "../../server/httpApi/login";
export * from "../../server/httpApi/login";

export const Route = createFileRoute("/api/login")({
  server: {
    handlers: {
      GET: ({ request }) => handleLoginRequest(request),
      POST: ({ request }) => handleLoginRequest(request),
    },
  },
});
