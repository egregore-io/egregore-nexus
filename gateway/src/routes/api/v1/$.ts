// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { dispatchApi } from "../../../server/httpApi/v1/$";
export * from "../../../server/httpApi/v1/$";

export const Route = createFileRoute("/api/v1/$")({
  server: {
    handlers: {
      GET: ({ request }) => dispatchApi(request),
      POST: ({ request }) => dispatchApi(request),
      PUT: ({ request }) => dispatchApi(request),
      PATCH: ({ request }) => dispatchApi(request),
      DELETE: ({ request }) => dispatchApi(request),
    },
  },
});
