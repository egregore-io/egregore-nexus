// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { dispatchApiV1 } from "../../../server/httpApi/v1/$";
export * from "../../../server/httpApi/v1/$";

export const Route = createFileRoute("/api/v1/$")({
  server: {
    handlers: {
      GET: ({ request }) => dispatchApiV1(request),
      POST: ({ request }) => dispatchApiV1(request),
      PUT: ({ request }) => dispatchApiV1(request),
      PATCH: ({ request }) => dispatchApiV1(request),
      DELETE: ({ request }) => dispatchApiV1(request),
    },
  },
});
