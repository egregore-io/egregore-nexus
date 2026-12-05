// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { dispatchVersionedApi } from "../../../server/httpApi/v1/$";
export * from "../../../server/httpApi/v1/$";

export const Route = createFileRoute("/api/v1/$")({
  server: {
    handlers: {
      GET: ({ request }) => dispatchVersionedApi(request),
      POST: ({ request }) => dispatchVersionedApi(request),
      PUT: ({ request }) => dispatchVersionedApi(request),
      PATCH: ({ request }) => dispatchVersionedApi(request),
      DELETE: ({ request }) => dispatchVersionedApi(request),
    },
  },
});
