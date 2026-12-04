// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleProjectsAssignRequest } from "../../server/httpApi/projects.assign";
export * from "../../server/httpApi/projects.assign";

export const Route = createFileRoute("/api/projects/assign")({
  server: {
    handlers: {
      POST: ({ request }) => handleProjectsAssignRequest(request),
    },
  },
});
