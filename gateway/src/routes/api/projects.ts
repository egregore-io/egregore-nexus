// UI framework adapter; request dispatch remains shared with the headless Gateway.
import { createFileRoute } from "@tanstack/react-router";
import { handleProjectsRequest } from "../../server/httpApi/projects";
export * from "../../server/httpApi/projects";

export const Route = createFileRoute("/api/projects")({
  server: {
    handlers: {
      GET: ({ request }) => handleProjectsRequest(request),
      POST: ({ request }) => handleProjectsRequest(request),
      DELETE: ({ request }) => handleProjectsRequest(request),
    },
  },
});
