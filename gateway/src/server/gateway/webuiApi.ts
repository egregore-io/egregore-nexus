import { handleConversationLogsRequest } from "../httpApi/conversation.logs";
import { handleConversationCompactPost } from "../httpApi/conversation.compact";
import { handleConversationSendNowPost } from "../command/sendNow";
import { handleConversationInterruptPost } from "../httpApi/conversation.interrupt";
import { handleConversationPromptRequest } from "../httpApi/conversation.prompt";
import { handleConversationSteerPost } from "../httpApi/conversation.steer";
import { handleLoginRequest } from "../httpApi/login";
import { handleProjectsAssignRequest } from "../httpApi/projects.assign";
import { handleProjectsRequest } from "../httpApi/projects";

const WEBUI_API_PATHS = new Set([
  "/api/login",
  "/api/conversation/prompt",
  "/api/conversation/steer",
  "/api/conversation/compact",
  "/api/conversation/send_now",
  "/api/conversation/interrupt",
  "/api/conversation/logs",
  "/api/projects",
  "/api/projects/assign",
]);

export function isWebuiApiPath(pathname: string): boolean {
  return WEBUI_API_PATHS.has(pathname);
}

/**
 * Serves the small compatibility surface used by the separately-built WebUI.
 * All handlers remain Gateway-owned; the browser never reaches daemon IPC or
 * either transport store directly.
 */
export async function dispatchWebuiApi(request: Request): Promise<Response> {
  switch (new URL(request.url).pathname) {
    case "/api/login": return handleLoginRequest(request);
    case "/api/conversation/prompt": return handleConversationPromptRequest(request);
    case "/api/conversation/steer": return handleConversationSteerPost(request);
    case "/api/conversation/compact": return handleConversationCompactPost(request);
    case "/api/conversation/send_now": return handleConversationSendNowPost(request);
    case "/api/conversation/interrupt": return handleConversationInterruptPost(request);
    case "/api/conversation/logs": return handleConversationLogsRequest(request);
    case "/api/projects": return handleProjectsRequest(request);
    case "/api/projects/assign": return handleProjectsAssignRequest(request);
    default:
      return new Response(JSON.stringify({ error: { code: "not_found", message: "not found" } }), {
        status: 404,
        headers: { "content-type": "application/json" },
      });
  }
}
