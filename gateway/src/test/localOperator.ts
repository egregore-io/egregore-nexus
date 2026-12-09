// Test support: the local operator as Lens and the CLI are since T-1108 Part B. They hold the
// daemon's per-boot `nx_op_` token (daemon IPC) and send it as `x-nexus-operator-token` on direct
// loopback. Fixtures written before Part B relied on the ambient loopback operator, which Part B
// removed; they use this instead, so their assertions still exercise the boundary they were
// written for rather than failing at authentication.
import { hasExplicitCredential, hasForwardedProxyHeaders } from "@server/auth/requestIdentity";
import { isLocalOperatorWebAuthMode, webAuthModeFromEnv, type WebAuthMode } from "@server/auth/webAuthMode";

export const TEST_LOCAL_OPERATOR_TOKEN = "nx_op_test_local_operator";

/** `makeDispatch` deps that accept the test operator token on a direct loopback socket. */
export const testLocalOperatorDeps = {
  remoteAddress: "127.0.0.1",
  verifyLocalOperatorToken: async (token: string) => token === TEST_LOCAL_OPERATOR_TOKEN,
};

/**
 * Wrap a dispatch so a loopback request that carries no credential of its own is sent by the
 * local operator. Requests with an explicit credential (bearer, cookie, device or peer token) or
 * proxy headers, and peer-authorized calls (a second argument), pass through untouched, so tests
 * of forged, foreign or peer callers are unchanged.
 */
export function asLocalOperator<A extends unknown[]>(
  dispatch: (request: Request, ...rest: A) => Promise<Response>,
): (request: Request, ...rest: A) => Promise<Response> {
  return async (request: Request, ...rest: A) => {
    const host = new URL(request.url).hostname;
    const loopback = host === "127.0.0.1" || host === "localhost" || host === "[::1]";
    if (
      !loopback ||
      rest.some((arg) => arg !== undefined) ||
      hasExplicitCredential(request) ||
      hasForwardedProxyHeaders(request.headers)
    ) {
      return dispatch(request, ...rest);
    }
    return dispatch(withLocalOperatorToken(request), ...rest);
  };
}

function withLocalOperatorToken(request: Request): Request {
  const headers = new Headers(request.headers);
  headers.set("x-nexus-operator-token", TEST_LOCAL_OPERATOR_TOKEN);
  return new Request(request, { headers });
}

/**
 * The same for a route handler called directly as `handler(request, deps)`: in local-operator
 * mode the request is sent by the local operator (unless it carries its own credential) and the
 * deps accept the test token. Remote mode has no local operator, so it passes through untouched.
 */
export function asLocalOperatorHandler<H extends (request: Request, deps?: never) => Promise<Response>>(
  handler: H,
): H {
  return ((request: Request, deps?: { authMode?: WebAuthMode; env?: Record<string, string | undefined> }) => {
    const mode = deps?.authMode ?? webAuthModeFromEnv(deps?.env ?? process.env);
    if (!isLocalOperatorWebAuthMode(mode)) return handler(request, deps as never);
    return asLocalOperator((req: Request) =>
      handler(req, {
        verifyLocalOperatorToken: testLocalOperatorDeps.verifyLocalOperatorToken,
        ...deps,
      } as never),
    )(request);
  }) as H;
}
