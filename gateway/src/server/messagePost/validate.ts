import { GatewayError } from "@server/api/http";
import type { SendRequest } from "@shared/types";

export const EMPTY_MESSAGE_BODY = "message body must not be empty";

export function hasMessageBody(body: string): boolean {
  return body.trim().length > 0;
}

/** Bounded opaque correlation token, deliberately separate from the retry key. */
export function isClientMessageId(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && value.length <= 128
    && !/[^A-Za-z0-9._:-]/.test(value);
}

export function assertMessageBody(body: string): void {
  if (!hasMessageBody(body)) {
    throw new GatewayError(400, EMPTY_MESSAGE_BODY);
  }
}

export function assertSendRequestBody(req: SendRequest): void {
  assertMessageBody(req.body);
}
