/** Matches the leading direct-session command using the daemon slash parser's Unicode whitespace. */
export function isModelSwitchText(text: unknown): text is string {
  return typeof text === "string" && /^\p{White_Space}*\/model(?:\p{White_Space}|$)/u.test(text);
}
