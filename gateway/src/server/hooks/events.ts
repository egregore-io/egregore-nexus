/** Canonical hook event registry shared by manifest validation and capability reporting. */
export const HOOK_EVENTS = Object.freeze([
  "before_send",
  "after_receipt",
  "before_auto_reply",
  "tool_calls",
] as const);
