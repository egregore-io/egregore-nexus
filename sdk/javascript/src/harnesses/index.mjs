/** Data-driven tool-role vocabulary per agent program. No program-specific behavior here. */

import { readFileSync } from 'node:fs';

export const DEFAULT_HARNESSES = Object.freeze(
  JSON.parse(readFileSync(new URL('./harnesses.json', import.meta.url), 'utf8')),
);

/** Look up the tool-role lists for a program name (case-insensitive). */
export function findHarnessTools(program, table = DEFAULT_HARNESSES) {
  if (typeof program !== 'string' || !program.trim() || !table || typeof table !== 'object') {
    return null;
  }
  const direct = table[program];
  if (direct && typeof direct === 'object') return direct;
  const lower = program.toLowerCase();
  for (const [key, val] of Object.entries(table)) {
    if (key.toLowerCase() === lower && val && typeof val === 'object') return val;
  }
  return null;
}

/** Check whether a tool name belongs to a role ("shell", "subagent", "edit", or custom) for a program. */
export function toolHasRole(program, toolName, role, table = DEFAULT_HARNESSES) {
  if (typeof toolName !== 'string' || !toolName) return false;
  const tools = findHarnessTools(program, table);
  const list = tools?.[role];
  return Array.isArray(list) && list.includes(toolName);
}
