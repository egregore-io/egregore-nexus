export interface HarnessTools {
  shell?: string[];
  subagent?: string[];
  edit?: string[];
  [role: string]: string[] | undefined;
}

export type HarnessTable = Record<string, HarnessTools>;

export declare const DEFAULT_HARNESSES: Readonly<HarnessTable>;

export declare function findHarnessTools(program: string, table?: HarnessTable): HarnessTools | null;
export declare function toolHasRole(
  program: string,
  toolName: string,
  role: string,
  table?: HarnessTable,
): boolean;
