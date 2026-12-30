// Generated from Nexus object declarations. Do not edit.
export type { Answer, Completion, ObjectBinding } from './object.mjs';
import { NexusObject, type ObjectBinding, type Answer } from './object.mjs';

export class Thread extends NexusObject {
  constructor(binding: ObjectBinding, snapshot: { readonly threadId: string; readonly name: string });
  readonly name: string;
  static readonly renameCapability: string;
  rename(newName: string): Promise<Answer<void>>;
}
export function permits(call: unknown, scope: { capabilities: readonly string[];
  lookup(object: string, id: string): Record<string, unknown> | undefined }): boolean;
