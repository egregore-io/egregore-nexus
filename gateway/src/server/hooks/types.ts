export type HookEventName = string;
export type HookFailurePolicy = "continue" | "reject";

export interface LocalHookHandlerManifest {
  kind: "local";
  entry: string;
  entrypoint: string;
  run: string[];
  passEnv: string[];
}

export interface HookMatchFilter {
  /** Match when `message.metadata.origin` equals any listed value. */
  metadataOrigin?: readonly string[];
  /** Match when any listed key in `message.metadata` is strictly `true`. */
  metadataBoolTrue?: readonly string[];
}

export interface HookManifest {
  version: 1;
  id: string;
  event: HookEventName;
  order: number;
  timeoutMs: number;
  onFailure: HookFailurePolicy;
  enabled: boolean;
  manifestPath: string;
  match?: HookMatchFilter;
  handler: LocalHookHandlerManifest;
}

export interface HookRegistrySnapshot {
  generation: string;
  hooks: readonly HookManifest[];
  createdAt: number;
}

export interface HookRegistryReload {
  activated: boolean;
  snapshot: HookRegistrySnapshot;
  errors: readonly string[];
}
