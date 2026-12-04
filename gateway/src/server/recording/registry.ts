/** Fetch routes share only this process seat, never import or start a worker. */
export interface RecordingBinding { gateway: string; agentId: string; sessionId: string }
export interface HistoryQuery { cursor: string | null; direction: "before" | "after"; limit: number }
export interface RecordingReader {
  readonly gateway: string;
  status(binding: RecordingBinding): Promise<unknown>;
  history(binding: RecordingBinding, query: HistoryQuery, signal?: AbortSignal): Promise<unknown>;
}
const REGISTRY = Symbol.for("nexus.gateway.recording.v1");
type Registry = { reader?: RecordingReader; owner?: object; error?: string; gateway?: string };
// Packaged SSR and headless lifecycle can be different bundles in the SAME process.
export function recordingRegistry(): Registry {
  const global = globalThis as typeof globalThis & { [REGISTRY]?: Registry };
  return global[REGISTRY] ??= {};
}
export function gatewayRecordingReader(): RecordingReader | undefined { return recordingRegistry().reader; }
export function gatewayRecordingUnavailable(): string { return recordingRegistry().error ?? "recording_disabled"; }
