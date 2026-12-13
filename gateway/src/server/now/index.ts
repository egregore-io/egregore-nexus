import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";
import { gatewayNowStore } from "./nowStore.mjs";

export * from "./nowStore.mjs";

// Wire the process-local T-1161 push bus into the Gateway RAM NowStore so lifecycle,
// transcript-head, and model-switch pushes automatically advance the unified resume ring.
gatewayNowStore.attachPushEvents(gatewayPushEvents);
