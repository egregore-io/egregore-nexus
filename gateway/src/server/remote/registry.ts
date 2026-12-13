import type { TunnelClient } from "./tunnelClient";
import type { TunnelRelay } from "./tunnelRelay";

let publishedTunnelRelay: TunnelRelay | undefined;
let publishedTunnelClient: TunnelClient | undefined;

export function publishGatewayTunnelRelay(relay: TunnelRelay): () => void {
  publishedTunnelRelay = relay;
  return () => {
    if (publishedTunnelRelay === relay) {
      publishedTunnelRelay = undefined;
    }
  };
}

export function gatewayTunnelRelay(): TunnelRelay | undefined {
  return publishedTunnelRelay;
}

export function publishGatewayTunnelClient(client: TunnelClient): () => void {
  publishedTunnelClient = client;
  return () => {
    if (publishedTunnelClient === client) {
      publishedTunnelClient = undefined;
    }
  };
}

export function gatewayTunnelClient(): TunnelClient | undefined {
  return publishedTunnelClient;
}
