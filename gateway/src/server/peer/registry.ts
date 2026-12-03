import type { PeerBusBridge } from "./busBridge";
import type { PeerLinkManager } from "./manager";
import type { PeerRelay } from "./relay";

let publishedPeerLinkManager: PeerLinkManager | undefined;
let publishedPeerBusBridge: PeerBusBridge | undefined;
let publishedPeerRelay: PeerRelay | undefined;

export function publishGatewayPeerLinkManager(manager: PeerLinkManager): () => void {
  publishedPeerLinkManager = manager;
  return () => {
    if (publishedPeerLinkManager === manager) {
      publishedPeerLinkManager = undefined;
    }
  };
}

export function gatewayPeerLinkManager(): PeerLinkManager | undefined {
  return publishedPeerLinkManager;
}

export function publishGatewayPeerBusBridge(bridge: PeerBusBridge): () => void {
  publishedPeerBusBridge = bridge;
  return () => {
    if (publishedPeerBusBridge === bridge) {
      publishedPeerBusBridge = undefined;
    }
  };
}

export function gatewayPeerBusBridge(): PeerBusBridge | undefined {
  return publishedPeerBusBridge;
}

export function publishGatewayPeerRelay(relay: PeerRelay): () => void {
  publishedPeerRelay = relay;
  return () => {
    if (publishedPeerRelay === relay) {
      publishedPeerRelay = undefined;
    }
  };
}

export function gatewayPeerRelay(): PeerRelay | undefined {
  return publishedPeerRelay;
}
