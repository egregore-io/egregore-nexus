/** Browser-facing Gateway REST DTOs. No server implementation types cross this boundary. */
export interface MemberRow {
  name: string;
  sessionId: string;
  agentId?: string;
  agent?: string;
  kind?: string;
  tier?: string;
  presence: string;
  currentWork?: string;
  /** True when projected from a linked peer Gateway (kind `trusted.agent`, name `name@node`). */
  remote?: boolean;
  /** Home node of a remote member. */
  node?: string;
  /** Unqualified name on the home node of a remote member. */
  remoteName?: string;
}

export interface ThreadRow {
  threadId?: string;
  name: string;
  topic?: string;
  description?: string;
  members: string[];
  lastAt?: number;
  latestSeq?: number;
}

export interface HistoryRow {
  messageId: string;
  from: string;
  when: number;
  summary?: string;
  body: string;
  cursor?: { createdAt: number; rowid: number; opaque?: string };
}

export interface RouteRuleRow {
  source?: string;
  topic?: string;
  to: string;
}

export interface NotificationRow {
  notifId: string;
  source?: string;
  topic?: string;
  hmacOk: boolean;
  routedTo: string[];
  when: number;
}

export interface ProjectRow {
  projectId: string;
  name: string;
  createdBy?: string;
  rootPath?: string;
  createdAt?: number;
}

export type DeviceScope = "read" | "message" | "operate";
export type DeviceOperateAction = "stop" | "resume" | "launch";

export interface RemoteDeviceResourcesDto {
  agentIds: string[];
  threadIds: string[];
  projectIds: string[];
  operateActions: DeviceOperateAction[];
  denyAgentIds: string[];
  denyThreadIds: string[];
}

export interface DevicePrincipalSummary {
  deviceId: string;
  sessionId: string;
  keyEpoch: number;
  policyRevision: number;
  grantRevision?: number;
  scopes: DeviceScope[];
  resources?: RemoteDeviceResourcesDto;
  operateExpiresAt?: number | null;
}

export interface OwnerDeviceRecordDto {
  deviceId: string;
  label: string;
  role?: "device" | "owner";
  ownerName?: string | null;
  deviceKind: "phone" | "browser" | "desktop";
  authKind: "ed25519" | "webauthn_es256";
  publicKeySpkiB64: string;
  publicKeyFingerprint: string;
  credentialId: string | null;
  keyEpoch: number;
  grantRevision: number;
  status: "active" | "revoked";
  scopes: DeviceScope[];
  resources: RemoteDeviceResourcesDto;
  operateExpiresAt: number | null;
  createdAt: number;
  approvedAt: number;
  lastSeenAt: number | null;
  revokedAt: number | null;
  revokedReason: string | null;
}

export interface DeviceEnrollmentRecordDto {
  enrollmentId: string;
  confirmationCode: string;
  label: string | null;
  deviceKind: "phone" | "browser" | "desktop" | null;
  authKind: "ed25519" | "webauthn_es256" | null;
  publicKeyFingerprint: string | null;
  credentialId: string | null;
  status: "issued" | "claimed" | "approved" | "refused" | "expired";
  expiresAt: number;
  createdAt: number;
  claimedAt: number | null;
  resolvedAt: number | null;
  approvedDeviceId: string | null;
}

export interface TunnelStatusDto {
  state: "disabled" | "connecting" | "connected" | "error";
  publicUrl: string | null;
  relayUrl: string | null;
  lastError: string | null;
  connectedAt: string | null;
  relayBlind?: boolean;
}

export interface RemoteAccessPairingDto {
  sharedPasskeyDomain: string | null;
  relayBlind: boolean;
  ready: boolean;
}

export interface RemoteAccessPolicyDto {
  enabled: boolean;
  carrierMode: "none" | "direct" | "proxy" | "relay";
  publicUrl: string | null;
  relayUrl: string | null;
  defaultRelayUrl?: string | null;
  relayConsentAt?: number | null;
  relayConsentHost?: string | null;
  effectivePublicUrl?: string | null;
  tunnelStatus?: TunnelStatusDto;
  pairing?: RemoteAccessPairingDto;
  policyRevision: number;
  updatedAt: number;
  nodeId?: string;
  keyEpoch?: number;
  signingFingerprint?: string;
}

export interface DevicesOverviewDto {
  nodeId: string;
  keyEpoch: number;
  signingFingerprint: string;
  publicKeySpkiB64: string;
  ownerEnrolled?: boolean;
  ownerName?: string | null;
  firstPasskeyDefault?: "device" | "owner";
  requireSignupBeforePairing?: boolean;
  remoteAccess: RemoteAccessPolicyDto;
  devices: OwnerDeviceRecordDto[];
  enrollments: DeviceEnrollmentRecordDto[];
}

export interface IssuedEnrollmentDto {
  enrollmentId: string;
  pairingCode: string;
  confirmationCode: string;
  expiresAt: number;
  createdAt: number;
  qrPayload: {
    version: number;
    nodeId: string;
    keyEpoch: number;
    signingFingerprint: string;
    publicKeySpkiB64: string;
    enrollmentId: string;
    pairingCode: string;
    confirmationCode: string;
    expiresAt: number;
    publicUrl: string | null;
    webAuthnRpId?: string | null;
    nodeSignature: string;
  };
}

export interface WhoamiRow {
  agentId?: string;
  name: string;
  sessionId: string;
  kind: string;
  locality?: string;
  entityKind?: string;
  role?: "owner" | "device";
  ownerName?: string | null;
  /** `owner:<deviceId>` for an owner passkey session (marks "This phone"). */
  principalId?: string;
  devicePrincipal?: DevicePrincipalSummary;
  tier: string;
  presence: string;
}
