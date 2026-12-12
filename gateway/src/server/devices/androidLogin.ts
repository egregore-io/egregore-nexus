import { createHash, randomBytes } from "node:crypto";
import { z } from "zod";
import { currentSocketLocality } from "../auth/requestIdentity";
import { resolveConfiguredAndroidAppLinks, type ResolveAndroidAppLinksOptions } from "./androidAssetLinks";
import { DeviceStoreError } from "./store";

const field = z.string().regex(/^[A-Za-z0-9_-]{43}$/);
export const androidBinding = z.object({ state: field, codeChallenge: field }).strict();
export const androidExchange = z.object({ state: field, codeVerifier: field, code: field }).strict();
type Binding = z.infer<typeof androidBinding>;

function digest(value: string) {
  return createHash("sha256").update(value).digest("base64url");
}

/** Commit to the client and S256 before WebAuthn. The entire opaque ID is
 * matched by the normal single-use device_challenges transaction. */
export function bindingId(origin: string, binding: Binding) {
  return digest(JSON.stringify([origin, binding.state, binding.codeChallenge]));
}

export function requirePhoneOrigin(request: Request, nodeId: string, config: ResolveAndroidAppLinksOptions) {
  const origin = "https://" + nodeId + ".node.egregorelabs.io";
  if (currentSocketLocality()?.tunnelPublicOrigin !== origin ||
      new URL(request.url).origin !== origin || request.headers.get("origin") !== origin ||
      !/^application\/json(?:;|$)/i.test(request.headers.get("content-type") ?? "") ||
      !resolveConfiguredAndroidAppLinks(config).some(entry =>
        entry.packageName === "io.egregorelabs.lens.phone" &&
        (!entry.relations || entry.relations.includes("delegate_permission/common.get_login_creds")))) {
    throw new DeviceStoreError(403, "phone_login_unavailable", "Lens phone sign-in is not enabled here.");
  }
  return origin;
}

// Only newly verified owner logins enter this cache. No browser session is
// copied or accepted. A restart or eviction simply requires another passkey.
type Grant = { binding: string; expires: number; token: string; deviceId: string; keyEpoch: number };
const grants = new Map<string, Grant>();
export function issuePhoneCode(origin: string, binding: Binding, proof: Pick<Grant, "token" | "deviceId" | "keyEpoch">, now: number) {
  const code = randomBytes(32).toString("base64url");
  const key = digest(code);
  if (grants.size >= 128) grants.delete(grants.keys().next().value!);
  grants.set(key, {
    binding: bindingId(origin, binding), expires: now + 60_000,
    token: proof.token, deviceId: proof.deviceId, keyEpoch: proof.keyEpoch,
  });
  setTimeout(() => grants.delete(key), 60_000).unref();
  return { code, state: binding.state };
}

export function consumePhoneCode(origin: string, request: z.infer<typeof androidExchange>, now: number) {
  const key = digest(request.code);
  const grant = grants.get(key);
  if (!grant || now >= grant.expires || grant.binding !== bindingId(origin, {
    state: request.state, codeChallenge: digest(request.codeVerifier),
  })) return;
  // No await between matching and consuming. Revalidation happens afterwards.
  grants.delete(key);
  return grant;
}
