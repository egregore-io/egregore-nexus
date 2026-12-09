import {
  createHash,
  createPrivateKey,
  generateKeyPairSync,
  randomBytes,
  sign as cryptoSign,
  X509Certificate,
  type KeyObject,
  type KeyPairKeyObjectResult,
} from "node:crypto";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { createSecureContext, type SecureContext } from "node:tls";

export const ACME_IDENTIFIER_OID = "1.3.6.1.5.5.7.1.31";
export const DEFAULT_ACME_DIRECTORY_URL = "https://acme-v02.api.letsencrypt.org/directory";

const ONE_HOUR_MS = 60 * 60 * 1000;
const THIRTY_DAYS_MS = 30 * 24 * 60 * 60 * 1000;
const DEFAULT_POLL_INTERVAL_MS = 1_000;
const MAX_ACME_POLL_ATTEMPTS = 60;

// ---------------------------------------------------------------------------
// Minimal ASN.1 DER primitives (zero external dependencies)
// ---------------------------------------------------------------------------
function derLength(len: number): Buffer {
  if (len < 0x80) return Buffer.from([len]);
  const bytes: number[] = [];
  let n = len;
  while (n > 0) {
    bytes.unshift(n & 0xff);
    n >>>= 8;
  }
  return Buffer.from([0x80 | bytes.length, ...bytes]);
}

function derTag(tag: number, content: Buffer): Buffer {
  return Buffer.concat([Buffer.from([tag]), derLength(content.length), content]);
}

function derSequence(...items: Buffer[]): Buffer {
  return derTag(0x30, Buffer.concat(items));
}

function derSet(...items: Buffer[]): Buffer {
  return derTag(0x31, Buffer.concat(items));
}

function derOctetString(buf: Buffer): Buffer {
  return derTag(0x04, buf);
}

function derUtf8String(str: string): Buffer {
  return derTag(0x0c, Buffer.from(str, "utf8"));
}

function derBoolean(val: boolean): Buffer {
  return derTag(0x01, Buffer.from([val ? 0xff : 0x00]));
}

function derBitString(buf: Buffer, unusedBits = 0): Buffer {
  return derTag(0x03, Buffer.concat([Buffer.from([unusedBits]), buf]));
}

function derExplicit(tagNum: number, inner: Buffer): Buffer {
  return derTag(0xa0 | tagNum, inner);
}

function derContextPrimitive(tagNum: number, content: Buffer): Buffer {
  return derTag(0x80 | tagNum, content);
}

function derInteger(val: number | Buffer): Buffer {
  let raw: Buffer;
  if (typeof val === "number") {
    if (!Number.isInteger(val) || val < 0) {
      throw new Error(`derInteger requires non-negative integer, got ${val}`);
    }
    if (val === 0) {
      raw = Buffer.from([0]);
    } else {
      const hex = val.toString(16);
      raw = Buffer.from(hex.length % 2 === 1 ? `0${hex}` : hex, "hex");
    }
  } else {
    raw = Buffer.from(val);
  }
  while (raw.length > 1 && raw[0] === 0 && (raw[1]! & 0x80) === 0) {
    raw = raw.subarray(1);
  }
  if (raw.length === 0) raw = Buffer.from([0]);
  if (raw[0]! & 0x80) {
    raw = Buffer.concat([Buffer.from([0x00]), raw]);
  }
  return derTag(0x02, raw);
}

function derOid(oid: string): Buffer {
  const parts = oid.split(".").map((s) => Number(s));
  if (parts.length < 2 || parts.some((n) => !Number.isInteger(n) || n < 0)) {
    throw new Error(`invalid OID: ${oid}`);
  }
  const encoded: number[] = [parts[0]! * 40 + parts[1]!];
  for (let i = 2; i < parts.length; i += 1) {
    let v = parts[i]!;
    const sub: number[] = [v & 0x7f];
    v >>>= 7;
    while (v > 0) {
      sub.unshift((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    encoded.push(...sub);
  }
  return derTag(0x06, Buffer.from(encoded));
}

function derAsn1Time(date: Date): Buffer {
  const year = date.getUTCFullYear();
  const pad = (n: number) => String(n).padStart(2, "0");
  const rest =
    `${pad(date.getUTCMonth() + 1)}${pad(date.getUTCDate())}` +
    `${pad(date.getUTCHours())}${pad(date.getUTCMinutes())}${pad(date.getUTCSeconds())}Z`;
  if (year >= 1950 && year < 2050) {
    return derTag(0x17, Buffer.from(`${String(year % 100).padStart(2, "0")}${rest}`, "ascii"));
  }
  return derTag(0x18, Buffer.from(`${year}${rest}`, "ascii"));
}

function derToPem(label: string, der: Buffer): string {
  const b64 = der.toString("base64");
  const lines = b64.match(/.{1,64}/g) ?? [];
  return `-----BEGIN ${label}-----\n${lines.join("\n")}\n-----END ${label}-----\n`;
}

// OID 1.2.840.10045.4.3.2 = ecdsa-with-SHA256 (RFC 5758: no parameters)
const ECDSA_WITH_SHA256_ALG = derSequence(derOid("1.2.840.10045.4.3.2"));

function assertValidSingleHostname(hostname: string): string {
  const normalized = hostname.trim().toLowerCase();
  if (!normalized || normalized.startsWith("*.") || normalized.includes("*") || /[\u0000-\u0020\u007f]/.test(normalized)) {
    throw new Error(`invalid ACME hostname: ${hostname}`);
  }
  return normalized;
}

/**
 * Build a PKCS#10 DER Certificate Signing Request (ECDSA P-256 + SHA-256)
 * carrying a `subjectAltName` (`dNSName`) extension request for `hostname`.
 */
export function buildPkcs10CsrDer(
  hostname: string,
  leafKeyPair: Pick<KeyPairKeyObjectResult, "publicKey" | "privateKey">,
): Buffer {
  const host = assertValidSingleHostname(hostname);
  const subject =
    host.length <= 64
      ? derSequence(derSet(derSequence(derOid("2.5.4.3"), derUtf8String(host))))
      : derSequence();

  const spkiDer = leafKeyPair.publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const sanExt = derSequence(
    derOid("2.5.29.17"),
    derOctetString(derSequence(derContextPrimitive(2, Buffer.from(host, "ascii")))),
  );
  const extRequestAttr = derSequence(
    derOid("1.2.840.113549.1.9.14"),
    derSet(derSequence(sanExt)),
  );
  const attributes = derTag(0xa0, extRequestAttr);

  const certificationRequestInfo = derSequence(
    derInteger(0),
    subject,
    spkiDer,
    attributes,
  );
  const sigDer = cryptoSign("sha256", certificationRequestInfo, leafKeyPair.privateKey);
  return derSequence(
    certificationRequestInfo,
    ECDSA_WITH_SHA256_ALG,
    derBitString(sigDer),
  );
}

/**
 * Build an ephemeral self-signed X.509 v3 certificate PEM carrying `subjectAltName`
 * and a critical `id-pe-acmeIdentifier` (`1.3.6.1.5.5.7.1.31`) extension containing
 * the DER OCTET STRING of `sha256(keyAuthorization)` per RFC 8737.
 */
export function buildTlsAlpn01CertPem(
  hostname: string,
  keyAuthorization: string,
  keyPair: Pick<KeyPairKeyObjectResult, "publicKey" | "privateKey"> = generateKeyPairSync("ec", {
    namedCurve: "P-256",
  }),
): string {
  const host = assertValidSingleHostname(hostname);
  const acmeDigest = createHash("sha256").update(keyAuthorization, "utf8").digest();

  const serial = randomBytes(16);
  serial[0] = (serial[0]! & 0x7f) | 0x01;

  const dn = derSequence(
    derSet(derSequence(derOid("2.5.4.3"), derUtf8String("nexus-acme-tls-alpn-01"))),
  );
  const nowMs = Date.now();
  const validity = derSequence(
    derAsn1Time(new Date(nowMs - 60_000)),
    derAsn1Time(new Date(nowMs + 86_400_000)),
  );

  const extensions = derSequence(
    // BasicConstraints (cA = FALSE), critical
    derSequence(derOid("2.5.29.19"), derBoolean(true), derOctetString(derSequence())),
    // SubjectAltName: dNSName = host
    derSequence(
      derOid("2.5.29.17"),
      derOctetString(derSequence(derContextPrimitive(2, Buffer.from(host, "ascii")))),
    ),
    // id-pe-acmeIdentifier (RFC 8737 Section 3), critical = TRUE, OCTET STRING(32-byte SHA-256)
    derSequence(
      derOid(ACME_IDENTIFIER_OID),
      derBoolean(true),
      derOctetString(derOctetString(acmeDigest)),
    ),
  );

  const spkiDer = keyPair.publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const tbs = derSequence(
    derExplicit(0, derInteger(2)), // v3
    derInteger(serial),
    ECDSA_WITH_SHA256_ALG,
    dn,
    validity,
    dn,
    spkiDer,
    derExplicit(3, extensions),
  );
  const sigDer = cryptoSign("sha256", tbs, keyPair.privateKey);
  const certDer = derSequence(tbs, ECDSA_WITH_SHA256_ALG, derBitString(sigDer));
  return derToPem("CERTIFICATE", certDer);
}

export function generateTlsAlpn01ChallengeCert(
  hostname: string,
  keyAuthorization: string,
): { certPem: string; keyPem: string } {
  const keyPair = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const certPem = buildTlsAlpn01CertPem(hostname, keyAuthorization, keyPair);
  const keyPem = keyPair.privateKey.export({ format: "pem", type: "pkcs8" }) as string;
  return { certPem, keyPem };
}

export function isCertificateValidForHost(
  certPem: string,
  hostname: string,
  options: { minRemainingMs?: number; now?: number } = {},
): { valid: boolean; validToMs: number | null; remainingMs: number | null } {
  try {
    const host = assertValidSingleHostname(hostname);
    const x509 = new X509Certificate(certPem);
    const san = x509.subjectAltName ?? "";
    if (san.includes("*.")) {
      return { valid: false, validToMs: null, remainingMs: null };
    }
    if (!x509.checkHost(host)) {
      return { valid: false, validToMs: null, remainingMs: null };
    }
    const now = options.now ?? Date.now();
    const validFromMs = Date.parse(x509.validFrom);
    const validToMs = Date.parse(x509.validTo);
    if (!Number.isFinite(validFromMs) || !Number.isFinite(validToMs)) {
      return { valid: false, validToMs: null, remainingMs: null };
    }
    const remainingMs = validToMs - now;
    const minRemainingMs = options.minRemainingMs ?? ONE_HOUR_MS;
    const valid = validFromMs <= now && remainingMs > minRemainingMs;
    return { valid, validToMs, remainingMs };
  } catch {
    return { valid: false, validToMs: null, remainingMs: null };
  }
}

export interface NodeTlsCertManagerOptions {
  storageDir: string;
  nodeId: string;
  directoryUrl?: string;
  now?: () => number;
  pollIntervalMs?: number;
  fetchImpl?: typeof fetch;
}

interface StoredAccountMeta {
  accountUrl: string;
}

interface LoadedLeafEntry {
  hostname: string;
  certPem: string;
  keyPem: string;
  secureContext: SecureContext;
  validToMs: number;
}

/**
 * Per-node ACME `TLS-ALPN-01` leaf certificate manager.
 *
 * Keys and certificates are persisted atomically with `0600` permissions under
 * `<storageDir>/<nodeId>/`; wildcard certificates are never requested or accepted.
 */
export class NodeTlsCertManager {
  private readonly nodeStorageDir: string;
  private readonly directoryUrl: string;
  private readonly now: () => number;
  private readonly pollIntervalMs: number;
  private readonly fetchFn: typeof fetch;

  private readonly alpnChallenges = new Map<string, SecureContext>();
  private readonly leafCerts = new Map<string, LoadedLeafEntry>();
  private readonly inFlight = new Map<string, Promise<void>>();
  private readonly renewalTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly renewalRetryCounts = new Map<string, number>();
  private closed = false;

  private accountKeyPair?: { privateKey: KeyObject; publicKey: KeyObject };
  private accountUrl?: string;

  constructor(options: NodeTlsCertManagerOptions) {
    this.nodeStorageDir = join(options.storageDir, options.nodeId.trim().toLowerCase());
    this.directoryUrl =
      options.directoryUrl?.trim() ||
      process.env.NEXUS_REMOTE_ACME_DIRECTORY_URL?.trim() ||
      DEFAULT_ACME_DIRECTORY_URL;
    this.now = options.now ?? Date.now;
    this.pollIntervalMs = Math.max(5, options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS);
    this.fetchFn = options.fetchImpl ?? fetch;

    this.loadPersistedLeafCert();
  }

  setAlpnChallenge(hostname: string, certPem: string, keyPem: string): void {
    const host = assertValidSingleHostname(hostname);
    const ctx = createSecureContext({ cert: certPem, key: keyPem });
    this.alpnChallenges.set(host, ctx);
  }

  clearAlpnChallenge(hostname: string): void {
    const host = hostname.trim().toLowerCase();
    this.alpnChallenges.delete(host);
  }

  getAlpnChallengeContext(hostname: string): SecureContext | undefined {
    const host = hostname.trim().toLowerCase();
    return this.alpnChallenges.get(host);
  }

  getLeafSecureContext(hostname: string): SecureContext | undefined {
    const host = hostname.trim().toLowerCase();
    if (!this.hasValidLeafCert(host)) return undefined;
    return this.leafCerts.get(host)?.secureContext;
  }

  hasValidLeafCert(hostname: string): boolean {
    const host = hostname.trim().toLowerCase();
    const entry = this.leafCerts.get(host);
    if (!entry) return false;
    return isCertificateValidForHost(entry.certPem, host, {
      now: this.now(),
      minRemainingMs: ONE_HOUR_MS,
    }).valid;
  }

  setManualLeafCertForTests(hostname: string, certPem: string, keyPem: string): void {
    const host = assertValidSingleHostname(hostname);
    const check = isCertificateValidForHost(certPem, host, {
      now: this.now(),
      minRemainingMs: ONE_HOUR_MS,
    });
    if (!check.valid || check.validToMs === null) {
      throw new Error(`invalid leaf certificate for host ${host}`);
    }
    const secureContext = createSecureContext({ cert: certPem, key: keyPem });
    this.leafCerts.set(host, {
      hostname: host,
      certPem,
      keyPem,
      secureContext,
      validToMs: check.validToMs,
    });
  }

  async ensureCertificate(hostname: string): Promise<void> {
    if (this.closed) return;
    const host = assertValidSingleHostname(hostname);
    const existing = this.leafCerts.get(host);
    if (existing) {
      const check = isCertificateValidForHost(existing.certPem, host, {
        now: this.now(),
        minRemainingMs: ONE_HOUR_MS,
      });
      if (check.valid && check.remainingMs !== null && check.remainingMs > THIRTY_DAYS_MS) {
        this.scheduleRenewal(host, check.remainingMs);
        return;
      }
    }

    const active = this.inFlight.get(host);
    if (active) return active;

    const task = this.provisionCertificate(host).finally(() => {
      if (this.inFlight.get(host) === task) {
        this.inFlight.delete(host);
      }
    });
    this.inFlight.set(host, task);
    return task;
  }

  close(): void {
    this.closed = true;
    for (const timer of this.renewalTimers.values()) {
      clearTimeout(timer);
    }
    this.renewalTimers.clear();
    this.renewalRetryCounts.clear();
    this.alpnChallenges.clear();
  }

  private scheduleRenewal(hostname: string, remainingMs: number): void {
    if (this.closed) return;
    const prev = this.renewalTimers.get(hostname);
    if (prev) clearTimeout(prev);

    const delay = Math.max(60_000, Math.min(remainingMs - THIRTY_DAYS_MS, 24 * 60 * 60 * 1000));
    const timer = setTimeout(() => {
      this.renewalTimers.delete(hostname);
      this.runScheduledRenewal(hostname);
    }, delay);
    timer.unref?.();
    this.renewalTimers.set(hostname, timer);
  }

  private scheduleRenewalRetry(hostname: string): void {
    if (this.closed) return;
    const prev = this.renewalTimers.get(hostname);
    if (prev) clearTimeout(prev);

    const retryDelaysMs = [15 * 60_000, 60 * 60_000, 6 * 60 * 60_000] as const;
    const attempt = this.renewalRetryCounts.get(hostname) ?? 0;
    this.renewalRetryCounts.set(hostname, attempt + 1);
    const delay = retryDelaysMs[Math.min(attempt, retryDelaysMs.length - 1)]!;

    const timer = setTimeout(() => {
      this.renewalTimers.delete(hostname);
      this.runScheduledRenewal(hostname);
    }, delay);
    timer.unref?.();
    this.renewalTimers.set(hostname, timer);
  }

  private runScheduledRenewal(hostname: string): void {
    if (this.closed) return;
    void this.ensureCertificate(hostname).then(
      () => {
        this.renewalRetryCounts.delete(hostname);
      },
      () => {
        this.scheduleRenewalRetry(hostname);
      },
    );
  }

  private loadPersistedLeafCert(): void {
    try {
      const certPath = join(this.nodeStorageDir, "leaf.cert.pem");
      const keyPath = join(this.nodeStorageDir, "leaf.key.pem");
      if (!existsSync(certPath) || !existsSync(keyPath)) return;
      const certPem = readFileSync(certPath, "utf8");
      const keyPem = readFileSync(keyPath, "utf8");
      const x509 = new X509Certificate(certPem);
      const sanMatch = /DNS:([^,\s]+)/i.exec(x509.subjectAltName ?? "");
      const host = sanMatch?.[1]?.trim().toLowerCase();
      if (!host) return;
      const check = isCertificateValidForHost(certPem, host, {
        now: this.now(),
        minRemainingMs: ONE_HOUR_MS,
      });
      if (!check.valid || check.validToMs === null) return;
      const secureContext = createSecureContext({ cert: certPem, key: keyPem });
      this.leafCerts.set(host, {
        hostname: host,
        certPem,
        keyPem,
        secureContext,
        validToMs: check.validToMs,
      });
    } catch {
      // Ignore corrupt/unreadable persisted certs; ACME will re-provision.
    }
  }

  private ensureAccount(): {
    privateKey: KeyObject;
    jwk: { crv: string; kty: string; x: string; y: string };
    thumbprint: string;
  } {
    if (!this.accountKeyPair) {
      const acctKeyPath = join(this.nodeStorageDir, "account.key.pem");
      const acctMetaPath = join(this.nodeStorageDir, "account.json");
      if (existsSync(acctKeyPath)) {
        const privPem = readFileSync(acctKeyPath, "utf8");
        const privateKey = createPrivateKey(privPem);
        const pubJwk = privateKey.export({ format: "jwk" }) as {
          crv: string;
          kty: string;
          x: string;
          y: string;
        };
        this.accountKeyPair = {
          privateKey,
          publicKey: privateKey,
        };
        if (existsSync(acctMetaPath)) {
          try {
            const meta = JSON.parse(readFileSync(acctMetaPath, "utf8")) as StoredAccountMeta;
            if (typeof meta.accountUrl === "string" && meta.accountUrl.trim()) {
              this.accountUrl = meta.accountUrl.trim();
            }
          } catch {
            // Re-register account if metadata is unreadable.
          }
        }
        return {
          privateKey,
          jwk: { crv: pubJwk.crv, kty: pubJwk.kty, x: pubJwk.x, y: pubJwk.y },
          thumbprint: computeEcJwkThumbprint(pubJwk),
        };
      }

      const generated = generateKeyPairSync("ec", { namedCurve: "P-256" });
      const privPem = generated.privateKey.export({ format: "pem", type: "pkcs8" }) as string;
      atomicWritePrivateFile(this.nodeStorageDir, acctKeyPath, privPem);
      this.accountKeyPair = generated;
    }

    const rawJwk = this.accountKeyPair.privateKey.export({ format: "jwk" }) as {
      crv: string;
      kty: string;
      x: string;
      y: string;
    };
    const jwk = { crv: rawJwk.crv, kty: rawJwk.kty, x: rawJwk.x, y: rawJwk.y };
    return {
      privateKey: this.accountKeyPair.privateKey,
      jwk,
      thumbprint: computeEcJwkThumbprint(jwk),
    };
  }

  private async provisionCertificate(hostname: string): Promise<void> {
    const dirRes = await this.fetchFn(this.directoryUrl);
    if (!dirRes.ok) {
      throw new Error(`ACME directory fetch failed (${dirRes.status})`);
    }
    const directory = (await dirRes.json()) as {
      newNonce: string;
      newAccount: string;
      newOrder: string;
    };

    let nonce = dirRes.headers.get("replay-nonce") ?? "";
    const fetchNonce = async () => {
      const nonceRes = await this.fetchFn(directory.newNonce, { method: "HEAD" });
      const fresh = nonceRes.headers.get("replay-nonce");
      if (!fresh) throw new Error("ACME server did not return replay-nonce");
      nonce = fresh;
    };
    if (!nonce) await fetchNonce();

    const account = this.ensureAccount();

    const signedPost = async (
      url: string,
      payload: unknown | "",
      useKid = true,
    ): Promise<{ status: number; headers: Headers; text: string }> => {
      for (let attempt = 0; attempt < 2; attempt += 1) {
        if (!nonce) await fetchNonce();
        const protectedHeader: Record<string, unknown> = {
          alg: "ES256",
          nonce,
          url,
          ...(useKid && this.accountUrl ? { kid: this.accountUrl } : { jwk: account.jwk }),
        };
        const protectedB64 = Buffer.from(JSON.stringify(protectedHeader), "utf8").toString("base64url");
        const payloadB64 =
          payload === ""
            ? ""
            : Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
        const signingInput = Buffer.from(`${protectedB64}.${payloadB64}`, "ascii");
        const sig = cryptoSign("sha256", signingInput, {
          key: account.privateKey,
          dsaEncoding: "ieee-p1363",
        }).toString("base64url");

        const res = await this.fetchFn(url, {
          method: "POST",
          headers: { "content-type": "application/jose+json" },
          body: JSON.stringify({
            protected: protectedB64,
            payload: payloadB64,
            signature: sig,
          }),
        });
        nonce = res.headers.get("replay-nonce") ?? "";
        const text = await res.text();
        if (res.status === 400 && text.includes("badNonce") && attempt === 0) {
          await fetchNonce();
          continue;
        }
        return { status: res.status, headers: res.headers, text };
      }
      throw new Error("ACME request failed after badNonce retry");
    };

    if (!this.accountUrl) {
      const acctRes = await signedPost(
        directory.newAccount,
        { termsOfServiceAgreed: true },
        false,
      );
      if (acctRes.status < 200 || acctRes.status >= 300) {
        throw new Error(`ACME newAccount failed (${acctRes.status}): ${acctRes.text}`);
      }
      const location = acctRes.headers.get("location")?.trim();
      if (!location) {
        throw new Error("ACME newAccount response missing Location header");
      }
      this.accountUrl = location;
      atomicWritePrivateFile(
        this.nodeStorageDir,
        join(this.nodeStorageDir, "account.json"),
        JSON.stringify({ accountUrl: location }),
      );
    }

    const orderRes = await signedPost(directory.newOrder, {
      identifiers: [{ type: "dns", value: hostname }],
    });
    if (orderRes.status < 200 || orderRes.status >= 300) {
      throw new Error(`ACME newOrder failed (${orderRes.status}): ${orderRes.text}`);
    }
    const orderUrl = orderRes.headers.get("location")?.trim();
    const order = JSON.parse(orderRes.text) as {
      status: string;
      authorizations: string[];
      finalize: string;
      certificate?: string;
    };

    try {
      for (const authzUrl of order.authorizations) {
        const authzRes = await signedPost(authzUrl, "");
        if (authzRes.status < 200 || authzRes.status >= 300) {
          throw new Error(`ACME authz fetch failed (${authzRes.status}): ${authzRes.text}`);
        }
        const authz = JSON.parse(authzRes.text) as {
          status: string;
          challenges: Array<{ type: string; url: string; token: string; status: string }>;
        };
        if (authz.status === "valid") continue;

        const challenge = authz.challenges.find((c) => c.type === "tls-alpn-01");
        if (!challenge) {
          throw new Error("ACME authorization did not offer tls-alpn-01 challenge");
        }

        const keyAuth = `${challenge.token}.${account.thumbprint}`;
        const { certPem, keyPem } = generateTlsAlpn01ChallengeCert(hostname, keyAuth);
        this.setAlpnChallenge(hostname, certPem, keyPem);

        const triggerRes = await signedPost(challenge.url, {});
        if (triggerRes.status < 200 || triggerRes.status >= 300) {
          throw new Error(`ACME challenge trigger failed (${triggerRes.status}): ${triggerRes.text}`);
        }
      }

      let currentOrder = order;
      if (orderUrl) {
        for (let i = 0; i < MAX_ACME_POLL_ATTEMPTS; i += 1) {
          if (currentOrder.status === "ready" || currentOrder.status === "valid") break;
          if (currentOrder.status === "invalid") {
            throw new Error("ACME order transitioned to invalid");
          }
          await sleep(this.pollIntervalMs);
          if (this.closed) return;
          const pollRes = await signedPost(orderUrl, "");
          if (pollRes.status < 200 || pollRes.status >= 300) {
            throw new Error(`ACME order poll failed (${pollRes.status})`);
          }
          currentOrder = JSON.parse(pollRes.text) as typeof currentOrder;
        }
      }

      if (currentOrder.status !== "ready" && currentOrder.status !== "valid") {
        throw new Error(`ACME order did not become ready (status=${currentOrder.status})`);
      }

      const leafKeyPair = generateKeyPairSync("ec", { namedCurve: "P-256" });
      const leafKeyPem = leafKeyPair.privateKey.export({ format: "pem", type: "pkcs8" }) as string;

      if (currentOrder.status === "ready") {
        const csrDer = buildPkcs10CsrDer(hostname, leafKeyPair);
        const finRes = await signedPost(currentOrder.finalize, {
          csr: csrDer.toString("base64url"),
        });
        if (finRes.status < 200 || finRes.status >= 300) {
          throw new Error(`ACME finalize failed (${finRes.status}): ${finRes.text}`);
        }
        currentOrder = JSON.parse(finRes.text) as typeof currentOrder;
      }

      if (orderUrl && (!currentOrder.certificate || currentOrder.status !== "valid")) {
        for (let i = 0; i < MAX_ACME_POLL_ATTEMPTS; i += 1) {
          if (currentOrder.status === "valid" && currentOrder.certificate) break;
          if (currentOrder.status === "invalid") {
            throw new Error("ACME finalize order transitioned to invalid");
          }
          await sleep(this.pollIntervalMs);
          if (this.closed) return;
          const pollRes = await signedPost(orderUrl, "");
          if (pollRes.status < 200 || pollRes.status >= 300) {
            throw new Error(`ACME post-finalize poll failed (${pollRes.status})`);
          }
          currentOrder = JSON.parse(pollRes.text) as typeof currentOrder;
        }
      }

      if (!currentOrder.certificate) {
        throw new Error("ACME order valid but missing certificate URL");
      }

      const certRes = await signedPost(currentOrder.certificate, "");
      if (certRes.status < 200 || certRes.status >= 300) {
        throw new Error(`ACME certificate download failed (${certRes.status})`);
      }
      const leafChainPem = certRes.text;
      const check = isCertificateValidForHost(leafChainPem, hostname, {
        now: this.now(),
        minRemainingMs: ONE_HOUR_MS,
      });
      if (!check.valid || check.validToMs === null) {
        throw new Error(`ACME issued certificate failed validation for ${hostname}`);
      }

      const secureContext = createSecureContext({ cert: leafChainPem, key: leafKeyPem });
      atomicWritePrivateFile(
        this.nodeStorageDir,
        join(this.nodeStorageDir, "leaf.key.pem"),
        leafKeyPem,
      );
      atomicWritePrivateFile(
        this.nodeStorageDir,
        join(this.nodeStorageDir, "leaf.cert.pem"),
        leafChainPem,
      );

      this.leafCerts.set(hostname, {
        hostname,
        certPem: leafChainPem,
        keyPem: leafKeyPem,
        secureContext,
        validToMs: check.validToMs,
      });
      if (check.remainingMs !== null) {
        this.scheduleRenewal(hostname, check.remainingMs);
      }
    } finally {
      this.clearAlpnChallenge(hostname);
    }
  }
}

function computeEcJwkThumbprint(jwk: {
  crv: string;
  kty: string;
  x: string;
  y: string;
}): string {
  const canonical = JSON.stringify({
    crv: jwk.crv,
    kty: jwk.kty,
    x: jwk.x,
    y: jwk.y,
  });
  return createHash("sha256").update(canonical, "utf8").digest("base64url");
}

function atomicWritePrivateFile(dir: string, destPath: string, content: string): void {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  chmodSync(dir, 0o700);
  const tmpPath = `${destPath}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmpPath, content, { encoding: "utf8", mode: 0o600 });
  chmodSync(tmpPath, 0o600);
  renameSync(tmpPath, destPath);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
