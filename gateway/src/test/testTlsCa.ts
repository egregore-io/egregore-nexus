import { generateKeyPairSync, randomBytes, sign as cryptoSign } from "node:crypto";
import { NodeTlsCertManager } from "../server/remote/acmeTlsAlpn01";

function derLen(len: number): Buffer {
  if (len < 0x80) return Buffer.from([len]);
  const bytes: number[] = [];
  let n = len;
  while (n > 0) {
    bytes.unshift(n & 0xff);
    n >>= 8;
  }
  return Buffer.from([0x80 | bytes.length, ...bytes]);
}

function derWrap(tag: number, content: Buffer): Buffer {
  return Buffer.concat([Buffer.from([tag]), derLen(content.length), content]);
}

const derSeq = (...parts: Buffer[]) => derWrap(0x30, Buffer.concat(parts));
const derSet = (...parts: Buffer[]) => derWrap(0x31, Buffer.concat(parts));
const derOctet = (buf: Buffer) => derWrap(0x04, buf);
const derUtf8 = (s: string) => derWrap(0x0c, Buffer.from(s, "utf8"));
const derBool = (v: boolean) => derWrap(0x01, Buffer.from([v ? 0xff : 0x00]));
const derExplicit = (n: number, inner: Buffer) => derWrap(0xa0 | n, inner);
const derCtxPrim = (n: number, inner: Buffer) => derWrap(0x80 | n, inner);
const derBitStr = (buf: Buffer) => derWrap(0x03, Buffer.concat([Buffer.from([0x00]), buf]));

function derInt(val: number | Buffer): Buffer {
  let b =
    typeof val === "number"
      ? Buffer.from(
          val.toString(16).padStart(2, "0").length % 2
            ? "0" + val.toString(16)
            : val.toString(16),
          "hex",
        )
      : Buffer.from(val);
  while (b.length > 1 && b[0] === 0 && (b[1]! & 0x80) === 0) b = b.subarray(1);
  if (b.length === 0) b = Buffer.from([0]);
  if (b[0]! & 0x80) b = Buffer.concat([Buffer.from([0x00]), b]);
  return derWrap(0x02, b);
}

function derOid(oid: string): Buffer {
  const nums = oid.split(".").map(Number);
  const out: number[] = [nums[0]! * 40 + nums[1]!];
  for (let i = 2; i < nums.length; i += 1) {
    let v = nums[i]!;
    const enc: number[] = [v & 0x7f];
    v >>>= 7;
    while (v > 0) {
      enc.unshift((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    out.push(...enc);
  }
  return derWrap(0x06, Buffer.from(out));
}

function derUtc(d: Date): Buffer {
  const pad = (n: number) => String(n).padStart(2, "0");
  const yy = String(d.getUTCFullYear() % 100).padStart(2, "0");
  const str = `${yy}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}Z`;
  return derWrap(0x17, Buffer.from(str, "ascii"));
}

function derToPem(label: string, der: Buffer): string {
  const b64 = der.toString("base64");
  const lines = b64.match(/.{1,64}/g) ?? [];
  return `-----BEGIN ${label}-----\n${lines.join("\n")}\n-----END ${label}-----\n`;
}

const ECDSA_SHA256_ALG = derSeq(derOid("1.2.840.10045.4.3.2"));

export function createTestCa() {
  const caKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const caName = derSeq(derSet(derSeq(derOid("2.5.4.3"), derUtf8("Nexus Test Root CA"))));
  const now = Date.now();
  const serial = randomBytes(8);
  serial[0] = (serial[0]! & 0x7f) | 0x01;
  const tbs = derSeq(
    derExplicit(0, derInt(2)),
    derInt(serial),
    ECDSA_SHA256_ALG,
    caName,
    derSeq(derUtc(new Date(now - 60_000)), derUtc(new Date(now + 7 * 86_400_000))),
    caName,
    caKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
    derExplicit(3, derSeq(derSeq(derOid("2.5.29.19"), derBool(true), derOctet(derSeq(derBool(true)))))),
  );
  const sig = cryptoSign("sha256", tbs, caKeys.privateKey);
  const caCertPem = derToPem("CERTIFICATE", derSeq(tbs, ECDSA_SHA256_ALG, derBitStr(sig)));

  function signLeafSpki(hostname: string, subjectSpkiDer: Buffer): string {
    const leafSerial = randomBytes(8);
    leafSerial[0] = (leafSerial[0]! & 0x7f) | 0x01;
    const leafName = derSeq(derSet(derSeq(derOid("2.5.4.3"), derUtf8(hostname.slice(0, 64)))));
    const leafTbs = derSeq(
      derExplicit(0, derInt(2)),
      derInt(leafSerial),
      ECDSA_SHA256_ALG,
      caName,
      derSeq(derUtc(new Date(now - 60_000)), derUtc(new Date(now + 90 * 86_400_000))),
      leafName,
      subjectSpkiDer,
      derExplicit(
        3,
        derSeq(
          derSeq(derOid("2.5.29.19"), derBool(true), derOctet(derSeq())),
          derSeq(derOid("2.5.29.17"), derOctet(derSeq(derCtxPrim(2, Buffer.from(hostname, "ascii"))))),
        ),
      ),
    );
    const leafSig = cryptoSign("sha256", leafTbs, caKeys.privateKey);
    return derToPem("CERTIFICATE", derSeq(leafTbs, ECDSA_SHA256_ALG, derBitStr(leafSig)));
  }

  return { caCertPem, signLeafSpki };
}

export function createTestNodeTlsCertManager(
  storageDir: string,
  nodeId: string,
  hostname: string,
) {
  const ca = createTestCa();
  const tlsCertManager = new NodeTlsCertManager({
    storageDir,
    nodeId,
    pollIntervalMs: 15,
  });
  const leafKeys = generateKeyPairSync("ec", { namedCurve: "P-256" });
  tlsCertManager.setManualLeafCertForTests(
    hostname,
    ca.signLeafSpki(
      hostname,
      leafKeys.publicKey.export({ format: "der", type: "spki" }) as Buffer,
    ),
    leafKeys.privateKey.export({ format: "pem", type: "pkcs8" }) as string,
  );
  return { ca, tlsCertManager };
}
