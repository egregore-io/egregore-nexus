// Pure-TypeScript ISO/IEC 18004 Byte-mode EC-L QR encoder (Versions 1..=25)
// and crisp SVG renderer with zero external dependencies.

interface VersionSpec {
  version: number;
  totalDataCw: number;
  ecCwPerBlock: number;
  g1Blocks: number;
  g1DataCw: number;
  g2Blocks: number;
  g2DataCw: number;
}

const EC_L_SPECS: readonly VersionSpec[] = [
  { version: 1, totalDataCw: 19, ecCwPerBlock: 7, g1Blocks: 1, g1DataCw: 19, g2Blocks: 0, g2DataCw: 0 },
  { version: 2, totalDataCw: 34, ecCwPerBlock: 10, g1Blocks: 1, g1DataCw: 34, g2Blocks: 0, g2DataCw: 0 },
  { version: 3, totalDataCw: 55, ecCwPerBlock: 15, g1Blocks: 1, g1DataCw: 55, g2Blocks: 0, g2DataCw: 0 },
  { version: 4, totalDataCw: 80, ecCwPerBlock: 20, g1Blocks: 1, g1DataCw: 80, g2Blocks: 0, g2DataCw: 0 },
  { version: 5, totalDataCw: 108, ecCwPerBlock: 26, g1Blocks: 1, g1DataCw: 108, g2Blocks: 0, g2DataCw: 0 },
  { version: 6, totalDataCw: 136, ecCwPerBlock: 18, g1Blocks: 2, g1DataCw: 68, g2Blocks: 0, g2DataCw: 0 },
  { version: 7, totalDataCw: 156, ecCwPerBlock: 20, g1Blocks: 2, g1DataCw: 78, g2Blocks: 0, g2DataCw: 0 },
  { version: 8, totalDataCw: 194, ecCwPerBlock: 24, g1Blocks: 2, g1DataCw: 97, g2Blocks: 0, g2DataCw: 0 },
  { version: 9, totalDataCw: 232, ecCwPerBlock: 30, g1Blocks: 2, g1DataCw: 116, g2Blocks: 0, g2DataCw: 0 },
  { version: 10, totalDataCw: 274, ecCwPerBlock: 18, g1Blocks: 2, g1DataCw: 68, g2Blocks: 2, g2DataCw: 69 },
  { version: 11, totalDataCw: 324, ecCwPerBlock: 20, g1Blocks: 4, g1DataCw: 81, g2Blocks: 0, g2DataCw: 0 },
  { version: 12, totalDataCw: 370, ecCwPerBlock: 24, g1Blocks: 2, g1DataCw: 92, g2Blocks: 2, g2DataCw: 93 },
  { version: 13, totalDataCw: 428, ecCwPerBlock: 26, g1Blocks: 4, g1DataCw: 107, g2Blocks: 0, g2DataCw: 0 },
  { version: 14, totalDataCw: 461, ecCwPerBlock: 30, g1Blocks: 3, g1DataCw: 115, g2Blocks: 1, g2DataCw: 116 },
  { version: 15, totalDataCw: 523, ecCwPerBlock: 22, g1Blocks: 5, g1DataCw: 87, g2Blocks: 1, g2DataCw: 88 },
  { version: 16, totalDataCw: 589, ecCwPerBlock: 24, g1Blocks: 5, g1DataCw: 98, g2Blocks: 1, g2DataCw: 99 },
  { version: 17, totalDataCw: 647, ecCwPerBlock: 28, g1Blocks: 1, g1DataCw: 107, g2Blocks: 5, g2DataCw: 108 },
  { version: 18, totalDataCw: 721, ecCwPerBlock: 30, g1Blocks: 5, g1DataCw: 120, g2Blocks: 1, g2DataCw: 121 },
  { version: 19, totalDataCw: 795, ecCwPerBlock: 28, g1Blocks: 3, g1DataCw: 113, g2Blocks: 4, g2DataCw: 114 },
  { version: 20, totalDataCw: 861, ecCwPerBlock: 28, g1Blocks: 3, g1DataCw: 107, g2Blocks: 5, g2DataCw: 108 },
  { version: 21, totalDataCw: 932, ecCwPerBlock: 28, g1Blocks: 4, g1DataCw: 116, g2Blocks: 4, g2DataCw: 117 },
  { version: 22, totalDataCw: 1006, ecCwPerBlock: 28, g1Blocks: 2, g1DataCw: 111, g2Blocks: 7, g2DataCw: 112 },
  { version: 23, totalDataCw: 1094, ecCwPerBlock: 30, g1Blocks: 4, g1DataCw: 121, g2Blocks: 5, g2DataCw: 122 },
  { version: 24, totalDataCw: 1174, ecCwPerBlock: 30, g1Blocks: 6, g1DataCw: 117, g2Blocks: 4, g2DataCw: 118 },
  { version: 25, totalDataCw: 1276, ecCwPerBlock: 26, g1Blocks: 8, g1DataCw: 106, g2Blocks: 4, g2DataCw: 107 },
];

const ALIGNMENT_CENTERS: Readonly<Record<number, readonly number[]>> = {
  1: [],
  2: [6, 18],
  3: [6, 22],
  4: [6, 26],
  5: [6, 30],
  6: [6, 34],
  7: [6, 22, 38],
  8: [6, 24, 42],
  9: [6, 26, 46],
  10: [6, 28, 50],
  11: [6, 30, 54],
  12: [6, 32, 58],
  13: [6, 34, 62],
  14: [6, 26, 46, 66],
  15: [6, 26, 48, 70],
  16: [6, 26, 50, 74],
  17: [6, 30, 54, 78],
  18: [6, 30, 56, 82],
  19: [6, 30, 58, 86],
  20: [6, 34, 62, 90],
  21: [6, 28, 50, 72, 94],
  22: [6, 26, 50, 74, 98],
  23: [6, 30, 54, 78, 102],
  24: [6, 28, 54, 80, 106],
  25: [6, 32, 58, 84, 110],
};

function charCountBits(version: number): number {
  return version <= 9 ? 8 : 16;
}

function maxBytePayload(spec: VersionSpec): number {
  const headerBits = 4 + charCountBits(spec.version);
  return Math.floor((spec.totalDataCw * 8 - headerBits) / 8);
}

function totalCodewords(spec: VersionSpec): number {
  return spec.totalDataCw + spec.ecCwPerBlock * (spec.g1Blocks + spec.g2Blocks);
}

const GF_EXP = new Uint8Array(512);
const GF_LOG = new Uint8Array(256);
(() => {
  let x = 1;
  for (let i = 0; i < 255; i++) {
    GF_EXP[i] = x;
    GF_EXP[i + 255] = x;
    GF_LOG[x] = i;
    x <<= 1;
    if (x >= 256) x ^= 0x11d;
  }
  GF_EXP[510] = GF_EXP[0]!;
  GF_EXP[511] = GF_EXP[1]!;
})();

function gfMul(a: number, b: number): number {
  if (a === 0 || b === 0) return 0;
  return GF_EXP[GF_LOG[a]! + GF_LOG[b]!]!;
}

function rsGeneratorPoly(ecLen: number): Uint8Array {
  let poly = new Uint8Array([1]);
  for (let i = 0; i < ecLen; i++) {
    const root = GF_EXP[i]!;
    const next = new Uint8Array(poly.length + 1);
    for (let j = 0; j < poly.length; j++) {
      const coef = poly[j]!;
      next[j] = next[j]! ^ coef;
      next[j + 1] = next[j + 1]! ^ gfMul(coef, root);
    }
    poly = next;
  }
  return poly;
}

function rsRemainder(data: Uint8Array, ecLen: number): Uint8Array {
  const gen = rsGeneratorPoly(ecLen);
  const rem = new Uint8Array(ecLen);
  for (let b = 0; b < data.length; b++) {
    const factor = data[b]! ^ rem[0]!;
    rem.copyWithin(0, 1);
    rem[ecLen - 1] = 0;
    for (let i = 0; i < ecLen; i++) {
      rem[i] = rem[i]! ^ gfMul(gen[i + 1]!, factor);
    }
  }
  return rem;
}

class BitWriter {
  private readonly bytes: number[] = [];
  private bits = 0;

  get bitLength(): number {
    return this.bits;
  }

  pushBits(value: number, count: number): void {
    for (let shift = count - 1; shift >= 0; shift--) {
      const bit = (value >>> shift) & 1;
      if (this.bits % 8 === 0) {
        this.bytes.push(bit << 7);
      } else {
        const pos = 7 - (this.bits % 8);
        this.bytes[this.bytes.length - 1]! |= bit << pos;
      }
      this.bits += 1;
    }
  }

  toUint8Array(): Uint8Array {
    return new Uint8Array(this.bytes);
  }
}

function encodeByteModeCodewords(data: Uint8Array, spec: VersionSpec): Uint8Array {
  const writer = new BitWriter();
  writer.pushBits(0b0100, 4);
  writer.pushBits(data.length, charCountBits(spec.version));
  for (let i = 0; i < data.length; i++) {
    writer.pushBits(data[i]!, 8);
  }

  const capacityBits = spec.totalDataCw * 8;
  const terminator = Math.min(4, capacityBits - writer.bitLength);
  writer.pushBits(0, terminator);

  while (writer.bitLength % 8 !== 0) {
    writer.pushBits(0, 1);
  }

  const raw = writer.toUint8Array();
  const out = new Uint8Array(spec.totalDataCw);
  out.set(raw);
  const padBytes = [0xec, 0x11];
  for (let i = raw.length, p = 0; i < spec.totalDataCw; i++, p++) {
    out[i] = padBytes[p % 2]!;
  }
  return out;
}

function interleaveWithEc(data: Uint8Array, spec: VersionSpec): Uint8Array {
  const dataBlocks: Uint8Array[] = [];
  const ecBlocks: Uint8Array[] = [];
  let offset = 0;

  for (let i = 0; i < spec.g1Blocks; i++) {
    const block = data.subarray(offset, offset + spec.g1DataCw);
    offset += spec.g1DataCw;
    ecBlocks.push(rsRemainder(block, spec.ecCwPerBlock));
    dataBlocks.push(block);
  }
  for (let i = 0; i < spec.g2Blocks; i++) {
    const block = data.subarray(offset, offset + spec.g2DataCw);
    offset += spec.g2DataCw;
    ecBlocks.push(rsRemainder(block, spec.ecCwPerBlock));
    dataBlocks.push(block);
  }

  const maxDataCw = Math.max(spec.g1DataCw, spec.g2DataCw);
  const out = new Uint8Array(totalCodewords(spec));
  let idx = 0;
  for (let i = 0; i < maxDataCw; i++) {
    for (const block of dataBlocks) {
      if (i < block.length) {
        out[idx++] = block[i]!;
      }
    }
  }
  for (let i = 0; i < spec.ecCwPerBlock; i++) {
    for (const ec of ecBlocks) {
      out[idx++] = ec[i]!;
    }
  }
  return out;
}

function buildFunctionTemplate(
  version: number,
  size: number,
): { modules: boolean[]; isFn: boolean[] } {
  const modules = new Array<boolean>(size * size).fill(false);
  const isFn = new Array<boolean>(size * size).fill(false);

  const setFn = (r: number, c: number, dark: boolean) => {
    const idx = r * size + c;
    modules[idx] = dark;
    isFn[idx] = true;
  };

  for (const [fr, fc] of [
    [0, 0],
    [0, size - 7],
    [size - 7, 0],
  ] as const) {
    for (let dr = -1; dr <= 7; dr++) {
      for (let dc = -1; dc <= 7; dc++) {
        const r = fr + dr;
        const c = fc + dc;
        if (r < 0 || c < 0 || r >= size || c >= size) continue;
        const dark =
          dr >= 0 &&
          dr <= 6 &&
          dc >= 0 &&
          dc <= 6 &&
          (dr === 0 ||
            dr === 6 ||
            dc === 0 ||
            dc === 6 ||
            (dr >= 2 && dr <= 4 && dc >= 2 && dc <= 4));
        setFn(r, c, dark);
      }
    }
  }

  for (let i = 8; i < size - 8; i++) {
    const dark = i % 2 === 0;
    if (!isFn[6 * size + i]) setFn(6, i, dark);
    if (!isFn[i * size + 6]) setFn(i, 6, dark);
  }

  const centers = ALIGNMENT_CENTERS[version] ?? [];
  for (const cr of centers) {
    for (const cc of centers) {
      const overlapsFinder =
        (cr <= 8 && cc <= 8) ||
        (cr <= 8 && cc >= size - 9) ||
        (cr >= size - 9 && cc <= 8);
      if (overlapsFinder) continue;
      for (let dr = -2; dr <= 2; dr++) {
        for (let dc = -2; dc <= 2; dc++) {
          const dark = Math.abs(dr) === 2 || Math.abs(dc) === 2 || (dr === 0 && dc === 0);
          setFn(cr + dr, cc + dc, dark);
        }
      }
    }
  }

  setFn(size - 8, 8, true);

  for (let i = 0; i <= 8; i++) {
    if (i !== 6) {
      isFn[8 * size + i] = true;
      isFn[i * size + 8] = true;
    }
  }
  for (let i = size - 8; i < size; i++) {
    isFn[8 * size + i] = true;
  }
  for (let i = size - 7; i < size; i++) {
    isFn[i * size + 8] = true;
  }

  if (version >= 7) {
    for (let r = 0; r < 6; r++) {
      for (let c = size - 11; c < size - 8; c++) {
        isFn[r * size + c] = true;
        isFn[c * size + r] = true;
      }
    }
  }

  return { modules, isFn };
}

function placeDataBits(
  template: readonly boolean[],
  isFn: readonly boolean[],
  size: number,
  codewords: Uint8Array,
): boolean[] {
  const modules = template.slice();
  const totalBits = codewords.length * 8;
  let bitIdx = 0;
  let right = size - 1;
  let upward = true;

  while (right >= 1) {
    if (right === 6) right -= 1;
    for (let step = 0; step < size; step++) {
      const r = upward ? size - 1 - step : step;
      for (let offset = 0; offset < 2; offset++) {
        const c = right - offset;
        const idx = r * size + c;
        if (isFn[idx]) continue;
        let bit = false;
        if (bitIdx < totalBits) {
          const byte = codewords[bitIdx >> 3]!;
          bit = ((byte >>> (7 - (bitIdx & 7))) & 1) === 1;
        }
        modules[idx] = bit;
        bitIdx += 1;
      }
    }
    upward = !upward;
    right -= 2;
  }
  return modules;
}

function maskPredicate(mask: number, r: number, c: number): boolean {
  switch (mask) {
    case 0:
      return (r + c) % 2 === 0;
    case 1:
      return r % 2 === 0;
    case 2:
      return c % 3 === 0;
    case 3:
      return (r + c) % 3 === 0;
    case 4:
      return (Math.floor(r / 2) + Math.floor(c / 3)) % 2 === 0;
    case 5:
      return ((r * c) % 2) + ((r * c) % 3) === 0;
    case 6:
      return (((r * c) % 2) + ((r * c) % 3)) % 2 === 0;
    case 7:
      return (((r + c) % 2) + ((r * c) % 3)) % 2 === 0;
    default:
      return false;
  }
}

function applyMask(modules: boolean[], isFn: readonly boolean[], size: number, mask: number): void {
  for (let r = 0; r < size; r++) {
    for (let c = 0; c < size; c++) {
      const idx = r * size + c;
      if (!isFn[idx] && maskPredicate(mask, r, c)) {
        modules[idx] = !modules[idx];
      }
    }
  }
}

export function formatInfoBitsL(mask: number): number {
  const data = (0b01 << 3) | (mask & 0x07);
  let rem = data << 10;
  for (let shift = 14; shift >= 10; shift--) {
    if (((rem >>> shift) & 1) !== 0) {
      rem ^= 0x537 << (shift - 10);
    }
  }
  return ((data << 10) | rem) ^ 0x5412;
}

export function versionInfoBits(version: number): number {
  let rem = version << 12;
  for (let shift = 17; shift >= 12; shift--) {
    if (((rem >>> shift) & 1) !== 0) {
      rem ^= 0x1f25 << (shift - 12);
    }
  }
  return (version << 12) | rem;
}

function writeFormatInfo(modules: boolean[], size: number, mask: number): void {
  const bits = formatInfoBitsL(mask);
  const bit = (pos: number): boolean => ((bits >>> pos) & 1) === 1;

  modules[8 * size + 0] = bit(14);
  modules[8 * size + 1] = bit(13);
  modules[8 * size + 2] = bit(12);
  modules[8 * size + 3] = bit(11);
  modules[8 * size + 4] = bit(10);
  modules[8 * size + 5] = bit(9);
  modules[8 * size + 7] = bit(8);
  modules[8 * size + 8] = bit(7);
  modules[7 * size + 8] = bit(6);
  modules[5 * size + 8] = bit(5);
  modules[4 * size + 8] = bit(4);
  modules[3 * size + 8] = bit(3);
  modules[2 * size + 8] = bit(2);
  modules[1 * size + 8] = bit(1);
  modules[0 * size + 8] = bit(0);

  for (let offset = 0; offset < 7; offset++) {
    modules[(size - 1 - offset) * size + 8] = bit(14 - offset);
  }
  for (let offset = 0; offset < 8; offset++) {
    modules[8 * size + (size - 8 + offset)] = bit(7 - offset);
  }
}

function writeVersionInfo(modules: boolean[], size: number, version: number): void {
  const bits = versionInfoBits(version);
  for (let i = 0; i < 18; i++) {
    const dark = ((bits >>> i) & 1) === 1;
    const a = Math.floor(i / 3);
    const b = size - 11 + (i % 3);
    modules[a * size + b] = dark;
    modules[b * size + a] = dark;
  }
}

function penaltyScore(modules: readonly boolean[], size: number): number {
  let score = 0;

  for (const isRow of [true, false]) {
    for (let i = 0; i < size; i++) {
      let runColor = false;
      let runLen = 0;
      let history = 0;
      for (let j = 0; j < size; j++) {
        const dark = isRow ? modules[i * size + j]! : modules[j * size + i]!;
        if (j === 0 || dark !== runColor) {
          runColor = dark;
          runLen = 1;
        } else {
          runLen += 1;
          if (runLen === 5) score += 3;
          else if (runLen > 5) score += 1;
        }
        history = ((history << 1) | (dark ? 1 : 0)) & 0x7ff;
        if (j >= 10 && (history === 0b101_1101_0000 || history === 0b000_0101_1101)) {
          score += 40;
        }
      }
    }
  }

  for (let r = 0; r < size - 1; r++) {
    for (let c = 0; c < size - 1; c++) {
      const v = modules[r * size + c];
      if (
        modules[r * size + c + 1] === v &&
        modules[(r + 1) * size + c] === v &&
        modules[(r + 1) * size + c + 1] === v
      ) {
        score += 3;
      }
    }
  }

  let darkCount = 0;
  for (let i = 0; i < modules.length; i++) {
    if (modules[i]) darkCount += 1;
  }
  const total = modules.length;
  const k = Math.floor(Math.abs(darkCount * 20 - 10 * total) / total);
  score += k * 10;

  return score;
}

export interface QrMatrixResult {
  size: number;
  modules: boolean[];
  version: number;
  mask: number;
}

export function encodeQrMatrix(text: string): QrMatrixResult {
  const bytes = new TextEncoder().encode(text);
  if (bytes.length === 0) {
    throw new Error("QR payload cannot be empty");
  }
  const spec = EC_L_SPECS.find((s) => bytes.length <= maxBytePayload(s));
  if (!spec) {
    const max = maxBytePayload(EC_L_SPECS[EC_L_SPECS.length - 1]!);
    throw new Error(`QR payload length ${bytes.length} bytes exceeds max supported capacity (${max} bytes)`);
  }

  const dataCodewords = encodeByteModeCodewords(bytes, spec);
  const interleaved = interleaveWithEc(dataCodewords, spec);
  const size = 17 + 4 * spec.version;
  const { modules: baseModules, isFn } = buildFunctionTemplate(spec.version, size);
  const unmasked = placeDataBits(baseModules, isFn, size, interleaved);

  let bestMask = 0;
  let bestScore = Number.POSITIVE_INFINITY;
  let bestModules: boolean[] = [];

  for (let mask = 0; mask < 8; mask++) {
    const candidate = unmasked.slice();
    applyMask(candidate, isFn, size, mask);
    writeFormatInfo(candidate, size, mask);
    if (spec.version >= 7) {
      writeVersionInfo(candidate, size, spec.version);
    }
    const score = penaltyScore(candidate, size);
    if (score < bestScore) {
      bestScore = score;
      bestMask = mask;
      bestModules = candidate;
    }
  }

  return {
    size,
    modules: bestModules,
    version: spec.version,
    mask: bestMask,
  };
}

function escapeXmlAttr(value: string): string {
  return value
    .replace(/&/g, "&amp;")
    .replace(/"/g, "&quot;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

export function renderQrSvg(
  text: string,
  options?: { quietZone?: number; className?: string },
): string {
  const { size, modules } = encodeQrMatrix(text);
  const quiet = Math.max(0, Math.floor(options?.quietZone ?? 2));
  const total = size + quiet * 2;
  const segments: string[] = [];

  for (let r = 0; r < size; r++) {
    let c = 0;
    while (c < size) {
      if (!modules[r * size + c]) {
        c += 1;
        continue;
      }
      const start = c;
      while (c < size && modules[r * size + c]) {
        c += 1;
      }
      const run = c - start;
      segments.push(`M${start + quiet} ${r + quiet}h${run}v1h-${run}z`);
    }
  }

  const classAttr = options?.className ? ` class="${escapeXmlAttr(options.className)}"` : "";
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${total} ${total}" shape-rendering="crispEdges" role="img" aria-label="Device pairing QR code"${classAttr}><rect width="${total}" height="${total}" fill="#ffffff"/><path d="${segments.join("")}" fill="#000000"/></svg>`;
}
