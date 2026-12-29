//! Compact pure-Rust ISO/IEC 18004 QR Code encoder (Byte mode, Error Correction Level L)
//! and UTF-8 half-block terminal renderer.
//!
//! Supports QR Versions 1..=25 (up to 1,273 bytes in Byte mode EC-L), which easily covers both
//! short pairing codes and full signed `qrPayload` JSON objects without external dependencies.

use std::fmt;

/// Error returned when QR encoding fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QrError {
    /// Input is empty or exceeds the maximum Version 25 EC-L byte capacity (1,273 bytes).
    PayloadTooLarge { len: usize, max: usize },
}

impl fmt::Display for QrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PayloadTooLarge { len, max } => {
                write!(
                    f,
                    "QR payload length {len} bytes exceeds max supported capacity ({max} bytes)"
                )
            }
        }
    }
}

impl std::error::Error for QrError {}

#[derive(Debug, Clone, Copy)]
struct VersionSpec {
    version: u8,
    total_data_cw: usize,
    ec_cw_per_block: usize,
    g1_blocks: usize,
    g1_data_cw: usize,
    g2_blocks: usize,
    g2_data_cw: usize,
}

impl VersionSpec {
    const fn total_codewords(self) -> usize {
        self.total_data_cw + self.ec_cw_per_block * (self.g1_blocks + self.g2_blocks)
    }

    const fn char_count_bits(self) -> usize {
        if self.version <= 9 {
            8
        } else {
            16
        }
    }

    const fn max_byte_payload(self) -> usize {
        let header_bits = 4 + self.char_count_bits();
        (self.total_data_cw * 8 - header_bits) / 8
    }
}

/// ISO/IEC 18004 Table 9 — Error Correction Level L block parameters for Versions 1..=25.
const EC_L_SPECS: [VersionSpec; 25] = [
    VersionSpec {
        version: 1,
        total_data_cw: 19,
        ec_cw_per_block: 7,
        g1_blocks: 1,
        g1_data_cw: 19,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 2,
        total_data_cw: 34,
        ec_cw_per_block: 10,
        g1_blocks: 1,
        g1_data_cw: 34,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 3,
        total_data_cw: 55,
        ec_cw_per_block: 15,
        g1_blocks: 1,
        g1_data_cw: 55,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 4,
        total_data_cw: 80,
        ec_cw_per_block: 20,
        g1_blocks: 1,
        g1_data_cw: 80,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 5,
        total_data_cw: 108,
        ec_cw_per_block: 26,
        g1_blocks: 1,
        g1_data_cw: 108,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 6,
        total_data_cw: 136,
        ec_cw_per_block: 18,
        g1_blocks: 2,
        g1_data_cw: 68,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 7,
        total_data_cw: 156,
        ec_cw_per_block: 20,
        g1_blocks: 2,
        g1_data_cw: 78,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 8,
        total_data_cw: 194,
        ec_cw_per_block: 24,
        g1_blocks: 2,
        g1_data_cw: 97,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 9,
        total_data_cw: 232,
        ec_cw_per_block: 30,
        g1_blocks: 2,
        g1_data_cw: 116,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 10,
        total_data_cw: 274,
        ec_cw_per_block: 18,
        g1_blocks: 2,
        g1_data_cw: 68,
        g2_blocks: 2,
        g2_data_cw: 69,
    },
    VersionSpec {
        version: 11,
        total_data_cw: 324,
        ec_cw_per_block: 20,
        g1_blocks: 4,
        g1_data_cw: 81,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 12,
        total_data_cw: 370,
        ec_cw_per_block: 24,
        g1_blocks: 2,
        g1_data_cw: 92,
        g2_blocks: 2,
        g2_data_cw: 93,
    },
    VersionSpec {
        version: 13,
        total_data_cw: 428,
        ec_cw_per_block: 26,
        g1_blocks: 4,
        g1_data_cw: 107,
        g2_blocks: 0,
        g2_data_cw: 0,
    },
    VersionSpec {
        version: 14,
        total_data_cw: 461,
        ec_cw_per_block: 30,
        g1_blocks: 3,
        g1_data_cw: 115,
        g2_blocks: 1,
        g2_data_cw: 116,
    },
    VersionSpec {
        version: 15,
        total_data_cw: 523,
        ec_cw_per_block: 22,
        g1_blocks: 5,
        g1_data_cw: 87,
        g2_blocks: 1,
        g2_data_cw: 88,
    },
    VersionSpec {
        version: 16,
        total_data_cw: 589,
        ec_cw_per_block: 24,
        g1_blocks: 5,
        g1_data_cw: 98,
        g2_blocks: 1,
        g2_data_cw: 99,
    },
    VersionSpec {
        version: 17,
        total_data_cw: 647,
        ec_cw_per_block: 28,
        g1_blocks: 1,
        g1_data_cw: 107,
        g2_blocks: 5,
        g2_data_cw: 108,
    },
    VersionSpec {
        version: 18,
        total_data_cw: 721,
        ec_cw_per_block: 30,
        g1_blocks: 5,
        g1_data_cw: 120,
        g2_blocks: 1,
        g2_data_cw: 121,
    },
    VersionSpec {
        version: 19,
        total_data_cw: 795,
        ec_cw_per_block: 28,
        g1_blocks: 3,
        g1_data_cw: 113,
        g2_blocks: 4,
        g2_data_cw: 114,
    },
    VersionSpec {
        version: 20,
        total_data_cw: 861,
        ec_cw_per_block: 28,
        g1_blocks: 3,
        g1_data_cw: 107,
        g2_blocks: 5,
        g2_data_cw: 108,
    },
    VersionSpec {
        version: 21,
        total_data_cw: 932,
        ec_cw_per_block: 28,
        g1_blocks: 4,
        g1_data_cw: 116,
        g2_blocks: 4,
        g2_data_cw: 117,
    },
    VersionSpec {
        version: 22,
        total_data_cw: 1006,
        ec_cw_per_block: 28,
        g1_blocks: 2,
        g1_data_cw: 111,
        g2_blocks: 7,
        g2_data_cw: 112,
    },
    VersionSpec {
        version: 23,
        total_data_cw: 1094,
        ec_cw_per_block: 30,
        g1_blocks: 4,
        g1_data_cw: 121,
        g2_blocks: 5,
        g2_data_cw: 122,
    },
    VersionSpec {
        version: 24,
        total_data_cw: 1174,
        ec_cw_per_block: 30,
        g1_blocks: 6,
        g1_data_cw: 117,
        g2_blocks: 4,
        g2_data_cw: 118,
    },
    VersionSpec {
        version: 25,
        total_data_cw: 1276,
        ec_cw_per_block: 26,
        g1_blocks: 8,
        g1_data_cw: 106,
        g2_blocks: 4,
        g2_data_cw: 107,
    },
];

/// ISO/IEC 18004 Table E.1 — Alignment pattern center coordinates for Versions 1..=25.
fn alignment_centers(version: u8) -> &'static [usize] {
    match version {
        1 => &[],
        2 => &[6, 18],
        3 => &[6, 22],
        4 => &[6, 26],
        5 => &[6, 30],
        6 => &[6, 34],
        7 => &[6, 22, 38],
        8 => &[6, 24, 42],
        9 => &[6, 26, 46],
        10 => &[6, 28, 50],
        11 => &[6, 30, 54],
        12 => &[6, 32, 58],
        13 => &[6, 34, 62],
        14 => &[6, 26, 46, 66],
        15 => &[6, 26, 48, 70],
        16 => &[6, 26, 50, 74],
        17 => &[6, 30, 54, 78],
        18 => &[6, 30, 56, 82],
        19 => &[6, 30, 58, 86],
        20 => &[6, 34, 62, 90],
        21 => &[6, 28, 50, 72, 94],
        22 => &[6, 26, 50, 74, 98],
        23 => &[6, 30, 54, 78, 102],
        24 => &[6, 28, 54, 80, 106],
        25 => &[6, 32, 58, 84, 110],
        _ => &[],
    }
}

/// An encoded QR matrix (`true` = dark module, `false` = light module).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QrCode {
    version: u8,
    size: usize,
    mask: u8,
    modules: Vec<bool>,
}

impl QrCode {
    /// Encode arbitrary bytes in ISO/IEC 18004 Byte mode at Error Correction Level L.
    pub fn encode_bytes(data: &[u8]) -> Result<Self, QrError> {
        let spec = EC_L_SPECS
            .iter()
            .copied()
            .find(|s| data.len() <= s.max_byte_payload())
            .ok_or_else(|| QrError::PayloadTooLarge {
                len: data.len(),
                max: EC_L_SPECS[EC_L_SPECS.len() - 1].max_byte_payload(),
            })?;

        let data_codewords = encode_byte_mode_codewords(data, spec);
        let interleaved = interleave_with_ec(&data_codewords, spec);

        let size = 17 + 4 * usize::from(spec.version);
        let (base_modules, is_function) = build_function_template(spec.version, size);
        let unmasked = place_data_bits(&base_modules, &is_function, size, &interleaved);

        let mut best_mask = 0u8;
        let mut best_score = u32::MAX;
        let mut best_modules = Vec::new();

        for mask in 0..8u8 {
            let mut candidate = unmasked.clone();
            apply_mask(&mut candidate, &is_function, size, mask);
            write_format_info(&mut candidate, size, mask);
            if spec.version >= 7 {
                write_version_info(&mut candidate, size, spec.version);
            }
            let score = penalty_score(&candidate, size);
            if score < best_score {
                best_score = score;
                best_mask = mask;
                best_modules = candidate;
            }
        }

        Ok(Self {
            version: spec.version,
            size,
            mask: best_mask,
            modules: best_modules,
        })
    }

    pub fn version(&self) -> u8 {
        self.version
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn mask(&self) -> u8 {
        self.mask
    }

    /// Returns `true` if the module at `(row, col)` is dark.
    pub fn get(&self, row: usize, col: usize) -> bool {
        self.modules[row * self.size + col]
    }

    /// Render the QR code as compact UTF-8 half-blocks (`▀`, `▄`, `█`, ` `) with a 2-module quiet
    /// zone. Uses positive contrast for dark terminal backgrounds (light modules = foreground `█`,
    /// dark modules = background ` `) so mobile cameras scan reliably on dark terminals.
    pub fn render_terminal_half_blocks(&self) -> String {
        self.render_half_blocks(2, true)
    }

    /// Render using UTF-8 half-blocks with configurable quiet zone and polarity.
    pub fn render_half_blocks(&self, quiet_modules: usize, light_is_fg: bool) -> String {
        let total = self.size + 2 * quiet_modules;
        let is_fg = |r: isize, c: isize| -> bool {
            let qr_r = r - quiet_modules as isize;
            let qr_c = c - quiet_modules as isize;
            let dark = if qr_r >= 0
                && qr_c >= 0
                && (qr_r as usize) < self.size
                && (qr_c as usize) < self.size
            {
                self.get(qr_r as usize, qr_c as usize)
            } else {
                false
            };
            if light_is_fg {
                !dark
            } else {
                dark
            }
        };

        let mut lines = Vec::with_capacity(total.div_ceil(2));
        let mut r = 0usize;
        while r < total {
            let mut line = String::with_capacity(total);
            for c in 0..total {
                let top = is_fg(r as isize, c as isize);
                let bot = if r + 1 < total {
                    is_fg((r + 1) as isize, c as isize)
                } else {
                    light_is_fg
                };
                let ch = match (top, bot) {
                    (true, true) => '█',
                    (true, false) => '▀',
                    (false, true) => '▄',
                    (false, false) => ' ',
                };
                line.push(ch);
            }
            lines.push(line);
            r += 2;
        }
        lines.join("\n")
    }
}

fn encode_byte_mode_codewords(data: &[u8], spec: VersionSpec) -> Vec<u8> {
    let mut bits = BitWriter::with_capacity(spec.total_data_cw * 8);
    // Byte mode indicator: 0b0100
    bits.push_bits(0b0100, 4);
    bits.push_bits(data.len() as u32, spec.char_count_bits());
    for &b in data {
        bits.push_bits(u32::from(b), 8);
    }

    let capacity_bits = spec.total_data_cw * 8;
    let terminator = (capacity_bits - bits.bit_len()).min(4);
    bits.push_bits(0, terminator);

    while !bits.bit_len().is_multiple_of(8) {
        bits.push_bits(0, 1);
    }

    let mut codewords = bits.into_bytes();
    let pad_bytes = [0xECu8, 0x11u8];
    let mut idx = 0usize;
    while codewords.len() < spec.total_data_cw {
        codewords.push(pad_bytes[idx % 2]);
        idx += 1;
    }
    codewords
}

struct BitWriter {
    bytes: Vec<u8>,
    bit_len: usize,
}

impl BitWriter {
    fn with_capacity(bits: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(bits.div_ceil(8)),
            bit_len: 0,
        }
    }

    fn bit_len(&self) -> usize {
        self.bit_len
    }

    fn push_bits(&mut self, value: u32, count: usize) {
        for shift in (0..count).rev() {
            let bit = ((value >> shift) & 1) as u8;
            if self.bit_len.is_multiple_of(8) {
                self.bytes.push(bit << 7);
            } else {
                let pos = 7 - (self.bit_len % 8);
                let last = self.bytes.len() - 1;
                self.bytes[last] |= bit << pos;
            }
            self.bit_len += 1;
        }
    }

    fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

struct Gf256 {
    exp: [u8; 512],
    log: [u8; 256],
}

impl Gf256 {
    const fn new() -> Self {
        let mut exp = [0u8; 512];
        let mut log = [0u8; 256];
        let mut x: u16 = 1;
        let mut i = 0usize;
        while i < 255 {
            exp[i] = x as u8;
            exp[i + 255] = x as u8;
            log[x as usize] = i as u8;
            x <<= 1;
            if x >= 256 {
                x ^= 0x11d;
            }
            i += 1;
        }
        exp[510] = exp[0];
        exp[511] = exp[1];
        Self { exp, log }
    }

    const fn mul(&self, a: u8, b: u8) -> u8 {
        if a == 0 || b == 0 {
            0
        } else {
            self.exp[self.log[a as usize] as usize + self.log[b as usize] as usize]
        }
    }
}

const GF: Gf256 = Gf256::new();

fn rs_generator_poly(ec_len: usize) -> Vec<u8> {
    let mut poly = vec![1u8];
    for i in 0..ec_len {
        let root = GF.exp[i];
        let mut next = vec![0u8; poly.len() + 1];
        for (j, &coef) in poly.iter().enumerate() {
            next[j] ^= coef;
            next[j + 1] ^= GF.mul(coef, root);
        }
        poly = next;
    }
    poly
}

fn rs_remainder(data: &[u8], ec_len: usize) -> Vec<u8> {
    let gen = rs_generator_poly(ec_len);
    let mut rem = vec![0u8; ec_len];
    for &byte in data {
        let factor = byte ^ rem[0];
        rem.copy_within(1.., 0);
        rem[ec_len - 1] = 0;
        for i in 0..ec_len {
            rem[i] ^= GF.mul(gen[i + 1], factor);
        }
    }
    rem
}

fn interleave_with_ec(data: &[u8], spec: VersionSpec) -> Vec<u8> {
    let total_blocks = spec.g1_blocks + spec.g2_blocks;
    let mut data_blocks: Vec<&[u8]> = Vec::with_capacity(total_blocks);
    let mut ec_blocks: Vec<Vec<u8>> = Vec::with_capacity(total_blocks);

    let mut offset = 0usize;
    for _ in 0..spec.g1_blocks {
        let block = &data[offset..offset + spec.g1_data_cw];
        offset += spec.g1_data_cw;
        ec_blocks.push(rs_remainder(block, spec.ec_cw_per_block));
        data_blocks.push(block);
    }
    for _ in 0..spec.g2_blocks {
        let block = &data[offset..offset + spec.g2_data_cw];
        offset += spec.g2_data_cw;
        ec_blocks.push(rs_remainder(block, spec.ec_cw_per_block));
        data_blocks.push(block);
    }
    debug_assert_eq!(offset, data.len());

    let max_data_cw = spec.g1_data_cw.max(spec.g2_data_cw);
    let mut out = Vec::with_capacity(spec.total_codewords());

    for i in 0..max_data_cw {
        for block in &data_blocks {
            if let Some(&b) = block.get(i) {
                out.push(b);
            }
        }
    }
    for i in 0..spec.ec_cw_per_block {
        for ec in &ec_blocks {
            out.push(ec[i]);
        }
    }
    out
}

fn build_function_template(version: u8, size: usize) -> (Vec<bool>, Vec<bool>) {
    let mut modules = vec![false; size * size];
    let mut is_fn = vec![false; size * size];

    fn set_fn(
        modules: &mut [bool],
        is_fn: &mut [bool],
        size: usize,
        r: usize,
        c: usize,
        dark: bool,
    ) {
        let idx = r * size + c;
        modules[idx] = dark;
        is_fn[idx] = true;
    }

    // Three 7x7 finder patterns + 1-module separators.
    for &(fr, fc) in &[(0usize, 0usize), (0, size - 7), (size - 7, 0)] {
        for dr in -1isize..=7 {
            for dc in -1isize..=7 {
                let r = fr as isize + dr;
                let c = fc as isize + dc;
                if r < 0 || c < 0 || r >= size as isize || c >= size as isize {
                    continue;
                }
                let dark = (0..=6).contains(&dr)
                    && (0..=6).contains(&dc)
                    && (dr == 0
                        || dr == 6
                        || dc == 0
                        || dc == 6
                        || ((2..=4).contains(&dr) && (2..=4).contains(&dc)));
                set_fn(&mut modules, &mut is_fn, size, r as usize, c as usize, dark);
            }
        }
    }

    // Timing patterns on row 6 and col 6.
    for i in 8..(size - 8) {
        let dark = i % 2 == 0;
        if !is_fn[6 * size + i] {
            set_fn(&mut modules, &mut is_fn, size, 6, i, dark);
        }
        if !is_fn[i * size + 6] {
            set_fn(&mut modules, &mut is_fn, size, i, 6, dark);
        }
    }

    // Alignment patterns (5x5), skipping the three finder corners.
    let centers = alignment_centers(version);
    for &cr in centers {
        for &cc in centers {
            let overlaps_finder =
                (cr <= 8 && cc <= 8) || (cr <= 8 && cc >= size - 9) || (cr >= size - 9 && cc <= 8);
            if overlaps_finder {
                continue;
            }
            for dr in -2isize..=2 {
                for dc in -2isize..=2 {
                    let r = (cr as isize + dr) as usize;
                    let c = (cc as isize + dc) as usize;
                    let dark = dr.abs() == 2 || dc.abs() == 2 || (dr == 0 && dc == 0);
                    set_fn(&mut modules, &mut is_fn, size, r, c, dark);
                }
            }
        }
    }

    // Always-dark module at (4*version + 9, 8).
    set_fn(&mut modules, &mut is_fn, size, size - 8, 8, true);

    // Reserve format information areas around top-left, bottom-left, top-right.
    for i in 0..=8 {
        if i != 6 {
            is_fn[8 * size + i] = true;
            is_fn[i * size + 8] = true;
        }
    }
    for i in (size - 8)..size {
        is_fn[8 * size + i] = true;
    }
    for i in (size - 7)..size {
        is_fn[i * size + 8] = true;
    }

    // Reserve version information blocks for Version >= 7.
    if version >= 7 {
        for r in 0..6 {
            for c in (size - 11)..(size - 8) {
                is_fn[r * size + c] = true;
                is_fn[c * size + r] = true;
            }
        }
    }

    (modules, is_fn)
}

fn place_data_bits(template: &[bool], is_fn: &[bool], size: usize, codewords: &[u8]) -> Vec<bool> {
    let mut modules = template.to_vec();
    let total_bits = codewords.len() * 8;
    let mut bit_idx = 0usize;

    let mut right = size as isize - 1;
    let mut upward = true;
    while right >= 1 {
        if right == 6 {
            right -= 1;
        }
        for step in 0..size {
            let r = if upward { size - 1 - step } else { step };
            for offset in 0..2usize {
                let c = (right - offset as isize) as usize;
                let idx = r * size + c;
                if is_fn[idx] {
                    continue;
                }
                let bit = if bit_idx < total_bits {
                    let byte = codewords[bit_idx / 8];
                    ((byte >> (7 - (bit_idx % 8))) & 1) == 1
                } else {
                    false
                };
                modules[idx] = bit;
                bit_idx += 1;
            }
        }
        upward = !upward;
        right -= 2;
    }
    modules
}

fn mask_predicate(mask: u8, r: usize, c: usize) -> bool {
    match mask {
        0 => (r + c).is_multiple_of(2),
        1 => r.is_multiple_of(2),
        2 => c.is_multiple_of(3),
        3 => (r + c).is_multiple_of(3),
        4 => ((r / 2) + (c / 3)).is_multiple_of(2),
        5 => (r * c) % 2 + (r * c) % 3 == 0,
        6 => ((r * c) % 2 + (r * c) % 3).is_multiple_of(2),
        7 => ((r + c) % 2 + (r * c) % 3).is_multiple_of(2),
        _ => false,
    }
}

fn apply_mask(modules: &mut [bool], is_fn: &[bool], size: usize, mask: u8) {
    for r in 0..size {
        for c in 0..size {
            let idx = r * size + c;
            if !is_fn[idx] && mask_predicate(mask, r, c) {
                modules[idx] = !modules[idx];
            }
        }
    }
}

/// Compute the 15-bit BCH(15,5) format information for EC Level L (`0b01`) and mask `0..=7`.
pub fn format_info_bits_l(mask: u8) -> u16 {
    // ISO/IEC 18004: L = 0b01
    let data = (0b01u16 << 3) | u16::from(mask & 0x07);
    let mut rem = data << 10;
    for shift in (10..=14).rev() {
        if ((rem >> shift) & 1) != 0 {
            rem ^= 0x537 << (shift - 10);
        }
    }
    ((data << 10) | rem) ^ 0x5412
}

/// Compute the 18-bit BCH(18,6) version information for Version `7..=40`.
pub fn version_info_bits(version: u8) -> u32 {
    let data = u32::from(version);
    let mut rem = data << 12;
    for shift in (12..=17).rev() {
        if ((rem >> shift) & 1) != 0 {
            rem ^= 0x1F25 << (shift - 12);
        }
    }
    (data << 12) | rem
}

fn write_format_info(modules: &mut [bool], size: usize, mask: u8) {
    let bits = format_info_bits_l(mask);
    let bit = |pos: usize| ((bits >> pos) & 1) == 1;

    // Copy 1 (top-left)
    modules[8 * size] = bit(14);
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
    modules[size + 8] = bit(1);
    modules[8] = bit(0);

    // Copy 2 (bottom-left and top-right)
    for offset in 0..7 {
        modules[(size - 1 - offset) * size + 8] = bit(14 - offset);
    }
    for offset in 0..8 {
        modules[8 * size + (size - 8 + offset)] = bit(7 - offset);
    }
}

fn write_version_info(modules: &mut [bool], size: usize, version: u8) {
    let bits = version_info_bits(version);
    for i in 0..18 {
        let dark = ((bits >> i) & 1) == 1;
        let a = i / 3;
        let b = (size - 11) + (i % 3);
        modules[a * size + b] = dark;
        modules[b * size + a] = dark;
    }
}

fn penalty_score(modules: &[bool], size: usize) -> u32 {
    let mut score = 0u32;

    // N1 + N3 across rows and columns
    for is_row in [true, false] {
        for i in 0..size {
            let mut run_color = false;
            let mut run_len = 0u32;
            let mut history = 0u16;
            for j in 0..size {
                let dark = if is_row {
                    modules[i * size + j]
                } else {
                    modules[j * size + i]
                };
                if j == 0 || dark != run_color {
                    run_color = dark;
                    run_len = 1;
                } else {
                    run_len += 1;
                    if run_len == 5 {
                        score += 3;
                    } else if run_len > 5 {
                        score += 1;
                    }
                }
                history = ((history << 1) | u16::from(dark)) & 0x7FF;
                if j >= 10 && (history == 0b101_1101_0000 || history == 0b000_0101_1101) {
                    score += 40;
                }
            }
        }
    }

    // N2: 2x2 blocks of same color
    for r in 0..(size - 1) {
        for c in 0..(size - 1) {
            let v = modules[r * size + c];
            if modules[r * size + c + 1] == v
                && modules[(r + 1) * size + c] == v
                && modules[(r + 1) * size + c + 1] == v
            {
                score += 3;
            }
        }
    }

    // N4: dark module balance around 50%
    let dark_count = modules.iter().filter(|&&m| m).count();
    let total = modules.len();
    let k = (dark_count * 20).abs_diff(10 * total) / total;
    score += (k as u32) * 10;

    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_and_version_bch_match_iso_18004_vectors() {
        // Known ISO/IEC 18004 Table C.1 format info values for EC Level L (masks 0..=7)
        let expected_l = [
            0x77C4, 0x72F3, 0x7DAA, 0x789D, 0x662F, 0x6318, 0x6C41, 0x6976,
        ];
        for (mask, &expected) in expected_l.iter().enumerate() {
            assert_eq!(format_info_bits_l(mask as u8), expected, "mask {mask}");
        }

        // Known ISO/IEC 18004 Table D.1 version info values for V7 and V10
        assert_eq!(version_info_bits(7), 0x07C94);
        assert_eq!(version_info_bits(10), 0x0A4D3);
    }

    #[test]
    fn all_supported_versions_have_exact_module_counts_and_remainder_bits() {
        for spec in EC_L_SPECS {
            let size = 17 + 4 * usize::from(spec.version);
            let (_, is_fn) = build_function_template(spec.version, size);
            let data_modules = is_fn.iter().filter(|&&f| !f).count();
            let expected_rem = match spec.version {
                1 | 7..=13 => 0,
                2..=6 => 7,
                14..=20 => 3,
                21..=27 => 4,
                _ => unreachable!(),
            };
            assert_eq!(
                data_modules / 8,
                spec.total_codewords(),
                "version {} codeword count mismatch",
                spec.version
            );
            assert_eq!(
                data_modules % 8,
                expected_rem,
                "version {} remainder bits mismatch",
                spec.version
            );
        }
    }

    #[test]
    fn reed_solomon_codewords_evaluate_to_zero_at_generator_roots() {
        let payload = [
            0x40u8, 0x83, 0x03, 0x13, 0x23, 0x33, 0x43, 0x53, 0x63, 0x70, 0xEC, 0x11, 0xEC, 0x11,
            0xEC, 0x11, 0xEC, 0x11, 0xEC,
        ];
        let ec = rs_remainder(&payload, 7);
        assert_eq!(ec.len(), 7);

        let mut full = payload.to_vec();
        full.extend_from_slice(&ec);

        // Verify polynomial evaluation at alpha^0 .. alpha^6 equals 0 in GF(256).
        for root_pow in 0..7usize {
            let root = GF.exp[root_pow];
            let mut acc = 0u8;
            for &coef in &full {
                acc = GF.mul(acc, root) ^ coef;
            }
            assert_eq!(acc, 0, "RS syndrome non-zero at alpha^{root_pow}");
        }
    }

    #[test]
    fn qr_matrix_invariants_hold_for_short_and_pairing_json_payloads() {
        let short_qr = QrCode::encode_bytes(b"https://nexus.local/pair?c=123").unwrap();
        assert_eq!(short_qr.version(), 2);
        assert_eq!(short_qr.size(), 25);
        assert_qr_structural_invariants(&short_qr);

        let pairing_json = serde_json::json!({
            "version": 1,
            "nodeId": "11111111-1111-4111-8111-111111111111",
            "keyEpoch": 1,
            "signingFingerprint": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "publicKeySpkiB64": "MCowBQYDK2VwAyEA1234567890abcdefghijklmnopqrstuvwxyz12=",
            "enrollmentId": "denr_22222222-2222-4222-8222-222222222222",
            "pairingCode": "nx_pair_abcdefghijklmnopqrstuvwxyz012345",
            "confirmationCode": "482-915",
            "expiresAt": 1765111111000i64,
            "publicUrl": "https://node.remote.egregorelabs.io",
            "nodeSignature": "sig_abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_abcdefghijklmnopqrstuv"
        })
        .to_string();
        let pair_qr = QrCode::encode_bytes(pairing_json.as_bytes()).unwrap();
        assert!(
            pair_qr.version() >= 15 && pair_qr.version() <= 20,
            "version {}",
            pair_qr.version()
        );
        assert_qr_structural_invariants(&pair_qr);
    }

    #[test]
    fn half_block_terminal_rendering_has_quiet_zone_and_compact_dimensions() {
        let qr = QrCode::encode_bytes(b"nx_pair_test_123").unwrap();
        let rendered = qr.render_terminal_half_blocks();
        let lines: Vec<&str> = rendered.lines().collect();

        // Version 1 (21x21) + 2-module quiet zone on all sides -> 25x25 -> 25 cols, 13 lines.
        assert_eq!(qr.size(), 21);
        assert_eq!(lines.len(), 13);
        for line in &lines {
            assert_eq!(line.chars().count(), 25);
            assert!(line.chars().all(|c| matches!(c, '█' | '▀' | '▄' | ' ')));
        }
        // Top and bottom quiet-zone rows are solid '█' (positive contrast on dark terminals).
        assert_eq!(lines[0], "█".repeat(25));
        assert_eq!(lines[12], "█".repeat(25));
        assert!(lines
            .iter()
            .all(|l| l.starts_with("██") && l.ends_with("██")));
    }

    #[test]
    fn oversized_payload_returns_error() {
        let big = vec![b'a'; 1300];
        let err = QrCode::encode_bytes(&big).unwrap_err();
        assert!(matches!(err, QrError::PayloadTooLarge { len: 1300, .. }));
    }

    fn assert_qr_structural_invariants(qr: &QrCode) {
        let n = qr.size();
        // Finder patterns at top-left, top-right, bottom-left
        for &(fr, fc) in &[(0usize, 0usize), (0, n - 7), (n - 7, 0)] {
            for r in 0..7 {
                for c in 0..7 {
                    let expected = r == 0
                        || r == 6
                        || c == 0
                        || c == 6
                        || ((2..=4).contains(&r) && (2..=4).contains(&c));
                    assert_eq!(
                        qr.get(fr + r, fc + c),
                        expected,
                        "finder mismatch at ({}, {})",
                        fr + r,
                        fc + c
                    );
                }
            }
        }
        // Timing patterns along row 6 and col 6
        for i in 8..(n - 8) {
            assert_eq!(qr.get(6, i), i % 2 == 0, "row timing at {i}");
            assert_eq!(qr.get(i, 6), i % 2 == 0, "col timing at {i}");
        }
        // Dark module
        assert!(qr.get(n - 8, 8));
        // Format info copy 1 vs copy 2 consistency
        let expected_fmt = format_info_bits_l(qr.mask());
        for i in 0..=5 {
            assert_eq!(qr.get(8, i), ((expected_fmt >> (14 - i)) & 1) == 1);
            assert_eq!(qr.get(i, 8), ((expected_fmt >> i) & 1) == 1);
        }
        assert_eq!(qr.get(8, 7), ((expected_fmt >> 8) & 1) == 1);
        assert_eq!(qr.get(8, 8), ((expected_fmt >> 7) & 1) == 1);
        assert_eq!(qr.get(7, 8), ((expected_fmt >> 6) & 1) == 1);
        for offset in 0..7 {
            assert_eq!(
                qr.get(n - 1 - offset, 8),
                ((expected_fmt >> (14 - offset)) & 1) == 1
            );
        }
        for offset in 0..8 {
            assert_eq!(
                qr.get(8, n - 8 + offset),
                ((expected_fmt >> (7 - offset)) & 1) == 1
            );
        }
    }
}
