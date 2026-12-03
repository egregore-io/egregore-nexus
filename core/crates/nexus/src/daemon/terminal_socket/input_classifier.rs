/// Any byte outside a complete terminal-generated sequence counts as key input.
pub(super) fn is_key_bearing(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let Some(rest) = strip_terminal_report(bytes) else {
            return true;
        };
        bytes = rest;
    }
    false
}

fn strip_terminal_report(bytes: &[u8]) -> Option<&[u8]> {
    if let Some(osc) = bytes.strip_prefix(b"\x1b]") {
        let end = osc.iter().position(|&b| matches!(b, b'\x07' | b'\x1b'))?;
        return osc[end..]
            .strip_prefix(b"\x07")
            .or_else(|| osc[end..].strip_prefix(b"\x1b\\"));
    }

    let csi = bytes.strip_prefix(b"\x1b[")?;
    match csi {
        [b'I' | b'O', rest @ ..] => Some(rest),
        [b'M', _, _, _, rest @ ..] => Some(rest),
        [b'<', rest @ ..] => {
            let rest = strip_decimal_field(rest)?.strip_prefix(b";")?;
            let rest = strip_decimal_field(rest)?.strip_prefix(b";")?;
            match strip_decimal_field(rest)? {
                [b'M' | b'm', rest @ ..] => Some(rest),
                _ => None,
            }
        }
        [b'?' | b'>', rest @ ..] => {
            let end = rest
                .iter()
                .position(|b| *b != b';' && !b.is_ascii_digit())?;
            rest[end..].strip_prefix(b"c")
        }
        _ => {
            let rest = strip_decimal_field(csi)?.strip_prefix(b";")?;
            strip_decimal_field(rest)?.strip_prefix(b"R")
        }
    }
}

fn strip_decimal_field(bytes: &[u8]) -> Option<&[u8]> {
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    (digits != 0).then(|| &bytes[digits..])
}
