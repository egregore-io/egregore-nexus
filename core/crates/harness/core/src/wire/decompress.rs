//! Bounded HTTP `Content-Encoding` decompression for raw proxy exchanges.
//!
//! Intended to be invoked by Core's proxy-feed consumer client
//! (`daemon/proxy_control/recorder_feed.rs`) before passing decoded bodies into
//! [`crate::wire::ModelExchangeAdapter::translate_exchange`].
//!
//! Decodes `gzip` / `x-gzip` (including multi-member streams), `deflate`, `br`,
//! and `zstd` (including comma-separated stacked encodings per RFC 9110 §8.4).
//! Every decode step enforces a hard output byte ceiling so compressed bombs
//! fail explicitly with [`DecompressError::OutputLimitExceeded`].

use std::io::{self, Read};

use brotli_decompressor::Decompressor as BrotliDecompressor;
use flate2::read::{MultiGzDecoder, ZlibDecoder};

/// Default safety ceiling for a single decompressed HTTP body (32 MiB).
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 32 * 1024 * 1024;

/// Failure returned when decoding an HTTP body fails or exceeds its size cap.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecompressError {
    #[error("unsupported content-encoding: {0}")]
    UnknownEncoding(String),
    #[error("decompressed body exceeded limit of {max_bytes} bytes")]
    OutputLimitExceeded { max_bytes: usize },
    #[error("corrupt {encoding} body: {detail}")]
    Corrupt { encoding: String, detail: String },
}

/// Extract the `content-encoding` header value (case-insensitive) from raw HTTP headers.
pub fn content_encoding_from_headers(headers: &[(String, String)]) -> Option<&str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-encoding"))
        .map(|(_, v)| v.as_str())
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

/// Decompress `body` according to an optional HTTP `Content-Encoding` header value.
///
/// Comma-separated encodings (e.g. `"gzip, br"`) are decoded right-to-left.
/// Empty, absent, or `"identity"` encodings return a bounded copy of `body`.
pub fn decompress_body(
    body: &[u8],
    content_encoding: Option<&str>,
    max_output_bytes: usize,
) -> Result<Vec<u8>, DecompressError> {
    let encodings: Vec<String> = content_encoding
        .unwrap_or("")
        .split(',')
        .map(|part| part.trim().to_ascii_lowercase())
        .filter(|part| !part.is_empty() && part != "identity")
        .collect();

    if encodings.is_empty() {
        if body.len() > max_output_bytes {
            return Err(DecompressError::OutputLimitExceeded {
                max_bytes: max_output_bytes,
            });
        }
        return Ok(body.to_vec());
    }

    let mut current = body.to_vec();
    for enc in encodings.iter().rev() {
        current = match enc.as_str() {
            "gzip" | "x-gzip" => {
                let reader = MultiGzDecoder::new(current.as_slice());
                read_bounded(reader, enc, max_output_bytes)?
            }
            "deflate" => {
                let reader = ZlibDecoder::new(current.as_slice());
                read_bounded(reader, enc, max_output_bytes)?
            }
            "br" => {
                let reader = BrotliDecompressor::new(current.as_slice(), 4096);
                read_bounded(reader, enc, max_output_bytes)?
            }
            "zstd" => {
                let reader = zstd::stream::read::Decoder::new(current.as_slice()).map_err(|e| {
                    DecompressError::Corrupt {
                        encoding: enc.clone(),
                        detail: e.to_string(),
                    }
                })?;
                read_bounded(reader, enc, max_output_bytes)?
            }
            other => return Err(DecompressError::UnknownEncoding(other.to_owned())),
        };
    }

    Ok(current)
}

fn read_bounded<R: Read>(
    reader: R,
    encoding: &str,
    max_output_bytes: usize,
) -> Result<Vec<u8>, DecompressError> {
    let limit = (max_output_bytes as u64).saturating_add(1);
    let mut out = Vec::new();
    let mut bounded = reader.take(limit);
    let mut buf = [0u8; 8192];
    loop {
        match bounded.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let next_len = out.len().saturating_add(n);
                if next_len > max_output_bytes {
                    return Err(DecompressError::OutputLimitExceeded {
                        max_bytes: max_output_bytes,
                    });
                }
                out.extend_from_slice(&buf[..n]);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(DecompressError::Corrupt {
                    encoding: encoding.to_owned(),
                    detail: e.to_string(),
                });
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::anthropic::parse_anthropic_response_chunks;

    const RECORDED_PLAIN_LEN: usize = 1653;
    // Compressed directly from sdk/javascript/test/format-anthropic.test.mjs recorded SSE stream
    // (msg_live_1, thinking, "Grüße 🚀 world", Bash tool_use, monotonic usage).
    const GZ_FIXTURE: &str = "H4sIAAAAAAAAA81UQWrDMBC8B/IHs2cHbLeUomMv/YRBqNaSuJElYa3TlGDoO3rJR3rLh/qEIrtJ7NR1Lob2ZFkzq9mdhcENamJBgc6JJXJHoqT5TAoSLNgBvVoEBj0UwuM/sB3k0uNuyVW+QR570EhUwCBTopK4MLZyi9vFHYRQnYq0rYiTWaN2wOIkikIwFfUuQ8hEtkJeopC8X3Dv+S2alSgoN/qCEUdRXdfz2XyG7XyZ0YSa+JMy2fqXKQc4EEKuJW6BecUu7sf4rqNVrte5XkJ4PjKAEX2JisQV/YbT029vfuqeqB11q4QOHKEda8ORsVddMLbTxKSWxiOW4tYTm8/kVsYDVuKWzja2qo/l4eOwx+Bz//72Nx0EL6ZUctINxpNuMBnZoDGKVw492UcEVU04aFF49EG41cSeJj89bTPh2Rl9IltRUi5UcwkMdilkpvgPnRRCyxRYCsqlUE+686T71jHKh+fqod3EvkjnG5+vA68O9tYFoan6AlxaEbR1BgAA";
    const DF_FIXTURE: &str = "eJzNVEFqwzAQvAfyB7NnB2y3lKJjL/2EQajWkriRJWGt05Rg6Dt6yUd6y4f6hCK7SezUdS6G9mRZM6vZnYXBDWpiQYHOiSVyR6Kk+UwKEizYAb1aBAY9FMLjP7Ad5NLjbslVvkEee9BIVMAgU6KSuDC2covbxR2EUJ2KtK2Ik1mjdsDiJIpCMBX1LkPIRLZCXqKQvF9w7/ktmpUoKDf6ghFHUV3X89l8hu18mdGEmviTMtn6lykHOBBCriVugXnFLu7H+K6jVa7XuV5CeD4ygBF9iYrEFf2G09Nvb37qnqgddauEDhyhHWvDkbFXXTC208SklsYjluLWE5vP5FbGA1bils42tqqP5eHjsMfgc//+9jcdBC+mVHLSDcaTbjAZ2aAxilcOPdlHBFVNOGhRePRBuNXEniY/PW0z4dkZfSJbUVIuVHMJDHYpZKb4D50UQssUWArKpVBPuvOk+9Yxyofn6qHdxL5I5xufrwOvDvbWBaGp+gII5Dj8";
    const BR_FIXTURE: &str = "G3QGIKwK7Gbyi5pVhTDniD4hgmU8IySZLcBhiGpOoWrM6hDLojGZuRL/hyg/NXlzTgG+WHQC5P+/d/abx0NZA7l33/7WXJrF8w2K1qQ448xje4SJ5lgSEhB1OoS9XtqlNs1GFARoLQv5gi6vmh9nE7JcE0AdoSlOvK5nu3pIkYm4gMab5PI9NdebqXRTmYEZgSYPqPmyiB9XdD3HMVBNHa8YKC6l3zWSwxMUQHeCDhR0+TLar6RF0q8vItk0aoJ1gOBP6BiQBlPpbtvA3aOBAhhHPABTDwiaShO0SgC9fV5X3zRKHKf02FR6uKNqrm751mPhyi01M7tQiyBZ4b/wUL7bQgJ+0bmziMV3vVy9WaW+0lQ3uESlbvwB+VXJN61PnrJm9ojToFcnw5OvR4j/ejLlXNSPzPB3+l/jWbFvlbuz7FFP9Xqb1lSAYto6g5a+xZoebKanzPskAg==";
    const ZST_FIXTURE: &str = "KLUv/WB1BT0NAGYROSqQJ80B///LkP/YaifLZu7t25XbCJG29jc7QlsWMfbtCLHRb5yNSbnsoLsrAC0ALgARHrZNfezqbxtk1i7cWwjZ3Bvq6VffmNBvKEpbG5I0pC3XIlTKfRTVvIsNvM2QIQmSRFG0LAxD17oQG1hNF1qbYMqeesKnZWkYdcmrgL16Rp5PFzgEHOQMC44GZR0PhgdUcNWMZRjLRNgybkuF9UXtt+1X6Qh2CnaJTos6Yxu7pysYfAarA0iCJNEBmuiOfHfUncb6PJDdaVz9qWtII0N50CSkEjzKs1fO9SBsmPYgiKAoBEeo4SFCJDNCC9oajQFQIjEOnekSgLIYhVEURbEUZYxixhgjaFQ08dVCYwMgAFv6KSrTHYtraPRqYwcCyqI5p2XX3vOo0osCjVGOSvsbRA6ZLjyQrNbWOBXrAcLChJnkTeAPbWfxJ/iNyyxwgPtTcq9Rd0Im2v9czmEFGpTvPOqeLIjF8KXX7F1NFJMBiC7XvqZ0y4db5/iBl8OEhVjKOzHGTp+XHvgxWF9awnl2WWrvQ2OMCJpGgRdHwzIz00APVQ==";
    const STACK_GZ_BR_FIXTURE: &str = "i8KAH4sIAAAAAAAAA81UQWrDMBC8B/IHs2cHbLeUomMv/YRBqNaSuJElYa3TlGDoO3rJR3rLh/qEIrtJ7NR1Lob2ZFkzq9mdhcENamJBgc6JJXJHoqT5TAoSLNgBvVoEBj0UwuM/sB3k0uNuyVW+QR570EhUwCBTopK4MLZyi9vFHYRQnYq0rYiTWaN2wOIkikIwFfUuQ8hEtkJeopC8X3Dv+S2alSgoN/qCEUdRXdfz2XyG7XyZ0YSa+JMy2fqXKQc4EEKuJW6BecUu7sf4rqNVrte5XkJ4PjKAEX2JisQV/YbT029vfuqeqB11q4QOHKEda8ORsVddMLbTxKSWxiOW4tYTm8/kVsYDVuKWzja2qo/l4eOwx+Bz//72Nx0EL6ZUctINxpNuMBnZoDGKVw492UcEVU04aFF49EG41cSeJj89bTPh2Rl9IltRUi5UcwkMdilkpvgPnRRCyxRYCsqlUE+686T71jHKh+fqod3EvkjnG5+vA68O9tYFoan6AlxaEbR1BgAAAw==";
    const MULTI_GZ_FIXTURE: &str = "H4sIAAAAAAAAA1XLMQqAMAxG4V3wDvLP7SCIQy5Tgg0iVFtMKoiXFwcFx8fHk0M2o24VVZ4lqPFubRPZmLoLdhYB4adwb4MuLPFxnUNaDgn9gzlKAmFKXKP4XKr6wY9wqN+0lRtt99PseAAAAB+LCAAAAAAAAAPNVEFqwzAQvAfyB7NnH2z3UnTspZ8wiK21JG5kyVjrNCUY+o5e8pHe8qE+ociGRElc52JoT5J2RprRLGzLku2GjAORZkkSg225boNiDAUWa5INoZKlCbFHzx/QoiHk0porRpokXdctF8sFbcmwiAprmAzLF22LjXSMDS8XChlFtAd+rwkEjHAghtIo2oHwiiEO4nSP16XZlGYF8XkrACb0FWnGO/o950J/qNzqnqiBeq3RRI6pnrLh2NZ3U7B1YGLWSNOJSGnnif0ye5TpSJS043OMg+pzc/w6Hij6Pnx+/I2D6M02Ws3awXTWDmYTHbRWy9aRJyt/bmUKMRisPPqEbj1zptltpsNMeHXWnMg1Nlyi7osgYJ9DYav/4KRCo3IQOWiXQzdrz7PwrYqcwxX98q8LFGJo/cn/42o6P/j5OvLqqLcQhP7WDyR3H8z9BQAA";
    const BOMB_GZ_FIXTURE: &str = "H4sIAAAAAAAAA+3BMQEAAADCoPVPbQwfoAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAC+Bn6HiY0AACAA";

    fn decode_b64(input: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(input.len() * 3 / 4);
        let mut buf: u32 = 0;
        let mut bits: u8 = 0;
        for b in input.bytes() {
            let val = match b {
                b'A'..=b'Z' => b - b'A',
                b'a'..=b'z' => b - b'a' + 26,
                b'0'..=b'9' => b - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                b'=' | b'\n' | b'\r' | b' ' => continue,
                _ => panic!("invalid base64 byte: {b}"),
            };
            buf = (buf << 6) | u32::from(val);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push(((buf >> bits) & 0xff) as u8);
            }
        }
        out
    }

    #[test]
    fn decompresses_recorded_anthropic_sse_across_all_encodings() {
        let expected_gz =
            decompress_body(&decode_b64(GZ_FIXTURE), Some("gzip"), DEFAULT_MAX_DECOMPRESSED_BYTES)
                .unwrap();
        assert_eq!(expected_gz.len(), RECORDED_PLAIN_LEN);

        for (encoding, b64) in [
            (Some("x-gzip"), GZ_FIXTURE),
            (Some("gzip"), MULTI_GZ_FIXTURE),
            (Some("deflate"), DF_FIXTURE),
            (Some("br"), BR_FIXTURE),
            (Some("zstd"), ZST_FIXTURE),
            (Some("gzip, br"), STACK_GZ_BR_FIXTURE),
            (Some("GZIP, BR"), STACK_GZ_BR_FIXTURE),
        ] {
            let raw = decode_b64(b64);
            let out = decompress_body(&raw, encoding, DEFAULT_MAX_DECOMPRESSED_BYTES)
                .unwrap_or_else(|e| panic!("failed decoding {encoding:?}: {e}"));
            assert_eq!(out, expected_gz, "mismatch for encoding {encoding:?}");

            // Prove decompressed bytes parse identically as the recorded Anthropic SSE stream.
            let parsed = parse_anthropic_response_chunks(&[out]);
            assert_eq!(parsed.message_id.as_deref(), Some("msg_live_1"));
            assert_eq!(parsed.model.as_deref(), Some("claude-opus-4-6"));
            let text: String = parsed
                .events
                .iter()
                .filter_map(|(ev, _)| match ev {
                    crate::wire::NormalizedEvent::Text { value } => Some(value.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(text, "Grüße 🚀 world");
        }

        // Identity / absent passes through verbatim.
        let id_out = decompress_body(&expected_gz, Some("identity"), DEFAULT_MAX_DECOMPRESSED_BYTES)
            .unwrap();
        assert_eq!(id_out, expected_gz);
        let none_out =
            decompress_body(&expected_gz, None, DEFAULT_MAX_DECOMPRESSED_BYTES).unwrap();
        assert_eq!(none_out, expected_gz);
    }

    #[test]
    fn extracts_content_encoding_header_case_insensitively() {
        let headers = vec![
            ("Content-Type".into(), "text/event-stream".into()),
            ("Content-Encoding".into(), "  br  ".into()),
        ];
        assert_eq!(content_encoding_from_headers(&headers), Some("br"));
        assert_eq!(content_encoding_from_headers(&[]), None);
    }

    #[test]
    fn rejects_zip_bomb_corrupt_and_unknown_encodings() {
        let bomb = decode_b64(BOMB_GZ_FIXTURE);
        assert!(matches!(
            decompress_body(&bomb, Some("gzip"), 16 * 1024),
            Err(DecompressError::OutputLimitExceeded { max_bytes: 16_384 })
        ));

        assert!(matches!(
            decompress_body(b"not gzip at all", Some("gzip"), 1024),
            Err(DecompressError::Corrupt { encoding, .. }) if encoding == "gzip"
        ));
        assert!(matches!(
            decompress_body(b"not zstd at all", Some("zstd"), 1024),
            Err(DecompressError::Corrupt { encoding, .. }) if encoding == "zstd"
        ));
        assert!(matches!(
            decompress_body(b"payload", Some("lz4"), 1024),
            Err(DecompressError::UnknownEncoding(enc)) if enc == "lz4"
        ));
        assert!(matches!(
            decompress_body(b"12345", None, 4),
            Err(DecompressError::OutputLimitExceeded { max_bytes: 4 })
        ));
    }
}
