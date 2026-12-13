export const MAX_CLIENT_HELLO_BYTES = 16 * 1024;

const TLS_RECORD_HANDSHAKE = 0x16;
const TLS_HANDSHAKE_CLIENT_HELLO = 0x01;
const TLS_VERSION_MIN = 0x0300;
const TLS_VERSION_MAX = 0x0304;

const TLS_EXT_SERVER_NAME = 0x0000;
const TLS_SNI_HOST_NAME = 0x00;
const TLS_EXT_ALPN = 0x0010;

export type ParseTlsClientHelloResult =
  | { status: "ok"; sni: string | null; alpnProtocols: string[] }
  | { status: "need_more" }
  | { status: "invalid"; reason: string };

/**
 * Pure, non-mutating TLS ClientHello peeker that extracts SNI (`server_name`)
 * and ALPN (`application_layer_protocol_negotiation`) without decrypting or
 * modifying the input buffer.
 */
export function parseTlsClientHello(buf: Buffer): ParseTlsClientHelloResult {
  if (buf.length === 0) {
    return { status: "need_more" };
  }

  if (buf[0] !== TLS_RECORD_HANDSHAKE) {
    return { status: "invalid", reason: "not_tls_handshake_record" };
  }

  if (buf.length >= 3) {
    const recordVersion = buf.readUInt16BE(1);
    if (recordVersion < TLS_VERSION_MIN || recordVersion > TLS_VERSION_MAX) {
      return { status: "invalid", reason: "unsupported_tls_record_version" };
    }
  }

  if (buf.length < 5) {
    return { status: "need_more" };
  }

  const recordLength = buf.readUInt16BE(3);
  if (recordLength === 0) {
    return { status: "invalid", reason: "empty_tls_record" };
  }
  const recordEnd = 5 + recordLength;
  if (recordEnd > MAX_CLIENT_HELLO_BYTES) {
    return { status: "invalid", reason: "client_hello_exceeds_max_bytes" };
  }

  if (buf.length >= 6 && buf[5] !== TLS_HANDSHAKE_CLIENT_HELLO) {
    return { status: "invalid", reason: "not_tls_client_hello" };
  }

  if (buf.length < recordEnd) {
    return { status: "need_more" };
  }

  if (recordLength < 4) {
    return { status: "invalid", reason: "truncated_handshake_header" };
  }

  const handshakeLength = (buf[6]! << 16) | (buf[7]! << 8) | buf[8]!;
  const handshakeEnd = 9 + handshakeLength;
  if (handshakeEnd > recordEnd) {
    return { status: "invalid", reason: "truncated_or_fragmented_client_hello" };
  }

  let pos = 9;

  // client_version (2 bytes) + random (32 bytes)
  if (pos + 2 + 32 > handshakeEnd) {
    return { status: "invalid", reason: "truncated_client_hello_header" };
  }
  const clientVersion = buf.readUInt16BE(pos);
  if (clientVersion < TLS_VERSION_MIN || clientVersion > TLS_VERSION_MAX) {
    return { status: "invalid", reason: "unsupported_client_hello_version" };
  }
  pos += 2 + 32;

  // legacy_session_id (1-byte length <= 32)
  if (pos + 1 > handshakeEnd) {
    return { status: "invalid", reason: "truncated_session_id_length" };
  }
  const sessionIdLen = buf[pos]!;
  pos += 1;
  if (sessionIdLen > 32 || pos + sessionIdLen > handshakeEnd) {
    return { status: "invalid", reason: "invalid_session_id" };
  }
  pos += sessionIdLen;

  // cipher_suites (2-byte length, non-empty, even)
  if (pos + 2 > handshakeEnd) {
    return { status: "invalid", reason: "truncated_cipher_suites_length" };
  }
  const cipherSuitesLen = buf.readUInt16BE(pos);
  pos += 2;
  if (cipherSuitesLen < 2 || cipherSuitesLen % 2 !== 0 || pos + cipherSuitesLen > handshakeEnd) {
    return { status: "invalid", reason: "invalid_cipher_suites" };
  }
  pos += cipherSuitesLen;

  // legacy_compression_methods (1-byte length >= 1)
  if (pos + 1 > handshakeEnd) {
    return { status: "invalid", reason: "truncated_compression_methods_length" };
  }
  const compressionLen = buf[pos]!;
  pos += 1;
  if (compressionLen < 1 || pos + compressionLen > handshakeEnd) {
    return { status: "invalid", reason: "invalid_compression_methods" };
  }
  pos += compressionLen;

  // Extensions (optional)
  if (pos === handshakeEnd) {
    return { status: "ok", sni: null, alpnProtocols: [] };
  }

  if (pos + 2 > handshakeEnd) {
    return { status: "invalid", reason: "truncated_extensions_length" };
  }
  const extensionsLen = buf.readUInt16BE(pos);
  pos += 2;
  const extensionsEnd = pos + extensionsLen;
  if (extensionsEnd !== handshakeEnd) {
    return { status: "invalid", reason: "invalid_extensions_length" };
  }

  let sni: string | null = null;
  const alpnProtocols: string[] = [];

  while (pos < extensionsEnd) {
    if (pos + 4 > extensionsEnd) {
      return { status: "invalid", reason: "truncated_extension_header" };
    }
    const extType = buf.readUInt16BE(pos);
    const extLen = buf.readUInt16BE(pos + 2);
    pos += 4;
    const extDataEnd = pos + extLen;
    if (extDataEnd > extensionsEnd) {
      return { status: "invalid", reason: "truncated_extension_data" };
    }

    if (extType === TLS_EXT_SERVER_NAME && extLen > 0) {
      if (pos + 2 > extDataEnd) {
        return { status: "invalid", reason: "truncated_sni_list" };
      }
      const listLen = buf.readUInt16BE(pos);
      let p = pos + 2;
      if (p + listLen !== extDataEnd) {
        return { status: "invalid", reason: "invalid_sni_list_length" };
      }
      while (p < extDataEnd) {
        if (p + 3 > extDataEnd) {
          return { status: "invalid", reason: "truncated_sni_entry" };
        }
        const nameType = buf[p]!;
        const nameLen = buf.readUInt16BE(p + 1);
        p += 3;
        if (p + nameLen > extDataEnd) {
          return { status: "invalid", reason: "truncated_sni_name" };
        }
        if (nameType === TLS_SNI_HOST_NAME) {
          if (nameLen === 0 || sni !== null) {
            return { status: "invalid", reason: "invalid_or_duplicate_sni_hostname" };
          }
          const rawHost = buf.subarray(p, p + nameLen).toString("ascii");
          if (!rawHost || /[\u0000-\u0020\u007f]/.test(rawHost)) {
            return { status: "invalid", reason: "invalid_sni_characters" };
          }
          sni = rawHost.toLowerCase();
        }
        p += nameLen;
      }
    } else if (extType === TLS_EXT_ALPN) {
      if (pos + 2 > extDataEnd) {
        return { status: "invalid", reason: "truncated_alpn_list" };
      }
      const listLen = buf.readUInt16BE(pos);
      let p = pos + 2;
      if (p + listLen !== extDataEnd) {
        return { status: "invalid", reason: "invalid_alpn_list_length" };
      }
      while (p < extDataEnd) {
        if (p + 1 > extDataEnd) {
          return { status: "invalid", reason: "truncated_alpn_entry" };
        }
        const protoLen = buf[p]!;
        p += 1;
        if (protoLen === 0 || p + protoLen > extDataEnd) {
          return { status: "invalid", reason: "invalid_alpn_entry_length" };
        }
        alpnProtocols.push(buf.subarray(p, p + protoLen).toString("utf8"));
        p += protoLen;
      }
    }

    pos = extDataEnd;
  }

  return { status: "ok", sni, alpnProtocols };
}
