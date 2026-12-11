/** See private-file.mjs for publication, caller-path ownership and uncertainty semantics. */
export function writePrivateFileExclusive(
  path: string,
  content: string | Uint8Array,
  options?: { atomic?: boolean; syncFile?: boolean; syncDirectory?: boolean },
): Promise<void>;
