import crypto from "node:crypto";

const HEX_32_RE = /^[0-9a-fA-F]{32}$/;

/**
 * Decode an inbound or outbound AES-128 key into a 16-byte Buffer.
 * Supports:
 * 1. Raw 32-char hexadecimal string (e.g. image_item.aeskey) when allowRawHex is true
 * 2. Base64 of 16 raw bytes (standard binary key)
 * 3. Base64 of 32 ASCII hexadecimal characters (used by official Weixin senders)
 */
export function parseAesKey(input: string, opts?: { allowRawHex?: boolean }): Buffer {
  const trimmed = input.trim();
  if (!trimmed) {
    throw new Error("AES key is empty");
  }

  if (opts?.allowRawHex && HEX_32_RE.test(trimmed)) {
    return Buffer.from(trimmed, "hex");
  }

  const decoded = Buffer.from(trimmed, "base64");
  if (decoded.length === 16) {
    return decoded;
  }

  if (decoded.length === 32) {
    const asAscii = decoded.toString("ascii");
    if (HEX_32_RE.test(asAscii)) {
      return Buffer.from(asAscii, "hex");
    }
  }

  // Fallback: if someone passed a raw 32-char hex string even without allowRawHex
  if (HEX_32_RE.test(trimmed)) {
    return Buffer.from(trimmed, "hex");
  }

  throw new Error(
    `Unsupported AES-128 key encoding (decoded length=${decoded.length}, expected 16 raw bytes or 32 ASCII hex chars)`,
  );
}

/** Encode a 16-byte AES key as base64(hexString) matching official iLink outbound format. */
export function encodeAesKeyForWire(key: Buffer): string {
  if (key.length !== 16) {
    throw new Error(`Expected 16-byte AES-128 key, got ${key.length}`);
  }
  return Buffer.from(key.toString("hex"), "ascii").toString("base64");
}

/** Encrypt plaintext with AES-128-ECB + PKCS#7 padding. */
export function encryptAesEcb(plaintext: Buffer, key: Buffer): Buffer {
  if (key.length !== 16) {
    throw new Error(`Expected 16-byte AES-128 key, got ${key.length}`);
  }
  const cipher = crypto.createCipheriv("aes-128-ecb", key, null);
  cipher.setAutoPadding(true);
  return Buffer.concat([cipher.update(plaintext), cipher.final()]);
}

/** Decrypt AES-128-ECB + PKCS#7 padded ciphertext. */
export function decryptAesEcb(ciphertext: Buffer, key: Buffer): Buffer {
  if (key.length !== 16) {
    throw new Error(`Expected 16-byte AES-128 key, got ${key.length}`);
  }
  const decipher = crypto.createDecipheriv("aes-128-ecb", key, null);
  decipher.setAutoPadding(true);
  return Buffer.concat([decipher.update(ciphertext), decipher.final()]);
}

/** Calculate AES-128-ECB PKCS#7 padded ciphertext byte length for a plaintext size. */
export function aesEcbPaddedSize(plaintextSize: number): number {
  return Math.ceil((plaintextSize + 1) / 16) * 16;
}

export function md5Hex(buf: Buffer): string {
  return crypto.createHash("md5").update(buf).digest("hex");
}

export function sha256Hex(buf: Buffer): string {
  return crypto.createHash("sha256").update(buf).digest("hex");
}

export function randomAesKey16(): Buffer {
  return crypto.randomBytes(16);
}

export function randomFileKeyHex(): string {
  return crypto.randomBytes(16).toString("hex");
}
