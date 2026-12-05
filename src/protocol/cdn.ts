import fs from "node:fs/promises";
import path from "node:path";
import { getUploadUrl } from "./client.ts";
import {
  aesEcbPaddedSize,
  decryptAesEcb,
  encodeAesKeyForWire,
  encryptAesEcb,
  md5Hex,
  parseAesKey,
  randomAesKey16,
  randomFileKeyHex,
} from "./crypto.ts";
import {
  MessageItemType,
  type CDNMedia,
  type MessageItemTypeValue,
  UploadMediaType,
  type UploadMediaTypeValue,
} from "./types.ts";

const UPLOAD_MAX_RETRIES = 3;

export interface MediaCategory {
  kind: "image" | "video" | "file";
  mimeType: string;
  uploadMediaType: UploadMediaTypeValue;
  messageItemType: MessageItemTypeValue;
}

const IMAGE_EXT_MIME: Record<string, string> = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
  ".bmp": "image/bmp",
};

const VIDEO_EXT_MIME: Record<string, string> = {
  ".mp4": "video/mp4",
  ".mov": "video/quicktime",
  ".webm": "video/webm",
  ".mkv": "video/x-matroska",
  ".avi": "video/x-msvideo",
};

const FILE_EXT_MIME: Record<string, string> = {
  ".pdf": "application/pdf",
  ".doc": "application/msword",
  ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  ".xls": "application/vnd.ms-excel",
  ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  ".ppt": "application/vnd.ms-powerpoint",
  ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
  ".txt": "text/plain",
  ".md": "text/markdown",
  ".csv": "text/csv",
  ".json": "application/json",
  ".zip": "application/zip",
  ".gz": "application/gzip",
  ".tar": "application/x-tar",
  ".mp3": "audio/mpeg",
  ".wav": "audio/wav",
  ".ogg": "audio/ogg",
  ".silk": "audio/silk",
};

export function detectMediaCategory(filePath: string): MediaCategory {
  const ext = path.extname(filePath).toLowerCase();
  if (IMAGE_EXT_MIME[ext]) {
    return {
      kind: "image",
      mimeType: IMAGE_EXT_MIME[ext],
      uploadMediaType: UploadMediaType.IMAGE,
      messageItemType: MessageItemType.IMAGE,
    };
  }
  if (VIDEO_EXT_MIME[ext]) {
    return {
      kind: "video",
      mimeType: VIDEO_EXT_MIME[ext],
      uploadMediaType: UploadMediaType.VIDEO,
      messageItemType: MessageItemType.VIDEO,
    };
  }
  return {
    kind: "file",
    mimeType: FILE_EXT_MIME[ext] ?? "application/octet-stream",
    uploadMediaType: UploadMediaType.FILE,
    messageItemType: MessageItemType.FILE,
  };
}

/** Detect common file extension from magic bytes when inbound attachment has no filename. */
export function sniffExtensionAndMime(
  buf: Buffer,
  fallbackKind: "image" | "video" | "voice" | "file",
): { ext: string; mimeType: string } {
  if (buf.length >= 8 && buf.subarray(0, 8).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]))) {
    return { ext: ".png", mimeType: "image/png" };
  }
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) {
    return { ext: ".jpg", mimeType: "image/jpeg" };
  }
  if (buf.length >= 6 && (buf.subarray(0, 6).toString("ascii") === "GIF87a" || buf.subarray(0, 6).toString("ascii") === "GIF89a")) {
    return { ext: ".gif", mimeType: "image/gif" };
  }
  if (buf.length >= 12 && buf.subarray(0, 4).toString("ascii") === "RIFF" && buf.subarray(8, 12).toString("ascii") === "WEBP") {
    return { ext: ".webp", mimeType: "image/webp" };
  }
  if (buf.length >= 4 && buf.subarray(0, 4).toString("ascii") === "%PDF") {
    return { ext: ".pdf", mimeType: "application/pdf" };
  }
  if (buf.length >= 10 && buf.subarray(0, 10).toString("ascii").includes("#!SILK_V3")) {
    return { ext: ".silk", mimeType: "audio/silk" };
  }
  if (buf.length >= 12 && buf.subarray(4, 8).toString("ascii") === "ftyp") {
    return { ext: ".mp4", mimeType: "video/mp4" };
  }

  switch (fallbackKind) {
    case "image":
      return { ext: ".jpg", mimeType: "image/jpeg" };
    case "video":
      return { ext: ".mp4", mimeType: "video/mp4" };
    case "voice":
      return { ext: ".silk", mimeType: "audio/silk" };
    default:
      return { ext: ".bin", mimeType: "application/octet-stream" };
  }
}

export function buildCdnUploadUrl(cdnBaseUrl: string, uploadParam: string, filekey: string): string {
  const base = cdnBaseUrl.replace(/\/+$/, "");
  return `${base}/upload?encrypted_query_param=${encodeURIComponent(uploadParam)}&filekey=${encodeURIComponent(filekey)}`;
}

export function buildCdnDownloadUrl(cdnBaseUrl: string, encryptQueryParam: string): string {
  const base = cdnBaseUrl.replace(/\/+$/, "");
  return `${base}/download?encrypted_query_param=${encodeURIComponent(encryptQueryParam)}`;
}

export interface UploadedFileInfo {
  filekey: string;
  fileName: string;
  fileSize: number;
  fileSizeCiphertext: number;
  aesKeyWireBase64: string;
  downloadEncryptedQueryParam: string;
  category: MediaCategory;
}

/**
 * 4-step AES-128-ECB encrypted C2C CDN upload pipeline:
 * 1. Read file, compute rawsize, MD5, padded ciphertext size, random filekey + aeskey
 * 2. POST /ilink/bot/getuploadurl
 * 3. AES-128-ECB encrypt and POST to upload_full_url (or CDN fallback)
 * 4. Extract x-encrypted-param header
 */
export async function uploadFileToCdn(params: {
  apiBaseUrl: string;
  cdnBaseUrl: string;
  token: string;
  toUserId: string;
  filePath: string;
  maxBytes: number;
  routeTag?: string;
  abortSignal?: AbortSignal;
}): Promise<UploadedFileInfo> {
  const stat = await fs.stat(params.filePath);
  if (!stat.isFile()) {
    throw new Error(`Not a regular file: ${params.filePath}`);
  }
  if (stat.size > params.maxBytes) {
    throw new Error(
      `File exceeds outbound size limit (${stat.size} bytes > ${params.maxBytes} bytes): ${params.filePath}`,
    );
  }

  const plaintext = await fs.readFile(params.filePath);
  const category = detectMediaCategory(params.filePath);
  const fileName = path.basename(params.filePath);
  const rawsize = plaintext.length;
  const rawfilemd5 = md5Hex(plaintext);
  const filesize = aesEcbPaddedSize(rawsize);
  const filekey = randomFileKeyHex();
  const aesKey = randomAesKey16();
  const aesKeyHex = aesKey.toString("hex");

  const uploadMeta = await getUploadUrl({
    baseUrl: params.apiBaseUrl,
    token: params.token,
    routeTag: params.routeTag,
    abortSignal: params.abortSignal,
    req: {
      filekey,
      media_type: category.uploadMediaType,
      to_user_id: params.toUserId,
      rawsize,
      rawfilemd5,
      filesize,
      no_need_thumb: true,
      aeskey: aesKeyHex,
    },
  });

  if (uploadMeta.ret && uploadMeta.ret !== 0) {
    throw new Error(`getUploadUrl failed ret=${uploadMeta.ret} errmsg=${uploadMeta.errmsg ?? ""}`);
  }

  const uploadUrl = uploadMeta.upload_full_url?.trim()
    ? uploadMeta.upload_full_url.trim()
    : uploadMeta.upload_param
      ? buildCdnUploadUrl(params.cdnBaseUrl, uploadMeta.upload_param, filekey)
      : "";

  if (!uploadUrl) {
    throw new Error("getUploadUrl returned neither upload_full_url nor upload_param");
  }

  const ciphertext = encryptAesEcb(plaintext, aesKey);

  let downloadParam: string | undefined;
  let lastErr: unknown;

  for (let attempt = 1; attempt <= UPLOAD_MAX_RETRIES; attempt++) {
    try {
      const res = await fetch(uploadUrl, {
        method: "POST",
        headers: { "Content-Type": "application/octet-stream" },
        body: new Uint8Array(ciphertext),
        signal: params.abortSignal,
      });

      if (res.status >= 400 && res.status < 500) {
        const errMsg = res.headers.get("x-error-message") ?? (await res.text());
        throw new Error(`CDN upload client error ${res.status}: ${errMsg.slice(0, 200)}`);
      }
      if (res.status !== 200) {
        const errMsg = res.headers.get("x-error-message") ?? `HTTP ${res.status}`;
        throw new Error(`CDN upload server error: ${errMsg}`);
      }

      const param = res.headers.get("x-encrypted-param")?.trim();
      if (!param) {
        throw new Error("CDN upload response missing x-encrypted-param header");
      }
      downloadParam = param;
      break;
    } catch (err) {
      lastErr = err;
      if (params.abortSignal?.aborted) throw err;
      if (err instanceof Error && err.message.includes("client error")) throw err;
      if (attempt < UPLOAD_MAX_RETRIES) {
        await new Promise((r) => setTimeout(r, 300 * attempt));
      }
    }
  }

  if (!downloadParam) {
    throw lastErr instanceof Error ? lastErr : new Error("CDN upload failed");
  }

  return {
    filekey,
    fileName,
    fileSize: rawsize,
    fileSizeCiphertext: ciphertext.length,
    aesKeyWireBase64: encodeAesKeyForWire(aesKey),
    downloadEncryptedQueryParam: downloadParam,
    category,
  };
}

/**
 * Download media from Weixin C2C CDN with strict byte cap, then decrypt with AES-128-ECB.
 * Supports both raw 16-byte Base64 and 32-char ASCII hex Base64 keys, plus raw hex image_item.aeskey.
 */
export async function downloadAndDecryptMedia(params: {
  cdnBaseUrl: string;
  media?: CDNMedia;
  imageAesKeyHex?: string;
  maxBytes: number;
  allowPlaintext?: boolean;
  timeoutMs?: number;
  abortSignal?: AbortSignal;
}): Promise<Buffer> {
  const { media, imageAesKeyHex, maxBytes } = params;
  const downloadUrl = media?.full_url?.trim()
    ? media.full_url.trim()
    : media?.encrypt_query_param?.trim()
      ? buildCdnDownloadUrl(params.cdnBaseUrl, media.encrypt_query_param.trim())
      : "";

  if (!downloadUrl) {
    throw new Error("Media item has neither full_url nor encrypt_query_param");
  }

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), params.timeoutMs ?? 60_000);
  const onExternal = () => controller.abort();
  params.abortSignal?.addEventListener("abort", onExternal, { once: true });

  let rawBytes: Buffer;
  try {
    const res = await fetch(downloadUrl, {
      method: "GET",
      signal: controller.signal,
    });
    if (!res.ok) {
      throw new Error(`CDN download failed HTTP ${res.status}`);
    }

    const contentLengthHeader = res.headers.get("content-length");
    if (contentLengthHeader) {
      const declared = Number.parseInt(contentLengthHeader, 10);
      if (Number.isFinite(declared) && declared > maxBytes) {
        throw new Error(`Inbound media exceeds ${maxBytes} byte limit (Content-Length=${declared})`);
      }
    }

    if (!res.body) {
      rawBytes = Buffer.alloc(0);
    } else {
      const reader = res.body.getReader();
      const chunks: Uint8Array[] = [];
      let total = 0;
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value) {
          total += value.byteLength;
          if (total > maxBytes) {
            await reader.cancel();
            throw new Error(`Inbound media exceeded ${maxBytes} byte limit while downloading`);
          }
          chunks.push(value);
        }
      }
      rawBytes = Buffer.concat(chunks.map((c) => Buffer.from(c.buffer, c.byteOffset, c.byteLength)));
    }
  } finally {
    clearTimeout(timeout);
    params.abortSignal?.removeEventListener("abort", onExternal);
  }

  // Resolve decryption key: image_item.aeskey (raw 32-char hex) takes precedence over media.aes_key
  if (imageAesKeyHex?.trim()) {
    const key = parseAesKey(imageAesKeyHex, { allowRawHex: true });
    return decryptAesEcb(rawBytes, key);
  }
  if (media?.aes_key?.trim()) {
    const key = parseAesKey(media.aes_key);
    return decryptAesEcb(rawBytes, key);
  }
  if (params.allowPlaintext) {
    return rawBytes;
  }
  throw new Error("Encrypted media item is missing AES key");
}
