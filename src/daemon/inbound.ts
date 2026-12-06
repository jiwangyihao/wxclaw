import fs from "node:fs/promises";
import path from "node:path";
import type { WxclawConfig } from "../config.ts";
import { downloadAndDecryptMedia, sniffExtensionAndMime } from "../protocol/cdn.ts";
import { sha256Hex } from "../protocol/crypto.ts";
import {
  MessageItemType,
  MessageType,
  type MessageItem,
  type RefMessage,
  type WeixinMessage,
} from "../protocol/types.ts";
import type { MessageRecord, WxclawStore } from "../store/db.ts";

export function sanitizePathSegment(raw: string, fallback: string): string {
  const cleaned = raw.replace(/[^A-Za-z0-9._-]/g, "_").replace(/^\.+/, "");
  if (!cleaned || cleaned === "." || cleaned === "..") return fallback;
  return cleaned.slice(0, 80);
}

export function sanitizeFilename(rawName: string | undefined, fallbackName: string): string {
  if (!rawName?.trim()) return fallbackName;
  const base = path.basename(rawName.trim()).replace(/[\x00-\x1f\x7f/\\:*?"<>|]/g, "_");
  const trimmed = base.replace(/^\.+/, "").trim();
  if (!trimmed || trimmed === "." || trimmed === "..") return fallbackName;
  if (trimmed.length <= 180) return trimmed;
  const ext = path.extname(trimmed).slice(0, 20);
  const stem = trimmed.slice(0, Math.max(1, 180 - ext.length));
  return `${stem}${ext}`;
}

/** Scrub sensitive tokens/keys before persisting raw_json in SQLite. */
export function sanitizeRawMessage(msg: WeixinMessage): string {
  const clone = JSON.parse(JSON.stringify(msg)) as Record<string, unknown>;
  delete clone.context_token;
  if (Array.isArray(clone.item_list)) {
    for (const item of clone.item_list as Array<Record<string, unknown>>) {
      for (const field of ["image_item", "voice_item", "file_item", "video_item"]) {
        const sub = item[field] as Record<string, unknown> | undefined;
        if (!sub) continue;
        delete sub.aeskey;
        const media = sub.media as Record<string, unknown> | undefined;
        if (media) {
          delete media.aes_key;
          delete media.encrypt_query_param;
          delete media.full_url;
        }
        const thumb = sub.thumb_media as Record<string, unknown> | undefined;
        if (thumb) {
          delete thumb.aes_key;
          delete thumb.encrypt_query_param;
          delete thumb.full_url;
        }
      }
    }
  }
  return JSON.stringify(clone);
}

function resolveQuote(
  accountAlias: string,
  ref: RefMessage | undefined,
  store: WxclawStore,
): { quoteMsgId: string | null; quoteText: string | null } {
  if (!ref) return { quoteMsgId: null, quoteText: null };

  const quoteMsgId = ref.svr_id ? String(ref.svr_id) : null;
  const parts: string[] = [];

  if (ref.title?.trim()) {
    parts.push(ref.title.trim());
  }

  const refItem = ref.message_item;
  if (refItem) {
    if (refItem.type === MessageItemType.TEXT && refItem.text_item?.text) {
      parts.push(refItem.text_item.text);
    } else if (refItem.type === MessageItemType.VOICE && refItem.voice_item?.text) {
      parts.push(refItem.voice_item.text);
    } else if (refItem.type === MessageItemType.FILE && refItem.file_item?.file_name) {
      parts.push(`[file: ${refItem.file_item.file_name}]`);
    } else if (refItem.type === MessageItemType.IMAGE) {
      parts.push("[image]");
    } else if (refItem.type === MessageItemType.VIDEO) {
      parts.push("[video]");
    }
  }

  if (parts.length === 0 && quoteMsgId) {
    const resolved = store.getMessageTextByServerId(accountAlias, quoteMsgId);
    if (resolved) parts.push(resolved);
  }

  return {
    quoteMsgId,
    quoteText: parts.length > 0 ? parts.join(" — ") : null,
  };
}

function classifyMsgType(items: MessageItem[]): string {
  const types = new Set<string>();
  for (const item of items) {
    switch (item.type) {
      case MessageItemType.TEXT:
        types.add("text");
        break;
      case MessageItemType.IMAGE:
        types.add("image");
        break;
      case MessageItemType.VOICE:
        types.add("voice");
        break;
      case MessageItemType.FILE:
        types.add("file");
        break;
      case MessageItemType.VIDEO:
        types.add("video");
        break;
      default:
        break;
    }
  }
  if (types.size === 0) return "unknown";
  if (types.size === 1) return [...types][0];
  return "mixed";
}

async function ensureUniqueFilePath(dir: string, fileName: string): Promise<string> {
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  let candidate = path.join(dir, fileName);
  const ext = path.extname(fileName);
  const stem = ext ? fileName.slice(0, -ext.length) : fileName;
  let counter = 1;
  while (true) {
    try {
      await fs.access(candidate);
      candidate = path.join(dir, `${stem}-${counter}${ext}`);
      counter += 1;
    } catch {
      return candidate;
    }
  }
}

export async function processInboundMessage(params: {
  accountAlias: string;
  ilinkBotId: string;
  msg: WeixinMessage;
  config: WxclawConfig;
  store: WxclawStore;
  abortSignal?: AbortSignal;
  log?: (level: "info" | "warn" | "error", msg: string) => void;
}): Promise<MessageRecord | null> {
  const { accountAlias, ilinkBotId, msg, config, store, log } = params;

  if (msg.message_type === MessageType.BOT) {
    return null;
  }

  const peerId = msg.from_user_id?.trim() || "";
  if (!peerId) {
    return null;
  }

  const createdAtMs = msg.create_time_ms && msg.create_time_ms > 0 ? msg.create_time_ms : Date.now();
  store.upsertPeerInbound(accountAlias, peerId, msg.context_token, createdAtMs);

  const items = Array.isArray(msg.item_list) ? msg.item_list : [];
  const textParts: string[] = [];
  let quoteMsgId: string | null = null;
  let quoteText: string | null = null;

  for (const item of items) {
    if (item.ref_msg && !quoteMsgId && !quoteText) {
      const q = resolveQuote(accountAlias, item.ref_msg, store);
      quoteMsgId = q.quoteMsgId;
      quoteText = q.quoteText;
    }
    if (item.type === MessageItemType.TEXT && item.text_item?.text) {
      textParts.push(item.text_item.text);
    } else if (item.type === MessageItemType.VOICE && item.voice_item?.text) {
      textParts.push(item.voice_item.text);
    }
  }

  const serverMsgId = msg.message_id ? String(msg.message_id) : null;
  const msgType = classifyMsgType(items);

  const insertResult = store.insertMessage({
    account_alias: accountAlias,
    ilink_bot_id: ilinkBotId,
    server_msg_id: serverMsgId,
    client_id: msg.client_id ?? null,
    direction: "inbound",
    peer_id: peerId,
    msg_type: msgType,
    text: textParts.join("\n"),
    quote_msg_id: quoteMsgId,
    quote_text: quoteText,
    created_at_ms: createdAtMs,
    raw_json: sanitizeRawMessage(msg),
  });

  if (!insertResult.inserted) {
    return null;
  }

  const msgSeq = insertResult.seq;
  const dateBucket = new Date(createdAtMs).toISOString().slice(0, 10);
  const accountFolder = sanitizePathSegment(accountAlias, "main");
  const msgFolder = sanitizePathSegment(serverMsgId ?? `seq_${msgSeq}`, `seq_${msgSeq}`);
  const targetDir = path.join(config.inboxDir, accountFolder, dateBucket, msgFolder);

  for (let idx = 0; idx < items.length; idx++) {
    const item = items[idx];
    if (
      item.type !== MessageItemType.IMAGE &&
      item.type !== MessageItemType.VOICE &&
      item.type !== MessageItemType.FILE &&
      item.type !== MessageItemType.VIDEO
    ) {
      continue;
    }

    let kind: "image" | "voice" | "file" | "video" = "file";
    let media = undefined;
    let imageAesKeyHex: string | undefined;
    let originalName: string | undefined;
    let allowPlaintext = false;

    if (item.type === MessageItemType.IMAGE) {
      kind = "image";
      media = item.image_item?.media;
      imageAesKeyHex = item.image_item?.aeskey;
      allowPlaintext = true;
    } else if (item.type === MessageItemType.VOICE) {
      kind = "voice";
      media = item.voice_item?.media;
    } else if (item.type === MessageItemType.FILE) {
      kind = "file";
      media = item.file_item?.media;
      originalName = item.file_item?.file_name;
    } else if (item.type === MessageItemType.VIDEO) {
      kind = "video";
      media = item.video_item?.media;
    }

    try {
      const plaintext = await downloadAndDecryptMedia({
        cdnBaseUrl: config.cdnBaseUrl,
        media,
        imageAesKeyHex,
        maxBytes: config.inboundMaxBytes,
        allowPlaintext,
        abortSignal: params.abortSignal,
      });

      const sniffed = sniffExtensionAndMime(plaintext, kind);
      const fallbackName = `${kind}_${idx + 1}${sniffed.ext}`;
      const safeName = sanitizeFilename(originalName, fallbackName);
      const localPath = await ensureUniqueFilePath(targetDir, safeName);
      await fs.writeFile(localPath, plaintext, { mode: 0o600 });

      const digest = sha256Hex(plaintext);
      store.insertAttachment({
        msg_seq: msgSeq,
        kind,
        original_name: originalName?.trim() || safeName,
        mime_type: sniffed.mimeType,
        size_bytes: plaintext.length,
        local_path: localPath,
        sha256: digest,
        status: "downloaded",
        error: null,
      });
    } catch (err) {
      const errMsg = err instanceof Error ? err.message : String(err);
      log?.("warn", `[${accountAlias}] Attachment download failed seq=${msgSeq} kind=${kind}: ${errMsg}`);
      store.insertAttachment({
        msg_seq: msgSeq,
        kind,
        original_name: originalName?.trim() || `${kind}_${idx + 1}`,
        mime_type: "application/octet-stream",
        size_bytes: 0,
        local_path: "",
        sha256: "",
        status: "failed",
        error: errMsg,
      });
    }
  }

  return store.getMessageByIdOrSeq(String(msgSeq));
}
