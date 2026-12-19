import { parseWeixinApiJson } from "./json.ts";
import { MessageItemType, type MessageItem, type RefMessage, type WeixinMessage } from "./types.ts";

export interface ResolvedQuote {
  quoteMsgId: string | null;
  quoteText: string | null;
}

export type QuoteLookupFn = (serverMsgId: string) => string | null;

export function normalizeLosslessId(value: unknown): string | null {
  if (typeof value === "string") {
    const trimmed = value.trim();
    return trimmed.length > 0 && trimmed !== "0" ? trimmed : null;
  }
  if (typeof value === "bigint") {
    return value > 0n ? value.toString() : null;
  }
  if (typeof value === "number") {
    return Number.isSafeInteger(value) && value > 0 ? String(value) : null;
  }
  return null;
}

export function extractFallbackQuoteText(ref: RefMessage): string | null {
  const parts: string[] = [];

  if (typeof ref.title === "string" && ref.title.trim()) {
    parts.push(ref.title.trim());
  }

  const refItem = ref.message_item;
  if (refItem && typeof refItem === "object") {
    if (
      (refItem.type === MessageItemType.TEXT || refItem.type == null || refItem.type === 0) &&
      typeof refItem.text_item?.text === "string" &&
      refItem.text_item.text.trim()
    ) {
      parts.push(refItem.text_item.text);
    } else if (
      refItem.type === MessageItemType.VOICE &&
      typeof refItem.voice_item?.text === "string" &&
      refItem.voice_item.text.trim()
    ) {
      parts.push(refItem.voice_item.text);
    } else if (
      refItem.type === MessageItemType.FILE &&
      typeof refItem.file_item?.file_name === "string" &&
      refItem.file_item.file_name.trim()
    ) {
      parts.push(`[file: ${refItem.file_item.file_name}]`);
    } else if (refItem.type === MessageItemType.IMAGE) {
      parts.push("[image]");
    } else if (refItem.type === MessageItemType.VIDEO) {
      parts.push("[video]");
    }
  }

  return parts.length > 0 ? parts.join(" — ") : null;
}

export function resolveQuoteFromRef(
  ref: RefMessage | undefined,
  lookupOriginal?: QuoteLookupFn,
): ResolvedQuote {
  if (!ref || typeof ref !== "object") {
    return { quoteMsgId: null, quoteText: null };
  }

  const quoteMsgId =
    normalizeLosslessId(ref.message_item?.msg_id) ?? normalizeLosslessId(ref.svr_id);

  if (quoteMsgId && lookupOriginal) {
    const original = lookupOriginal(quoteMsgId);
    if (original) {
      return { quoteMsgId, quoteText: original };
    }
  }

  return {
    quoteMsgId,
    quoteText: extractFallbackQuoteText(ref),
  };
}

export function resolveQuoteFromItems(
  items: readonly unknown[] | undefined,
  lookupOriginal?: QuoteLookupFn,
): ResolvedQuote {
  if (!Array.isArray(items)) {
    return { quoteMsgId: null, quoteText: null };
  }

  for (const rawItem of items) {
    if (!rawItem || typeof rawItem !== "object") continue;
    const item = rawItem as MessageItem;
    if (!item.ref_msg || typeof item.ref_msg !== "object") continue;
    const resolved = resolveQuoteFromRef(item.ref_msg, lookupOriginal);
    if (resolved.quoteMsgId || resolved.quoteText) {
      return resolved;
    }
  }

  return { quoteMsgId: null, quoteText: null };
}

export function resolveQuoteFromRawJson(
  rawJson: string | null | undefined,
  lookupOriginal?: QuoteLookupFn,
): ResolvedQuote {
  if (!rawJson || !rawJson.includes("ref_msg")) {
    return { quoteMsgId: null, quoteText: null };
  }
  try {
    const parsed = parseWeixinApiJson<WeixinMessage>(rawJson);
    return resolveQuoteFromItems(parsed?.item_list, lookupOriginal);
  } catch {
    return { quoteMsgId: null, quoteText: null };
  }
}
