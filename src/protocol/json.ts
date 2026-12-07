const LOSSLESS_ID_FIELDS = new Set(["message_id", "msg_id", "svr_id"]);

/**
 * Quote uint64 JSON integer values for message_id / msg_id / svr_id BEFORE
 * JSON.parse runs so >53-bit integers never lose precision.
 *
 * Scans JSON lexically so text inside string literals is never rewritten.
 */
export function parseWeixinApiJson<T>(rawText: string): T {
  if (!rawText.trim()) {
    throw new Error("Weixin API returned an empty response body");
  }

  let output = "";
  let index = 0;

  while (index < rawText.length) {
    if (rawText[index] !== '"') {
      output += rawText[index++];
      continue;
    }

    const stringStart = index;
    index++;
    let escaped = false;
    while (index < rawText.length) {
      const char = rawText[index++];
      if (escaped) {
        escaped = false;
      } else if (char === "\\") {
        escaped = true;
      } else if (char === '"') {
        break;
      }
    }
    const stringToken = rawText.slice(stringStart, index);
    output += stringToken;

    let cursor = index;
    while (/\s/.test(rawText[cursor] ?? "")) cursor++;
    if (rawText[cursor] !== ":") continue;

    let key: unknown;
    try {
      key = JSON.parse(stringToken);
    } catch {
      continue;
    }
    if (typeof key !== "string" || !LOSSLESS_ID_FIELDS.has(key)) continue;

    output += rawText.slice(index, cursor + 1);
    cursor++;
    while (/\s/.test(rawText[cursor] ?? "")) {
      output += rawText[cursor++];
    }

    const numberStart = cursor;
    if (rawText[cursor] === "-") cursor++;
    while (/\d/.test(rawText[cursor] ?? "")) cursor++;

    // Only rewrite pure integer tokens (not decimals, not already quoted strings)
    const nextChar = rawText[cursor];
    const isInteger =
      cursor > numberStart &&
      !(cursor === numberStart + 1 && rawText[numberStart] === "-") &&
      nextChar !== "." &&
      nextChar !== "e" &&
      nextChar !== "E";

    if (isInteger) {
      output += `"${rawText.slice(numberStart, cursor)}"`;
      index = cursor;
    } else {
      index = numberStart;
    }
  }

  return JSON.parse(output) as T;
}

const SECRET_FIELD_RE =
  /("(?:bot_token|context_token|token|token_hash|aes_key|aeskey|local_token_list|encrypt_query_param|upload_param|thumb_upload_param|Authorization)"\s*:\s*)(?:"[^"]*"|\[[^\]]*\])/gi;

/** Redact sensitive token/key fields from diagnostic strings before logging. */
export function redactSecrets(text: string): string {
  return text
    .replace(SECRET_FIELD_RE, '$1"[REDACTED]"')
    .replace(/(Bearer\s+)[^\s"',}]+/gi, "$1[REDACTED]")
    .replace(/\bwxp_[A-Za-z0-9_-]{16,}\b/g, "wxp_[REDACTED]");
}

/** Redact sensitive query params from URLs before logging. */
export function redactUrl(rawUrl: string): string {
  try {
    const parsed = new URL(rawUrl);
    for (const key of ["encrypted_query_param", "verify_code", "qrcode", "bot_spam_ticket"]) {
      if (parsed.searchParams.has(key)) {
        parsed.searchParams.set(key, "[REDACTED]");
      }
    }
    return parsed.toString();
  } catch {
    return "[URL]";
  }
}
