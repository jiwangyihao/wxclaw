import crypto from "node:crypto";
import {
  BOT_AGENT,
  CHANNEL_VERSION,
  ILINK_APP_CLIENT_VERSION,
  ILINK_APP_ID,
} from "../config.ts";
import { parseWeixinApiJson, redactUrl } from "./json.ts";
import type {
  BaseInfo,
  GetUpdatesResp,
  GetUploadUrlReq,
  GetUploadUrlResp,
  NotifyLifecycleResp,
  QrCodeResp,
  QrCodeStatusResp,
  SendMessageReq,
  SendMessageResp,
} from "./types.ts";

export interface ApiCallOptions {
  baseUrl: string;
  token?: string;
  timeoutMs?: number;
  abortSignal?: AbortSignal;
  routeTag?: string;
}

export function buildBaseInfo(): BaseInfo {
  return {
    channel_version: CHANNEL_VERSION,
    bot_agent: BOT_AGENT,
  };
}

function ensureTrailingSlash(url: string): string {
  return url.endsWith("/") ? url : `${url}/`;
}

function appendRouteTag(url: URL, routeTag?: string): void {
  if (!routeTag?.trim()) return;
  const tag = routeTag.trim();
  const hostTag = tag.startsWith("g") ? tag : `g${tag}`;
  url.searchParams.set("_cradle_hostname", hostTag);
}

function randomWechatUin(): string {
  const uint32 = crypto.randomBytes(4).readUInt32BE(0);
  return Buffer.from(String(uint32), "utf-8").toString("base64");
}

export function buildCommonHeaders(routeTag?: string): Record<string, string> {
  const headers: Record<string, string> = {
    "iLink-App-Id": ILINK_APP_ID,
    "iLink-App-ClientVersion": ILINK_APP_CLIENT_VERSION,
  };
  if (routeTag?.trim()) {
    headers.SKRouteTag = routeTag.trim();
  }
  return headers;
}

/**
 * Build JSON POST headers. Never sets Content-Length manually.
 */
export function buildPostHeaders(opts: {
  token?: string;
  routeTag?: string;
}): Record<string, string> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    AuthorizationType: "ilink_bot_token",
    "X-WECHAT-UIN": randomWechatUin(),
    ...buildCommonHeaders(opts.routeTag),
  };
  if (opts.token?.trim()) {
    headers.Authorization = `Bearer ${opts.token.trim()}`;
  }
  return headers;
}

function combineSignals(
  timeoutMs?: number,
  external?: AbortSignal,
): { signal?: AbortSignal; cleanup: () => void } {
  const controller = timeoutMs && timeoutMs > 0 ? new AbortController() : undefined;
  const timer =
    controller && timeoutMs
      ? setTimeout(() => controller.abort(new DOMException("Timeout", "AbortError")), timeoutMs)
      : undefined;

  if (!external) {
    return {
      signal: controller?.signal,
      cleanup: () => {
        if (timer) clearTimeout(timer);
      },
    };
  }
  if (!controller) {
    return { signal: external, cleanup: () => {} };
  }
  if (external.aborted) {
    controller.abort(external.reason);
    if (timer) clearTimeout(timer);
    return { signal: controller.signal, cleanup: () => {} };
  }
  const onAbort = () => controller.abort(external.reason);
  external.addEventListener("abort", onAbort, { once: true });
  return {
    signal: controller.signal,
    cleanup: () => {
      if (timer) clearTimeout(timer);
      external.removeEventListener("abort", onAbort);
    },
  };
}

export class HttpStatusError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(label: string, status: number, body: string) {
    super(`${label} HTTP ${status}: ${body.slice(0, 300)}`);
    this.name = "HttpStatusError";
    this.status = status;
    this.body = body;
  }
}

async function apiPostJson(params: {
  baseUrl: string;
  endpoint: string;
  payload: unknown;
  token?: string;
  timeoutMs?: number;
  abortSignal?: AbortSignal;
  routeTag?: string;
  label: string;
}): Promise<string> {
  const url = new URL(params.endpoint, ensureTrailingSlash(params.baseUrl));
  appendRouteTag(url, params.routeTag);
  const headers = buildPostHeaders({ token: params.token, routeTag: params.routeTag });
  const { signal, cleanup } = combineSignals(params.timeoutMs, params.abortSignal);

  try {
    const res = await fetch(url.toString(), {
      method: "POST",
      headers,
      body: JSON.stringify(params.payload),
      ...(signal ? { signal } : {}),
    });
    const rawText = await res.text();
    if (!res.ok) {
      throw new HttpStatusError(params.label, res.status, rawText);
    }
    return rawText;
  } finally {
    cleanup();
  }
}

async function apiGetJson(params: {
  baseUrl: string;
  endpoint: string;
  timeoutMs?: number;
  abortSignal?: AbortSignal;
  routeTag?: string;
  label: string;
}): Promise<string> {
  const url = new URL(params.endpoint, ensureTrailingSlash(params.baseUrl));
  appendRouteTag(url, params.routeTag);
  const headers = buildCommonHeaders(params.routeTag);
  const { signal, cleanup } = combineSignals(params.timeoutMs, params.abortSignal);

  try {
    const res = await fetch(url.toString(), {
      method: "GET",
      headers,
      ...(signal ? { signal } : {}),
    });
    const rawText = await res.text();
    if (!res.ok) {
      throw new HttpStatusError(params.label, res.status, rawText);
    }
    return rawText;
  } finally {
    cleanup();
  }
}

/**
 * Fetch a bind QR code via POST /ilink/bot/get_bot_qrcode?bot_type=3 with local_token_list.
 * Gracefully falls back to GET if a legacy mock/server returns HTTP 405.
 */
export async function fetchBotQrCode(params: {
  baseUrl: string;
  localTokenList?: string[];
  botSpamTicket?: string;
  timeoutMs?: number;
  abortSignal?: AbortSignal;
  routeTag?: string;
}): Promise<QrCodeResp> {
  const endpoint = "ilink/bot/get_bot_qrcode?bot_type=3";
  const body: Record<string, unknown> = {
    local_token_list: (params.localTokenList ?? []).slice(0, 10),
  };
  if (params.botSpamTicket) {
    body.bot_spam_ticket = params.botSpamTicket;
  }

  let rawText: string;
  try {
    rawText = await apiPostJson({
      baseUrl: params.baseUrl,
      endpoint,
      payload: body,
      timeoutMs: params.timeoutMs ?? 15_000,
      abortSignal: params.abortSignal,
      routeTag: params.routeTag,
      label: "get_bot_qrcode",
    });
  } catch (err) {
    if (err instanceof HttpStatusError && err.status === 405) {
      rawText = await apiGetJson({
        baseUrl: params.baseUrl,
        endpoint,
        timeoutMs: params.timeoutMs ?? 15_000,
        abortSignal: params.abortSignal,
        routeTag: params.routeTag,
        label: "get_bot_qrcode(GET)",
      });
    } else {
      throw err;
    }
  }

  const parsed = JSON.parse(rawText) as QrCodeResp;
  if (!parsed.qrcode || !parsed.qrcode_img_content) {
    throw new Error(
      `get_bot_qrcode returned incomplete payload (url=${redactUrl(params.baseUrl)}): ${rawText.slice(0, 200)}`,
    );
  }
  return parsed;
}

/**
 * Long-poll GET /ilink/bot/get_qrcode_status?qrcode=<encoded>[&verify_code=<encoded>].
 * Per iLink 3.0 protocol, timeouts or transient network failures map to { status: "wait" }.
 */
export async function pollQrCodeStatus(params: {
  baseUrl: string;
  qrcode: string;
  verifyCode?: string;
  timeoutMs?: number;
  abortSignal?: AbortSignal;
  routeTag?: string;
}): Promise<QrCodeStatusResp> {
  const qs = new URLSearchParams({ qrcode: params.qrcode });
  if (params.verifyCode?.trim()) {
    qs.set("verify_code", params.verifyCode.trim());
  }
  try {
    const rawText = await apiGetJson({
      baseUrl: params.baseUrl,
      endpoint: `ilink/bot/get_qrcode_status?${qs.toString()}`,
      timeoutMs: params.timeoutMs ?? 35_000,
      abortSignal: params.abortSignal,
      routeTag: params.routeTag,
      label: "get_qrcode_status",
    });
    return JSON.parse(rawText) as QrCodeStatusResp;
  } catch (err) {
    if (params.abortSignal?.aborted) {
      throw err;
    }
    return { status: "wait" };
  }
}

/**
 * Single-owner long-poll POST /ilink/bot/getupdates.
 * Returns empty response on client timeout or external abort.
 */
export async function getUpdates(
  params: ApiCallOptions & { getUpdatesBuf: string },
): Promise<GetUpdatesResp> {
  try {
    const rawText = await apiPostJson({
      baseUrl: params.baseUrl,
      endpoint: "ilink/bot/getupdates",
      payload: {
        get_updates_buf: params.getUpdatesBuf ?? "",
        base_info: buildBaseInfo(),
      },
      token: params.token,
      timeoutMs: params.timeoutMs ?? 35_000,
      abortSignal: params.abortSignal,
      routeTag: params.routeTag,
      label: "getUpdates",
    });
    return parseWeixinApiJson<GetUpdatesResp>(rawText);
  } catch (err) {
    if (err instanceof Error && (err.name === "AbortError" || params.abortSignal?.aborted)) {
      return { ret: 0, msgs: [], get_updates_buf: params.getUpdatesBuf };
    }
    throw err;
  }
}

export async function getUploadUrl(
  params: ApiCallOptions & { req: GetUploadUrlReq },
): Promise<GetUploadUrlResp> {
  const rawText = await apiPostJson({
    baseUrl: params.baseUrl,
    endpoint: "ilink/bot/getuploadurl",
    payload: {
      ...params.req,
      base_info: buildBaseInfo(),
    },
    token: params.token,
    timeoutMs: params.timeoutMs ?? 15_000,
    abortSignal: params.abortSignal,
    routeTag: params.routeTag,
    label: "getUploadUrl",
  });
  return JSON.parse(rawText) as GetUploadUrlResp;
}

/**
 * Send a single WeixinMessage item. Preserves lossless uint64 message_id as string.
 */
export async function sendMessage(
  params: ApiCallOptions & { req: SendMessageReq },
): Promise<SendMessageResp> {
  const rawText = await apiPostJson({
    baseUrl: params.baseUrl,
    endpoint: "ilink/bot/sendmessage",
    payload: {
      ...params.req,
      base_info: buildBaseInfo(),
    },
    token: params.token,
    timeoutMs: params.timeoutMs ?? 15_000,
    abortSignal: params.abortSignal,
    routeTag: params.routeTag,
    label: "sendMessage",
  });
  return parseWeixinApiJson<SendMessageResp>(rawText);
}

export async function notifyStart(params: ApiCallOptions): Promise<NotifyLifecycleResp> {
  const rawText = await apiPostJson({
    baseUrl: params.baseUrl,
    endpoint: "ilink/bot/msg/notifystart",
    payload: { base_info: buildBaseInfo() },
    token: params.token,
    timeoutMs: params.timeoutMs ?? 10_000,
    abortSignal: params.abortSignal,
    routeTag: params.routeTag,
    label: "notifyStart",
  });
  return rawText.trim() ? (JSON.parse(rawText) as NotifyLifecycleResp) : { ret: 0 };
}

export async function notifyStop(params: ApiCallOptions): Promise<NotifyLifecycleResp> {
  const rawText = await apiPostJson({
    baseUrl: params.baseUrl,
    endpoint: "ilink/bot/msg/notifystop",
    payload: { base_info: buildBaseInfo() },
    token: params.token,
    timeoutMs: params.timeoutMs ?? 5_000,
    abortSignal: params.abortSignal,
    routeTag: params.routeTag,
    label: "notifyStop",
  });
  return rawText.trim() ? (JSON.parse(rawText) as NotifyLifecycleResp) : { ret: 0 };
}
