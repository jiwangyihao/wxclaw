import crypto from "node:crypto";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import {
  isSafePrivateHost,
  isTailscaleIpv4,
  WXCLAW_VERSION,
  type WxclawConfig,
} from "../config.ts";
import { sniffExtensionAndMime } from "../protocol/cdn.ts";
import type { WxclawStore } from "../store/db.ts";
import type { SendRequestPayload, SendResponsePayload } from "./daemon.ts";

export interface PushHttpStatus {
  enabled: boolean;
  endpoints: string[];
  port: number | null;
  active_tokens_count: number;
}

export interface PushUrlInfo {
  push_url: string | null;
  tailscale_push_url: string | null;
  push_urls: string[];
}

interface BoundServer {
  host: string;
  port: number;
  url: string;
  server: ReturnType<typeof Bun.serve>;
}

function formatHostForUrl(host: string): string {
  const trimmed = host.trim();
  if (trimmed.includes(":") && !trimmed.startsWith("[")) {
    return `[${trimmed}]`;
  }
  return trimmed;
}

function isLoopbackHost(host: string): boolean {
  const h = host.trim().toLowerCase().replace(/^\[|\]$/g, "");
  return h === "localhost" || h === "::1" || h.startsWith("127.");
}

function sanitizeUploadFilename(rawName: string | undefined, contentBuf: Buffer, mimeType?: string): string {
  const base = path.basename((rawName ?? "").replace(/\\/g, "/")).replace(/[\x00-\x1f\x7f]/g, "").trim();
  let clean = base.replace(/[<>:"/\\|?*]/g, "_");
  if (!clean || clean === "." || clean === ".." || clean === "blob") {
    const sniffed = sniffExtensionAndMime(contentBuf, "file");
    const ext = sniffed.ext !== ".bin" ? sniffed.ext : extFromMime(mimeType) ?? ".bin";
    clean = `upload${ext}`;
  } else if (!path.extname(clean)) {
    const sniffed = sniffExtensionAndMime(contentBuf, "file");
    const ext = sniffed.ext !== ".bin" ? sniffed.ext : extFromMime(mimeType);
    if (ext) {
      clean = `${clean}${ext}`;
    }
  }
  if (clean.length > 180) {
    const ext = path.extname(clean);
    clean = `${clean.slice(0, 180 - ext.length)}${ext}`;
  }
  return clean;
}

function extFromMime(mimeType: string | undefined): string | null {
  if (!mimeType) return null;
  const norm = mimeType.split(";")[0]?.trim().toLowerCase();
  const map: Record<string, string> = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "image/bmp": ".bmp",
    "video/mp4": ".mp4",
    "application/pdf": ".pdf",
    "text/plain": ".txt",
    "application/json": ".json",
    "application/zip": ".zip",
  };
  return (norm && map[norm]) || null;
}

function parseOptionalBool(raw: unknown): boolean | undefined {
  if (typeof raw === "boolean") return raw;
  if (typeof raw === "string") {
    const norm = raw.trim().toLowerCase();
    if (norm === "1" || norm === "true" || norm === "yes" || norm === "on") return true;
    if (norm === "0" || norm === "false" || norm === "no" || norm === "off") return false;
  }
  return undefined;
}

function jsonResponse(data: unknown, status: number): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}

export class PushHttpServer {
  private readonly config: WxclawConfig;
  private readonly store: WxclawStore;
  private readonly handleSend: (req: SendRequestPayload) => Promise<{ status: number; body: SendResponsePayload }>;
  private readonly logFn: (level: "info" | "warn" | "error", msg: string) => void;
  private boundServers: BoundServer[] = [];

  constructor(params: {
    config: WxclawConfig;
    store: WxclawStore;
    handleSend: (req: SendRequestPayload) => Promise<{ status: number; body: SendResponsePayload }>;
    log: (level: "info" | "warn" | "error", msg: string) => void;
  }) {
    this.config = params.config;
    this.store = params.store;
    this.handleSend = params.handleSend;
    this.logFn = params.log;
  }

  validateHosts(): string[] {
    const hosts = this.config.pushHttpHosts.length > 0 ? this.config.pushHttpHosts : ["127.0.0.1"];
    for (const host of hosts) {
      if (!this.config.pushHttpAllowPublicBind && !isSafePrivateHost(host)) {
        throw new Error(
          `Refusing to bind push HTTP server to non-private host '${host}'. Use loopback/private/Tailscale addresses (e.g. 127.0.0.1, 100.x.y.z), or explicitly set WXCLAW_PUSH_HTTP_ALLOW_PUBLIC_BIND=true to override.`,
        );
      }
    }
    return hosts;
  }

  start(): void {
    if (!this.config.pushHttpEnable) {
      this.logFn("info", "Push HTTP server disabled via WXCLAW_PUSH_HTTP_ENABLE=false");
      return;
    }

    const hosts = this.validateHosts();
    fs.mkdirSync(this.config.pushTempDir, { recursive: true, mode: 0o700 });
    try {
      fs.chmodSync(this.config.pushTempDir, 0o700);
    } catch {
      // Ignore on non-POSIX
    }

    const maxRequestBodySize = Math.max(
      this.config.outboundHardMaxBytes + 4 * 1024 * 1024,
      16 * 1024 * 1024,
    );

    const started: BoundServer[] = [];
    let resolvedPort = this.config.pushHttpPort;

    try {
      for (const host of hosts) {
        const srv = Bun.serve({
          hostname: host,
          port: resolvedPort,
          maxRequestBodySize,
          fetch: (req) => this.handleRequest(req),
        });
        const actualPort = srv.port ?? resolvedPort;
        if (resolvedPort === 0 && actualPort > 0) {
          resolvedPort = actualPort;
        }
        const url = `http://${formatHostForUrl(host)}:${actualPort}`;
        started.push({ host, port: actualPort, url, server: srv });
      }
    } catch (err) {
      for (const b of started) {
        try {
          b.server.stop(true);
        } catch {
          // Ignore
        }
      }
      throw err;
    }

    this.boundServers = started;
    this.logFn(
      "info",
      `wxclaw fast-push HTTP gateway listening on ${started.map((s) => `${s.url}/v1/push`).join(", ")}`,
    );
  }

  stop(): void {
    for (const b of this.boundServers) {
      try {
        b.server.stop(true);
      } catch {
        // Ignore
      }
    }
    this.boundServers = [];
  }

  getEndpoints(): string[] {
    return this.boundServers.map((b) => b.url);
  }

  getPort(): number | null {
    return this.boundServers[0]?.port ?? null;
  }

  getPushUrlInfo(): PushUrlInfo {
    const pushUrls = this.boundServers.map((b) => `${b.url}/v1/push`);
    const loopback = this.boundServers.find((b) => isLoopbackHost(b.host));
    const tailscale = this.boundServers.find((b) => isTailscaleIpv4(b.host));
    return {
      push_url: loopback ? `${loopback.url}/v1/push` : (pushUrls[0] ?? null),
      tailscale_push_url: tailscale ? `${tailscale.url}/v1/push` : null,
      push_urls: pushUrls,
    };
  }

  getStatus(): PushHttpStatus {
    return {
      enabled: this.config.pushHttpEnable && this.boundServers.length > 0,
      endpoints: this.getEndpoints(),
      port: this.getPort(),
      active_tokens_count: this.store.countActivePushTokens(),
    };
  }

  private async handleRequest(req: Request): Promise<Response> {
    const url = new URL(req.url, "http://wxclaw.local");
    const pathname = url.pathname;

    try {
      if (req.method === "GET" && pathname === "/v1/health") {
        return jsonResponse({ ok: true, version: WXCLAW_VERSION }, 200);
      }

      if (req.method === "POST" && pathname === "/v1/push") {
        return await this.handlePush(req);
      }

      return jsonResponse({ ok: false, error_code: "not_found", error: "Not found" }, 404);
    } catch (err) {
      return jsonResponse(
        {
          ok: false,
          error_code: "internal_error",
          error: err instanceof Error ? err.message : String(err),
        },
        500,
      );
    }
  }

  private async handlePush(req: Request): Promise<Response> {
    const startedAt = Date.now();
    const authHeader = req.headers.get("authorization") ?? "";
    const bearerMatch = /^Bearer\s+(.+)$/i.exec(authHeader.trim());
    if (!bearerMatch || !bearerMatch[1]?.trim()) {
      return jsonResponse(
        {
          ok: false,
          error_code: "unauthorized",
          error: "Missing or invalid Authorization: Bearer <token> header.",
        },
        401,
      );
    }

    const authResult = this.store.authenticatePushToken(bearerMatch[1].trim(), startedAt);
    if (!authResult.ok) {
      const status = authResult.code === "token_exhausted" ? 403 : 401;
      return jsonResponse(
        {
          ok: false,
          error_code: authResult.code,
          error: authResult.error,
        },
        status,
      );
    }

    const tokenRec = authResult.record;
    const contentType = (req.headers.get("content-type") ?? "").toLowerCase();

    let text: string | undefined;
    let explicitWait: boolean | undefined;
    const tempFiles: string[] = [];
    let reqTmpDir: string | null = null;

    try {
      if (contentType.includes("application/json")) {
        let body: Record<string, unknown>;
        try {
          const parsed = (await req.json()) as unknown;
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            return jsonResponse(
              { ok: false, error_code: "invalid_json", error: "JSON body must be an object." },
              400,
            );
          }
          body = parsed as Record<string, unknown>;
        } catch {
          return jsonResponse(
            { ok: false, error_code: "invalid_json", error: "Malformed JSON request body." },
            400,
          );
        }

        if (body.text !== undefined) {
          if (typeof body.text !== "string") {
            return jsonResponse(
              { ok: false, error_code: "invalid_args", error: "'text' must be a string." },
              400,
            );
          }
          if (body.text.trim()) {
            text = body.text;
          }
        }
        explicitWait = parseOptionalBool(body.wait);
      } else if (contentType.includes("multipart/form-data")) {
        let form: FormData;
        try {
          form = await req.formData();
        } catch (err) {
          return jsonResponse(
            {
              ok: false,
              error_code: "invalid_multipart",
              error: `Failed to parse multipart/form-data: ${err instanceof Error ? err.message : String(err)}`,
            },
            400,
          );
        }

        const rawText = form.get("text");
        if (typeof rawText === "string" && rawText.trim()) {
          text = rawText;
        }
        const rawWait = form.get("wait");
        if (typeof rawWait === "string") {
          explicitWait = parseOptionalBool(rawWait);
        }

        const uploadedEntries: File[] = [];
        for (const [key, val] of form.entries()) {
          if ((key === "file" || key === "files") && typeof val !== "string") {
            uploadedEntries.push(val as File);
          }
        }

        if (uploadedEntries.length > 0) {
          if (!tokenRec.scopes.includes("send_file")) {
            return jsonResponse(
              {
                ok: false,
                token_id: tokenRec.token_id,
                error_code: "scope_denied",
                error: `Token '${tokenRec.token_id}' does not have 'send_file' scope.`,
              },
              403,
            );
          }

          reqTmpDir = path.join(
            this.config.pushTempDir,
            `${Date.now()}-${crypto.randomBytes(6).toString("hex")}`,
          );
          await fsp.mkdir(reqTmpDir, { recursive: true, mode: 0o700 });

          const usedNames = new Set<string>();
          for (let idx = 0; idx < uploadedEntries.length; idx++) {
            const entry = uploadedEntries[idx];
            if (entry.size <= 0) {
              return jsonResponse(
                {
                  ok: false,
                  token_id: tokenRec.token_id,
                  error_code: "empty_file",
                  error: `Uploaded file #${idx + 1} is empty (0 bytes).`,
                },
                400,
              );
            }
            if (entry.size > this.config.outboundHardMaxBytes) {
              return jsonResponse(
                {
                  ok: false,
                  token_id: tokenRec.token_id,
                  error_code: "file_too_large",
                  error: `Uploaded file (${entry.size} bytes) exceeds hard limit (${this.config.outboundHardMaxBytes} bytes).`,
                },
                413,
              );
            }

            const buf = Buffer.from(await entry.arrayBuffer());
            if (buf.length > this.config.outboundHardMaxBytes) {
              return jsonResponse(
                {
                  ok: false,
                  token_id: tokenRec.token_id,
                  error_code: "file_too_large",
                  error: `Uploaded file (${buf.length} bytes) exceeds hard limit (${this.config.outboundHardMaxBytes} bytes).`,
                },
                413,
              );
            }

            let safeName = sanitizeUploadFilename(
              typeof entry.name === "string" ? entry.name : undefined,
              buf,
              entry.type,
            );
            if (usedNames.has(safeName)) {
              const ext = path.extname(safeName);
              const stem = safeName.slice(0, safeName.length - ext.length);
              safeName = `${stem}-${idx + 1}${ext}`;
            }
            usedNames.add(safeName);

            const tmpPath = path.join(reqTmpDir, safeName);
            await fsp.writeFile(tmpPath, buf, { mode: 0o600 });
            tempFiles.push(tmpPath);
          }
        }
      } else {
        return jsonResponse(
          {
            ok: false,
            error_code: "unsupported_media_type",
            error: "Content-Type must be application/json or multipart/form-data.",
          },
          415,
        );
      }

      if (!text && tempFiles.length === 0) {
        return jsonResponse(
          {
            ok: false,
            token_id: tokenRec.token_id,
            error_code: "empty_payload",
            error: "At least one of 'text' or 'file' is required.",
          },
          400,
        );
      }

      if (text && !tokenRec.scopes.includes("send_text")) {
        return jsonResponse(
          {
            ok: false,
            token_id: tokenRec.token_id,
            error_code: "scope_denied",
            error: `Token '${tokenRec.token_id}' does not have 'send_text' scope.`,
          },
          403,
        );
      }

      if (tempFiles.length > 0 && !tokenRec.scopes.includes("send_file")) {
        return jsonResponse(
          {
            ok: false,
            token_id: tokenRec.token_id,
            error_code: "scope_denied",
            error: `Token '${tokenRec.token_id}' does not have 'send_file' scope.`,
          },
          403,
        );
      }

      // Atomically claim 1 token use before sending so concurrent calls can never exceed max_uses
      const claimed = this.store.claimPushTokenUse(tokenRec.token_id, Date.now());
      if (!claimed) {
        const latest = this.store.getPushTokenById(tokenRec.token_id, Date.now());
        const code =
          latest?.status === "revoked"
            ? "token_revoked"
            : latest?.status === "expired"
              ? "token_expired"
              : "token_exhausted";
        return jsonResponse(
          {
            ok: false,
            token_id: tokenRec.token_id,
            error_code: code,
            error: `Push token '${tokenRec.token_id}' is no longer usable (${latest?.status ?? "unknown"}).`,
          },
          code === "token_exhausted" ? 403 : 401,
        );
      }

      const wait = explicitWait !== undefined ? explicitWait : tokenRec.priority === "urgent";
      const agentTag = `push:${tokenRec.label || tokenRec.token_id}`;

      let sendRes: { status: number; body: SendResponsePayload };
      try {
        sendRes = await this.handleSend({
          account: tokenRec.account,
          to: tokenRec.peer_id,
          text,
          files: tempFiles,
          agent: agentTag,
          wait,
          no_wait: !wait,
          priority: tokenRec.priority,
        });
      } catch (err) {
        this.store.refundPushTokenUse(tokenRec.token_id);
        throw err;
      }

      const sentItems = sendRes.body.items_sent ?? [];
      if (!sendRes.body.ok) {
        if (sentItems.length === 0) {
          this.store.refundPushTokenUse(tokenRec.token_id);
        }
        return jsonResponse(
          {
            ok: false,
            token_id: tokenRec.token_id,
            account: tokenRec.account,
            peer_id: tokenRec.peer_id,
            priority: tokenRec.priority,
            error_code: sendRes.body.error_code ?? "send_failed",
            error: sendRes.body.error ?? "Push delivery failed.",
            ...(sendRes.body.retry_after_sec !== undefined
              ? { retry_after_sec: sendRes.body.retry_after_sec }
              : {}),
            items_sent: sentItems.length,
            message_ids: sentItems.map((i) => i.server_message_id),
            latency_ms: Date.now() - startedAt,
          },
          sendRes.status,
        );
      }

      return jsonResponse(
        {
          ok: true,
          token_id: tokenRec.token_id,
          account: sendRes.body.account ?? tokenRec.account,
          peer_id: sendRes.body.peer_id ?? tokenRec.peer_id,
          priority: tokenRec.priority,
          items_sent: sentItems.length,
          message_ids: sentItems.map((i) => i.server_message_id),
          uses_remaining: claimed.uses_remaining,
          latency_ms: Date.now() - startedAt,
        },
        200,
      );
    } finally {
      if (reqTmpDir) {
        await fsp.rm(reqTmpDir, { recursive: true, force: true }).catch(() => {});
      } else {
        for (const fp of tempFiles) {
          await fsp.unlink(fp).catch(() => {});
        }
      }
    }
  }
}
