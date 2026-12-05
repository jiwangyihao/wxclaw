import crypto from "node:crypto";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import type { WxclawConfig } from "../config.ts";
import { uploadFileToCdn } from "../protocol/cdn.ts";
import { getUpdates, notifyStart, notifyStop, sendMessage } from "../protocol/client.ts";
import { redactSecrets } from "../protocol/json.ts";
import {
  MessageItemType,
  MessageState,
  MessageType,
  STALE_TOKEN_ERRCODE,
  type Credentials,
  type MessageItem,
  type SendMessageReq,
} from "../protocol/types.ts";
import { ensureStateDirSync, loadCredentialsSync } from "../store/credentials.ts";
import {
  WxclawStore,
  type CircuitBreakerState,
  type MessageRecord,
  type PeerPublicStatus,
} from "../store/db.ts";
import { processInboundMessage } from "./inbound.ts";
import {
  CircuitBreakerOpenError,
  OutboundGuard,
  RateLimitError,
  type RateLimitSnapshot,
} from "./rate-limiter.ts";

export type DaemonState =
  | "awaiting_login"
  | "running"
  | "session_expired"
  | "risk_control_tripped"
  | "stopping";

export interface DaemonStatusPayload {
  ok: boolean;
  state: DaemonState;
  pid: number;
  started_at_ms: number;
  uptime_sec: number;
  bound: boolean;
  ilink_bot_id: string | null;
  owner_user_id: string | null;
  api_base_url: string | null;
  session_expired_at_ms: number | null;
  circuit_breaker: CircuitBreakerState;
  rate_limit: RateLimitSnapshot;
  peers: PeerPublicStatus[];
  stats: {
    messages_count: number;
    inbound_count: number;
    outbound_count: number;
    attachments_count: number;
  };
  last_poll_at_ms: number | null;
  last_poll_error: string | null;
}

export interface SendRequestPayload {
  to?: string;
  text?: string;
  files?: string[];
  agent?: string;
  wait?: boolean;
  no_wait?: boolean;
}

export interface SentItemResult {
  type: "text" | "image" | "video" | "file";
  client_id: string;
  server_message_id: string;
  file_name?: string;
  size_bytes?: number;
}

export interface SendResponsePayload {
  ok: boolean;
  error_code?: string;
  error?: string;
  retry_after_sec?: number;
  peer_id?: string;
  delivery_status?: string;
  window_remaining_sec?: number;
  server_message_id?: string;
  items_sent?: SentItemResult[];
}

export function splitTextChunks(text: string, maxChars: number): string[] {
  const normalized = text.trim();
  if (!normalized) return [];
  if (normalized.length <= maxChars) return [normalized];

  const chunks: string[] = [];
  let remaining = normalized;
  while (remaining.length > maxChars) {
    let splitIdx = remaining.lastIndexOf("\n", maxChars);
    if (splitIdx < Math.floor(maxChars * 0.5)) {
      splitIdx = remaining.lastIndexOf(" ", maxChars);
    }
    if (splitIdx < Math.floor(maxChars * 0.5)) {
      splitIdx = maxChars;
    }
    chunks.push(remaining.slice(0, splitIdx).trimEnd());
    remaining = remaining.slice(splitIdx).trimStart();
  }
  if (remaining) chunks.push(remaining);
  return chunks;
}

function generateClientId(): string {
  return `wxclaw-${Date.now()}-${crypto.randomBytes(6).toString("hex")}`;
}

export class WxclawDaemon {
  readonly config: WxclawConfig;
  readonly store: WxclawStore;
  readonly guard: OutboundGuard;

  private server: ReturnType<typeof Bun.serve> | null = null;
  private credentials: Credentials | null = null;
  private pollState: "awaiting_login" | "running" | "session_expired" | "stopping" = "awaiting_login";
  private pollAbort: AbortController | null = null;
  private pollLoopPromise: Promise<void> | null = null;
  private startedAtMs = Date.now();
  private lastPollAtMs: number | null = null;
  private lastPollError: string | null = null;
  private sessionExpiredAtMs: number | null = null;
  private watchSubscribers = new Set<(msg: MessageRecord) => void>();
  private readonly logFn: (level: "info" | "warn" | "error", msg: string) => void;

  constructor(
    config: WxclawConfig,
    opts?: { log?: (level: "info" | "warn" | "error", msg: string) => void },
  ) {
    this.config = config;
    ensureStateDirSync(config.stateDir);
    this.store = new WxclawStore(config.dbPath);
    this.guard = new OutboundGuard({
      store: this.store,
      maxPerWindow: config.rateLimitMax,
      windowMs: config.rateLimitWindowMs,
      minIntervalMs: config.minSendIntervalMs,
    });
    this.logFn =
      opts?.log ??
      ((level, msg) => {
        const line = `[${new Date().toISOString()}] [${level.toUpperCase()}] ${redactSecrets(msg)}`;
        if (level === "error") {
          console.error(line);
        } else {
          console.log(line);
        }
      });
  }

  getEffectiveState(): DaemonState {
    if (this.pollState === "stopping") return "stopping";
    if (this.guard.getCircuitBreaker().tripped) return "risk_control_tripped";
    return this.pollState;
  }

  getStatus(): DaemonStatusPayload {
    const now = Date.now();
    return {
      ok: true,
      state: this.getEffectiveState(),
      pid: process.pid,
      started_at_ms: this.startedAtMs,
      uptime_sec: Math.floor((now - this.startedAtMs) / 1000),
      bound: Boolean(this.credentials),
      ilink_bot_id: this.credentials?.ilink_bot_id ?? null,
      owner_user_id: this.credentials?.ilink_user_id || null,
      api_base_url: this.credentials?.baseurl ?? null,
      session_expired_at_ms: this.sessionExpiredAtMs,
      circuit_breaker: this.guard.getCircuitBreaker(),
      rate_limit: this.guard.getRateLimitSnapshot(now),
      peers: this.store.listPublicPeers(this.config.activeWindowMs, now),
      stats: this.store.getStats(),
      last_poll_at_ms: this.lastPollAtMs,
      last_poll_error: this.lastPollError,
    };
  }

  async start(): Promise<void> {
    this.startedAtMs = Date.now();
    ensureStateDirSync(this.config.stateDir);

    // Clean up stale unix socket before binding
    if (fs.existsSync(this.config.socketPath)) {
      try {
        fs.unlinkSync(this.config.socketPath);
      } catch {
        // Ignore
      }
    }

    this.server = Bun.serve({
      unix: this.config.socketPath,
      fetch: (req) => this.handleHttpRequest(req),
    });

    try {
      fs.chmodSync(this.config.socketPath, 0o600);
    } catch {
      // Ignore on non-POSIX
    }

    this.logFn("info", `wxclaw daemon listening on ${this.config.socketPath}`);
    await this.reloadCredentials();
  }

  async stop(): Promise<void> {
    this.pollState = "stopping";
    await this.stopPolling({ sendNotifyStop: true });

    if (this.server) {
      this.server.stop(true);
      this.server = null;
    }
    if (fs.existsSync(this.config.socketPath)) {
      try {
        fs.unlinkSync(this.config.socketPath);
      } catch {
        // Ignore
      }
    }
    this.store.close();
    this.logFn("info", "wxclaw daemon stopped cleanly");
  }

  async reloadCredentials(): Promise<{ bound: boolean; state: DaemonState }> {
    await this.stopPolling({ sendNotifyStop: false });
    const creds = loadCredentialsSync(this.config.credentialsPath);
    this.credentials = creds;
    this.sessionExpiredAtMs = null;
    this.lastPollError = null;

    if (!creds) {
      this.pollState = "awaiting_login";
      this.logFn("info", "No credentials.json found; daemon running in awaiting_login state");
      return { bound: false, state: this.getEffectiveState() };
    }

    if (creds.ilink_user_id) {
      this.store.upsertOwnerPeer(creds.ilink_user_id);
    }

    this.pollState = "running";
    this.startPolling(creds);
    this.logFn("info", `Loaded credentials for bot=${creds.ilink_bot_id}; long-poll started`);
    return { bound: true, state: this.getEffectiveState() };
  }

  private async stopPolling(opts: { sendNotifyStop: boolean }): Promise<void> {
    const abort = this.pollAbort;
    const loop = this.pollLoopPromise;
    this.pollAbort = null;
    this.pollLoopPromise = null;

    if (abort) {
      abort.abort();
    }
    if (loop) {
      await loop.catch(() => {});
    }

    if (opts.sendNotifyStop && this.credentials) {
      try {
        await notifyStop({
          baseUrl: this.credentials.baseurl || this.config.apiBaseUrl,
          token: this.credentials.bot_token,
          routeTag: this.config.routeTag,
          timeoutMs: 3_000,
        });
      } catch {
        // Best effort on shutdown
      }
    }
  }

  private startPolling(creds: Credentials): void {
    const abort = new AbortController();
    this.pollAbort = abort;
    this.pollLoopPromise = this.runPollLoop(creds, abort.signal);
  }

  private async runPollLoop(creds: Credentials, signal: AbortSignal): Promise<void> {
    const baseUrl = creds.baseurl || this.config.apiBaseUrl;

    try {
      await notifyStart({
        baseUrl,
        token: creds.bot_token,
        routeTag: this.config.routeTag,
        abortSignal: signal,
      });
    } catch (err) {
      if (!signal.aborted) {
        this.logFn("warn", `notifyStart warning: ${err instanceof Error ? err.message : String(err)}`);
      }
    }

    let currentTimeoutMs = this.config.pollTimeoutMs;
    let consecutiveFailures = 0;

    while (!signal.aborted && this.pollState === "running") {
      try {
        const buf = this.store.getUpdatesBuf();
        const resp = await getUpdates({
          baseUrl,
          token: creds.bot_token,
          getUpdatesBuf: buf,
          timeoutMs: currentTimeoutMs,
          abortSignal: signal,
          routeTag: this.config.routeTag,
        });

        this.lastPollAtMs = Date.now();
        if (signal.aborted) break;

        if (resp.ret === STALE_TOKEN_ERRCODE || resp.errcode === STALE_TOKEN_ERRCODE) {
          this.pollState = "session_expired";
          this.sessionExpiredAtMs = Date.now();
          this.lastPollError = `Session expired (errcode=${STALE_TOKEN_ERRCODE}): ${resp.errmsg ?? "re-login required"}`;
          this.logFn("error", `${this.lastPollError}. Pausing getUpdates until 'wxclaw login'.`);
          break;
        }

        if ((resp.ret && resp.ret !== 0) || (resp.errcode && resp.errcode !== 0)) {
          consecutiveFailures += 1;
          this.lastPollError = `getUpdates error ret=${resp.ret ?? 0} errcode=${resp.errcode ?? 0} errmsg=${resp.errmsg ?? ""}`;
          this.logFn("warn", this.lastPollError);
          const backoffMs = Math.min(30_000, 1_000 * 2 ** Math.min(consecutiveFailures, 5));
          await sleepAbortable(backoffMs, signal);
          continue;
        }

        consecutiveFailures = 0;
        this.lastPollError = null;

        if (resp.longpolling_timeout_ms && resp.longpolling_timeout_ms >= 5_000) {
          currentTimeoutMs = resp.longpolling_timeout_ms;
        }

        if (resp.get_updates_buf && resp.get_updates_buf.length > 0) {
          this.store.setUpdatesBuf(resp.get_updates_buf);
        }

        if (Array.isArray(resp.msgs) && resp.msgs.length > 0) {
          for (const rawMsg of resp.msgs) {
            if (signal.aborted) break;
            try {
              const saved = await processInboundMessage({
                msg: rawMsg,
                config: this.config,
                store: this.store,
                botId: creds.ilink_bot_id,
                abortSignal: signal,
                log: this.logFn,
              });
              if (saved) {
                this.emitWatchEvent(saved);
              }
            } catch (err) {
              this.logFn(
                "error",
                `Failed processing inbound message: ${err instanceof Error ? err.message : String(err)}`,
              );
            }
          }
        }
      } catch (err) {
        if (signal.aborted) break;
        consecutiveFailures += 1;
        this.lastPollError = err instanceof Error ? err.message : String(err);
        this.logFn("warn", `getUpdates exception: ${this.lastPollError}`);
        const backoffMs = Math.min(30_000, 1_000 * 2 ** Math.min(consecutiveFailures, 5));
        await sleepAbortable(backoffMs, signal);
      }
    }
  }

  private emitWatchEvent(msg: MessageRecord): void {
    for (const sub of this.watchSubscribers) {
      try {
        sub(msg);
      } catch {
        // Ignore closed subscriber errors
      }
    }
  }

  // ---- Outbound Send Pipeline ----

  private resolveTargetPeer(explicitTo?: string): { peerId: string; contextToken: string; windowRemainingSec: number } {
    const now = Date.now();
    const peers = this.store.listRawPeers();

    let target = explicitTo?.trim()
      ? peers.find((p) => p.peer_id === explicitTo.trim()) ?? null
      : null;

    if (!explicitTo?.trim()) {
      const peersWithToken = peers.filter((p) => Boolean(p.latest_context_token));
      if (peersWithToken.length === 1) {
        target = peersWithToken[0];
      } else if (peers.length === 1) {
        target = peers[0];
      } else if (peers.length === 0) {
        throw Object.assign(
          new Error("No known peer yet. Send a message to your WeChat ClawBot first to open the 24h reply window."),
          { errorCode: "no_peer_bound" },
        );
      } else {
        throw Object.assign(
          new Error(
            `Multiple peers exist (${peers.map((p) => p.peer_id).join(", ")}); specify --to <peer_id>.`,
          ),
          { errorCode: "ambiguous_peer" },
        );
      }
    }

    if (!target || !target.latest_context_token) {
      throw Object.assign(
        new Error(
          `No context_token available for peer=${explicitTo ?? target?.peer_id ?? "unknown"}. The user must send a message to the ClawBot first.`,
        ),
        { errorCode: "no_context_token" },
      );
    }

    const elapsed = target.last_inbound_at_ms != null ? Math.max(0, now - target.last_inbound_at_ms) : Infinity;
    const remainingMs = Math.max(0, this.config.activeWindowMs - elapsed);
    if (remainingMs <= 0) {
      throw Object.assign(
        new Error(
          `24h active reply window expired for peer=${target.peer_id}. Ask the user to send any message to the ClawBot to refresh the window.`,
        ),
        { errorCode: "window_expired" },
      );
    }

    return {
      peerId: target.peer_id,
      contextToken: target.latest_context_token,
      windowRemainingSec: Math.floor(remainingMs / 1000),
    };
  }

  async handleSend(req: SendRequestPayload): Promise<{ status: number; body: SendResponsePayload }> {
    const agentName = req.agent?.trim() || "unknown";

    if (!this.credentials || this.pollState === "awaiting_login") {
      return {
        status: 503,
        body: {
          ok: false,
          error_code: "awaiting_login",
          error: "Daemon is awaiting WeChat login. Run 'wxclaw login' to scan the QR code.",
        },
      };
    }

    if (this.pollState === "session_expired") {
      return {
        status: 503,
        body: {
          ok: false,
          error_code: "session_expired",
          error: "WeChat bot session expired (errcode -14). Run 'wxclaw login' to re-bind.",
        },
      };
    }

    const textChunks = req.text ? splitTextChunks(req.text, this.config.maxTextChunkChars) : [];
    const filePaths = (req.files ?? []).map((f) => path.resolve(f));

    if (textChunks.length === 0 && filePaths.length === 0) {
      return {
        status: 400,
        body: {
          ok: false,
          error_code: "empty_payload",
          error: "At least one of --text or --file is required.",
        },
      };
    }

    // Validate files upfront before entering the rate-limited queue
    for (const fp of filePaths) {
      try {
        const stat = await fsp.stat(fp);
        if (!stat.isFile()) {
          return {
            status: 400,
            body: { ok: false, error_code: "invalid_file", error: `Not a regular file: ${fp}` },
          };
        }
        if (stat.size > this.config.outboundHardMaxBytes) {
          return {
            status: 400,
            body: {
              ok: false,
              error_code: "file_too_large",
              error: `File ${fp} (${stat.size} bytes) exceeds hard limit (${this.config.outboundHardMaxBytes} bytes).`,
            },
          };
        }
      } catch (err) {
        return {
          status: 400,
          body: {
            ok: false,
            error_code: "file_not_found",
            error: `Cannot read file ${fp}: ${err instanceof Error ? err.message : String(err)}`,
          },
        };
      }
    }

    const totalItems = textChunks.length + filePaths.length;
    const creds = this.credentials;
    const apiBaseUrl = creds.baseurl || this.config.apiBaseUrl;

    try {
      return await this.guard.enqueue(async () => {
        // 1. Circuit breaker check (never bypass!)
        this.guard.assertCircuitClosed();

        // 2. Peer & 24h context_token check
        const target = this.resolveTargetPeer(req.to);

        // 3. Sliding-window rate limit check (for all items in this request)
        const shouldWait = Boolean(req.wait) && !req.no_wait;
        await this.guard.acquireCapacity(totalItems, { wait: shouldWait });

        const itemsSent: SentItemResult[] = [];

        // 4. Send TEXT chunks first (strictly 1 item per sendmessage request!)
        for (const chunk of textChunks) {
          await this.guard.waitMinInterval();
          const clientId = generateClientId();
          const item: MessageItem = {
            type: MessageItemType.TEXT,
            text_item: { text: chunk },
          };

          const result = await this.dispatchSingleItem({
            apiBaseUrl,
            token: creds.bot_token,
            peerId: target.peerId,
            contextToken: target.contextToken,
            agentName,
            clientId,
            itemTypeLabel: "text",
            item,
            textForRecord: chunk,
            filePath: null,
          });

          if (!result.ok) {
            return {
              status: result.httpStatus,
              body: {
                ok: false,
                error_code: result.errorCode,
                error: result.error,
                peer_id: target.peerId,
                delivery_status: result.deliveryStatus,
                window_remaining_sec: target.windowRemainingSec,
                items_sent: itemsSent,
              },
            };
          }

          itemsSent.push({
            type: "text",
            client_id: clientId,
            server_message_id: result.serverMessageId,
          });
        }

        // 5. Upload & send each FILE as its own separate sendmessage request!
        for (const fp of filePaths) {
          await this.guard.waitMinInterval();
          const uploaded = await uploadFileToCdn({
            apiBaseUrl,
            cdnBaseUrl: this.config.cdnBaseUrl,
            token: creds.bot_token,
            toUserId: target.peerId,
            filePath: fp,
            maxBytes: this.config.outboundHardMaxBytes,
            routeTag: this.config.routeTag,
          });

          const clientId = generateClientId();
          let item: MessageItem;
          if (uploaded.category.kind === "image") {
            item = {
              type: MessageItemType.IMAGE,
              image_item: {
                media: {
                  encrypt_query_param: uploaded.downloadEncryptedQueryParam,
                  aes_key: uploaded.aesKeyWireBase64,
                  encrypt_type: 1,
                },
                mid_size: uploaded.fileSizeCiphertext,
              },
            };
          } else if (uploaded.category.kind === "video") {
            item = {
              type: MessageItemType.VIDEO,
              video_item: {
                media: {
                  encrypt_query_param: uploaded.downloadEncryptedQueryParam,
                  aes_key: uploaded.aesKeyWireBase64,
                  encrypt_type: 1,
                },
                video_size: uploaded.fileSizeCiphertext,
              },
            };
          } else {
            item = {
              type: MessageItemType.FILE,
              file_item: {
                media: {
                  encrypt_query_param: uploaded.downloadEncryptedQueryParam,
                  aes_key: uploaded.aesKeyWireBase64,
                  encrypt_type: 1,
                },
                file_name: uploaded.fileName,
                len: String(uploaded.fileSize),
              },
            };
          }

          const result = await this.dispatchSingleItem({
            apiBaseUrl,
            token: creds.bot_token,
            peerId: target.peerId,
            contextToken: target.contextToken,
            agentName,
            clientId,
            itemTypeLabel: uploaded.category.kind,
            item,
            textForRecord: `[${uploaded.category.kind}: ${uploaded.fileName}]`,
            filePath: fp,
          });

          if (!result.ok) {
            return {
              status: result.httpStatus,
              body: {
                ok: false,
                error_code: result.errorCode,
                error: result.error,
                peer_id: target.peerId,
                delivery_status: result.deliveryStatus,
                window_remaining_sec: target.windowRemainingSec,
                items_sent: itemsSent,
              },
            };
          }

          itemsSent.push({
            type: uploaded.category.kind,
            client_id: clientId,
            server_message_id: result.serverMessageId,
            file_name: uploaded.fileName,
            size_bytes: uploaded.fileSize,
          });
        }

        const lastSent = itemsSent[itemsSent.length - 1];
        return {
          status: 200,
          body: {
            ok: true,
            peer_id: target.peerId,
            delivery_status: "delivered",
            window_remaining_sec: target.windowRemainingSec,
            server_message_id: lastSent?.server_message_id,
            items_sent: itemsSent,
          },
        };
      });
    } catch (err) {
      if (err instanceof CircuitBreakerOpenError) {
        return {
          status: 503,
          body: {
            ok: false,
            error_code: "risk_control_tripped",
            delivery_status: "circuit_open",
            error: err.message,
          },
        };
      }
      if (err instanceof RateLimitError) {
        return {
          status: 429,
          body: {
            ok: false,
            error_code: "rate_limited",
            delivery_status: "rate_limited",
            retry_after_sec: err.retryAfterSec,
            error: err.message,
          },
        };
      }
      const code = (err as { errorCode?: string })?.errorCode ?? "send_failed";
      return {
        status: code === "no_peer_bound" || code === "no_context_token" || code === "window_expired" || code === "ambiguous_peer" ? 400 : 500,
        body: {
          ok: false,
          error_code: code,
          error: err instanceof Error ? err.message : String(err),
        },
      };
    }
  }

  private async dispatchSingleItem(params: {
    apiBaseUrl: string;
    token: string;
    peerId: string;
    contextToken: string;
    agentName: string;
    clientId: string;
    itemTypeLabel: "text" | "image" | "video" | "file";
    item: MessageItem;
    textForRecord: string;
    filePath: string | null;
  }): Promise<
    | { ok: true; serverMessageId: string }
    | { ok: false; httpStatus: number; errorCode: string; deliveryStatus: string; error: string }
  > {
    const reqBody: SendMessageReq = {
      msg: {
        from_user_id: "",
        to_user_id: params.peerId,
        client_id: params.clientId,
        message_type: MessageType.BOT,
        message_state: MessageState.FINISH,
        context_token: params.contextToken,
        item_list: [params.item],
      },
    };

    const resp = await sendMessage({
      baseUrl: params.apiBaseUrl,
      token: params.token,
      req: reqBody,
      routeTag: this.config.routeTag,
    });

    const ret = resp.ret ?? 0;
    const errcode = resp.errcode ?? 0;

    if (ret === STALE_TOKEN_ERRCODE || errcode === STALE_TOKEN_ERRCODE) {
      this.pollState = "session_expired";
      this.sessionExpiredAtMs = Date.now();
      this.store.insertDeliveryLog({
        agent_name: params.agentName,
        peer_id: params.peerId,
        item_type: params.itemTypeLabel,
        client_id: params.clientId,
        file_path: params.filePath,
        ret: ret || errcode,
        errmsg: resp.errmsg ?? "session expired",
        delivery_status: "session_expired",
      });
      return {
        ok: false,
        httpStatus: 503,
        errorCode: "session_expired",
        deliveryStatus: "session_expired",
        error: `WeChat session expired (ret=${ret || errcode}). Re-login with 'wxclaw login'.`,
      };
    }

    if (ret !== 0 || errcode !== 0) {
      this.store.insertDeliveryLog({
        agent_name: params.agentName,
        peer_id: params.peerId,
        item_type: params.itemTypeLabel,
        client_id: params.clientId,
        file_path: params.filePath,
        ret: ret || errcode,
        errmsg: resp.errmsg ?? "",
        delivery_status: "failed",
      });
      return {
        ok: false,
        httpStatus: 502,
        errorCode: ret === -2 ? "window_expired_or_rate_limited" : "upstream_error",
        deliveryStatus: "failed",
        error: `sendMessage rejected by upstream: ret=${ret} errcode=${errcode} errmsg=${resp.errmsg ?? "(none)"}`,
      };
    }

    // CRITICAL: Silent Risk-Control Detection
    // When ret==0 but message_id is missing/empty, WeChat silently dropped the message.
    // Immediately trip circuit breaker and NEVER auto-retry!
    const serverMessageId = resp.message_id != null ? String(resp.message_id).trim() : "";
    if (!serverMessageId) {
      const reason = `sendMessage returned ret=0 without message_id (silent risk-control drop suspected; agent=${params.agentName}, peer=${params.peerId})`;
      this.guard.tripCircuitBreaker({
        reason,
        agent: params.agentName,
        peer: params.peerId,
      });
      this.store.insertDeliveryLog({
        agent_name: params.agentName,
        peer_id: params.peerId,
        item_type: params.itemTypeLabel,
        client_id: params.clientId,
        server_msg_id: null,
        file_path: params.filePath,
        ret: 0,
        errmsg: "missing message_id (silent drop suspected)",
        delivery_status: "silent_drop_suspected",
      });
      this.logFn("error", `CIRCUIT BREAKER TRIPPED: ${reason}`);
      return {
        ok: false,
        httpStatus: 503,
        errorCode: "risk_control_tripped",
        deliveryStatus: "silent_drop_suspected",
        error: `${reason}. Circuit breaker is now OPEN; DO NOT retry. Wait for cooldown and run 'wxclaw circuit-reset'.`,
      };
    }

    const now = Date.now();
    this.store.insertDeliveryLog({
      agent_name: params.agentName,
      peer_id: params.peerId,
      item_type: params.itemTypeLabel,
      client_id: params.clientId,
      server_msg_id: serverMessageId,
      file_path: params.filePath,
      ret: 0,
      errmsg: resp.errmsg ?? "",
      delivery_status: "delivered",
      created_at_ms: now,
    });
    this.store.insertMessage({
      server_msg_id: serverMessageId,
      client_id: params.clientId,
      direction: "outbound",
      peer_id: params.peerId,
      msg_type: params.itemTypeLabel,
      text: params.textForRecord,
      created_at_ms: now,
    });
    this.store.markPeerOutbound(params.peerId, now);

    return { ok: true, serverMessageId };
  }

  // ---- Unix Socket HTTP Router ----

  private async handleHttpRequest(req: Request): Promise<Response> {
    const url = new URL(req.url, "http://wxclaw.local");
    const pathname = url.pathname;

    try {
      if (req.method === "GET" && pathname === "/v1/status") {
        return jsonResponse(this.getStatus(), 200);
      }

      if (req.method === "POST" && pathname === "/v1/reload") {
        const res = await this.reloadCredentials();
        return jsonResponse({ ok: true, ...res, status: this.getStatus() }, 200);
      }

      if (req.method === "POST" && pathname === "/v1/circuit-reset") {
        const cb = this.guard.resetCircuitBreaker();
        this.logFn("info", "Risk-control circuit breaker manually reset");
        return jsonResponse({ ok: true, circuit_breaker: cb, state: this.getEffectiveState() }, 200);
      }

      if (req.method === "POST" && pathname === "/v1/send") {
        const payload = (await req.json()) as SendRequestPayload;
        const result = await this.handleSend(payload);
        return jsonResponse(result.body, result.status);
      }

      if (req.method === "GET" && pathname === "/v1/inbox") {
        const cursor = url.searchParams.get("cursor") || undefined;
        const unread = url.searchParams.get("unread") === "1" || url.searchParams.get("unread") === "true";
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 50;
        const peer = url.searchParams.get("peer") || undefined;
        const sinceMsRaw = url.searchParams.get("since_ms");
        const sinceMs = sinceMsRaw ? Number.parseInt(sinceMsRaw, 10) : undefined;
        const data = this.store.queryInbox({ cursor, unread, limit, peer, sinceMs });
        return jsonResponse({ ok: true, ...data }, 200);
      }

      if (req.method === "GET" && pathname.startsWith("/v1/read/")) {
        const id = decodeURIComponent(pathname.slice("/v1/read/".length));
        const msg = this.store.getMessageByIdOrSeq(id);
        if (!msg) {
          return jsonResponse({ ok: false, error_code: "not_found", error: `Message not found: ${id}` }, 404);
        }
        return jsonResponse({ ok: true, message: msg }, 200);
      }

      if (req.method === "GET" && pathname === "/v1/files") {
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 50;
        const peer = url.searchParams.get("peer") || undefined;
        const sinceMsRaw = url.searchParams.get("since_ms");
        const sinceMs = sinceMsRaw ? Number.parseInt(sinceMsRaw, 10) : undefined;
        const files = this.store.listFiles({ limit, peer, sinceMs });
        return jsonResponse({ ok: true, files }, 200);
      }

      if (req.method === "POST" && pathname === "/v1/ack") {
        const payload = (await req.json()) as { cursor?: string; up_to?: string };
        if (!payload.cursor?.trim() || !payload.up_to?.trim()) {
          return jsonResponse(
            { ok: false, error_code: "invalid_args", error: "Both cursor and up_to are required" },
            400,
          );
        }
        const ack = this.store.ackCursor(payload.cursor.trim(), payload.up_to.trim());
        return jsonResponse({ ok: true, ...ack }, 200);
      }

      if (req.method === "GET" && pathname === "/v1/watch") {
        const cursor = url.searchParams.get("cursor") || undefined;
        const encoder = new TextEncoder();
        let subscriber: ((msg: MessageRecord) => void) | null = null;
        let heartbeat: ReturnType<typeof setInterval> | null = null;

        const stream = new ReadableStream<Uint8Array>({
          start: (controller) => {
            // Replay unread messages first if cursor was supplied
            if (cursor) {
              const backlog = this.store.queryInbox({ cursor, unread: true, limit: 200 });
              for (const m of backlog.messages) {
                controller.enqueue(encoder.encode(`${JSON.stringify(m)}\n`));
              }
            }
            subscriber = (msg: MessageRecord) => {
              controller.enqueue(encoder.encode(`${JSON.stringify(msg)}\n`));
            };
            this.watchSubscribers.add(subscriber);
            heartbeat = setInterval(() => {
              try {
                controller.enqueue(encoder.encode(""));
              } catch {
                // Closed
              }
            }, 30_000);
          },
          cancel: () => {
            if (subscriber) this.watchSubscribers.delete(subscriber);
            if (heartbeat) clearInterval(heartbeat);
          },
        });

        return new Response(stream, {
          status: 200,
          headers: {
            "Content-Type": "application/x-ndjson; charset=utf-8",
            "Cache-Control": "no-cache",
          },
        });
      }

      return jsonResponse({ ok: false, error_code: "not_found", error: `Unknown endpoint ${pathname}` }, 404);
    } catch (err) {
      return jsonResponse(
        { ok: false, error_code: "internal_error", error: err instanceof Error ? err.message : String(err) },
        500,
      );
    }
  }
}

function jsonResponse(data: unknown, status: number): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
